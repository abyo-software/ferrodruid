// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Batch tasks that meet end as if they had run one after the other in the
//! order of their submission, and those that do not meet do not wait.
//!
//! Most tests go through `submit_task` + the loaded segments only, so they
//! compile, and fail, on the code before the fix.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use ferrodruid_historical::Historical;
use ferrodruid_metadata::MetadataStore;
use serde_json::{Value, json};

use crate::replace_plan::TimeRanges;
use crate::{Interval, LockType, Overlord, TaskLock, TaskState};

/// (table, day, task) → rows
type Content = BTreeMap<(String, u32, String), usize>;

struct Rig {
    historical: Arc<Historical>,
    overlord: Overlord,
    _dir: tempfile::TempDir,
}

#[derive(Clone)]
struct Job {
    table: &'static str,
    who: String,
    rows: usize,
    days: Vec<u32>,
    append: bool,
    /// Whether the spec names the days in `granularitySpec.intervals`.
    declared: bool,
    /// Whether it asks for an interval lock with `ioConfig.intervals`.
    locks: bool,
    /// Whether the last row makes the task fail.
    broken: bool,
}

impl Job {
    fn replace(who: &str, rows: usize) -> Self {
        Self {
            table: "t",
            who: who.to_string(),
            rows,
            days: vec![1, 2],
            append: false,
            declared: false,
            locks: false,
            broken: false,
        }
    }

    fn append(who: &str, rows: usize) -> Self {
        Self {
            append: true,
            ..Self::replace(who, rows)
        }
    }

    fn spec(&self) -> Value {
        let mut data: Vec<String> = (0..self.rows)
            .map(|i| {
                let day = self.days[i % self.days.len()];
                json!({"t": format!("2024-01-{day:02}T00:00:00Z"), "who": self.who, "i": i})
                    .to_string()
            })
            .collect();
        if self.broken {
            let day = self.days[0];
            data.push(format!(
                "{{\"t\":\"2024-01-{day:02}\",\"i\":\"no number\"}}"
            ));
        }
        let (first, last) = (self.days.iter().min(), self.days.iter().max());
        let all = format!(
            "2024-01-{:02}T00:00:00Z/2024-01-{:02}T00:00:00Z",
            first.expect("a day"),
            last.expect("a day") + 1
        );
        let days: Vec<String> = self
            .days
            .iter()
            .map(|d| format!("2024-01-{d:02}T00:00:00Z/2024-01-{:02}T00:00:00Z", d + 1))
            .collect();
        let mut spec = json!({"type": "index_parallel", "spec": {
            "dataSchema": {
                "dataSource": self.table,
                "timestampSpec": {"column": "t", "format": "iso"},
                "dimensionsSpec": {"dimensions": ["who", {"type": "long", "name": "i"}]},
                "granularitySpec": {
                    "segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false,
                },
            },
            "ioConfig": {
                "type": "index_parallel",
                "appendToExisting": self.append,
                "inputFormat": {"type": "json"},
                "inputSource": {"type": "inline", "data": data.join("\n")},
            },
            "tuningConfig": {"type": "index_parallel", "maxParseExceptions": 0},
        }});
        if self.declared {
            spec["spec"]["dataSchema"]["granularitySpec"]["intervals"] = json!(days);
        }
        if self.locks {
            spec["spec"]["ioConfig"]["intervals"] = json!([all]);
        }
        spec
    }

    /// What the table holds after this task, run alone.
    fn apply(&self, content: &mut Content) {
        if !self.append {
            let gone = |t: &str, d: &u32| t == self.table && self.days.contains(d);
            content.retain(|(t, d, _), _| !gone(t, d));
        }
        for i in 0..self.rows {
            let day = self.days[i % self.days.len()];
            *content
                .entry((self.table.to_string(), day, self.who.clone()))
                .or_default() += 1;
        }
    }
}

impl Rig {
    async fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        // A file: a task that is shut down can take its connection with it, and
        // with that a store in memory.
        let path = dir.path().join("metadata.db");
        let path = path.to_str().expect("UTF-8");
        let metadata = Arc::new(MetadataStore::new_sqlite(path).await.expect("store"));
        metadata.initialize().await.expect("init");
        let historical = Arc::new(Historical::new(dir.path().to_path_buf(), 500_000_000));
        let overlord = Overlord::with_executor(metadata, Arc::clone(&historical));
        Self {
            historical,
            overlord,
            _dir: dir,
        }
    }

    async fn submit(&self, job: &Job) -> String {
        self.overlord.submit_task(job.spec()).await.expect("submit")
    }

    async fn state(&self, id: &str) -> TaskState {
        let task = self.overlord.get_task(id).await.expect("poll");
        task.expect("the task is known").state
    }

    async fn end(&self, id: &str) -> TaskState {
        for _ in 0..6000 {
            let state = self.state(id).await;
            if state.is_terminal() {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("task {id} never finished");
    }

    async fn still_runs(&self, id: &str) -> bool {
        tokio::time::sleep(Duration::from_millis(150)).await;
        !self.state(id).await.is_terminal()
    }

    fn content(&self) -> Content {
        let mut out = Content::new();
        for id in self.historical.loaded_segments() {
            let segment = self.historical.get_segment(&id).expect("segment");
            let segment = segment.expect("loaded");
            let table = id.split('_').next().expect("a table").to_string();
            let times = segment.timestamp_column().expect("times");
            for (i, time) in times.iter().enumerate() {
                let who = &segment.columns["who"];
                let who = ferrodruid_query::column_value_at(who, i);
                let day = u32::try_from((time - 1_704_067_200_000) / 86_400_000 + 1);
                let day = day.expect("a day of January 2024");
                let who = who.as_str().unwrap_or_default().to_string();
                *out.entry((table.clone(), day, who)).or_default() += 1;
            }
        }
        out
    }

    /// Submit the jobs one right after the other. All must succeed, and leave
    /// what they leave one by one.
    async fn check(&self, name: &str, jobs: &[Job]) {
        let mut ids = Vec::new();
        for job in jobs {
            ids.push(self.submit(job).await);
        }
        let mut expected = Content::new();
        for (id, job) in ids.iter().zip(jobs) {
            assert_eq!(self.end(id).await, TaskState::Success, "{name}: {id}");
            job.apply(&mut expected);
        }
        assert_eq!(self.content(), expected, "{name}");
    }
}

const SLOW: usize = 12_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_task_after_a_large_one() {
    let declared = |job: Job| Job {
        declared: true,
        ..job
    };
    let locks = |job: Job| Job { locks: true, ..job };
    let cases: Vec<(&str, Vec<Job>)> = vec![
        (
            "replace, replace",
            vec![Job::replace("a", SLOW), Job::replace("b", 4)],
        ),
        (
            "replace, replace, granularitySpec.intervals",
            vec![
                declared(Job::replace("a", SLOW)),
                declared(Job::replace("b", 4)),
            ],
        ),
        (
            "replace, replace, only the second has intervals",
            vec![
                Job::replace("a", SLOW),
                locks(declared(Job::replace("b", 4))),
            ],
        ),
        (
            "replace, append",
            vec![Job::replace("a", SLOW), Job::append("b", 4)],
        ),
        (
            "append, replace",
            vec![Job::append("a", SLOW), Job::replace("b", 4)],
        ),
        (
            "append, append",
            vec![Job::append("a", SLOW), Job::append("b", 4)],
        ),
        (
            "ever smaller",
            vec![
                Job::replace("a", SLOW),
                Job::replace("b", SLOW / 4),
                Job::replace("c", SLOW / 20),
                Job::replace("d", 4),
            ],
        ),
        (
            "ever smaller, all want the same lock",
            vec![
                locks(Job::replace("a", SLOW)),
                locks(Job::replace("b", SLOW / 4)),
                locks(Job::replace("c", SLOW / 20)),
                locks(Job::replace("d", 4)),
            ],
        ),
        (
            "replace, append, replace, append",
            vec![
                Job::replace("a", SLOW),
                Job::append("b", SLOW / 4),
                Job::replace("c", SLOW / 20),
                Job::append("d", 4),
            ],
        ),
    ];
    for (name, jobs) in cases {
        Rig::new().await.check(name, &jobs).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn goes_on_after_a_task_that_failed() {
    let rig = Rig::new().await;
    let before = rig.submit(&Job::replace("before", 10)).await;
    let broken = Job {
        broken: true,
        ..Job::replace("broken", SLOW)
    };
    let broken = rig.submit(&broken).await;
    let after = rig.submit(&Job::append("after", 4)).await;
    assert_eq!(rig.end(&after).await, TaskState::Success);
    assert_eq!(rig.state(&broken).await, TaskState::Failed, "it came first");
    assert_eq!(rig.state(&before).await, TaskState::Success);
    let mut expected = Content::new();
    Job::replace("before", 10).apply(&mut expected);
    Job::append("after", 4).apply(&mut expected);
    assert_eq!(rig.content(), expected);
}

/// The first publishes, the second waits for it, the third for both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn goes_on_after_a_task_that_was_shut_down() {
    for stop_the_first in [false, true] {
        let rig = Rig::new().await;
        let pause = rig.overlord.test_publish_pause.lock().await;
        let first = rig.submit(&Job::replace("first", 10)).await;
        while !rig.overlord.test_publish_entered.load(SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let second = rig.submit(&Job::replace("second", 10)).await;
        let third = rig.submit(&Job::append("third", 10)).await;
        assert!(rig.still_runs(&third).await);
        assert!(!rig.state(&second).await.is_terminal());
        rig.overlord.shutdown_task(&second).await.expect("shutdown");
        assert_eq!(rig.state(&second).await, TaskState::Failed);
        assert!(
            rig.still_runs(&third).await,
            "the first is not published yet"
        );
        let overlord = rig.overlord.clone_handle();
        let id = first.clone();
        let stop = tokio::spawn(async move {
            if stop_the_first {
                overlord.shutdown_task(&id).await.expect("shutdown");
            }
        });
        assert!(rig.still_runs(&third).await, "nor is it given up");
        drop(pause);
        stop.await.expect("the shutdown is over");
        // A publication that has begun is not torn.
        assert_eq!(rig.end(&first).await, TaskState::Success);
        assert_eq!(rig.end(&third).await, TaskState::Success);
        let mut expected = Content::new();
        Job::replace("first", 10).apply(&mut expected);
        Job::append("third", 10).apply(&mut expected);
        assert_eq!(rig.content(), expected);
    }
}

/// While one task takes its time, those of other tables and other days end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tasks_that_do_not_meet_do_not_wait() {
    let rig = Rig::new().await;
    let long = |declared| Job {
        days: vec![1],
        declared,
        ..Job::replace("long", 1)
    };
    let one = |table, day, append| Job {
        table,
        days: vec![day],
        append,
        ..Job::replace("short", 3)
    };
    // A task that has not read its input yet.
    let spec = long(true).spec();
    let turn = rig.overlord.batch_order.join("long", "t", &spec, None);
    for job in [one("t", 2, false), one("t", 3, true), one("u", 1, false)] {
        let id = rig.submit(&job).await;
        assert_eq!(rig.end(&id).await, TaskState::Success);
    }
    let same_day = rig.submit(&one("t", 1, false)).await;
    assert!(rig.still_runs(&same_day).await);
    let behind = rig.submit(&one("t", 1, true)).await;
    let beside = rig.submit(&one("t", 2, true)).await;
    assert_eq!(rig.end(&beside).await, TaskState::Success);
    assert!(rig.still_runs(&behind).await);
    drop(turn);
    assert_eq!(rig.end(&same_day).await, TaskState::Success);
    assert_eq!(rig.end(&behind).await, TaskState::Success);

    // Without the days in its spec, nobody knows them until it has read all.
    let spec = long(false).spec();
    let turn = rig.overlord.batch_order.join("long", "t", &spec, None);
    let other_day = rig.submit(&one("t", 2, false)).await;
    assert!(rig.still_runs(&other_day).await);
    let elsewhere = TimeRanges::new(vec![(0, 1)]);
    turn.touches(elsewhere).expect("the first attempt");
    assert_eq!(rig.end(&other_day).await, TaskState::Success);
    // And appends do not wait for appends.
    let spec = Job::append("long", 1).spec();
    let _turn = rig.overlord.batch_order.join("long", "u", &spec, None);
    let id = rig.submit(&one("u", 1, true)).await;
    assert_eq!(rig.end(&id).await, TaskState::Success);
}

/// Only the time that another task holds the lock counts for the deadline, not
/// the time behind one that waits for its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lock_deadline_does_not_run_behind_waiting_tasks() {
    let mut rig = Rig::new().await;
    let deadline = Duration::from_millis(100);
    rig.overlord = rig.overlord.with_lock_wait_deadline(deadline);
    let job = Job {
        locks: true,
        ..Job::replace("a", 4)
    };
    let lock = TaskLock {
        id: String::new(),
        task_id: "waits".to_string(),
        data_source: "t".to_string(),
        interval: Interval::new(1_704_067_200_000, 1_704_153_600_000).expect("a day"),
        lock_type: LockType::Exclusive,
        priority: 0,
        revoked: false,
    };
    let order = &rig.overlord.batch_order;
    let waits = order.join("waits", "t", &job.spec(), Some(lock));
    let id = rig.submit(&job).await;
    tokio::time::sleep(5 * deadline).await;
    assert!(!rig.state(&id).await.is_terminal());
    drop(waits);
    assert_eq!(rig.end(&id).await, TaskState::Success);
}

/// Any mix leaves what the tasks that succeeded leave one by one, and ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn any_mix_of_tasks() {
    // A linear congruential generator: the same mix each time.
    let mut seed = 20_261_229_u64;
    let mut dice = move |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    };
    for round in 0..std::env::var("ROUNDS").map_or(12, |n| n.parse().expect("a number")) {
        let rig = Rig::new().await;
        let mut jobs = Vec::new();
        for n in 0..14 {
            let first = u32::try_from(1 + dice(3)).expect("small");
            let last = first + u32::try_from(dice(2)).expect("small");
            let job = Job {
                table: ["t", "t", "u"][usize::try_from(dice(3)).expect("small")],
                who: format!("task{n}"),
                rows: [2, 50, 700, 4000][usize::try_from(dice(4)).expect("small")],
                days: (first..=last).collect(),
                append: dice(3) == 0,
                declared: dice(3) == 0,
                locks: dice(3) == 0,
                broken: dice(8) == 0,
            };
            let id = rig.submit(&job).await;
            jobs.push((id, job));
            if dice(6) == 0 {
                let at = usize::try_from(dice(jobs.len() as u64)).expect("small");
                rig.overlord
                    .shutdown_task(&jobs[at].0)
                    .await
                    .expect("shutdown");
            }
        }
        let mut expected = Content::new();
        for (id, job) in &jobs {
            if rig.end(id).await == TaskState::Success {
                assert!(!job.broken);
                job.apply(&mut expected);
            }
        }
        assert_eq!(rig.content(), expected, "round {round}");
    }
}
