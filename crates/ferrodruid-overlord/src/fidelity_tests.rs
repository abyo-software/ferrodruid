// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Batch ingestion must not lose or alter data silently. Every expectation
//! here was measured on Apache Druid 31.0.2 with the same spec, unless the
//! test says that FerroDruid refuses instead.
//!
//! The tests go through `submit_task` + the loaded segments only, so they
//! compile — and the ones for a fixed defect fail — on the code before the
//! fix.

use std::collections::BTreeMap;
use std::sync::Arc;

use ferrodruid_historical::Historical;
use ferrodruid_metadata::MetadataStore;
use serde_json::{Value, json};

use crate::{Overlord, TaskState};

struct Rig {
    historical: Arc<Historical>,
    overlord: Overlord,
    _dir: tempfile::TempDir,
}

impl Rig {
    async fn new() -> Self {
        let metadata = Arc::new(MetadataStore::new_in_memory().await.expect("store"));
        metadata.initialize().await.expect("init");
        let dir = tempfile::tempdir().expect("tempdir");
        let historical = Arc::new(Historical::new(dir.path().to_path_buf(), 50_000_000));
        let overlord = Overlord::with_executor(metadata, Arc::clone(&historical));
        Self {
            historical,
            overlord,
            _dir: dir,
        }
    }

    async fn run(&self, spec: Value) -> TaskState {
        let id = self.overlord.submit_task(spec).await.expect("submit");
        for _ in 0..1500 {
            if let Some(t) = self.overlord.get_task(&id).await.expect("poll")
                && t.state.is_terminal()
            {
                return t.state;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("task {id} never finished");
    }

    async fn ok(&self, spec: Value) {
        assert_eq!(self.run(spec).await, TaskState::Success);
    }

    async fn fails(&self, spec: Value) {
        assert_eq!(self.run(spec).await, TaskState::Failed);
    }

    /// Every loaded row as a column → value map (null columns omitted),
    /// sorted by its JSON text.
    fn rows(&self) -> Vec<Value> {
        let mut out = Vec::new();
        for id in self.historical.loaded_segments() {
            let seg = self
                .historical
                .get_segment(&id)
                .expect("segment")
                .expect("loaded");
            for i in 0..seg.num_rows {
                let mut row: BTreeMap<String, Value> = BTreeMap::new();
                for (name, col) in &seg.columns {
                    let v = ferrodruid_query::column_value_at(col, i);
                    if !v.is_null() {
                        row.insert(name.clone(), v);
                    }
                }
                out.push(json!(row));
            }
        }
        out.sort_by_key(ToString::to_string);
        out
    }

    /// The values of one column over all rows, sorted.
    fn col(&self, name: &str) -> Vec<Value> {
        let mut v: Vec<Value> = self.rows().iter().map(|r| r[name].clone()).collect();
        v.sort_by_key(ToString::to_string);
        v
    }
}

/// A DAY / NONE / rollup=false spec over `rows`, with `patch` merged into
/// `dataSchema` and `io` into `ioConfig`.
fn spec(rows: &[Value], patch: Value, io: Value) -> Value {
    let data = rows
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let mut s = json!({
        "type": "index_parallel",
        "spec": {
            "dataSchema": {
                "dataSource": "t",
                "timestampSpec": {"column": "ts", "format": "iso"},
                "dimensionsSpec": {"dimensions": ["k"]},
                "metricsSpec": [],
                "granularitySpec": {
                    "segmentGranularity": "DAY", "queryGranularity": "NONE", "rollup": false
                }
            },
            "ioConfig": {
                "type": "index_parallel",
                "inputSource": {"type": "inline", "data": data},
                "inputFormat": {"type": "json"}
            }
        }
    });
    merge(&mut s["spec"]["dataSchema"], patch);
    merge(&mut s["spec"]["ioConfig"], io);
    s
}

/// `granularitySpec` is merged key by key; every other key is replaced.
fn merge(into: &mut Value, patch: Value) {
    if let Value::Object(p) = patch {
        for (k, v) in p {
            if k == "granularitySpec" {
                merge(&mut into[&k], v);
            } else {
                into[&k] = v;
            }
        }
    }
}

fn day(d: u32, k: &str) -> Value {
    json!({"ts": format!("2024-01-0{d}T00:00:00Z"), "k": k})
}

// ---------------------------------------------------------------------------
// Replace scope
// ---------------------------------------------------------------------------

/// Days 1-3 in three segments; a task with rows of the 1st and the 3rd.
async fn three_days() -> Rig {
    let rig = Rig::new().await;
    for d in 1..=3 {
        rig.ok(spec(&[day(d, &format!("old{d}"))], json!({}), json!({})))
            .await;
    }
    rig
}

#[tokio::test]
async fn replace_keeps_the_day_without_new_rows() {
    let rig = three_days().await;
    rig.ok(spec(
        &[day(1, "new1"), day(3, "new3")],
        json!({}),
        json!({}),
    ))
    .await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("new3"), json!("old2")]);
}

/// The new segment spans the 2nd without holding a row of it. Writing the
/// 2nd again must neither be refused nor touch the 1st and the 3rd, and
/// writing the 1st and the 3rd again must replace them.
#[tokio::test]
async fn days_around_a_gap_stay_replaceable() {
    let rig = three_days().await;
    rig.ok(spec(&[day(1, "b1"), day(3, "b3")], json!({}), json!({})))
        .await;
    rig.ok(spec(&[day(2, "c2")], json!({}), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("b1"), json!("b3"), json!("c2")]);
    rig.ok(spec(&[day(1, "d1"), day(3, "d3")], json!({}), json!({})))
        .await;
    assert_eq!(rig.col("k"), [json!("c2"), json!("d1"), json!("d3")]);
}

/// Several days of one task: each can be replaced for itself.
#[tokio::test]
async fn one_day_of_a_task_over_several_days_is_replaceable() {
    let rig = Rig::new().await;
    let old: Vec<Value> = (1..=3).map(|d| day(d, &format!("old{d}"))).collect();
    rig.ok(spec(&old, json!({}), json!({}))).await;
    assert_eq!(rig.historical.loaded_segments().len(), 3);
    rig.ok(spec(&[day(2, "new2")], json!({}), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("new2"), json!("old1"), json!("old3")]);
    rig.ok(spec(
        &[day(1, "new1"), day(3, "new3")],
        json!({}),
        json!({}),
    ))
    .await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("new2"), json!("new3")]);
}

/// A segment that is wider than what is replaced keeps its other rows, as in
/// Druid's timeline.  Up to 1.5.3 every task wrote one such segment.
#[tokio::test]
async fn the_other_rows_of_a_wide_segment_are_kept() {
    let (rig, metadata) = stored_rig().await;
    let old: Vec<Value> = (1..=5).map(|d| day(d, &format!("old{d}"))).collect();
    let month = json!({"granularitySpec": {"segmentGranularity": "MONTH"}});
    rig.ok(spec(&old, month, json!({}))).await;
    assert_eq!(rig.historical.loaded_segments().len(), 1);
    rig.ok(spec(
        &[day(2, "new2"), day(4, "new4")],
        json!({}),
        json!({}),
    ))
    .await;
    let all = ["new2", "new4", "old1", "old3", "old5"].map(|k| json!(k));
    assert_eq!(rig.col("k"), all);
    let mut used: Vec<(String, String)> = metadata
        .get_used_segments("t")
        .await
        .expect("used")
        .into_iter()
        .map(|s| (s.start[..10].to_owned(), s.end[..10].to_owned()))
        .collect();
    used.sort();
    let dates = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert_eq!(
        used,
        [
            dates("2024-01-01", "2024-01-02"),
            dates("2024-01-02", "2024-01-03"),
            dates("2024-01-03", "2024-01-04"),
            dates("2024-01-04", "2024-01-05"),
            dates("2024-01-05", "2024-02-01"),
        ]
    );
    // The wide segment does not come back next to its parts.
    rig.overlord.disable_datasource("t").await.expect("disable");
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert_eq!(rig.col("k"), all);
}

/// Deep storage whose third upload fails.
struct FailsAtTheThird {
    inner: ferrodruid_deep_storage::LocalDeepStorage,
    uploads: std::sync::Mutex<std::collections::BTreeSet<String>>,
}

#[async_trait::async_trait]
impl ferrodruid_deep_storage::DeepStorage for FailsAtTheThird {
    async fn list_segments(&self, ds: &str) -> ferrodruid_deep_storage::Result<Vec<String>> {
        self.inner.list_segments(ds).await
    }
    async fn download_segment(
        &self,
        ds: &str,
        id: &str,
        dest: &std::path::Path,
    ) -> ferrodruid_deep_storage::Result<()> {
        self.inner.download_segment(ds, id, dest).await
    }
    async fn upload_segment(
        &self,
        ds: &str,
        id: &str,
        src: &std::path::Path,
    ) -> ferrodruid_deep_storage::Result<()> {
        let number = {
            let mut uploads = self.uploads.lock().expect("lock");
            uploads.insert(id.to_owned());
            uploads.len()
        };
        // An upload is tried several times.
        if number == 3 {
            return Err(std::io::Error::other("disk full").into());
        }
        self.inner.upload_segment(ds, id, src).await
    }
    async fn delete_segment(&self, ds: &str, id: &str) -> ferrodruid_deep_storage::Result<()> {
        self.inner.delete_segment(ds, id).await
    }
    async fn segment_exists(&self, ds: &str, id: &str) -> ferrodruid_deep_storage::Result<bool> {
        self.inner.segment_exists(ds, id).await
    }
}

/// All segments of a task appear together, or none does.
#[tokio::test]
async fn a_failed_upload_leaves_nothing_of_the_task() {
    let metadata = Arc::new(MetadataStore::new_in_memory().await.expect("store"));
    metadata.initialize().await.expect("init");
    let dir = tempfile::tempdir().expect("tempdir");
    let historical = Arc::new(Historical::new(dir.path().join("h"), 50_000_000));
    let deep = Arc::new(FailsAtTheThird {
        inner: ferrodruid_deep_storage::LocalDeepStorage::new(dir.path().join("deep")),
        uploads: std::sync::Mutex::default(),
    });
    let overlord = Overlord::with_executor(Arc::clone(&metadata), Arc::clone(&historical))
        .with_retry_policy(crate::RetryPolicy {
            max_attempts: 1,
            ..crate::RetryPolicy::default()
        })
        .with_deep_storage(Arc::clone(&deep) as Arc<dyn ferrodruid_deep_storage::DeepStorage>);
    let rig = Rig {
        historical,
        overlord,
        _dir: dir,
    };
    rig.ok(spec(&[day(1, "old1")], json!({}), json!({}))).await;
    let new: Vec<Value> = (1..=3).map(|d| day(d, &format!("new{d}"))).collect();
    rig.fails(spec(&new, json!({}), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("old1")]);
    assert_eq!(metadata.get_segments_of("t").await.expect("all").len(), 1);
    let stored = ferrodruid_deep_storage::DeepStorage::list_segments(&*deep, "t").await;
    assert_eq!(stored.expect("list").len(), 1, "no blob is left over");
}

/// Every segment has a file and a row: a task can not make any number.
#[tokio::test]
async fn too_many_segments_are_refused() {
    let rig = Rig::new().await;
    let rows: Vec<Value> = (0..10_001)
        .map(|s| json!({"ts": 1_704_067_200_000_i64 + s * 1000, "k": "a"}))
        .collect();
    let per = |granularity: &str| {
        json!({
            "timestampSpec": {"column": "ts", "format": "millis"},
            "granularitySpec": {"segmentGranularity": granularity}
        })
    };
    rig.fails(spec(&rows, per("SECOND"), json!({}))).await;
    assert!(rig.rows().is_empty());
    rig.ok(spec(&rows, per("MINUTE"), json!({}))).await;
    assert_eq!(rig.rows().len(), 10_001);
    assert_eq!(rig.historical.loaded_segments().len(), 167);
}

/// Two ranges replaced, the day between them kept, rows outside skipped.
#[tokio::test]
async fn intervals_filter_rows_and_drop_existing_replaces_them() {
    let days = [day(1, "new1"), day(2, "new2"), day(3, "new3")];
    let intervals = json!({"granularitySpec": {"intervals": ["2024-01-01/2024-01-02"]}});

    let rig = three_days().await;
    rig.ok(spec(&days, intervals.clone(), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("old2"), json!("old3")]);

    // Only the 1st has rows; without dropExisting the 2nd stays.
    let two = json!({"granularitySpec": {"intervals": ["2024-01-01/2024-01-03"]}});
    let rig = three_days().await;
    rig.ok(spec(&days[..1], two.clone(), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("old2"), json!("old3")]);
    let rig = three_days().await;
    rig.ok(spec(&days[..1], two, json!({"dropExisting": true})))
        .await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("old3")]);

    // Nothing left to ingest: nothing happens.
    rig.ok(spec(&days[2..], intervals, json!({}))).await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("old3")]);
}

/// Intervals count in whole segment buckets.
#[tokio::test]
async fn a_partial_interval_takes_the_whole_bucket() {
    let rig = Rig::new().await;
    let at = |h: u32| json!({"ts": format!("2024-01-01T{h:02}:00:00Z"), "k": h.to_string()});
    rig.ok(spec(
        &[at(5), at(15), day(2, "out")],
        json!({"granularitySpec":
            {"intervals": ["2024-01-01T00:00:00Z/2024-01-01T12:00:00Z"]}}),
        json!({}),
    ))
    .await;
    assert_eq!(rig.col("k"), [json!("15"), json!("5")]);
}

#[tokio::test]
async fn query_granularity_truncates_without_rollup() {
    let t = |s: &str| json!([{"ts": s, "k": "a"}]);
    for (segment, query, input, want) in [
        (
            "DAY",
            json!("HOUR"),
            "2024-01-03T05:44:59Z",
            1_704_258_000_000_i64,
        ),
        (
            "DAY",
            json!("FIFTEEN_MINUTE"),
            "2024-01-01T01:44:59Z",
            1_704_072_600_000,
        ),
        (
            "MONTH",
            json!("WEEK"),
            "2024-01-09T07:00:00Z",
            1_704_672_000_000,
        ),
        (
            "DAY",
            json!({"type": "period", "period": "PT1H"}),
            "2024-01-01T01:44:59Z",
            1_704_070_800_000,
        ),
        // Truncation stops at the segment bucket.
        (
            "HOUR",
            json!("DAY"),
            "2024-01-01T05:30:00Z",
            1_704_085_200_000,
        ),
        (
            "DAY",
            json!("ALL"),
            "2024-01-02T07:00:00Z",
            1_704_153_600_000,
        ),
    ] {
        let rig = Rig::new().await;
        let rows = t(input);
        rig.ok(spec(
            rows.as_array().expect("rows"),
            json!({"granularitySpec": {"segmentGranularity": segment, "queryGranularity": query}}),
            json!({}),
        ))
        .await;
        assert_eq!(rig.col("__time"), [json!(want)], "{segment} / {query}");
    }
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn min_and_max_are_not_sums() {
    let metrics: Vec<Value> = ["long", "double", "float"]
        .iter()
        .flat_map(|t| ["Sum", "Min", "Max"].map(|a| format!("{t}{a}")))
        .map(|n| json!({"type": n, "name": n, "fieldName": "v"}))
        .collect();
    let row = |k: &str, v: Value| json!({"ts": "2024-01-01T00:00:00Z", "k": k, "v": v});
    let rig = Rig::new().await;
    rig.ok(spec(
        &[
            row("a", json!(3)),
            row("a", json!(-5)),
            row("a", Value::Null),
            row("a", json!("7")),
            row("a", json!(2.9)),
            row("z", Value::Null),
        ],
        json!({"metricsSpec": metrics, "granularitySpec": {"rollup": true}}),
        json!({}),
    ))
    .await;
    let rows = rig.rows();
    assert_eq!(rows.len(), 2);
    let a = &rows[0];
    for (name, want) in [
        ("longSum", 7.0), // 2.9 counts as 2
        ("longMin", -5.0),
        ("longMax", 7.0),
        ("doubleSum", 7.9),
        ("doubleMin", -5.0),
        ("doubleMax", 7.0),
        ("floatMin", -5.0),
        ("floatMax", 7.0),
    ] {
        assert_eq!(a[name].as_f64(), Some(want), "{name}");
    }
    assert!(
        rows[1].get("longMax").is_none(),
        "all-null input stays null"
    );
}

/// Aggregators that would store something else are refused by name.
#[test]
fn unsupported_options_are_refused_before_the_task() {
    let metric = |m: Value| json!({"metricsSpec": [m]});
    let m = |t: &str| metric(json!({"type": t, "name": "m", "fieldName": "v"}));
    let dims = |d: Value| json!({"dimensionsSpec": d});
    let gran = |g: Value| json!({"granularitySpec": g});
    let flat = |f: Value| json!({"inputFormat": {"type": "json", "flattenSpec": {"fields": [f]}}});
    let none = || json!({});
    for (patch, io, named) in [
        (m("thetaSketch"), none(), "thetaSketch"),
        (m("HLLSketchBuild"), none(), "HLLSketchBuild"),
        (m("hyperUnique"), none(), "hyperUnique"),
        (
            m("quantilesDoublesSketch"),
            none(),
            "quantilesDoublesSketch",
        ),
        (m("stringLast"), none(), "stringLast"),
        (m("filtered"), none(), "filtered"),
        (m("expression"), none(), "expression"),
        (
            metric(json!({"type": "longSum", "name": "m", "expression": "v * 2"})),
            none(),
            "expression",
        ),
        (
            metric(json!({"type": "longSum", "name": "k", "fieldName": "v"})),
            none(),
            "declared twice",
        ),
        (
            dims(json!({"useSchemaDiscovery": true})),
            none(),
            "useSchemaDiscovery",
        ),
        (
            dims(json!({"dimensions": ["k"], "dimensionExclusions": ["k"]})),
            none(),
            "dimensionExclusions",
        ),
        (
            dims(json!({"dimensions": ["k"], "spatialDimensions": [{"dimName": "p"}]})),
            none(),
            "spatialDimensions",
        ),
        (
            gran(json!({"queryGranularity":
                {"type": "period", "period": "P1D", "timeZone": "Asia/Tokyo"}})),
            none(),
            "timeZone",
        ),
        (
            gran(json!({"segmentGranularity":
                {"type": "period", "period": "P1D", "timeZone": "Asia/Tokyo"}})),
            none(),
            "timeZone",
        ),
        (
            gran(json!({"queryGranularity": "fortnight"})),
            none(),
            "fortnight",
        ),
        (
            gran(json!({"intervals": ["2024-01-01/P1H"]})),
            none(),
            "intervals",
        ),
        (none(), json!({"dropExisting": true}), "intervals"),
        (
            gran(json!({"intervals": ["2024-01-01/2024-01-02"]})),
            json!({"dropExisting": true, "appendToExisting": true}),
            "appendToExisting",
        ),
        (
            none(),
            flat(json!({"type": "jq", "name": "x", "expr": ".a"})),
            "jq",
        ),
        (
            none(),
            flat(json!({"type": "path", "name": "x", "expr": "$.a[*]"})),
            "$.a[*]",
        ),
        (
            none(),
            json!({"inputFormat": {"type": "parquet", "flattenSpec":
                {"fields": [{"type": "path", "name": "x", "expr": "$.a"}]}}}),
            "flattenSpec",
        ),
    ] {
        let s = spec(&[day(1, "a")], patch, io);
        let err = crate::validate_batch_task_spec(&s)
            .expect_err(named)
            .to_string();
        assert!(err.contains(named), "{named}: {err}");
    }
    crate::validate_batch_task_spec(&spec(&[], none(), none())).expect("plain spec");
    // An append does not need a granularity FerroDruid knows.
    crate::validate_batch_task_spec(&spec(
        &[],
        gran(json!({"segmentGranularity": "fortnight"})),
        json!({"appendToExisting": true}),
    ))
    .expect("append");
}

#[tokio::test]
async fn max_parse_exceptions_fails_the_task() {
    let row = |k: &str, v: Value| json!({"ts": "2024-01-01T00:00:00Z", "k": k, "v": v});
    let rows = [
        row("a", json!("x")),
        row("b", json!("y")),
        row("c", json!(1)),
    ];
    let with = |tuning: Value| {
        let mut s = spec(
            &rows,
            json!({"dimensionsSpec": {"dimensions": ["k", {"type": "long", "name": "v"}]}}),
            json!({}),
        );
        s["spec"]["tuningConfig"] = tuning;
        s
    };
    let rig = Rig::new().await;
    rig.fails(with(json!({"maxParseExceptions": 0}))).await;
    rig.fails(with(json!({"maxParseExceptions": 1}))).await;
    rig.fails(with(json!({"reportParseExceptions": true})))
        .await;
    assert!(rig.rows().is_empty());
    rig.ok(with(json!({"maxParseExceptions": 2}))).await;
    assert_eq!(rig.rows().len(), 3);

    // The same for an aggregator input.
    let mut s = spec(
        &rows,
        json!({"metricsSpec": [{"type": "longSum", "name": "s", "fieldName": "v"}]}),
        json!({}),
    );
    s["spec"]["tuningConfig"] = json!({"maxParseExceptions": 0});
    rig.fails(s).await;
}

// ---------------------------------------------------------------------------
// Dimensions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fields_are_discovered_without_declared_dimensions() {
    let rows = [
        json!({"ts": "2024-01-01T00:00:00Z", "k": "a", "v": 1, "f": 1.5, "b": true,
               "l": ["x", "y"], "o": {"p": 1}, "lo": [{"p": 1}], "n": null, "mix": "s",
               "in": 4, "e": []}),
        json!({"ts": "2024-01-01T00:00:00Z", "k": "b", "late": "z", "mix": {"p": 1}}),
    ];
    let metrics = json!([{"type": "longSum", "name": "s", "fieldName": "in"}]);
    for dims in [json!({}), json!({"dimensions": []})] {
        let rig = Rig::new().await;
        rig.ok(spec(
            &rows,
            json!({"dimensionsSpec": dims, "metricsSpec": metrics}),
            json!({}),
        ))
        .await;
        let t = 1_704_067_200_000_i64;
        assert_eq!(
            rig.rows(),
            [
                json!({"__time": t, "b": "true", "f": "1.5", "k": "a", "l": ["x", "y"],
                       "mix": "s", "s": 4, "v": "1"}),
                json!({"__time": t, "k": "b", "late": "z"}),
            ]
        );
    }
}

/// A Parquet column that cannot be read fails the task when the spec would
/// store it, discovery included.
#[test]
fn unreadable_parquet_columns_are_asked_for_by_discovery_too() {
    let options = |dims: Value| {
        let s = spec(&[], json!({"dimensionsSpec": dims}), json!({}));
        crate::batch_spec::BatchOptions::parse(&s["spec"])
            .expect("options")
            .dimensions
    };
    let named = options(json!({"dimensions": ["bin", "st"]}));
    assert!(named.requests("bin", "Binary") && named.requests("st", "Struct(..)"));
    assert!(!named.requests("other", "Binary"));
    let found = options(json!({"dimensionExclusions": ["skip"]}));
    assert!(found.requests("bin", "Binary"));
    assert!(!found.requests("skip", "Binary") && !found.requests("st", "Struct(..)"));
}

#[tokio::test]
async fn exclusions_and_include_all() {
    let rows = [json!({"ts": "2024-01-01T00:00:00Z", "k": "a", "v": 1, "w": 2, "z": 3})];
    let t = 1_704_067_200_000_i64;
    for (dims, want) in [
        (
            json!({"dimensionExclusions": ["v", "z"]}),
            json!({"__time": t, "k": "a", "w": "2"}),
        ),
        (
            json!({"dimensions": ["k"], "dimensionExclusions": ["v"]}),
            json!({"__time": t, "k": "a"}),
        ),
        (
            json!({"dimensions": [{"type": "long", "name": "v"}],
                   "includeAllDimensions": true, "dimensionExclusions": ["z"]}),
            json!({"__time": t, "k": "a", "v": 1, "w": "2"}),
        ),
    ] {
        let rig = Rig::new().await;
        rig.ok(spec(&rows, json!({"dimensionsSpec": dims}), json!({})))
            .await;
        assert_eq!(rig.rows(), [want]);
    }
}

#[tokio::test]
async fn flatten_spec_reads_nested_fields() {
    let rows = [json!({"ts": "2024-01-01T00:00:00Z", "k": "a", "w": "x",
                       "o": {"p": "deep", "q": [1, 2], "b": true}, "a": [10, 20, 30]})];
    let path = |n: &str, e: &str| json!({"type": "path", "name": n, "expr": e});
    let fields = json!([
        path("p", "$.o.p"), path("q", "$.o.q"), path("q1", "$.o.q[1]"), path("b", "$['o']['b']"),
        path("last", "$.a[-1]"), path("none", "$.o.zz.y"), path("k", "$.o.p"),
        {"type": "root", "name": "w2", "expr": "w"}, "w"
    ]);
    let want = json!({"__time": 1_704_067_200_000_i64, "b": "true", "k": "deep", "last": "30",
                      "p": "deep", "q": ["1", "2"], "q1": "2", "w": "x", "w2": "x"});
    let rig = Rig::new().await;
    rig.ok(spec(
        &rows,
        json!({"dimensionsSpec": {"dimensions":
            ["k", "p", "q", "q1", "b", "last", "none", "w", "w2"]}}),
        json!({"inputFormat": {"type": "json", "flattenSpec": {"fields": fields}}}),
    ))
    .await;
    assert_eq!(rig.rows(), std::slice::from_ref(&want));

    // Without declared dimensions, only the flattened fields are discovered.
    let rig = Rig::new().await;
    rig.ok(spec(
        &rows,
        json!({"dimensionsSpec": {}}),
        json!({"inputFormat": {"type": "json", "flattenSpec":
            {"useFieldDiscovery": false, "fields": fields}}}),
    ))
    .await;
    assert_eq!(rig.rows(), [want]);
}

// ---------------------------------------------------------------------------
// Disabling data
// ---------------------------------------------------------------------------

/// A server with deep storage, as `serve` sets it up.
async fn stored_rig() -> (Rig, Arc<MetadataStore>) {
    let metadata = Arc::new(MetadataStore::new_in_memory().await.expect("store"));
    metadata.initialize().await.expect("init");
    let dir = tempfile::tempdir().expect("tempdir");
    let historical = Arc::new(Historical::new(dir.path().join("h"), 50_000_000));
    let overlord = Overlord::with_executor(Arc::clone(&metadata), Arc::clone(&historical))
        .with_deep_storage(Arc::new(ferrodruid_deep_storage::LocalDeepStorage::new(
            dir.path().join("deep"),
        )));
    let rig = Rig {
        historical,
        overlord,
        _dir: dir,
    };
    (rig, metadata)
}

/// Rows as (datasource-wide) queries see them after disable / enable, with
/// deep storage as in the server.
#[tokio::test]
async fn disabling_takes_effect_at_once_and_enabling_brings_it_back() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "old1")], json!({}), json!({}))).await;
    rig.ok(spec(&[day(1, "new1")], json!({}), json!({}))).await;
    rig.ok(spec(&[day(2, "two")], json!({}), json!({}))).await;
    let all = [json!("new1"), json!("two")];
    assert_eq!(rig.col("k"), all);

    rig.overlord.disable_datasource("t").await.expect("disable");
    assert!(rig.rows().is_empty());
    // The replaced segment must not come back next to its replacement.
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert_eq!(rig.col("k"), all);

    let id = metadata
        .get_used_segments("t")
        .await
        .expect("used")
        .into_iter()
        .find(|s| s.start.starts_with("2024-01-02"))
        .expect("day 2")
        .id;
    rig.overlord
        .disable_segment("t", &id)
        .await
        .expect("disable");
    assert_eq!(rig.col("k"), [json!("new1")]);
    rig.overlord
        .disable_segment("t", "nope")
        .await
        .expect("no-op");

    // Another datasource is not touched.
    rig.overlord
        .disable_datasource("other")
        .await
        .expect("no-op");
    assert_eq!(rig.col("k"), [json!("new1")]);

    // A blob that is gone: the enable fails and changes nothing.
    std::fs::remove_dir_all(rig._dir.path().join("deep")).expect("remove");
    rig.overlord.enable_datasource("t").await.expect_err("gone");
    assert_eq!(
        metadata.get_used_segments("t").await.expect("used").len(),
        1
    );
    assert_eq!(rig.col("k"), [json!("new1")]);
}

/// Data loaded while the old data was disabled replaces it all the same.
#[tokio::test]
async fn enabling_respects_what_was_loaded_meanwhile() {
    let (rig, _) = stored_rig().await;
    for n in [1, 2] {
        rig.ok(spec(&[day(n, &format!("a{n}"))], json!({}), json!({})))
            .await;
    }
    // A segment over more than one day, as up to 1.5.3.  MONTH would hold the
    // 1st as well.
    rig.ok(spec(
        &[day(4, "a4"), day(6, "a6")],
        json!({"granularitySpec": {"segmentGranularity": "WEEK"}}),
        json!({"appendToExisting": true}),
    ))
    .await;
    rig.overlord.disable_datasource("t").await.expect("disable");
    // The 1st again, and the 5th: inside the span of the third segment, but
    // none of its rows.
    rig.ok(spec(&[day(1, "b1"), day(5, "b5")], json!({}), json!({})))
        .await;
    rig.overlord.enable_datasource("t").await.expect("enable");
    let all = ["a2", "a4", "a6", "b1", "b5"].map(|k| json!(k));
    assert_eq!(rig.col("k"), all);

    // Half of a segment replaced: neither half can be served right.
    rig.overlord.disable_datasource("t").await.expect("disable");
    rig.ok(spec(&[day(4, "c4")], json!({}), json!({}))).await;
    let err = rig
        .overlord
        .enable_datasource("t")
        .await
        .expect_err("mixed");
    assert!(err.to_string().contains("Nothing was changed"), "{err}");
    assert_eq!(rig.col("k"), [json!("c4")]);
}

// ---------------------------------------------------------------------------
// Review of the branch, 2026-12-19
// ---------------------------------------------------------------------------

/// The time column is the one of the `timestampSpec`, whatever the rows and
/// the dimensions call `__time`.
#[tokio::test]
async fn a_dimension_named_time_does_not_move_the_rows() {
    let rig = Rig::new().await;
    rig.ok(spec(&[day(1, "a1"), day(2, "a2")], json!({}), json!({})))
        .await;
    let mut row = day(1, "b1");
    row["__time"] = json!(1_704_153_600_000_i64);
    let dims = json!({"dimensionsSpec": {"dimensions": [{"type": "long", "name": "__time"}, "k"]}});
    rig.ok(spec(&[row], dims, json!({}))).await;
    assert_eq!(rig.col("k"), [json!("a2"), json!("b1")]);
    let times = [1_704_067_200_000_i64, 1_704_153_600_000].map(|t| json!(t));
    assert_eq!(rig.col("__time"), times);
}

#[tokio::test]
async fn multi_value_handling_is_applied() {
    for (handling, want) in [
        (json!(null), json!(["a", "a", "b"])),
        (json!("SORTED_ARRAY"), json!(["a", "a", "b"])),
        (json!("SORTED_SET"), json!(["a", "b"])),
        (json!("array"), json!(["b", "a", "a"])),
    ] {
        let rig = Rig::new().await;
        let tags = json!({"type": "string", "name": "k", "multiValueHandling": handling});
        let dims = json!({"dimensionsSpec": {"dimensions": [tags]}});
        let row = json!({"ts": "2024-01-01T00:00:00Z", "k": ["b", "a", "a"]});
        rig.ok(spec(&[row], dims, json!({}))).await;
        assert_eq!(rig.col("k"), [want], "{handling}");
    }
    let tags = json!({"type": "string", "name": "k", "multiValueHandling": "nope"});
    let dims = json!({"dimensionsSpec": {"dimensions": [tags]}});
    let bad = spec(&[day(1, "a")], dims, json!({}));
    crate::validate_batch_task_spec(&bad).expect_err("unknown handling");
}

/// With a limit, and without: the row is skipped, not the task.
#[tokio::test]
async fn rows_without_a_readable_time_are_parse_exceptions() {
    let rows = [
        day(1, "a"),
        json!({"ts": "bad", "k": "b"}),
        json!({"k": "none"}),
        json!({"ts": null, "k": "null"}),
    ];
    let limited = |limit: i64| {
        let mut s = spec(&rows, json!({}), json!({}));
        s["spec"]["tuningConfig"] = json!({"maxParseExceptions": limit});
        s
    };
    let rig = Rig::new().await;
    rig.fails(limited(2)).await;
    assert!(rig.rows().is_empty());
    rig.ok(limited(3)).await;
    assert_eq!(rig.col("k"), [json!("a")]);
    rig.ok(spec(&rows, json!({}), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("a")]);

    // FerroDruid refuses where Druid succeeds without a row: the spec names
    // the wrong column or format.
    let iv = json!({"granularitySpec": {"intervals": ["2024-01-01/2024-01-02"]}});
    rig.fails(spec(&rows[1..], iv, json!({"dropExisting": true})))
        .await;
    assert_eq!(rig.col("k"), [json!("a")]);
}

/// `dropExisting` without a row for the interval removes what is there, for
/// good.
#[tokio::test]
async fn drop_existing_without_rows_empties_the_interval() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "a1"), day(2, "a2")], json!({}), json!({})))
        .await;
    let iv = json!({"granularitySpec": {"intervals": ["2024-01-01/2024-01-02"]}});
    let task = |io| spec(&[day(5, "x")], iv.clone(), io);
    rig.ok(task(json!({}))).await;
    assert_eq!(rig.col("k"), [json!("a1"), json!("a2")], "a no-op");
    rig.ok(task(json!({"dropExisting": true}))).await;
    assert_eq!(rig.col("k"), [json!("a2")]);
    rig.ok(task(json!({"dropExisting": true}))).await;

    rig.overlord.disable_datasource("t").await.expect("disable");
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert_eq!(rig.col("k"), [json!("a2")], "the 1st stays away");
    assert_eq!(
        metadata.get_used_segments("t").await.expect("used").len(),
        1
    );

    // It also holds for data that was disabled at the time.
    rig.overlord.disable_datasource("t").await.expect("disable");
    let iv = json!({"granularitySpec": {"intervals": ["2024-01-02/2024-01-03"]}});
    rig.ok(spec(&[day(5, "x")], iv, json!({"dropExisting": true})))
        .await;
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert!(rig.rows().is_empty());
}

#[test]
fn granularity_types_and_origins() {
    let check = |g: Value| {
        let s = spec(&[day(1, "a")], json!({"granularitySpec": g}), json!({}));
        crate::validate_batch_task_spec(&s)
    };
    let hour = |origin: &str| json!({"type": "period", "period": "PT1H", "origin": origin});
    let week = |origin: &str| json!({"type": "period", "period": "P1W", "origin": origin});
    check(json!({"type": "arbitrary", "intervals": ["2024-01-01/2024-01-02"]}))
        .expect_err("arbitrary");
    check(json!({"type": "uniform"})).expect("uniform");
    check(json!({"queryGranularity": hour("1970-01-01T00:00:00Z")})).expect("on an edge");
    check(json!({"segmentGranularity": hour("2024-05-05T07:00:00Z")})).expect("on an edge");
    check(json!({"queryGranularity": hour("1970-01-01T00:30:00Z")})).expect_err("half past");
    check(json!({"queryGranularity": week("2024-01-01T00:00:00Z")})).expect("a Monday");
    check(json!({"queryGranularity": week("1970-01-01T00:00:00Z")})).expect_err("a Thursday");
}

/// 10,000 rows with a field each: 100 million cells.
#[tokio::test]
async fn discovery_does_not_multiply_without_a_bound() {
    let rows: Vec<Value> = (0..10_000)
        .map(|i| {
            let mut row = json!({"ts": "2024-01-01T00:00:00Z"});
            row[format!("attribute_{i}")] = json!("x");
            row
        })
        .collect();
    let discover = json!({"dimensionsSpec": {}});
    let rig = Rig::new().await;
    rig.fails(spec(&rows, discover.clone(), json!({}))).await;
    rig.ok(spec(&rows[..1_100], discover.clone(), json!({})))
        .await;

    // The last row brings them all.
    let mut late = vec![json!({"ts": "2024-01-01T00:00:00Z"}); 10_000];
    for i in 0..10_000 {
        late[9_999][format!("attribute_{i}")] = json!("x");
    }
    rig.fails(spec(&late, discover, json!({}))).await;

    // Rows outside of the intervals add no columns.
    let mut other = day(1, "a");
    other["seen"] = json!("x");
    let mut outside = day(2, "b");
    outside["unseen"] = json!("x");
    let patch = json!({
        "dimensionsSpec": {}, "granularitySpec": {"intervals": ["2024-01-01/2024-01-02"]}
    });
    let rig = Rig::new().await;
    rig.ok(spec(&[other, outside], patch, json!({}))).await;
    let id = rig.historical.loaded_segments().remove(0);
    let segment = rig.historical.get_segment(&id).expect("get").expect("is");
    let mut dims = segment.dimensions.clone();
    dims.sort();
    assert_eq!(dims, ["k", "seen"]);
}

#[tokio::test]
async fn a_segment_of_another_datasource_is_not_disabled() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "a")], json!({}), json!({}))).await;
    let id = metadata.get_used_segments("t").await.expect("used")[0]
        .id
        .clone();
    rig.overlord
        .disable_segment("other", &id)
        .await
        .expect("no-op");
    assert_eq!(rig.col("k"), [json!("a")]);
}

/// Turn the rows into those of version 1.5.3, an hour ago: nothing says what was
/// replaced.
async fn as_by_an_earlier_version(metadata: &MetadataStore) {
    let changes = metadata.get_used_changes("t").await.expect("changes");
    for mut row in metadata.get_segments_of("t").await.expect("all") {
        let payload = row.payload.as_object_mut().expect("object");
        payload.remove("replacedSegments");
        payload.remove("partlyReplacedSegments");
        let earlier = |at: &str| {
            let at = chrono::DateTime::parse_from_rfc3339(at).expect("a time");
            (at - chrono::TimeDelta::hours(1)).to_rfc3339()
        };
        row.created_date = earlier(&row.created_date);
        metadata.insert_segment(&row).await.expect("rewrite");
        metadata
            .set_used_change_for_tests(&row.id, &earlier(&changes[&row.id]))
            .await;
    }
}

#[tokio::test]
async fn enabling_data_of_an_earlier_version() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "old1"), day(2, "two")], json!({}), json!({})))
        .await;
    rig.ok(spec(&[day(1, "new1")], json!({}), json!({}))).await;
    rig.ok(spec(
        &[day(1, "more1")],
        json!({}),
        json!({"appendToExisting": true}),
    ))
    .await;
    let all = [json!("more1"), json!("new1"), json!("two")];
    assert_eq!(rig.col("k"), all);
    as_by_an_earlier_version(&metadata).await;
    rig.overlord.disable_datasource("t").await.expect("disable");
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert_eq!(rig.col("k"), all, "old1 was replaced");

    // 1.5.3 itself disabled the data: every row has the same time.
    rig.overlord.disable_datasource("t").await.expect("disable");
    for row in metadata.get_segments_of("t").await.expect("all") {
        metadata
            .set_used_change_for_tests(&row.id, "2099-01-01T00:00:00Z")
            .await;
    }
    let err = rig.overlord.enable_datasource("t").await;
    let err = err.expect_err("nobody knows").to_string();
    assert!(err.contains("Nothing was changed"), "{err}");
    assert!(rig.rows().is_empty());
}

/// A change that was cut off between the flags and the Historical: the next
/// one puts it right.
#[tokio::test]
async fn flags_and_served_data_are_brought_together() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "a1"), day(2, "a2")], json!({}), json!({})))
        .await;
    let flags = async |used: bool| {
        let rows = metadata.get_segments_of("t").await.expect("all");
        let changes: Vec<_> = rows.into_iter().map(|r| (r.id, used)).collect();
        metadata
            .set_segments_used(&changes, &[])
            .await
            .expect("flags");
    };
    // Disabled, but still served: the replacement must not count twice.
    flags(false).await;
    rig.ok(spec(&[day(1, "b1")], json!({}), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("b1")]);

    rig.overlord.disable_datasource("t").await.expect("disable");
    assert!(rig.rows().is_empty());
    // Enabled, but not served.
    let ids: Vec<(String, bool)> = metadata
        .get_segments_of("t")
        .await
        .expect("all")
        .into_iter()
        .filter(|r| r.start.starts_with("2024-01-02"))
        .map(|r| (r.id, true))
        .collect();
    metadata.set_segments_used(&ids, &[]).await.expect("flags");
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert_eq!(rig.col("k"), [json!("a2"), json!("b1")]);
}

/// The client of a disable goes away: the change is made all the same.
#[tokio::test]
async fn a_disable_survives_its_client() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "a1")], json!({}), json!({}))).await;
    let lock = metadata.datasource_publish_lock("t").await;
    let guard = lock.lock().await;
    let disable = rig.overlord.disable_datasource("t");
    tokio::time::timeout(std::time::Duration::from_millis(50), disable)
        .await
        .expect_err("it waits for the lock");
    drop(guard);
    for _ in 0..500 {
        if rig.rows().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(rig.rows().is_empty());
    assert!(
        metadata
            .get_used_segments("t")
            .await
            .expect("used")
            .is_empty()
    );
}

// ---------------------------------------------------------------------------
// What is refused before anything is stored
// ---------------------------------------------------------------------------

/// `timestampSpec.missingValue` is for rows without a time, not for times that
/// do not parse. Times before 1970 are times like any other.
#[tokio::test]
async fn rows_without_a_time_take_the_missing_value() {
    let rig = Rig::new().await;
    let ts = |missing: serde_json::Value| {
        json!({"timestampSpec": {"column": "ts", "format": "iso", "missingValue": missing},
               "granularitySpec": {"segmentGranularity": "DAY", "queryGranularity": "HOUR",
                                   "rollup": false}})
    };
    let rows = [
        json!({"k": "a"}),
        json!({"ts": null, "k": "b"}),
        json!({"ts": "1965-03-04T05:06:07Z", "k": "c"}),
        json!({"ts": "no time", "k": "d"}),
    ];
    rig.ok(spec(&rows, ts(json!("1960-01-01T00:30:00Z")), json!({})))
        .await;
    let mut seen: Vec<(i64, String)> = rig
        .rows()
        .iter()
        .map(|r| {
            (
                r["__time"].as_i64().expect("time"),
                r["k"].as_str().expect("k").to_string(),
            )
        })
        .collect();
    let (missing, old) = (-315_619_200_000, -152_391_600_000);
    let mut want = vec![
        (missing, "a".to_string()),
        (missing, "b".to_string()),
        (old, "c".to_string()),
    ];
    want.sort();
    seen.sort();
    assert_eq!(seen, want);
    let bad = spec(&rows, ts(json!("soon")), json!({}));
    assert!(crate::parse_index_parallel_spec(&bad).is_err());
}

#[test]
fn tasks_that_nothing_runs_are_refused() {
    for spec in [
        json!({"type": "compact", "dataSource": "ev", "interval": "2024-01-01/2024-01-02"}),
        json!({"type": "no_such_task", "dataSource": "ev"}),
        json!({"dataSource": "ev"}),
        json!({"type": "index_parallel", "dataSource": "ev"}),
        json!({"type": "index_parallel", "spec": {"dataSchema": {"dataSource": "ev"}}}),
    ] {
        assert!(crate::validate_batch_task_spec(&spec).is_err(), "{spec}");
    }
}

fn supervisor(kind: &str) -> serde_json::Value {
    let mut io = json!({"inputFormat": {"type": "json"}});
    if kind == "kafka" {
        io["topic"] = json!("t");
        io["consumerProperties"] = json!({"bootstrap.servers": "localhost:9092"});
    } else {
        io["stream"] = json!("t");
    }
    json!({
        "type": kind,
        "spec": {
            "dataSchema": {
                "dataSource": "ev",
                "timestampSpec": {"column": "ts", "format": "iso"},
                "dimensionsSpec": {"dimensions": ["d", {"type": "long", "name": "n"}]},
                "granularitySpec": {"type": "uniform", "segmentGranularity": "DAY",
                                    "queryGranularity": "NONE", "rollup": false},
            },
            "ioConfig": io,
        }
    })
}

#[test]
fn supervisor_options_that_would_be_ignored_are_refused() {
    for kind in ["kafka", "kinesis"] {
        let good = supervisor(kind);
        crate::validate_supervisor_spec(&good).expect(kind);
        for (path, value) in [
            (
                "dataSchema/transformSpec",
                json!({"filter": {"type": "true"}}),
            ),
            ("dataSchema/granularitySpec", json!(null)),
            (
                "dataSchema/granularitySpec",
                json!({"rollup": true, "queryGranularity": "NONE"}),
            ),
            (
                "dataSchema/granularitySpec",
                json!({"rollup": false, "queryGranularity": "HOUR"}),
            ),
            (
                "dataSchema/granularitySpec",
                json!({"type": "arbitrary", "rollup": false, "queryGranularity": "NONE"}),
            ),
            (
                "dataSchema/granularitySpec",
                json!({"rollup": false, "queryGranularity": "NONE",
                       "intervals": ["2024-01-01/2024-01-02"]}),
            ),
            ("dataSchema/dimensionsSpec", json!({"dimensions": []})),
            (
                "dataSchema/dimensionsSpec",
                json!({"dimensions": ["d"], "includeAllDimensions": true}),
            ),
            (
                "dataSchema/dimensionsSpec",
                json!({"dimensions": [{"type": "json", "name": "d"}]}),
            ),
            (
                "dataSchema/dimensionsSpec",
                json!({"dimensions": [
                    {"type": "string", "name": "d", "multiValueHandling": "SOMETIMES"}]}),
            ),
            (
                "dataSchema/metricsSpec",
                json!([{"type": "thetaSketch", "name": "s", "fieldName": "d"}]),
            ),
            (
                "dataSchema/timestampSpec",
                json!({"column": "ts", "format": "posix"}),
            ),
            (
                "dataSchema/timestampSpec",
                json!({"column": "ts", "format": "iso", "missingValue": "2024-01-01"}),
            ),
            ("ioConfig/inputFormat", json!({"type": "csv"})),
            ("ioConfig/lateMessageRejectionPeriod", json!("PT1H")),
            ("tuningConfig", json!({"maxParseExceptions": 0})),
        ] {
            let mut bad = good.clone();
            let (section, key) = path.split_once('/').unwrap_or(("", path));
            if section.is_empty() {
                bad["spec"][key] = value.clone();
            } else {
                bad["spec"][section][key] = value.clone();
            }
            let refused = crate::validate_supervisor_spec(&bad);
            assert!(refused.is_err(), "{kind} {path} {value}");
        }
    }
    for kind in ["rabbit", "autocompact"] {
        assert!(crate::validate_supervisor_spec(&json!({"type": kind, "id": "x"})).is_err());
    }
    assert!(crate::validate_supervisor_spec(&json!({"id": "x"})).is_err());
}

/// A Kinesis supervisor of an earlier version must stay stoppable.
#[test]
fn suspending_is_not_refused_for_an_ignored_option() {
    let mut spec = supervisor("kinesis");
    spec["spec"]["dataSchema"]["granularitySpec"]["rollup"] = json!(true);
    assert!(crate::validate_supervisor_spec(&spec).is_err());
    spec["suspended"] = json!(true);
    crate::validate_supervisor_spec(&spec).expect("suspend");
}

/// What 1.5.3 left can be a replacement on another day (a MONTH task), or an
/// addition just before a disable by hand. Neither may be guessed.
#[tokio::test]
async fn enabling_does_not_guess_about_an_earlier_version() {
    let add = || json!({"appendToExisting": true});
    let refused = async |rig: &Rig| {
        let err = rig.overlord.enable_datasource("t").await;
        let err = err.expect_err("not known").to_string();
        assert!(err.contains("Nothing was changed"), "{err}");
    };

    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "old")], json!({}), json!({}))).await;
    let month = json!({"granularitySpec": {"segmentGranularity": "MONTH"}});
    rig.ok(spec(&[day(9, "new")], month, json!({}))).await;
    // 1.5.3 wrote the interval of the rows, not of the month.
    let mut new = metadata
        .get_used_segments("t")
        .await
        .expect("used")
        .remove(0);
    new.start = "2024-01-09T00:00:00.000Z".to_owned();
    new.end = "2024-01-09T00:00:00.001Z".to_owned();
    metadata.insert_segment(&new).await.expect("rewrite");
    as_by_an_earlier_version(&metadata).await;
    refused(&rig).await;
    for row in metadata.get_segments_of("t").await.expect("all") {
        metadata
            .set_used_change_for_tests(&row.id, "2099-01-01T00:00:00Z")
            .await;
        metadata.mark_segment_unused(&row.id).await.expect("unused");
        metadata
            .set_used_change_for_tests(&row.id, "2099-01-01T00:00:00Z")
            .await;
    }
    refused(&rig).await;

    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "one")], json!({}), add())).await;
    let one = metadata.get_used_segments("t").await.expect("used")[0]
        .id
        .clone();
    rig.ok(spec(&[day(9, "nine")], json!({}), add())).await;
    rig.overlord.disable_segment("t", &one).await.expect("one");
    as_by_an_earlier_version(&metadata).await;
    refused(&rig).await;
}

/// A streaming segment that a task of 1.5.3 replaced has no record of it either.
#[tokio::test]
async fn enabling_leaves_a_replaced_streaming_segment_out() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "stream")], json!({}), json!({})))
        .await;
    let stream = metadata.get_used_segments("t").await.expect("used")[0]
        .id
        .clone();
    rig.ok(spec(&[day(1, "new")], json!({}), json!({}))).await;
    as_by_an_earlier_version(&metadata).await;
    let changes = metadata.get_used_changes("t").await.expect("changes");
    let mut row = metadata
        .get_segment(&stream)
        .await
        .expect("get")
        .expect("row");
    row.payload["kind"] = json!("kafka-streaming");
    metadata.insert_segment(&row).await.expect("rewrite");
    metadata
        .set_used_change_for_tests(&stream, &changes[&stream])
        .await;
    rig.overlord.enable_datasource("t").await.expect("enable");
    assert_eq!(rig.col("k"), [json!("new")]);
}

/// No input at all clears the interval too, and the task counts as done after
/// a crash.
#[tokio::test]
async fn drop_existing_with_an_empty_input() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "a1"), day(2, "a2")], json!({}), json!({})))
        .await;
    let iv = json!({"granularitySpec": {"intervals": ["2024-01-01/2024-01-02"]}});
    rig.fails(spec(&[], iv.clone(), json!({}))).await;
    let id = rig
        .overlord
        .submit_task(spec(&[], iv, json!({"dropExisting": true})))
        .await
        .expect("submit");
    for _ in 0..1500 {
        let task = rig.overlord.get_task(&id).await.expect("poll");
        if task.is_some_and(|t| t.state.is_terminal()) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(rig.col("k"), [json!("a2")]);

    let mut task = metadata.get_task(&id).await.expect("get").expect("task");
    task.status = TaskState::Running.as_str().to_owned();
    metadata.insert_task(&task).await.expect("as in a crash");
    let restarted = Overlord::with_executor(metadata.clone(), Arc::clone(&rig.historical));
    restarted
        .reconcile_stale_running_batch_tasks()
        .await
        .expect("reconcile");
    let task = metadata.get_task(&id).await.expect("get").expect("task");
    assert_eq!(task.status, TaskState::Success.as_str());
}

/// A segment store that can be made to fail, as a full disk does.
#[cfg(unix)]
async fn failing_rig() -> (Rig, Arc<MetadataStore>, impl Fn(bool)) {
    use std::os::unix::fs::PermissionsExt;

    let metadata = Arc::new(MetadataStore::new_in_memory().await.expect("store"));
    metadata.initialize().await.expect("init");
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = dir.path().join("h");
    let historical = Arc::new(Historical::with_options(
        cache.clone(),
        50_000_000,
        false,
        true,
    ));
    let overlord = Overlord::with_executor(Arc::clone(&metadata), Arc::clone(&historical))
        .with_deep_storage(Arc::new(ferrodruid_deep_storage::LocalDeepStorage::new(
            dir.path().join("deep"),
        )))
        .with_retry_policy(crate::RetryPolicy {
            max_attempts: 1,
            ..crate::RetryPolicy::default()
        });
    let rig = Rig {
        historical,
        overlord,
        _dir: dir,
    };
    let full = move |full: bool| {
        let instances = std::fs::read_dir(cache.join("spill")).expect("spill");
        for instance in instances {
            let mode = if full { 0o500 } else { 0o700 };
            std::fs::set_permissions(
                instance.expect("entry").path(),
                std::fs::Permissions::from_mode(mode),
            )
            .expect("chmod");
        }
    };
    (rig, metadata, full)
}

/// The first try committed the copy of the 2nd, but nothing could load it. The
/// second try has rows of the 1st only.
#[cfg(unix)]
#[tokio::test]
async fn a_retry_brings_back_the_kept_rows() {
    let (rig, _metadata, full) = failing_rig().await;
    let month = json!({"granularitySpec": {"segmentGranularity": "MONTH"}});
    rig.ok(spec(&[day(1, "old1"), day(2, "two")], month, json!({})))
        .await;
    let replace = || spec(&[day(1, "new1")], json!({}), json!({}));
    full(true);
    let rollback = &rig.overlord.inject_rollback_replace_failure;
    rollback.store(true, std::sync::atomic::Ordering::SeqCst);
    rig.fails(replace()).await;
    full(false);
    rollback.store(false, std::sync::atomic::Ordering::SeqCst);
    rig.ok(replace()).await;
    assert_eq!(rig.col("k"), [json!("new1"), json!("two")]);
}

/// The metadata store took the rows back, but its reply was lost: the append
/// did not take place, and must not be a SUCCESS.
#[cfg(unix)]
#[tokio::test]
async fn a_lost_reply_of_the_rollback_is_looked_up() {
    let (rig, metadata, full) = failing_rig().await;
    rig.ok(spec(&[day(1, "a")], json!({}), json!({}))).await;
    let append = || {
        spec(
            &[day(1, "b"), day(2, "c")],
            json!({}),
            json!({"appendToExisting": true}),
        )
    };
    full(true);
    // The first commit of the task is the publish: only the second is lost.
    metadata.lose_replies_for_tests(2, 0);
    rig.fails(append()).await;
    let used = metadata.get_used_segments("t").await.expect("used");
    assert_eq!(used.len(), 1);
    full(false);
    metadata.lose_replies_for_tests(1, 2);
    rig.ok(append()).await;
    assert_eq!(rig.col("k"), [json!("a"), json!("b"), json!("c")]);
    assert_eq!(rig.historical.loaded_segments().len(), 3);
}

/// Two appends in one millisecond have the same version, and so have the rows
/// that a later task keeps of them.
#[tokio::test]
async fn kept_rows_of_twins_get_ids_of_their_own() {
    let (rig, metadata) = stored_rig().await;
    let month = || json!({"granularitySpec": {"segmentGranularity": "MONTH"}});
    let append = || json!({"appendToExisting": true});
    rig.ok(spec(&[day(1, "a1"), day(2, "a2")], month(), append()))
        .await;
    rig.ok(spec(&[day(1, "b1"), day(2, "b2")], month(), append()))
        .await;
    for mut row in metadata.get_used_segments("t").await.expect("used") {
        row.version = "2024-02-01T00:00:00.000Z".to_owned();
        metadata.insert_segment(&row).await.expect("rewrite");
    }
    rig.ok(spec(&[day(1, "new")], json!({}), json!({}))).await;
    assert_eq!(rig.col("k"), [json!("a2"), json!("b2"), json!("new")]);
}

/// Every second second: the rows in between would be 10,001 segments.
#[tokio::test]
async fn too_many_kept_parts_are_refused() {
    let rig = Rig::new().await;
    let patch = |granularity: &str| {
        json!({
            "timestampSpec": {"column": "ts", "format": "millis"},
            "granularitySpec": {"segmentGranularity": granularity}
        })
    };
    let rows = |n: i64, step: i64, k: &str| -> Vec<Value> {
        (0..n)
            .map(|i| json!({"ts": 1_704_067_201_000 + i * step, "k": k}))
            .collect()
    };
    rig.ok(spec(&rows(20_003, 1000, "old"), patch("DAY"), json!({})))
        .await;
    let mut odd = rows(10_000, 2000, "new");
    for row in &mut odd {
        row["ts"] = json!(row["ts"].as_i64().expect("ts") + 1000);
    }
    rig.fails(spec(&odd, patch("SECOND"), json!({}))).await;
    assert_eq!(rig.rows().len(), 20_003);
    rig.ok(spec(&odd[..100], patch("SECOND"), json!({}))).await;
    assert_eq!(rig.rows().len(), 20_003);
    let new = rig.col("k").iter().filter(|k| **k == json!("new")).count();
    assert_eq!(new, 100);
}

#[test]
fn the_unreadable_column_of_the_time_is_asked_for() {
    let s = spec(&[], json!({}), json!({}));
    let options = crate::batch_spec::BatchOptions::parse(&s["spec"]).expect("options");
    assert!(options.dimensions.requests("ts", "Binary"));
}

#[test]
fn supervisor_specs_that_mean_nothing_or_something_unknown() {
    let with = |kind: &str, key: &str, value: Value| {
        let mut s = supervisor(kind);
        match s.pointer_mut("/spec/dataSchema") {
            Some(schema) => merge(schema, json!({ key: value })),
            None => merge(&mut s["dataSchema"], json!({ key: value })),
        }
        crate::validate_supervisor_spec(&s)
    };
    for kind in ["kafka", "kinesis"] {
        let empty = json!({"transforms": [], "filter": null});
        with(kind, "transformSpec", empty).expect("it does nothing");
        let filter = json!({"filter": {"type": "selector", "dimension": "k", "value": "a"}});
        with(kind, "transformSpec", filter).expect_err("not applied");
        let granularity = |name: &str| json!({ "segmentGranularity": name });
        with(kind, "granularitySpec", granularity("HOUR")).expect("known");
        with(kind, "granularitySpec", granularity("FORTNIGHT")).expect_err("unknown");
    }
}

/// On one day, 1.5.3 left the same traces for an append before a disable by
/// hand as for a replace, and a second disable by hand wiped them out.
#[tokio::test]
async fn enabling_does_not_guess_within_a_day() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "old")], json!({}), json!({}))).await;
    let old = metadata.get_used_segments("t").await.expect("used")[0].clone();
    rig.ok(spec(&[day(1, "new")], json!({}), json!({}))).await;
    as_by_an_earlier_version(&metadata).await;
    let replaced_at = metadata.get_used_changes("t").await.expect("changes")[&old.id].clone();
    let refused = async || {
        let err = rig.overlord.enable_datasource("t").await;
        let err = err.expect_err("not known").to_string();
        assert!(err.contains("Nothing was changed"), "{err}");
        assert_eq!(rig.col("k"), [json!("new")]);
    };

    metadata
        .set_used_change_for_tests(&old.id, "2099-01-01T00:00:00Z")
        .await;
    refused().await;

    let mut row = metadata
        .get_segment(&old.id)
        .await
        .expect("get")
        .expect("row");
    let (start, end) = (row.start.clone(), row.end.clone());
    let mut new = metadata.get_used_segments("t").await.expect("used")[0].clone();
    row.end = "2024-01-01T10:00:00.000Z".to_owned();
    new.start = "2024-01-01T17:00:00.000Z".to_owned();
    metadata.insert_segment(&row).await.expect("rewrite");
    metadata.insert_segment(&new).await.expect("rewrite");
    metadata
        .set_used_change_for_tests(&old.id, &replaced_at)
        .await;
    refused().await;

    (row.start, row.end) = (start, end);
    metadata.insert_segment(&row).await.expect("rewrite");
    metadata
        .set_used_change_for_tests(&old.id, &replaced_at)
        .await;
    rig.overlord.enable_datasource("t").await.expect("replaced");
    assert_eq!(rig.col("k"), [json!("new")]);
}

/// The commit took place, its reply was lost, and the store cannot be asked
/// until the publish is given up: the append is there once, and says so.
#[tokio::test]
async fn an_append_does_not_end_without_knowing() {
    let (mut rig, metadata) = stored_rig().await;
    rig.overlord = rig
        .overlord
        .with_publish_deadline(std::time::Duration::from_millis(300));
    metadata.lose_replies_for_tests(1, u32::MAX);
    let append = json!({"appendToExisting": true});
    rig.ok(spec(&[day(1, "a")], json!({}), append.clone()))
        .await;
    assert_eq!(rig.col("k"), [json!("a")]);
    metadata.lose_replies_for_tests(0, 0);
    rig.ok(spec(&[day(1, "b")], json!({}), append)).await;
    assert_eq!(rig.col("k"), [json!("a"), json!("b")]);
}

/// The publish is given up after the commit: what it wrote is served all the
/// same, the copied rows included.
#[tokio::test]
async fn a_publish_cut_off_after_the_commit_is_served() {
    let (mut rig, _metadata) = stored_rig().await;
    let month = json!({"granularitySpec": {"segmentGranularity": "MONTH"}});
    rig.ok(spec(&[day(1, "old1"), day(2, "two")], month, json!({})))
        .await;
    rig.overlord = rig
        .overlord
        .with_publish_deadline(std::time::Duration::from_millis(300));
    let replace = || spec(&[day(1, "new1")], json!({}), json!({}));
    let all = [json!("new1"), json!("two")];
    let pause = Arc::clone(&rig.overlord.test_post_commit_pause);
    let held = pause.lock().await;
    rig.fails(replace()).await;
    assert_eq!(rig.col("k"), all);
    drop(held);
    rig.ok(replace()).await;
    assert_eq!(rig.col("k"), all);
}

/// Without deep storage the second try of an append is the only one that counts.
#[cfg(unix)]
#[tokio::test]
async fn a_retry_of_an_append_in_memory_counts_once() {
    let (mut rig, metadata, full) = failing_rig().await;
    rig.overlord.deep_storage = None;
    let append = || spec(&[day(1, "a")], json!({}), json!({"appendToExisting": true}));
    full(true);
    let rollback = &rig.overlord.inject_rollback_replace_failure;
    rollback.store(true, std::sync::atomic::Ordering::SeqCst);
    rig.fails(append()).await;
    full(false);
    rollback.store(false, std::sync::atomic::Ordering::SeqCst);
    rig.ok(append()).await;
    assert_eq!(rig.col("k"), [json!("a")]);
    let used = metadata.get_used_segments("t").await.expect("used");
    assert_eq!(used.len(), 1, "no row of the first try");
}

/// The store enabled the segment, but the reply was lost: a supervisor must
/// find it loaded when it asks what has been consumed.
#[tokio::test]
async fn a_lost_reply_of_an_enable_is_made_good() {
    let (rig, metadata) = stored_rig().await;
    rig.ok(spec(&[day(1, "a")], json!({}), json!({}))).await;
    let open = async |change: &str| {
        metadata.lose_replies_for_tests(1, u32::MAX);
        let result = match change {
            "disable" => rig.overlord.disable_datasource("t").await,
            _ => rig.overlord.enable_datasource("t").await,
        };
        result.expect_err("not known");
        metadata.lose_replies_for_tests(0, 0);
        let patience = std::time::Duration::from_secs(1);
        crate::lock_for_resume(&metadata, &rig.historical, "t", patience)
            .await
            .expect("lock");
    };
    open("disable").await;
    assert!(rig.rows().is_empty());
    open("enable").await;
    assert_eq!(rig.col("k"), [json!("a")]);
}

/// An append that is given up before it reached the metadata store did not take
/// place, and does not keep the datasource.
#[tokio::test]
async fn an_append_cut_off_before_the_commit_is_over() {
    let (mut rig, metadata) = stored_rig().await;
    let append = || spec(&[day(1, "a")], json!({}), json!({"appendToExisting": true}));
    rig.overlord = rig
        .overlord
        .with_publish_deadline(std::time::Duration::from_millis(300));
    let pause = Arc::clone(&rig.overlord.test_publish_pause);
    let held = pause.lock().await;
    // No question to the store can be answered.
    metadata.lose_replies_for_tests(0, u32::MAX);
    rig.fails(append()).await;
    drop(held);
    rig.ok(append()).await;
    assert_eq!(rig.col("k"), [json!("a")]);
}

/// 5,000 stretches of a second with a name of a megabyte.
#[tokio::test]
async fn the_names_of_kept_parts_are_counted() {
    let rig = Rig::new().await;
    let at = |i: u32| {
        let (h, m, s) = (i / 3600, i / 60 % 60, i % 60);
        json!({"ts": format!("2024-01-01T{h:02}:{m:02}:{s:02}Z"), "k": "x"})
    };
    let all: Vec<Value> = (0..4_400).map(at).collect();
    let every_second: Vec<Value> = (0..4_400).step_by(2).map(at).collect();
    let wide = json!({"dimensionsSpec": {"dimensions": ["k", "n".repeat(1 << 20)]}});
    rig.ok(spec(&all, wide, json!({}))).await;
    let second = json!({"granularitySpec": {"segmentGranularity": "SECOND"}});
    let seconds = crate::SegmentGranularity::Fixed {
        millis: 1000,
        anchor: 0,
    };
    let times: Vec<i64> = (0..2_200).map(|i| 1_704_067_200_000 + 2000 * i).collect();
    let scope = crate::replace_plan::TimeRanges::buckets_of(seconds, &times).expect("scope");
    let mut budget = crate::batch_spec::ColumnBudget::default();
    let plan = rig
        .overlord
        .plan_replace_victims(&rig.historical, "t", "task", &scope, &mut budget)
        .await;
    let why = plan.expect_err("too much").to_string();
    assert!(why.contains("too many to hold in memory"), "{why:.300}");
    rig.fails(spec(&every_second, second.clone(), json!({})))
        .await;
    assert_eq!(rig.historical.loaded_segments().len(), 1);
    rig.ok(spec(&every_second[..10], second, json!({}))).await;
}

/// 6,000 new segments and 6,000 for the seconds in between.
#[tokio::test]
async fn new_and_kept_segments_have_one_limit() {
    let rig = Rig::new().await;
    let at = |i: u32| {
        let (h, m, s) = (i / 3600, i / 60 % 60, i % 60);
        json!({"ts": format!("2024-01-01T{h:02}:{m:02}:{s:02}Z"), "k": "x"})
    };
    let all: Vec<Value> = (0..12_000).map(at).collect();
    let every_second: Vec<Value> = (0..12_000).step_by(2).map(at).collect();
    rig.ok(spec(&all, json!({}), json!({}))).await;
    let second = json!({"granularitySpec": {"segmentGranularity": "SECOND"}});
    rig.fails(spec(&every_second, second, json!({}))).await;
    assert_eq!(rig.historical.loaded_segments().len(), 1);
}

// ---------------------------------------------------------------------------
// Numbers in JSON
// ---------------------------------------------------------------------------

/// A JSON number with a decimal point is the DOUBLE nearest to its digits.
/// 1.5.4 rounded twice: a whole number written with decimals, and a time in
/// milliseconds, came out 1 too small. The rows are text, because `json!`
/// would write other digits.
#[tokio::test]
async fn json_numbers_with_a_decimal_point_are_read_exactly() {
    let rig = Rig::new().await;
    let data = r#"{"ts": 1701370876586.000000, "k": 372981154487481.00, "l": 372981154487481.00, "d": 372981154487481.00}"#;
    rig.ok(spec(
        &[],
        json!({
            "timestampSpec": {"column": "ts", "format": "millis"},
            "dimensionsSpec": {"dimensions": [
                "k", {"type": "long", "name": "l"}, {"type": "double", "name": "d"}
            ]},
            "metricsSpec": [
                {"type": "longSum", "name": "ls", "fieldName": "l"},
                {"type": "doubleSum", "name": "ds", "fieldName": "d"}
            ]
        }),
        json!({"inputSource": {"type": "inline", "data": data}}),
    ))
    .await;
    assert_eq!(
        rig.rows(),
        [json!({
            "__time": 1_701_370_876_586_i64,
            "d": 372_981_154_487_481.0,
            "ds": 372_981_154_487_481.0,
            "k": "3.72981154487481E14",
            "l": 372_981_154_487_481_i64,
            "ls": 372_981_154_487_481_i64
        })]
    );
}

/// The same over many numbers: `str::parse` is correctly rounded.
#[tokio::test]
async fn json_numbers_equal_the_nearest_double() {
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    let mut texts = Vec::new();
    for i in 0..4_000_u32 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let digits = 1_000_000_000_000_000 + x % 9_000_000_000_000_000;
        let (whole, frac) = (digits / 1_000_000, digits % 1_000_000);
        texts.push(match i % 4 {
            0 => format!("{whole}.{frac:06}"),
            1 => format!("-{}.{:013}", digits / 10_000_000_000_000, digits),
            2 => format!("{}.00", digits / 10),
            _ => format!("{whole}.{frac:06}e{}", i % 40),
        });
    }
    let data = texts
        .iter()
        .map(|t| format!(r#"{{"ts":"2024-01-01T00:00:00Z","d":{t}}}"#))
        .collect::<Vec<_>>()
        .join("\n");
    let rig = Rig::new().await;
    rig.ok(spec(
        &[],
        json!({"dimensionsSpec": {"dimensions": [{"type": "double", "name": "d"}]}}),
        json!({"inputSource": {"type": "inline", "data": data}}),
    ))
    .await;
    let bits = |v: f64| v.to_bits();
    let mut got: Vec<u64> = rig
        .rows()
        .iter()
        .map(|r| bits(r["d"].as_f64().expect("double")))
        .collect();
    let mut want: Vec<u64> = texts
        .iter()
        .map(|t| bits(t.parse().expect("number")))
        .collect();
    got.sort_unstable();
    want.sort_unstable();
    assert_eq!(got.len(), want.len());
    let wrong = got.iter().zip(&want).filter(|(a, b)| a != b).count();
    assert_eq!(wrong, 0, "of {}", want.len());
}
