// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! The order in which the native batch tasks of a datasource are published.
//!
//! Tasks read their input at the same time, so a small task is done before a
//! large one that was submitted earlier. If both replace the same time range,
//! the older rows would come last and stay. A task therefore waits, just before
//! it publishes, for every task that was submitted before it to the same
//! datasource and may touch the same time.
//!
//! A task only ever waits for earlier ones, so no two can wait for each other.
//! Its [`Turn`] goes with it: however the task ends, those behind it go on.

use std::sync::Arc;

use ferrodruid_common::{DruidError, Result};
use serde_json::Value;
use tokio::sync::watch;

use crate::replace_plan::TimeRanges;
use crate::{TaskLock, batch_spec};

/// The tasks of all datasources that are not over yet.
#[derive(Clone)]
pub(crate) struct Order(Arc<watch::Sender<Tasks>>);

#[derive(Default)]
struct Tasks {
    submitted: u64,
    /// In the order of their submission.
    live: Vec<Task>,
}

struct Task {
    number: u64,
    id: String,
    data_source: String,
    appends: bool,
    /// The time that it writes or replaces; `None` until it has read its input.
    touches: Option<TimeRanges>,
    /// `touches` comes from the input, no longer from the spec only.
    has_read: bool,
    /// The interval lock that it still has to get.
    lock: Option<TaskLock>,
}

impl Task {
    /// Whether the result depends on which of the two is published first.
    fn meets(&self, other: &Self) -> bool {
        self.data_source == other.data_source
            && !(self.appends && other.appends)
            && match (&self.touches, &other.touches) {
                (Some(a), Some(b)) => a.overlaps(b),
                _ => true,
            }
    }
}

impl Tasks {
    /// The first task before `number` that `is_in_the_way` of it.
    fn before(&self, number: u64, is_in_the_way: impl Fn(&Task, &Task) -> bool) -> Option<&Task> {
        let at = self.live.iter().position(|t| t.number == number)?;
        let (earlier, rest) = self.live.split_at(at);
        earlier.iter().find(|t| is_in_the_way(t, &rest[0]))
    }
}

impl Order {
    pub(crate) fn new() -> Self {
        Self(Arc::new(watch::Sender::new(Tasks::default())))
    }

    /// Put a new task behind all others. `spec` is that of the task, `lock`
    /// the interval lock it asks for.
    pub(crate) fn join(
        &self,
        id: &str,
        data_source: &str,
        spec: &Value,
        lock: Option<TaskLock>,
    ) -> Arc<Turn> {
        // What is wrong in a spec is reported when the task runs.
        let (appends, touches) = batch_spec::declared(spec.get("spec").unwrap_or(spec));
        let mut number = 0;
        self.0.send_modify(|tasks| {
            tasks.submitted += 1;
            number = tasks.submitted;
            tasks.live.push(Task {
                number,
                id: id.to_string(),
                data_source: data_source.to_string(),
                appends,
                touches,
                has_read: false,
                lock,
            });
        });
        Arc::new(Turn {
            order: self.clone(),
            number,
            id: id.to_string(),
        })
    }
}

/// The place of one task in the [`Order`]. The task is over when the last
/// clone is dropped.
pub(crate) struct Turn {
    order: Order,
    number: u64,
    id: String,
}

impl Turn {
    fn change(&self, change: impl FnOnce(&mut Task)) {
        self.order.0.send_modify(|tasks| {
            if let Some(task) = tasks.live.iter_mut().find(|t| t.number == self.number) {
                change(task);
            }
        });
    }

    /// The task has read its input and writes or replaces these times only.
    ///
    /// A retry reads the input again. Later tasks may have been published
    /// meanwhile because this one did not touch their time, so it must not
    /// touch more than it said before.
    pub(crate) fn touches(&self, ranges: TimeRanges) -> Result<()> {
        let mut grew = false;
        self.change(|task| {
            let said = task.touches.as_ref().filter(|_| task.has_read);
            grew = said.is_some_and(|said| said.clone().union(&ranges) != *said);
            if !grew {
                task.touches = Some(ranges);
                task.has_read = true;
            }
        });
        if grew {
            return Err(DruidError::Ingestion(
                "the input has rows for other times than at the first attempt: it was changed \
                 while the task ran. Submit the task again"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Wait for the tasks before this one that it must not overtake.
    pub(crate) async fn wait(&self) {
        let mut tasks = self.order.0.subscribe();
        let mut told = false;
        loop {
            {
                let now = tasks.borrow_and_update();
                let Some(other) = now.before(self.number, Task::meets) else {
                    return;
                };
                if !std::mem::replace(&mut told, true) {
                    tracing::info!(
                        task_id = %self.id,
                        data_source = %other.data_source,
                        waits_for = %other.id,
                        "a batch task waits for one that was submitted before it"
                    );
                }
            }
            // The sender lives as long as `self`.
            if tasks.changed().await.is_err() {
                return;
            }
        }
    }

    /// Whether no task before this one still waits for a lock that conflicts
    /// with its own. Without this, the one that happens to ask first after a
    /// release would get it.
    pub(crate) fn may_lock(&self) -> bool {
        let conflict = |earlier: &Task, this: &Task| match (&earlier.lock, &this.lock) {
            (Some(a), Some(b)) => a.conflicts_with(b),
            _ => false,
        };
        self.order
            .0
            .borrow()
            .before(self.number, conflict)
            .is_none()
    }

    /// The task has its lock.
    pub(crate) fn has_lock(&self) {
        self.change(|task| task.lock = None);
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.order
            .0
            .send_modify(|tasks| tasks.live.retain(|t| t.number != self.number));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Interval, LockType};
    use serde_json::json;

    fn spec(append: bool, intervals: Value) -> Value {
        json!({"spec": {
            "dataSchema": {"granularitySpec": {"segmentGranularity": "DAY", "intervals": intervals}},
            "ioConfig": {"appendToExisting": append},
        }})
    }

    async fn waits(turn: &Turn) -> bool {
        let short = std::time::Duration::from_millis(20);
        tokio::time::timeout(short, turn.wait()).await.is_err()
    }

    #[tokio::test]
    async fn waits_only_for_earlier_tasks_that_it_meets() {
        let order = Order::new();
        let one = json!(["2024-01-01/2024-01-02"]);
        let two = json!(["2024-01-02/2024-01-03"]);
        let first = order.join("first", "a", &spec(false, one.clone()), None);
        let same_day = order.join("same_day", "a", &spec(false, one.clone()), None);
        let other_day = order.join("other_day", "a", &spec(false, two.clone()), None);
        let other_table = order.join("other_table", "b", &spec(false, one.clone()), None);
        let append = order.join("append", "a", &spec(true, one.clone()), None);
        let append_too = order.join("append_too", "a", &spec(true, two.clone()), None);
        let unknown = order.join("unknown", "a", &spec(true, json!(null)), None);
        assert!(!waits(&first).await);
        assert!(waits(&same_day).await);
        assert!(!waits(&other_day).await);
        assert!(!waits(&other_table).await);
        assert!(waits(&append).await);
        assert!(waits(&append_too).await);
        assert!(waits(&unknown).await);
        drop(first);
        assert!(!waits(&same_day).await);
        assert!(waits(&append).await, "for same_day");
        drop(same_day);
        assert!(!waits(&append).await);
        drop(other_day);
        assert!(!waits(&append_too).await, "appends do not wait for appends");
        assert!(!waits(&unknown).await);
    }

    #[tokio::test]
    async fn goes_on_as_soon_as_the_times_are_known() {
        let order = Order::new();
        let first = order.join("first", "a", &spec(false, json!([])), None);
        let second = order.join("second", "a", &spec(false, json!([])), None);
        let say = |turn: &Turn, ranges| turn.touches(TimeRanges::new(ranges)).is_ok();
        assert!(say(&second, vec![(10, 20)]));
        assert!(waits(&second).await, "the first may touch anything");
        assert!(say(&first, vec![(0, 10), (20, 30)]));
        assert!(!waits(&second).await);
        // At a retry. The second may have been published by now.
        assert!(say(&first, vec![(0, 10), (20, 30)]));
        assert!(!say(&first, vec![(0, 11), (20, 30)]));
        assert!(!waits(&second).await);
        assert!(say(&first, vec![(20, 30)]));

        let first = order.join("third", "b", &spec(false, json!([])), None);
        let second = order.join("fourth", "b", &spec(false, json!([])), None);
        assert!(waits(&second).await);
        // A publication that goes on after its task was stopped has a clone.
        let clone = Arc::clone(&first);
        drop(first);
        assert!(waits(&second).await);
        drop(clone);
        assert!(!waits(&second).await);
    }

    #[tokio::test]
    async fn locks_are_given_in_the_order_of_submission() {
        let order = Order::new();
        let lock = |id: &str, start, end| {
            Some(TaskLock {
                id: String::new(),
                task_id: id.to_string(),
                data_source: "a".to_string(),
                interval: Interval::new(start, end).expect("interval"),
                lock_type: LockType::Exclusive,
                priority: 0,
                revoked: false,
            })
        };
        let any = spec(false, json!(null));
        let first = order.join("first", "a", &any, lock("first", 0, 10));
        let second = order.join("second", "a", &any, lock("second", 5, 15));
        let apart = order.join("apart", "a", &any, lock("apart", 20, 30));
        assert!(first.may_lock() && apart.may_lock());
        assert!(!second.may_lock());
        first.has_lock();
        assert!(second.may_lock(), "the lock itself is in the way now");
    }
}
