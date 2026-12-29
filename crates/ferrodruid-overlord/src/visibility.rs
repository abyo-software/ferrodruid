// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Disable / enable datasources and segments, in the metadata store AND in
//! what queries see.
//!
//! The Coordinator's methods of the same purpose only flip the `used` flag;
//! a running server kept answering from the disabled segments until its next
//! restart. Here the flag and the Historical change together, under the
//! datasource's publish lock, so neither can interleave with a publish.

use std::collections::{BTreeMap, HashMap, HashSet};

use ferrodruid_common::{DruidError, Result};
use ferrodruid_historical::{LeftOver, SegmentSwapEntry};
use ferrodruid_metadata::SegmentMetadataRow;
use ferrodruid_metadata::timeline::{
    TimelineVisibility, attached_visibility, is_attached_druid_row,
};

use super::{
    Overlord, ReloadAttempt, fetch_used_segment, parse_interval_bound_millis,
    segment_payload_is_batch,
};
use crate::replace_plan::{Overlap, TimeRanges};

/// Payload key of a batch segment row: the ids its publish replaced. Enabling
/// a datasource must not bring those back next to their replacement.
pub(crate) const REPLACED_SEGMENTS_KEY: &str = "replacedSegments";

/// Payload key of a batch segment row: ids that were disabled when it was
/// published and whose interval it replaced in part, with those parts.
pub(crate) const PARTLY_REPLACED_KEY: &str = "partlyReplacedSegments";

/// Payload key of a row without [`REPLACED_SEGMENTS_KEY`] that this version
/// disabled: it was in use until then, so nothing had replaced it.
const DISABLED_IN_USE_KEY: &str = "disabledInUse";

/// The segments that were disabled when a replace was published, and that it
/// overshadows all the same: enabling them later would double its rows.
#[derive(Debug, Default)]
pub(crate) struct Superseded {
    pub(crate) whole: Vec<String>,
    pub(crate) partly: BTreeMap<String, Vec<(i64, i64)>>,
}

impl Superseded {
    pub(crate) fn is_empty(&self) -> bool {
        self.whole.is_empty() && self.partly.is_empty()
    }
}

/// Every id that some row of the datasource names as replaced.
fn replaced_ids(all: &[SegmentMetadataRow]) -> HashSet<&str> {
    all.iter()
        .filter_map(|r| r.payload.get(REPLACED_SEGMENTS_KEY)?.as_array())
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect()
}

/// What [`Overlord::change_used`] does.
#[derive(Debug, Clone)]
enum Change {
    DisableAll,
    DisableOne(String),
    Enable,
}

/// Payload key of the row that a task writes when it replaced data without
/// writing any. It only says what was replaced: it is never used.
pub(crate) const TOMBSTONE_KEY: &str = "tombstone";

fn is_tombstone(row: &SegmentMetadataRow) -> bool {
    row.payload.get(TOMBSTONE_KEY).is_some()
}

/// Versions up to 1.5.3 did not write down what a batch task replaced.
fn is_batch_without_record(row: &SegmentMetadataRow) -> bool {
    segment_payload_is_batch(&row.payload)
        && row.payload.get(REPLACED_SEGMENTS_KEY).is_none()
        && !is_attached_druid_row(row)
}

/// What can be told about an unused segment from a version without a record.
#[derive(Debug, PartialEq, Eq)]
enum Past {
    Replaced,
    Disabled,
    Unknown,
}

/// A batch segment of a version without a record.
struct Suspect<'a> {
    row: &'a SegmentMetadataRow,
    created: Option<i64>,
    interval: Option<(i64, i64)>,
}

fn rfc3339_millis(s: &str) -> Option<i64> {
    let time = chrono::DateTime::parse_from_rfc3339(s).ok()?;
    Some(time.timestamp_millis())
}

fn interval_millis(row: &SegmentMetadataRow) -> Option<(i64, i64)> {
    Some((
        parse_interval_bound_millis(&row.start).ok()?,
        parse_interval_bound_millis(&row.end).ok()?,
    ))
}

impl<'a> Suspect<'a> {
    fn all(rows: &'a [SegmentMetadataRow]) -> Vec<Self> {
        rows.iter()
            .filter(|row| is_batch_without_record(row))
            .map(|row| Self {
                row,
                created: rfc3339_millis(&row.created_date),
                interval: interval_millis(row),
            })
            .collect()
    }
}

/// Judge `row`, of a batch task or of a streaming supervisor, against the batch
/// segments that came after it.
///
/// A replace disabled in the transaction that added the new segment, within
/// milliseconds of its creation, and wrote the same stretch of time again:
/// together that is taken as proof. Anything else on the same day stays open —
/// an append looks the same once the segment was disabled by hand, and
/// disabling it by hand once more wipes out the trace of a replace. On another
/// day a replace with a coarse `segmentGranularity` is possible as well; the
/// time tells, unless such a segment was disabled by hand afterwards.
///
/// Up to 1.5.3 a disable of the datasource wrote one new time into every row,
/// which leaves no evidence at all. (`set_segments_used` gives each row a time
/// of its own.)
fn past_of(
    row: &SegmentMetadataRow,
    suspects: &[Suspect<'_>],
    changes: &HashMap<String, String>,
) -> Past {
    const DAY: i64 = 86_400_000;
    let created = rfc3339_millis(&row.created_date);
    let interval = interval_millis(row);
    let changed = changes.get(&row.id).and_then(|s| rfc3339_millis(s));
    let mut past = Past::Disabled;
    for other in suspects {
        if other.row.id == row.id || other.created < created {
            continue;
        }
        let (mut overlap, mut same_day) = (false, true);
        if let (Some(a), Some(b)) = (interval, other.interval) {
            overlap = a.0 < b.1 && b.0 < a.1;
            let days = |i: (i64, i64)| (i.0.div_euclid(DAY), (i.1 - 1).div_euclid(DAY));
            let (a, b) = (days(a), days(b));
            same_day = a.0 <= b.1 && b.0 <= a.1;
        }
        let after = other.created.zip(changed).map(|(created, at)| at - created);
        let together = !other.row.used && changes.get(&other.row.id) == changes.get(&row.id);
        if !together && overlap && matches!(after, Some(0..1_000)) {
            return Past::Replaced;
        }
        if together || same_day || matches!(after, Some(0..60_000)) {
            past = Past::Unknown;
        }
    }
    past
}

/// Which rows of a used segment are served.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Served {
    Whole,
    Ranges(Vec<(i64, i64)>),
}

/// What a set of used rows serves, by segment id. Attached Druid segments
/// follow Druid's timeline, as at startup.
fn served_by(used: &[SegmentMetadataRow]) -> HashMap<String, Served> {
    let visibility = attached_visibility(used);
    used.iter()
        .filter_map(|row| {
            let served = match visibility.get(&row.id) {
                None | Some(TimelineVisibility::Full) => Served::Whole,
                Some(TimelineVisibility::Partial(r)) => Served::Ranges(r.clone()),
                Some(
                    TimelineVisibility::Overshadowed { .. } | TimelineVisibility::Incomplete { .. },
                ) => return None,
            };
            Some((row.id.clone(), served))
        })
        .collect()
}

impl Overlord {
    /// Mark every used segment of `data_source` unused and stop serving it.
    ///
    /// Rows a running supervisor has not handed off yet are not segments of
    /// the metadata store and stay, as in Druid.
    ///
    /// # Errors
    ///
    /// A metadata or Historical error.
    pub async fn disable_datasource(&self, data_source: &str) -> Result<()> {
        self.change_used(data_source, Change::DisableAll).await
    }

    /// Mark the unused segments of `data_source` used again and serve them,
    /// except those a later batch task replaced.
    ///
    /// # Errors
    ///
    /// A metadata or Historical error, or — with nothing changed — a segment
    /// that deep storage cannot give back, one with rows both inside and
    /// outside what a later task replaced, or one of version 1.5.3 or earlier
    /// that a later task may have replaced.
    pub async fn enable_datasource(&self, data_source: &str) -> Result<()> {
        self.change_used(data_source, Change::Enable).await
    }

    /// Mark one segment of `data_source` unused and stop serving it. An id
    /// that is unknown, or of another datasource, is a no-op.
    ///
    /// # Errors
    ///
    /// A metadata or Historical error.
    pub async fn disable_segment(&self, data_source: &str, segment_id: &str) -> Result<()> {
        self.change_used(data_source, Change::DisableOne(segment_id.to_owned()))
            .await
    }

    /// The disabled segments of `data_source` that a replace of `scope`
    /// overshadows. The caller holds the publish lock.
    pub(crate) async fn superseded_unused(
        &self,
        data_source: &str,
        scope: &TimeRanges,
    ) -> Result<Superseded> {
        let all = self.metadata.get_segments_of(data_source).await?;
        let known = replaced_ids(&all);
        let mut found = Superseded::default();
        for row in &all {
            if row.used || known.contains(row.id.as_str()) || is_tombstone(row) {
                continue;
            }
            let bound = |value| {
                parse_interval_bound_millis(value)
                    .map_err(|e| DruidError::Metadata(format!("segment '{}': {e}", row.id)))
            };
            let (start, end) = (bound(&row.start)?, bound(&row.end)?);
            match scope.overlap(start, end) {
                Overlap::Disjoint => {}
                Overlap::Contained => found.whole.push(row.id.clone()),
                Overlap::Partial => {
                    found
                        .partly
                        .insert(row.id.clone(), scope.within(start, end));
                }
            }
        }
        Ok(found)
    }

    /// The flags an enable sets.
    async fn plan_enable(&self, all: &[SegmentMetadataRow]) -> Result<Vec<(String, bool)>> {
        let replaced = replaced_ids(all);
        let mut partly: HashMap<&str, Vec<(i64, i64)>> = HashMap::new();
        for (id, ranges) in all
            .iter()
            .filter_map(|r| r.payload.get(PARTLY_REPLACED_KEY)?.as_object())
            .flatten()
        {
            let ranges: Vec<(i64, i64)> = serde_json::from_value(ranges.clone())
                .map_err(|e| DruidError::Metadata(format!("{PARTLY_REPLACED_KEY} of {id}: {e}")))?;
            partly.entry(id).or_default().extend(ranges);
        }
        let changed = match all.first() {
            Some(row) => self.metadata.get_used_changes(&row.data_source).await?,
            None => HashMap::new(),
        };
        let suspects = Suspect::all(all);
        let mut changes = Vec::new();
        for row in all {
            if row.used || replaced.contains(row.id.as_str()) || is_tombstone(row) {
                continue;
            }
            if row.payload.get(REPLACED_SEGMENTS_KEY).is_none()
                && row.payload.get(DISABLED_IN_USE_KEY).is_none()
            {
                match past_of(row, &suspects, &changed) {
                    Past::Disabled => {}
                    Past::Replaced => {
                        tracing::info!(segment_id = %row.id, "a later task replaced it: not enabled");
                        continue;
                    }
                    Past::Unknown => {
                        return Err(DruidError::Segment(format!(
                            "segment '{}' was disabled by version 1.5.3 or earlier, which did not \
                             record whether a later task had replaced it; enabling both could \
                             double rows. Nothing was changed. Ingest the data again",
                            row.id
                        )));
                    }
                }
            }
            if let Some(ranges) = partly.remove(row.id.as_str())
                && let Some(entry) = self.fetch_for_serving(row, &Served::Whole).await?
            {
                let ranges = TimeRanges::new(ranges);
                let times = entry.data.timestamp_column()?;
                let inside = times.iter().filter(|t| ranges.contains(**t)).count();
                if inside == times.len() {
                    continue;
                }
                if inside > 0 {
                    return Err(DruidError::Segment(format!(
                        "segment '{}' holds rows that a later task replaced next to rows that it \
                         did not; enabling it would double the former. Nothing was changed. \
                         Ingest the days that are missing again",
                        row.id
                    )));
                }
            }
            changes.push((row.id.clone(), true));
        }
        Ok(changes)
    }

    /// Flip the `used` flags of the datasource's rows and bring the
    /// Historical in line.
    ///
    /// Runs in a task of its own, with the lock: a client that goes away in
    /// between must not leave the flags and the Historical apart.
    async fn change_used(&self, data_source: &str, change: Change) -> Result<()> {
        let this = self.clone_handle();
        let data_source = data_source.to_owned();
        tokio::spawn(async move {
            let lock = this.metadata.datasource_publish_lock(&data_source).await;
            let _guard = lock.lock().await;
            this.change_used_locked(&data_source, &change).await
        })
        .await
        .map_err(|e| DruidError::Internal(format!("enable / disable: {e}")))?
    }

    async fn change_used_locked(&self, data_source: &str, change: &Change) -> Result<()> {
        if let Some(historical) = &self.historical {
            crate::load_left_over(&self.metadata, historical, data_source).await?;
        }
        let mut rows = self.metadata.get_segments_of(data_source).await?;
        let changes = match change {
            Change::Enable => self.plan_enable(&rows).await?,
            Change::DisableAll | Change::DisableOne(_) => rows
                .iter()
                .filter(|r| r.used)
                .filter(|r| !matches!(change, Change::DisableOne(id) if *id != r.id))
                .map(|r| (r.id.clone(), false))
                .collect(),
        };
        let used_rows = |rows: &[SegmentMetadataRow]| -> Vec<SegmentMetadataRow> {
            rows.iter().filter(|r| r.used).cloned().collect()
        };
        let before = served_by(&used_rows(&rows));
        let by_id: HashMap<&str, bool> = changes
            .iter()
            .map(|(id, used)| (id.as_str(), *used))
            .collect();
        let mut rewrite = Vec::new();
        for row in &mut rows {
            if let Some(used) = by_id.get(row.id.as_str()) {
                row.used = *used;
                if !used
                    && row.payload.get(REPLACED_SEGMENTS_KEY).is_none()
                    && row.payload.get(DISABLED_IN_USE_KEY).is_none()
                    && let Some(payload) = row.payload.as_object_mut()
                {
                    payload.insert(DISABLED_IN_USE_KEY.to_owned(), true.into());
                    rewrite.push(row.clone());
                }
            }
        }
        let after = served_by(&used_rows(&rows));

        // Read what has to appear BEFORE anything changes: a blob that is
        // missing leaves metadata and queries as they were. What an earlier
        // enable could not load is tried again.
        let loaded = |id: &str| self.historical.as_ref().is_some_and(|h| h.has_segment(id));
        let retry = matches!(change, Change::Enable);
        let mut add = Vec::new();
        if self.historical.is_some() {
            for row in &rows {
                if let Some(served) = after.get(&row.id)
                    && (before.get(&row.id) != Some(served) || (retry && !loaded(&row.id)))
                    && let Some(entry) = self.fetch_for_serving(row, served).await?
                {
                    add.push(entry);
                }
            }
        }
        // Everything that is served though it must not be, or in another cut.
        let gone: Vec<String> = rows
            .iter()
            .map(|row| row.id.as_str())
            .filter(|id| !after.contains_key(*id) || before.get(*id) != after.get(*id))
            .filter(|id| loaded(id))
            .map(String::from)
            .collect();

        // If it stays open whether the flags were stored, the next change of
        // the datasource or start of a supervisor finds out and finishes this.
        if let Some(historical) = &self.historical {
            let left = LeftOver {
                entries: add.clone(),
                gone: gone.clone(),
                when: changes.clone(),
                undo: Vec::new(),
            };
            historical.keep_left_over(data_source, left);
        }
        let forget = || {
            if let Some(historical) = &self.historical {
                historical.forget_left_over(data_source);
            }
        };
        let go_on = |spent| spent < crate::COMMIT_PATIENCE;
        if !changes.is_empty() {
            let stored = self
                .metadata
                .set_segments_used_settled(&changes, &rewrite, go_on)
                .await;
            if let Err(e) = stored {
                if !matches!(e, DruidError::CommitUnknown(_)) {
                    forget();
                }
                return Err(e);
            }
        }
        if let Some(historical) = &self.historical
            && !(gone.is_empty() && add.is_empty())
            && let Err(e) = historical.replace_segments(&gone, add)
        {
            let back: Vec<(String, bool)> =
                changes.into_iter().map(|(id, used)| (id, !used)).collect();
            let undone = self
                .metadata
                .set_segments_used_settled(&back, &[], go_on)
                .await;
            let state = match undone {
                Ok(()) => {
                    forget();
                    "nothing was changed".to_owned()
                }
                Err(undo) => format!(
                    "the change is saved and takes effect at the next restart, or when it is \
                     requested again ({undo})"
                ),
            };
            return Err(DruidError::Segment(format!(
                "the running server could not apply the change; {state}: {e}"
            )));
        }
        forget();
        Ok(())
    }

    /// Load a segment from deep storage, cut to the rows it serves. `None`:
    /// nothing to serve.
    async fn fetch_for_serving(
        &self,
        row: &SegmentMetadataRow,
        served: &Served,
    ) -> Result<Option<SegmentSwapEntry>> {
        let Some(deep_storage) = &self.deep_storage else {
            return Err(DruidError::Segment(format!(
                "segment '{}' cannot be loaded again: this server has no deep storage",
                row.id
            )));
        };
        let load_spec = row.payload.get("loadSpec");
        let expected_hash = load_spec
            .and_then(|l| l.get("sha256"))
            .and_then(serde_json::Value::as_str);
        let ranges = match served {
            Served::Whole => None,
            Served::Ranges(r) => Some(r.as_slice()),
        };
        match fetch_used_segment(
            deep_storage.as_ref(),
            &row.data_source,
            &row.id,
            expected_hash,
            ranges,
        )
        .await
        {
            Ok(data) => Ok(data.map(|data| SegmentSwapEntry {
                id: row.id.clone(),
                data: std::sync::Arc::new(data),
                datasource: Some(row.data_source.clone()),
            })),
            // As at startup: a row from before segments were persisted has no
            // blob and cannot come back.
            Err(ReloadAttempt::BlobMissing) if load_spec.is_none() => {
                tracing::warn!(segment_id = %row.id, "segment has no deep-storage copy; not served");
                Ok(None)
            }
            Err(reason) => Err(DruidError::Segment(format!(
                "segment '{}' could not be read back from deep storage ({reason:?}); nothing was \
                 changed",
                row.id
            ))),
        }
    }
}
