// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Which time ranges an `appendToExisting: false` batch task overwrites, and
//! which existing segments it may retire.
//!
//! Druid replaces the `segmentGranularity` buckets the task writes rows into
//! — not everything between its first and its last row. A DAY task holding
//! rows of the 1st and the 3rd leaves the 2nd alone. With
//! `dropExisting: true` the buckets of `granularitySpec.intervals` are
//! replaced as well, rows or not (both measured on Druid 31.0.2).

use ferrodruid_common::{DruidError, Result};
use ferrodruid_historical::Historical;
use ferrodruid_metadata::SegmentMetadataRow;
use ferrodruid_metadata::timeline::is_attached_druid_row;
use ferrodruid_segment::SegmentData;

use crate::batch_spec::{ColumnBudget, MAX_SEGMENTS_PER_TASK};

use super::{
    Overlord, SegmentGranularity, format_epoch_millis_iso, parse_interval_bound_millis,
    replace_scope, segment_payload_is_batch,
};

/// What an `appendToExisting: false` task takes out, and what of it has to
/// come back.
#[derive(Debug, Default)]
pub(crate) struct ReplacePlan {
    /// The used segments to mark unused.
    pub(crate) victims: Vec<SegmentMetadataRow>,
    /// The rows of the victims that the task does not replace.
    pub(crate) kept: Vec<KeptPart>,
}

/// The rows of one replaced segment that lie in `[start, end)`, outside of
/// what the task replaces.
#[derive(Debug)]
pub(crate) struct KeptPart {
    pub(crate) start: i64,
    pub(crate) end: i64,
    pub(crate) version: String,
    pub(crate) data: SegmentData,
}

/// A set of points in time: sorted, disjoint, half-open `[start, end)`
/// ranges. Touching ranges are merged.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TimeRanges(Vec<(i64, i64)>);

/// How an interval lies relative to a [`TimeRanges`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Overlap {
    Disjoint,
    Contained,
    Partial,
}

impl TimeRanges {
    /// Build from ranges in any order, merging overlapping/touching ones.
    pub(crate) fn new(mut ranges: Vec<(i64, i64)>) -> Self {
        ranges.sort_unstable();
        let mut merged: Vec<(i64, i64)> = Vec::with_capacity(ranges.len());
        for (start, end) in ranges {
            match merged.last_mut() {
                Some(last) if start <= last.1 => last.1 = last.1.max(end),
                _ => merged.push((start, end)),
            }
        }
        Self(merged)
    }

    /// The granularity buckets that hold at least one of `times` (epoch
    /// millis; ascending input costs one bucket computation per bucket).
    pub(crate) fn buckets_of(granularity: SegmentGranularity, times: &[i64]) -> Result<Self> {
        let mut ranges: Vec<(i64, i64)> = Vec::new();
        for &t in times {
            match ranges.last_mut() {
                Some(last) if t >= last.0 && t < last.1 => {}
                Some(last) => {
                    let (start, end) = replace_scope(granularity, t, t)?;
                    // Merge touching buckets as they come: a NONE-granularity
                    // task would otherwise hold one range per millisecond.
                    if start == last.1 {
                        last.1 = end;
                    } else {
                        ranges.push((start, end));
                    }
                }
                None => ranges.push(replace_scope(granularity, t, t)?),
            }
        }
        Ok(Self::new(ranges))
    }

    /// Both sets together.
    pub(crate) fn union(self, other: &Self) -> Self {
        let mut all = self.0;
        all.extend_from_slice(&other.0);
        Self::new(all)
    }

    /// Whether `t` lies in one of the ranges.
    pub(crate) fn contains(&self, t: i64) -> bool {
        let after = self.0.partition_point(|(start, _)| *start <= t);
        after > 0 && t < self.0[after - 1].1
    }

    /// The parts of the ranges inside `[start, end)`.
    pub(crate) fn within(&self, start: i64, end: i64) -> Vec<(i64, i64)> {
        self.0
            .iter()
            .map(|(s, e)| ((*s).max(start), (*e).min(end)))
            .filter(|(s, e)| s < e)
            .collect()
    }

    /// Whether some time lies in both.
    pub(crate) fn overlaps(&self, other: &Self) -> bool {
        let (mut a, mut b) = (self.0.as_slice(), other.0.as_slice());
        while let (Some((x, more_a)), Some((y, more_b))) = (a.split_first(), b.split_first()) {
            if x.0.max(y.0) < x.1.min(y.1) {
                return true;
            }
            if x.1 <= y.1 {
                a = more_a;
            } else {
                b = more_b;
            }
        }
        false
    }

    /// From the start of the first range to the end of the last.
    pub(crate) fn bounds(&self) -> Option<(i64, i64)> {
        let all = self.within(i64::MIN, i64::MAX);
        Some((all.first()?.0, all.last()?.1))
    }

    /// The parts of `[start, end)` outside the ranges.
    fn gaps(&self, start: i64, end: i64) -> Vec<(i64, i64)> {
        let mut gaps = Vec::new();
        let mut from = start;
        for (s, e) in self.within(start, end) {
            if from < s {
                gaps.push((from, s));
            }
            from = e;
        }
        if from < end {
            gaps.push((from, end));
        }
        gaps
    }

    pub(crate) fn overlap(&self, start: i64, end: i64) -> Overlap {
        // First range that ends after `start`.
        let i = self.0.partition_point(|(_, e)| *e <= start);
        match self.0.get(i) {
            Some((s, e)) if *s < end => {
                if *s <= start && *e >= end {
                    Overlap::Contained
                } else {
                    Overlap::Partial
                }
            }
            _ => Overlap::Disjoint,
        }
    }

    /// Readable form for error messages (long sets are abbreviated).
    fn describe(&self) -> String {
        const SHOWN: usize = 4;
        let mut parts: Vec<String> = self
            .0
            .iter()
            .take(SHOWN)
            .map(|(s, e)| {
                format!(
                    "{}/{}",
                    format_epoch_millis_iso(*s),
                    format_epoch_millis_iso(*e)
                )
            })
            .collect();
        if self.0.len() > SHOWN {
            parts.push(format!("and {} more", self.0.len() - SHOWN));
        }
        parts.join(", ")
    }
}

impl Overlord {
    /// Plan the replace step of an `appendToExisting: false` task: the used
    /// segments of `ds_name` that `scope` replaces, for the caller to mark
    /// unused and swap out of the Historical atomically.
    ///
    /// A segment can hold rows on both sides of `scope`: one that was written
    /// with a coarser `segmentGranularity`, or by a version that put all rows
    /// of a task into one segment (up to 1.5.3).  Druid's timeline keeps
    /// serving the rows outside.  Here they are copied into segments of their
    /// own, which the caller publishes together with the new ones.
    ///
    /// **Fail-closed where the rows cannot be copied:** a segment that is not
    /// loaded, one with a column that cannot be split, and one of a streaming
    /// supervisor, whose metadata row also says what has been consumed.  The
    /// task fails and nothing changes.
    ///
    /// A segment whose *interval* crosses `scope` but whose *rows* do not is
    /// left alone.  Attached Druid segments are judged by interval only:
    /// their loaded rows can be a subset (timeline overshadowing), and the
    /// hidden remainder would come back if a covering version were retired.
    ///
    /// Read-only; callers hold the datasource's publish lock so the plan
    /// cannot go stale before it is applied.
    pub(crate) async fn plan_replace_victims(
        &self,
        historical: &Historical,
        ds_name: &str,
        task_id: &str,
        scope: &TimeRanges,
        budget: &mut ColumnBudget,
    ) -> Result<ReplacePlan> {
        let bound = |seg: &SegmentMetadataRow, which: &str, value: &str| {
            parse_interval_bound_millis(value).map_err(|e| {
                DruidError::Ingestion(format!(
                    "cannot parse existing segment '{}' interval {which} '{value}' for \
                     replace-overlap check: {e}",
                    seg.id
                ))
            })
        };

        let mut plan = ReplacePlan::default();
        for seg in self.metadata.get_used_segments(ds_name).await? {
            let start = bound(&seg, "start", &seg.start)?;
            let end = bound(&seg, "end", &seg.end)?;
            if scope.overlap(start, end) == Overlap::Disjoint {
                continue;
            }
            if scope.overlap(start, end) == Overlap::Partial {
                let refused = |why: &str| {
                    DruidError::Ingestion(format!(
                        "replace would drop data outside the ingested interval: existing segment \
                         '{}' [{}/{}] spans beyond the replace scope [{}] computed from the \
                         ingested rows' segmentGranularity buckets, and its other rows cannot be \
                         kept ({why}); nothing was changed (re-ingest data covering the \
                         segment's full interval, or use appendToExisting: true)",
                        seg.id,
                        seg.start,
                        seg.end,
                        scope.describe(),
                    ))
                };
                if is_attached_druid_row(&seg) {
                    return Err(refused("it was attached from Druid"));
                }
                let Some(data) = historical.get_segment(&seg.id)? else {
                    return Err(refused("it is not loaded"));
                };
                let times = data.timestamp_column()?;
                let inside = times.iter().filter(|t| scope.contains(**t)).count();
                if inside == 0 {
                    continue;
                }
                if inside < times.len() {
                    if !segment_payload_is_batch(&seg.payload) {
                        return Err(refused("a streaming supervisor wrote it"));
                    }
                    let parts = kept_parts(
                        &data,
                        scope,
                        (start, end),
                        &seg.version,
                        plan.kept.len(),
                        budget,
                    )
                    .and_then(|parts| {
                        budget.take_names(parts.len(), ds_name, task_id)?;
                        Ok(parts)
                    });
                    plan.kept
                        .extend(parts.map_err(|e| refused(&e.to_string()))?);
                }
            }
            plan.victims.push(seg);
        }
        Ok(plan)
    }
}

/// The rows of `data`, a segment over `[start, end)`, outside `scope`: one
/// part for each stretch of time that has any.
fn kept_parts(
    data: &SegmentData,
    scope: &TimeRanges,
    (start, end): (i64, i64),
    version: &str,
    // How many parts of other segments the task keeps.
    so_far: usize,
    budget: &mut ColumnBudget,
) -> Result<Vec<KeptPart>> {
    let gaps = scope.gaps(start, end);
    let mut rows_of: std::collections::BTreeMap<usize, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (row, t) in data.timestamp_column()?.iter().enumerate() {
        let after = gaps.partition_point(|(start, _)| start <= t);
        if after > 0 && *t < gaps[after - 1].1 {
            rows_of.entry(after - 1).or_default().push(row);
        }
    }
    if so_far + rows_of.len() > MAX_SEGMENTS_PER_TASK {
        return Err(DruidError::Segment(format!(
            "they would become more than {MAX_SEGMENTS_PER_TASK} segments, one for each stretch \
             of time between the replaced ones"
        )));
    }
    budget.take(rows_of.len(), data.columns.keys())?;
    let mut parts = Vec::with_capacity(rows_of.len());
    for (gap, rows) in rows_of {
        let (start, end) = gaps[gap];
        let mut rows = data.take_rows(&rows)?;
        let times = rows.timestamp_column()?;
        let (Some(first), Some(last)) = (times.iter().min(), times.iter().max()) else {
            continue;
        };
        (rows.interval.start_millis, rows.interval.end_millis) = (*first, *last);
        parts.push(KeptPart {
            start,
            end,
            version: version.to_string(),
            data: rows,
        });
    }
    let kept: usize = parts.iter().map(|part| part.data.num_rows).sum();
    let outside = data.timestamp_column()?;
    let outside = outside.iter().filter(|t| !scope.contains(**t)).count();
    if kept != outside {
        return Err(DruidError::Segment(format!(
            "{outside} rows lie outside the scope, but {kept} of them inside the segment's interval"
        )));
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;

    #[test]
    fn buckets_skip_days_without_rows() {
        let g = SegmentGranularity::Fixed {
            millis: DAY,
            anchor: 0,
        };
        let r = TimeRanges::buckets_of(g, &[5, 6, DAY + 1, 3 * DAY + 7]).expect("buckets");
        assert_eq!(r, TimeRanges(vec![(0, 2 * DAY), (3 * DAY, 4 * DAY)]));
        assert!(r.contains(0) && r.contains(2 * DAY - 1) && r.contains(3 * DAY));
        assert!(!r.contains(-1) && !r.contains(2 * DAY) && !r.contains(4 * DAY));
        // Unsorted input gives the same set.
        let u = TimeRanges::buckets_of(g, &[3 * DAY + 7, 5, DAY + 1]).expect("buckets");
        assert_eq!(u, r);
    }

    #[test]
    fn gaps_are_the_rest_of_an_interval() {
        let r = TimeRanges::new(vec![(20, 30), (0, 10)]);
        assert_eq!(r.gaps(0, 30), [(10, 20)]);
        assert_eq!(r.gaps(-5, 40), [(-5, 0), (10, 20), (30, 40)]);
        assert_eq!(r.gaps(5, 25), [(10, 20)]);
        assert_eq!(r.gaps(12, 15), [(12, 15)]);
        assert!(r.gaps(22, 28).is_empty());
    }

    #[test]
    fn overlap_classifies_intervals() {
        let r = TimeRanges::new(vec![(20, 30), (0, 10)]);
        assert_eq!(r.overlap(10, 20), Overlap::Disjoint);
        assert_eq!(r.overlap(30, 99), Overlap::Disjoint);
        assert_eq!(r.overlap(0, 10), Overlap::Contained);
        assert_eq!(r.overlap(22, 23), Overlap::Contained);
        assert_eq!(r.overlap(0, 30), Overlap::Partial);
        assert_eq!(r.overlap(9, 11), Overlap::Partial);
        assert_eq!(r.overlap(15, 21), Overlap::Partial);
        assert_eq!(TimeRanges::default().overlap(0, 1), Overlap::Disjoint);
    }
}
