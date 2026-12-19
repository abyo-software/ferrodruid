// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Druid version-timeline visibility for ATTACHED Apache Druid segments
//! (1.5.3, Replay-trial B5).
//!
//! `ferrodruid-migrate attach` (and `import-druid-metadata`, which reuses
//! the attach tail) is path/row driven: it imports every segment version
//! it finds.  A Druid deep-storage tree keeps the blobs of segments that a
//! later `REPLACE` / overwrite superseded, so a v1.5.2 instance served the
//! superseded rows next to the current ones (the docs' `null_example`
//! answered 6 rows instead of Druid's 2).
//!
//! Apache Druid resolves this at query time with its
//! `VersionedIntervalTimeline`: for every instant, the segments of the
//! HIGHEST version whose interval covers that instant are the visible
//! ones.  A segment whose interval is only partly covered by a higher
//! version stays visible for the uncovered part only (Druid serves it
//! with the trimmed interval, so its rows in the covered part are not
//! returned).  [`attached_visibility`] computes exactly that per segment:
//! the part of its interval that no higher-version attached segment of
//! the same data source covers.
//!
//! Scope:
//!
//! * Only rows created by attach/import (`payload.attachedFrom`) take
//!   part.  FerroDruid's own ingestion stamps every publish with a fresh
//!   version and resolves its replace semantics at publish time (it marks
//!   the replaced rows unused), so its rows are neither overshadowed by
//!   nor overshadow attached rows.
//! * Versions compare as strings, as Druid's do.
//! * Equal versions never overshadow each other (Druid's partitions of
//!   one version are all visible together).
//! * Druid TOMBSTONES (a REPLACE that left an interval empty) exist only
//!   in Druid's metadata store.  `import-druid-metadata` records the
//!   ranges of a segment that a higher-version tombstone empties in
//!   `payload.hiddenByDruidTombstones` (`[[start, end], ..]` epoch
//!   millis); they are subtracted here like a higher version.  A
//!   path-driven `attach` cannot see tombstones.
//! * Partition-set completeness: when the rows of one (interval, version)
//!   state their core-partition count (`payload.druidCorePartitions`,
//!   recorded by 1.5.3 attach/import) and partition number
//!   (`payload.druidPartitionNum`), a version that lacks one of its core
//!   partitions neither overshadows older data nor is served — Druid's
//!   timeline ignores incomplete partition sets.  Rows without that
//!   information (path identity, rows attached by 1.5.2) count as
//!   complete.
//! * NOT modelled (documented limitation): segment-lock minor versions
//!   (`numbered_overwrite` shard specs).

use std::collections::HashMap;

use crate::SegmentMetadataRow;

/// Which part of an attached segment Druid's timeline would serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimelineVisibility {
    /// Not covered by any higher version: served whole.
    Full,
    /// Partly covered by a higher version: only rows whose `__time` lies in
    /// one of these half-open `[start, end)` epoch-millis ranges are served.
    Partial(Vec<(i64, i64)>),
    /// Entirely covered by higher versions: served not at all.
    Overshadowed {
        /// Id of one segment of the highest version that covers it.
        by: String,
    },
    /// Its (interval, version) lacks some of the version's core
    /// partitions: served not at all, and overshadows nothing.
    Incomplete {
        /// Core partitions the version states.
        core: u32,
        /// Distinct core partitions present.
        present: usize,
    },
}

/// Whether `row` was created by `ferrodruid-migrate attach` /
/// `import-druid-metadata` (its payload names the source artifact).
#[must_use]
pub fn is_attached_druid_row(row: &SegmentMetadataRow) -> bool {
    row.payload.get("attachedFrom").is_some()
}

/// Parse an interval bound to epoch millis: RFC 3339, or a bare date
/// (`2024-01-01`, midnight UTC) — the same acceptance set as attach's
/// identity validation, so every attached row lands on the timeline.
fn instant_millis(s: &str) -> Option<i64> {
    if let Ok(d) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(d.timestamp_millis());
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .map(|d| {
            d.and_time(chrono::NaiveTime::MIN)
                .and_utc()
                .timestamp_millis()
        })
}

/// Subtract the half-open range `cut` from every range in `parts`.
fn subtract(parts: Vec<(i64, i64)>, cut: (i64, i64)) -> Vec<(i64, i64)> {
    let mut out = Vec::with_capacity(parts.len() + 1);
    for (s, e) in parts {
        if cut.1 <= s || cut.0 >= e {
            out.push((s, e));
            continue;
        }
        if cut.0 > s {
            out.push((s, cut.0));
        }
        if cut.1 < e {
            out.push((cut.1, e));
        }
    }
    out
}

/// One attached row placed on the timeline.
struct Seg<'a> {
    id: &'a str,
    ds: &'a str,
    version: &'a str,
    start: i64,
    end: i64,
    tombstoned: Vec<(i64, i64)>,
    partition: Option<u64>,
    core: Option<u32>,
}

/// Druid root partition ids are below this (PartitionIds
/// NON_ROOT_GEN_START_PARTITION_ID); overwrite shards use ids from it.
const ROOT_PARTITION_LIMIT: u64 = 32_768;

/// Resolve one (data source, interval, version) group's partition-set
/// completeness (Druid's PartitionHolder; Codex R6-R9).
///
/// * Segment-lock overwrite shards (partition ids from 32768) are not
///   modelled: 1.5.3 attach / import REFUSE them (fail closed), so such a
///   row can only be one attached before 1.5.3; its group is left
///   unjudged (every member served, the v1.5.2 behaviour).
/// * A declared core count beyond Druid's root partition id range is
///   invalid: the version is incomplete (not served, hides nothing).
fn resolve_version_group<'s>(
    members: &[&'s Seg<'s>],
    incomplete: &mut HashMap<&'s str, (u32, usize)>,
    _hidden_in_version: &mut HashMap<&'s str, String>,
) {
    if members
        .iter()
        .any(|m| m.partition.is_some_and(|p| p >= ROOT_PARTITION_LIMIT))
    {
        return;
    }
    let Some(core) = members.iter().filter_map(|m| m.core).max() else {
        return;
    };
    let present: std::collections::HashSet<u64> = if u64::from(core) > ROOT_PARTITION_LIMIT {
        std::collections::HashSet::new()
    } else {
        members
            .iter()
            .filter_map(|m| m.partition)
            .filter(|p| *p < u64::from(core))
            .collect()
    };
    if present.len() < core as usize {
        for m in members {
            incomplete.insert(m.id, (core, present.len()));
        }
    }
}

/// Druid timeline visibility of every attached row in `rows` (callers
/// pass the USED rows), keyed by segment id.  Rows that are not attached
/// rows, and attached rows whose interval cannot be parsed, are absent
/// (served whole, the pre-1.5.3 behavior).
#[must_use]
pub fn attached_visibility(rows: &[SegmentMetadataRow]) -> HashMap<String, TimelineVisibility> {
    let segs: Vec<Seg<'_>> = rows
        .iter()
        .filter(|r| is_attached_druid_row(r))
        .filter_map(|r| {
            let (Some(start), Some(end)) = (instant_millis(&r.start), instant_millis(&r.end))
            else {
                tracing::warn!(
                    segment_id = %r.id, start = %r.start, end = %r.end,
                    "attached segment interval does not parse; it is served whole \
                     (no Druid timeline check)"
                );
                return None;
            };
            let tombstoned = r
                .payload
                .get("hiddenByDruidTombstones")
                .and_then(serde_json::Value::as_array)
                .map(|ranges| {
                    ranges
                        .iter()
                        .filter_map(|p| Some((p.get(0)?.as_i64()?, p.get(1)?.as_i64()?)))
                        .collect()
                })
                .unwrap_or_default();
            // Rows attached before 1.5.3 carry no `druidPartitionNum`; their
            // id is `<ds>_<start>_<end>_<version>_<partition>` (Codex R2:
            // a mixed 1.5.2/1.5.3 partition set must still count as
            // complete).
            let partition = r
                .payload
                .get("druidPartitionNum")
                .and_then(serde_json::Value::as_u64)
                .or_else(|| {
                    let prefix = format!("{}_{}_{}_{}_", r.data_source, r.start, r.end, r.version);
                    r.id.strip_prefix(&prefix)?.parse::<u64>().ok()
                });
            let core = r
                .payload
                .get("druidCorePartitions")
                .and_then(serde_json::Value::as_u64)
                .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
                .filter(|n| *n > 0);
            (start < end).then_some(Seg {
                id: &r.id,
                ds: &r.data_source,
                version: &r.version,
                start,
                end,
                tombstoned,
                partition,
                core,
            })
        })
        .collect();
    // Partition-set completeness per (ds, interval, version).
    let mut groups: HashMap<(&str, i64, i64, &str), Vec<&Seg<'_>>> = HashMap::new();
    for s in &segs {
        groups
            .entry((s.ds, s.start, s.end, s.version))
            .or_default()
            .push(s);
    }
    let mut incomplete: HashMap<&str, (u32, usize)> = HashMap::new();
    // Members hidden WITHIN their version (segment-lock minor versions):
    // id -> the visible member that replaces it.
    let mut hidden_in_version: HashMap<&str, String> = HashMap::new();
    for members in groups.values() {
        resolve_version_group(members, &mut incomplete, &mut hidden_in_version);
    }
    let mut by_ds: HashMap<&str, Vec<&Seg<'_>>> = HashMap::new();
    for s in &segs {
        if !incomplete.contains_key(s.id) && !hidden_in_version.contains_key(s.id) {
            by_ds.entry(s.ds).or_default().push(s);
        }
    }
    let mut out = HashMap::with_capacity(segs.len());
    for (id, by) in &hidden_in_version {
        out.insert(
            (*id).to_string(),
            TimelineVisibility::Overshadowed { by: by.clone() },
        );
    }
    for (id, (core, present)) in &incomplete {
        out.insert(
            (*id).to_string(),
            TimelineVisibility::Incomplete {
                core: *core,
                present: *present,
            },
        );
    }
    for group in by_ds.values_mut() {
        // Sorted by start, with the running maximum end, so the segments
        // overlapping `seg` are found by walking back from the first start
        // >= seg.end while an earlier segment can still reach seg.start —
        // near-linear for the usual non-overlapping day/hour segments.
        group.sort_by_key(|s| s.start);
        let mut max_end = Vec::with_capacity(group.len());
        let mut running = i64::MIN;
        for s in group.iter() {
            running = running.max(s.end);
            max_end.push(running);
        }
        for seg in group.iter() {
            let upper = group.partition_point(|o| o.start < seg.end);
            // Higher versions overlapping this segment, highest first (so
            // the reported `by` is the winning version).
            let mut higher: Vec<&Seg<'_>> = Vec::new();
            for i in (0..upper).rev() {
                if max_end[i] <= seg.start {
                    break;
                }
                let o = group[i];
                if o.version > seg.version && o.end > seg.start {
                    higher.push(o);
                }
            }
            if higher.is_empty() && seg.tombstoned.is_empty() {
                out.insert(seg.id.to_string(), TimelineVisibility::Full);
                continue;
            }
            higher.sort_by(|a, b| b.version.cmp(a.version).then(a.id.cmp(b.id)));
            let mut visible = vec![(seg.start, seg.end)];
            for o in &higher {
                visible = subtract(visible, (o.start, o.end));
            }
            for cut in &seg.tombstoned {
                visible = subtract(visible, *cut);
            }
            let vis = if visible.is_empty() {
                TimelineVisibility::Overshadowed {
                    by: higher
                        .first()
                        .map_or_else(|| "a Druid tombstone".to_string(), |o| o.id.to_string()),
                }
            } else if visible == [(seg.start, seg.end)] {
                TimelineVisibility::Full
            } else {
                TimelineVisibility::Partial(visible)
            };
            out.insert(seg.id.to_string(), vis);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, ds: &str, start: &str, end: &str, version: &str) -> SegmentMetadataRow {
        SegmentMetadataRow {
            id: id.to_string(),
            data_source: ds.to_string(),
            created_date: "2026-12-18T00:00:00.000Z".to_string(),
            start: start.to_string(),
            end: end.to_string(),
            version: version.to_string(),
            used: true,
            payload: serde_json::json!({"attachedFrom": format!("/deep/{id}")}),
        }
    }

    const D1: &str = "2024-01-01T00:00:00.000Z";
    const D2: &str = "2024-01-02T00:00:00.000Z";
    const D3: &str = "2024-01-03T00:00:00.000Z";
    const D4: &str = "2024-01-04T00:00:00.000Z";

    fn ms(s: &str) -> i64 {
        instant_millis(s).expect("instant")
    }

    #[test]
    fn replace_of_the_same_interval_overshadows_the_older_version() {
        let rows = [
            row("old", "t", D1, D2, "2026-12-18T02:53:05.994Z"),
            row("new", "t", D1, D2, "2026-12-18T02:53:15.042Z"),
        ];
        let v = attached_visibility(&rows);
        assert_eq!(
            v["old"],
            TimelineVisibility::Overshadowed {
                by: "new".to_string()
            }
        );
        assert_eq!(v["new"], TimelineVisibility::Full);
    }

    #[test]
    fn partial_overshadow_keeps_the_uncovered_part() {
        // A 3-day v1 segment, its middle day replaced by v2.
        let rows = [row("v1", "t", D1, D4, "v1"), row("v2", "t", D2, D3, "v2")];
        let v = attached_visibility(&rows);
        assert_eq!(
            v["v1"],
            TimelineVisibility::Partial(vec![(ms(D1), ms(D2)), (ms(D3), ms(D4))])
        );
        assert_eq!(v["v2"], TimelineVisibility::Full);
    }

    #[test]
    fn coverage_by_several_higher_versions_overshadows_fully() {
        let rows = [
            row("v1", "t", D1, D3, "v1"),
            row("v2a", "t", D1, D2, "v2"),
            row("v3b", "t", D2, D3, "v3"),
        ];
        let v = attached_visibility(&rows);
        assert_eq!(
            v["v1"],
            TimelineVisibility::Overshadowed {
                by: "v3b".to_string()
            }
        );
        assert_eq!(v["v2a"], TimelineVisibility::Full);
    }

    #[test]
    fn equal_versions_and_other_datasources_do_not_overshadow() {
        let rows = [
            row("p0", "t", D1, D2, "v1"),
            row("p1", "t", D1, D2, "v1"),
            row("other", "u", D1, D2, "v9"),
            row("disjoint", "t", D2, D3, "v9"),
        ];
        let v = attached_visibility(&rows);
        for id in ["p0", "p1", "other", "disjoint"] {
            assert_eq!(v[id], TimelineVisibility::Full, "{id}");
        }
    }

    #[test]
    fn date_only_bounds_take_part_in_the_timeline() {
        let rows = [
            row("old", "t", "2024-01-01", "2024-01-02", "v1"),
            row("new", "t", "2024-01-01", "2024-01-02", "v2"),
        ];
        let v = attached_visibility(&rows);
        assert!(matches!(v["old"], TimelineVisibility::Overshadowed { .. }));
        assert_eq!(v["new"], TimelineVisibility::Full);
    }

    #[test]
    fn incomplete_newer_partition_set_does_not_overshadow() {
        let mut p0 = row("v2p0", "t", D1, D2, "v2");
        p0.payload["druidPartitionNum"] = serde_json::json!(0);
        p0.payload["druidCorePartitions"] = serde_json::json!(2);
        let mut old0 = row("v1p0", "t", D1, D2, "v1");
        old0.payload["druidPartitionNum"] = serde_json::json!(0);
        old0.payload["druidCorePartitions"] = serde_json::json!(1);
        let v = attached_visibility(&[p0.clone(), old0.clone()]);
        assert_eq!(
            v["v2p0"],
            TimelineVisibility::Incomplete {
                core: 2,
                present: 1
            }
        );
        assert_eq!(v["v1p0"], TimelineVisibility::Full);
        // With partition 1 present the v2 set is complete and wins.
        let mut p1 = p0.clone();
        p1.id = "v2p1".to_string();
        p1.payload["druidPartitionNum"] = serde_json::json!(1);
        let v = attached_visibility(&[p0, p1, old0]);
        assert_eq!(v["v2p0"], TimelineVisibility::Full);
        assert!(matches!(v["v1p0"], TimelineVisibility::Overshadowed { .. }));
    }

    fn root_row(id: &str, version: &str, pid: u64, core: u32) -> SegmentMetadataRow {
        let mut r = row(id, "t", D1, D2, version);
        r.payload["druidPartitionNum"] = serde_json::json!(pid);
        r.payload["druidCorePartitions"] = serde_json::json!(core);
        r
    }

    /// One load per day gives every day its own version; append-only days
    /// state core count 0 and may miss a partition number. Druid serves all
    /// of it, and a later version of one day hides only that day.
    #[test]
    fn daily_versions_and_append_only_sets_are_all_visible() {
        let day = |id: &str, d: u32, version: &str, pid: u64, core: u32| {
            let mut r = root_row(id, version, pid, core);
            r.start = format!("2024-01-0{d}T00:00:00.000Z");
            r.end = format!("2024-01-0{}T00:00:00.000Z", d + 1);
            r
        };
        let mut rows = vec![
            day("d1", 1, "v3", 0, 1),
            day("d2", 2, "v1", 0, 1),
            day("d3p0", 3, "v2", 0, 0),
            day("d3p2", 3, "v2", 2, 0),
        ];
        let seen = attached_visibility(&rows);
        for id in ["d1", "d2", "d3p0", "d3p2"] {
            assert!(
                matches!(seen.get(id), None | Some(TimelineVisibility::Full)),
                "{id}: {seen:?}"
            );
        }
        rows.push(day("d3new", 3, "v4", 0, 1));
        let seen = attached_visibility(&rows);
        for id in ["d1", "d2", "d3new"] {
            assert!(
                matches!(seen.get(id), None | Some(TimelineVisibility::Full)),
                "{id}: {seen:?}"
            );
        }
        for id in ["d3p0", "d3p2"] {
            assert!(
                !matches!(seen.get(id), None | Some(TimelineVisibility::Full)),
                "{id}: {seen:?}"
            );
        }
    }

    /// Codex R9: an out-of-range declared core count is invalid — the
    /// version is incomplete and hides nothing (no iteration of the range).
    #[test]
    fn oversized_core_count_is_incomplete() {
        let old = row("old", "t", D1, D2, "v1");
        let big = root_row("big", "v2", 1, 32_769);
        let v = attached_visibility(&[old.clone(), big]);
        assert!(matches!(v["big"], TimelineVisibility::Incomplete { .. }));
        assert_eq!(v["old"], TimelineVisibility::Full);
        // Beyond u32 too (Codex R10): invalid, never "unknown".
        let mut huge = row("huge", "t", D1, D2, "v2");
        huge.payload["druidPartitionNum"] = serde_json::json!(0);
        huge.payload["druidCorePartitions"] = serde_json::json!(4_294_967_296_u64);
        let v = attached_visibility(&[old, huge]);
        assert!(matches!(v["huge"], TimelineVisibility::Incomplete { .. }));
        assert_eq!(v["old"], TimelineVisibility::Full);
    }

    #[test]
    fn overwrite_shard_groups_skip_the_core_count() {
        let mut p1 = row("p1", "t", D1, D2, "v1");
        p1.payload["druidPartitionNum"] = serde_json::json!(1);
        p1.payload["druidCorePartitions"] = serde_json::json!(2);
        let mut ow = row("ow", "t", D1, D2, "v1");
        ow.payload["druidPartitionNum"] = serde_json::json!(32_768);
        let v = attached_visibility(&[p1, ow]);
        assert_eq!(v["p1"], TimelineVisibility::Full);
        assert_eq!(v["ow"], TimelineVisibility::Full);
    }

    #[test]
    fn partition_number_falls_back_to_the_segment_id() {
        // Partition 0 attached by 1.5.2 (no druidPartitionNum), partition 1
        // by 1.5.3 with the core count: the set is complete.
        let p0 = row(&format!("t_{D1}_{D2}_v2_0"), "t", D1, D2, "v2");
        let mut p1 = row(&format!("t_{D1}_{D2}_v2_1"), "t", D1, D2, "v2");
        p1.payload["druidPartitionNum"] = serde_json::json!(1);
        p1.payload["druidCorePartitions"] = serde_json::json!(2);
        let old = row("old", "t", D1, D2, "v1");
        let v = attached_visibility(&[p0.clone(), p1.clone(), old]);
        assert_eq!(v[&p0.id], TimelineVisibility::Full);
        assert_eq!(v[&p1.id], TimelineVisibility::Full);
        assert!(matches!(v["old"], TimelineVisibility::Overshadowed { .. }));
    }

    #[test]
    fn tombstoned_ranges_are_not_served() {
        let mut partly = row("partly", "t", D1, D3, "v1");
        partly.payload["hiddenByDruidTombstones"] = serde_json::json!([[ms(D1), ms(D2)]]);
        let mut fully = row("fully", "u", D1, D2, "v1");
        fully.payload["hiddenByDruidTombstones"] = serde_json::json!([[ms(D1), ms(D2)]]);
        let v = attached_visibility(&[partly, fully]);
        assert_eq!(
            v["partly"],
            TimelineVisibility::Partial(vec![(ms(D2), ms(D3))])
        );
        assert!(matches!(
            v["fully"],
            TimelineVisibility::Overshadowed { .. }
        ));
    }

    #[test]
    fn native_rows_neither_overshadow_nor_are_overshadowed() {
        let mut native = row("native", "t", D1, D2, "9999");
        native.payload = serde_json::json!({"loadSpec": {"type": "local"}});
        let rows = [row("attached", "t", D1, D2, "v1"), native];
        let v = attached_visibility(&rows);
        assert_eq!(v["attached"], TimelineVisibility::Full);
        assert!(!v.contains_key("native"));
    }
}
