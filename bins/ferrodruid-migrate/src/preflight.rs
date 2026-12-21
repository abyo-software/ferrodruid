// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Allowlist gate for `attach` / `import-druid-metadata` (1.5.3, plan (ii)).
//!
//! A migration reproduces Apache Druid's answers only for the layouts whose
//! Druid semantics are trivial: every row Druid serves, and no other.  A
//! data source is therefore ACCEPTED only when all of this is positively
//! verified, and every one of its segments is REJECTED otherwise (nothing is
//! written for it):
//!
//! * the discovery is complete — no `--max-segments` / S3 listing cap, no
//!   scan abort, no I/O error or skipped entry, no artifact or source row
//!   whose identity or payload cannot be read;
//! * the intervals parse and **do not overlap** (they may have different
//!   lengths), and every interval holds **exactly one version**, counting
//!   the incoming segments and those already in the target.  Versions may
//!   differ BETWEEN intervals (one load per day): Druid's timeline compares
//!   versions only where intervals overlap, so every segment is visible;
//! * every shard spec is **`numbered` or `hashed`** with one stated core
//!   partition count per interval, and the **core partition set is
//!   complete** (partitions `0..core`).  `numbered` with core count **0** is
//!   append-only data: Druid's `NumberedPartitionChunk` then reports every
//!   chunk as both start and end of its set, so the set is always complete
//!   and every partition is served (read in the 31.0.2 classes and checked
//!   on a server, also with a partition number missing);
//! * **no Druid tombstone**, and every source row is importable (supported
//!   loadSpec, consistent payload);
//! * a column has **one type in every segment that holds it**
//!   ([`ColumnTypes`]).  FerroDruid groups and compares a mixed LONG /
//!   DOUBLE / STRING column differently from Druid and answers HTTP 200
//!   (seen against 31.0.2: `GROUP BY` merged 1.5 into 1).  A column that
//!   some segments do not have, or that is all NULL in some, is fine;
//! * the target holds no other kind of row for the data source: only used
//!   rows this allowlist accepted earlier and the source still lists (no
//!   disabled / unused rows, no rows from before 1.5.3 or from FerroDruid's
//!   own ingestion).
//!
//! For `attach`, a file that is not a used segment is SKIPPED when used
//! segments of higher versions cover its whole interval
//! ([`Discovery::superseded`]): while those are used, Druid does not serve
//! it, whether or not it is marked used itself.  Any other unlisted file
//! rejects its data source: it may be dropped data, or data newer than the
//! list.
//!
//! Everything else — several versions of one interval, partial overwrites,
//! tombstones, range / single / linear / segment-lock shards, path-only
//! identities — is rejected, and the report ends with the steps of
//! [`HOW_TO_FIX`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use ferrodruid_metadata::MetadataStore;
use ferrodruid_metadata::timeline::is_attached_druid_row;

/// The pointer every rejection carries to [`HOW_TO_FIX`], which the report
/// prints once at its end.
pub(crate) const REMEDY: &str =
    "see \"How to fix a rejected data source\" at the end of this report";

/// The steps printed once at the end of a report with a rejected data source.
///
/// Every step was run against a real Apache Druid 31.0.2 (local deep
/// storage, PostgreSQL metadata) on 2026-12-19: a day overwritten, a day
/// partly overwritten by an hour, a day deleted (tombstone), a day marked
/// unused, range shards and a column with two types.  Replaced segments stay
/// used until the Coordinator marks them unused.  Do not add a step that was
/// not tried.
pub(crate) const HOW_TO_FIX: &str = r#"How to fix a rejected data source
(tried with Apache Druid 31.0.2, local deep storage and a PostgreSQL metadata
store; not tried with other Druid versions or with S3)

A. The reason says an artifact "is not a used segment in --druid-segments"
   (attach only). First rule out a wrong list: an old list, or a list without
   this data source, gives the same reason. Fetch the list again, pass
   --datasource <ds>, and run attach again. (Files of replaced segments are
   no problem: attach skips them when newer used segments cover them.) If the
   reason stays, the file belongs to a segment that was dropped. Either
   - run `ferrodruid-migrate import-druid-metadata` instead: it reads the used
     segments from Druid's metadata database (PostgreSQL, MySQL or SQLite, not
     Derby), ignores the files of unused segments, and deletes nothing; or
   - delete the unused segments with a Druid kill task.
     THIS DELETES DATA FOR GOOD. Back up the deep storage and the metadata
     database first. The task removes the files and the metadata of every
     UNUSED segment of the data source inside the interval. That includes
     segments that a drop rule or an operator disabled and that could still
     be enabled again. Segments in use are not touched. First list what the
     task will delete (Coordinator API; here "_" separates start and end):
       GET /druid/coordinator/v1/metadata/datasources/<ds>/unusedSegments?interval=<start>_<end>
     The segment of the reason must be in that list, and nothing you want to
     keep: only segments whose whole interval lies inside <start>/<end> are
     deleted. Then run the task, and run attach again:
       POST /druid/indexer/v1/task
       {"type": "kill", "dataSource": "<ds>", "interval": "<start>/<end>"}

B. The reason names several versions of one interval, overlapping intervals, a
   tombstone, a shard spec type or core partitions. If an interval was
   overwritten or compacted a short time ago, first only wait: Druid marks the
   replaced segments unused later (by default not in the first 15 minutes
   after the Coordinator started). Fetch the --druid-segments list again and
   repeat the run. If the reason stays, stop ingestion into the data source:
   1. Note the versions this Druid SQL query returns now:
        SELECT DISTINCT "version" FROM sys.segments
        WHERE datasource = '<ds>' AND is_published = 1
      Then run one compact task in Druid over the whole time range of the data
      source (MONTH is an example; <start> and <end> must lie on its
      boundaries). It rewrites the data source with that granularity:
        POST /druid/indexer/v1/task
        {"type": "compact", "dataSource": "<ds>",
         "ioConfig": {"type": "compact", "inputSpec":
           {"type": "interval", "interval": "<start>/<end>"}},
         "granularitySpec": {"segmentGranularity": "MONTH"}}
   2. Wait until the task status is SUCCESS
        GET /druid/indexer/v1/task/<task id>/status
      and then until the query of step 1 returns none of the versions you
      noted. If the task fails or some of them stay, look for tombstones that
      no new segment covers:
        SELECT "start", "end", "version" FROM sys.segments
        WHERE datasource = '<ds>' AND is_published = 1
          AND is_overshadowed = 0
          AND "shard_spec" LIKE '%"type":"tombstone"%'
      No row: keep waiting (after a failed task, read its log). A row: no data
      was written for that interval; repeat step 1 with a segmentGranularity
      so coarse that every interval in the range holds data.
   3. Fetch the --druid-segments list again (attach), then run the command
      again.

C. The reason says a column is of one type in one segment and of another type
   in another. The way out is to rewrite the data source in Druid with one
   type for that column. THIS CHANGES THE DATA IN DRUID: back up the deep
   storage and the metadata database first, and choose a type that holds
   every value. For LONG, FLOAT, DOUBLE and STRING columns VARCHAR does. (If
   one of the types is COMPLEX, do not cast: ingest that column again from the
   original data.) A cast to BIGINT or DOUBLE loses text that is
   not a number, BIGINT loses fractions, and DOUBLE rounds whole numbers
   beyond 2^53 (long ids). Compare a SELECT with the cast against the old
   values before you write. Stop ingestion, then name every column (DAY is an
   example):
     REPLACE INTO "<ds>" OVERWRITE ALL
     SELECT "__time", CAST("<column>" AS <type>) AS "<column>", <all others>
     FROM "<ds>" PARTITIONED BY DAY
   Then do steps 2 and 3 of B (note the versions before the rewrite). If the
   reason says "unreadable (dropped)", a cast does not help: leave
   --allow-unreadable-columns out to see which encoding cannot be read.

D. Any other reason (an incomplete discovery, a file or row that cannot be
   read, segments already in the target, no --druid-segments list): the steps
   above do not help. Fix what the reason names."#;

/// The shard types the allowlist accepts.
pub(crate) const ACCEPTED_SHARDS: [&str; 2] = ["numbered", "hashed"];

/// The payload key recording the verified shard type of an attached row.
pub(crate) const SHARD_TYPE_KEY: &str = "druidShardType";

/// One segment this run would write, as discovered.
pub(crate) struct Candidate {
    /// The structured identity: the key to use across data sources.
    pub(crate) ident: crate::attach::SegmentIdent,
    /// The joined id (for messages and the store; NOT injective).
    pub(crate) id: String,
    pub(crate) data_source: String,
    pub(crate) start: String,
    pub(crate) end: String,
    pub(crate) version: String,
    pub(crate) partition: Option<String>,
    pub(crate) shard: Option<crate::assess::ShardInfo>,
}

/// What the discovery established, for the gate.
#[derive(Default)]
pub(crate) struct Discovery {
    pub(crate) candidates: Vec<Candidate>,
    /// Data sources a discovery problem already rejects (first reason).
    pub(crate) blocked: BTreeMap<String, String>,
    /// The discovery itself is incomplete: every data source is rejected.
    pub(crate) incomplete: Option<String>,
    /// Artifacts Druid no longer serves, not migrated: used segments of
    /// higher versions cover their whole interval (`attach` only).
    pub(crate) superseded: HashSet<crate::attach::SegmentIdent>,
}

impl Discovery {
    pub(crate) fn block(&mut self, data_source: &str, reason: String) {
        self.blocked
            .entry(data_source.to_string())
            .or_insert(reason);
    }

    pub(crate) fn mark_incomplete(&mut self, reason: String) {
        self.incomplete.get_or_insert(reason);
    }
}

fn millis(s: &str) -> Option<i64> {
    crate::attach::parse_iso_instant_millis(s)
}

/// One verified segment (incoming or stored).
struct Entry {
    start: i64,
    end: i64,
    version: String,
    partition: u64,
    core: u64,
}

fn check_shard(
    kind: Option<&str>,
    partition: Option<&str>,
    core: Option<i64>,
) -> Result<(u64, u64), String> {
    let kind = kind.ok_or_else(|| {
        "no Druid shard spec is known for it (a path-only identity: Druid's deep storage \
         carries no descriptor.json)"
            .to_string()
    })?;
    if !ACCEPTED_SHARDS.contains(&kind) {
        return Err(format!(
            "its shard spec type is {kind:?} (only numbered and hashed shard specs are accepted)"
        ));
    }
    // Core count 0 is append-only data, which only `numbered` can state.
    let core = core
        .filter(|c| *c > 0 || (*c == 0 && kind == "numbered"))
        .and_then(|c| u64::try_from(c).ok())
        .ok_or_else(|| "its shard spec states no core partition count".to_string())?;
    let partition = partition
        .and_then(|p| p.parse::<u64>().ok())
        .filter(|p| *p < 32_768)
        .ok_or_else(|| {
            format!("its partition number {partition:?} is not a root partition (0..32767)")
        })?;
    Ok((partition, core))
}

/// The rejected data sources with their reasons (empty: all accepted).
pub(crate) async fn rejected(
    store: Option<&MetadataStore>,
    discovery: &Discovery,
) -> BTreeMap<String, String> {
    let mut data_sources: BTreeSet<&str> = discovery
        .candidates
        .iter()
        .map(|c| c.data_source.as_str())
        .collect();
    data_sources.extend(discovery.blocked.keys().map(String::as_str));
    let mut out = BTreeMap::new();
    for ds in data_sources {
        if let Err(reason) = verdict(store, discovery, ds).await {
            out.insert(ds.to_string(), reason);
        }
    }
    out
}

async fn verdict(
    store: Option<&MetadataStore>,
    discovery: &Discovery,
    ds: &str,
) -> Result<(), String> {
    if let Some(reason) = &discovery.incomplete {
        return Err(format!("the discovery is incomplete: {reason}"));
    }
    if let Some(reason) = discovery.blocked.get(ds) {
        return Err(reason.clone());
    }
    // The incoming segments, keyed by their LOGICAL identity (epoch
    // millis, so equivalent interval spellings meet): one segment per key.
    let mut entries: HashMap<(i64, i64, String, u64), (String, Entry)> = HashMap::new();
    for c in discovery.candidates.iter().filter(|c| c.data_source == ds) {
        let (partition, core) = check_shard(
            c.shard.as_ref().map(|s| s.kind.as_str()),
            c.partition.as_deref(),
            c.shard.as_ref().and_then(|s| s.core),
        )
        .map_err(|e| format!("segment {}: {e}", c.id))?;
        let (Some(start), Some(end)) = (millis(&c.start), millis(&c.end)) else {
            return Err(format!(
                "segment {} has an interval that cannot be parsed ({}/{}; e.g. Druid's ALL \
                 interval)",
                c.id, c.start, c.end
            ));
        };
        if start >= end {
            return Err(format!(
                "segment {} has an empty or inverted interval",
                c.id
            ));
        }
        let key = (start, end, c.version.clone(), partition);
        if let Some((other, _)) = entries.get(&key) {
            return Err(format!(
                "two artifacts / rows claim one segment ({other} and {})",
                c.id
            ));
        }
        entries.insert(
            key,
            (
                c.id.clone(),
                Entry {
                    start,
                    end,
                    version: c.version.clone(),
                    partition,
                    core,
                },
            ),
        );
    }
    // The target's rows of the data source: each must be one of the
    // incoming segments (same logical identity, id and layout) — a stored
    // row the source no longer lists may be one Druid no longer serves.
    if let Some(store) = store {
        let rows = store
            .get_segments_of(ds)
            .await
            .map_err(|e| format!("the target's segments of {ds} could not be read ({e})"))?;
        for row in rows {
            let id = &row.id;
            if !row.used {
                return Err(format!(
                    "the target already holds an unused (disabled or dropped) segment of it \
                     ({id})"
                ));
            }
            if !is_attached_druid_row(&row) {
                return Err(format!(
                    "the target already holds a segment of it that was not attached from \
                     Druid ({id})"
                ));
            }
            let p = &row.payload;
            let partition = p
                .get("druidPartitionNum")
                .and_then(serde_json::Value::as_u64)
                .map(|n| n.to_string());
            let (partition, core) = check_shard(
                p.get(SHARD_TYPE_KEY).and_then(serde_json::Value::as_str),
                partition.as_deref(),
                p.get("druidCorePartitions")
                    .and_then(serde_json::Value::as_i64),
            )
            .map_err(|e| {
                format!(
                    "the target already holds a segment of it whose layout was not verified \
                     by a 1.5.3 migration ({id}: {e})"
                )
            })?;
            let (Some(start), Some(end)) = (millis(&row.start), millis(&row.end)) else {
                return Err(format!(
                    "the target holds a segment of it with an unparseable interval ({id})"
                ));
            };
            match entries.get(&(start, end, row.version.clone(), partition)) {
                Some((incoming_id, e)) if incoming_id == id && e.core == core => {}
                _ => {
                    return Err(format!(
                        "the target already holds segment {id}, which this run's source does \
                         not list as it is (Druid may no longer serve it)"
                    ));
                }
            }
        }
    }
    let entries: HashMap<String, Entry> = entries.into_values().collect();
    // Per interval: its versions, core counts and partitions.
    type Group<'e> = (BTreeSet<&'e str>, BTreeSet<u64>, BTreeSet<u64>);
    let mut groups: BTreeMap<(i64, i64), Group<'_>> = BTreeMap::new();
    for e in entries.values() {
        let g = groups.entry((e.start, e.end)).or_default();
        g.0.insert(&e.version);
        g.1.insert(e.core);
        g.2.insert(e.partition);
    }
    let mut prev_end: Option<i64> = None;
    for ((start, end), (versions, cores, parts)) in &groups {
        if prev_end.is_some_and(|p| p > *start) {
            return Err("it holds overlapping intervals of different extent".to_string());
        }
        prev_end = Some(prev_end.map_or(*end, |p| p.max(*end)));
        let iv = format!(
            "{}/{}",
            crate::attach::iso_millis(*start),
            crate::attach::iso_millis(*end)
        );
        if versions.len() != 1 {
            let mut shown: Vec<&str> = versions.iter().copied().take(3).collect();
            if versions.len() > 3 {
                shown.push("…");
            }
            return Err(format!(
                "interval {iv} holds {} versions ({}) — an overwrite whose served rows a \
                 migration cannot verify",
                versions.len(),
                shown.join(", ")
            ));
        }
        if cores.len() != 1 {
            return Err(format!(
                "the shard specs of interval {iv} disagree on the core partition count"
            ));
        }
        let core = cores.iter().next().copied().unwrap_or(0);
        if let Some(missing) = (0..core).find(|p| !parts.contains(p)) {
            return Err(format!(
                "the core partition set of interval {iv} is incomplete (partition {missing} \
                 of {core} is missing)"
            ));
        }
    }
    Ok(())
}

/// The per-segment rejection reason of a data source.
pub(crate) fn rejection(data_source: &str, reason: &str) -> String {
    format!(
        "data source {data_source} is not in the layout a migration can verify: {reason} — \
         {REMEDY}"
    )
}

/// One segment of Druid's used-segment list (`attach --druid-segments`).
pub(crate) struct UsedSegment {
    data_source: String,
    start: String,
    end: String,
    version: String,
    partition: Option<u64>,
    shard: crate::assess::ShardInfo,
    tombstone: bool,
}

/// A `--druid-segments` entry, or why it cannot be used (with its data
/// source when known).
pub(crate) type UsedEntry = Result<UsedSegment, (Option<String>, String)>;

/// The size cap of a `--druid-segments` file.
const MAX_USED_SEGMENTS_BYTES: u64 = 1 << 30;

/// Read a `--druid-segments` file: one or more JSON arrays of Druid
/// segments (the Coordinator's `.../segments?full` answer; elements of the
/// `includeOvershadowedStatus` form, `{"dataSegment": ..}`, are unwrapped).
/// Each entry is a segment, or why it cannot be used (with its data source
/// when known).
pub(crate) fn read_used_segments(path: &std::path::Path) -> Result<Vec<UsedEntry>, String> {
    let meta =
        std::fs::metadata(path).map_err(|e| format!("--druid-segments {}: {e}", path.display()))?;
    if meta.len() > MAX_USED_SEGMENTS_BYTES {
        return Err(format!(
            "--druid-segments {} is larger than {MAX_USED_SEGMENTS_BYTES} bytes",
            path.display()
        ));
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("--druid-segments {}: {e}", path.display()))?;
    let mut out = Vec::new();
    for value in serde_json::Deserializer::from_str(&text).into_iter::<serde_json::Value>() {
        let value =
            value.map_err(|e| format!("--druid-segments {} is not JSON: {e}", path.display()))?;
        let serde_json::Value::Array(items) = value else {
            return Err(format!(
                "--druid-segments {} must hold JSON arrays of segments",
                path.display()
            ));
        };
        for item in items {
            out.push(used_segment(&item));
        }
    }
    Ok(out)
}

fn used_segment(item: &serde_json::Value) -> UsedEntry {
    let seg = item.get("dataSegment").unwrap_or(item);
    let ds = seg
        .get("dataSource")
        .and_then(serde_json::Value::as_str)
        .filter(|d| !d.is_empty())
        .ok_or_else(|| (None, "a listed segment has no dataSource".to_string()))?
        .to_string();
    let err = |r: &str| (Some(ds.clone()), format!("a listed segment of it {r}"));
    if item
        .get("overshadowed")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
    {
        return Err(err("is overshadowed"));
    }
    let interval = seg
        .get("interval")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| err("has no interval"))?;
    let (start, end) = interval
        .split_once('/')
        .ok_or_else(|| err("has an interval that is not start/end"))?;
    let version = seg
        .get("version")
        .and_then(serde_json::Value::as_str)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| err("has no version"))?;
    let spec = seg.get("shardSpec");
    let kind = spec
        .and_then(|s| s.get("type"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("<absent>");
    let load_type = seg
        .pointer("/loadSpec/type")
        .and_then(serde_json::Value::as_str);
    Ok(UsedSegment {
        data_source: ds.clone(),
        start: start.to_string(),
        end: end.to_string(),
        version: version.to_string(),
        partition: spec
            .and_then(|s| s.get("partitionNum").or_else(|| s.get("partitionId")))
            .and_then(serde_json::Value::as_u64),
        shard: crate::assess::ShardInfo {
            kind: kind.to_string(),
            core: spec
                .and_then(|s| s.get("partitions"))
                .and_then(serde_json::Value::as_i64),
        },
        tombstone: kind == "tombstone" || load_type == Some("tombstone"),
    })
}

/// Match the discovered artifacts against Druid's used-segment list: every
/// artifact must be a listed segment (it takes the listed shard spec),
/// every listed segment of a data source with artifacts must have one, and
/// a listed tombstone or unusable entry rejects its data source.
pub(crate) fn match_used_segments(
    discovery: &mut Discovery,
    used: &[UsedEntry],
    filter: Option<&str>,
) {
    type Key = (i64, i64, String, u64);
    let mut listed: HashMap<(String, Key), (&UsedSegment, bool)> = HashMap::new();
    for entry in used {
        match entry {
            Err((None, reason)) => discovery.mark_incomplete(format!("--druid-segments: {reason}")),
            Err((Some(ds), reason)) => {
                if filter.is_none_or(|f| f == ds) {
                    discovery.block(ds, reason.clone());
                }
            }
            Ok(u) => {
                if filter.is_some_and(|f| f != u.data_source) {
                    continue;
                }
                let ds = &u.data_source;
                if u.tombstone {
                    discovery.block(
                        ds,
                        "it holds a Druid tombstone (--druid-segments)".to_string(),
                    );
                    continue;
                }
                let (Some(s), Some(e), Some(p)) = (millis(&u.start), millis(&u.end), u.partition)
                else {
                    discovery.block(
                        ds,
                        format!(
                            "a listed segment {}/{} {} has an interval or partition that cannot \
                             be parsed (e.g. Druid's ALL interval)",
                            u.start, u.end, u.version
                        ),
                    );
                    continue;
                };
                if listed
                    .insert((ds.clone(), (s, e, u.version.clone(), p)), (u, false))
                    .is_some()
                {
                    discovery.block(
                        ds,
                        "a segment is listed twice in --druid-segments".to_string(),
                    );
                }
            }
        }
    }
    let mut spans: HashMap<String, BTreeSet<(i64, i64, String)>> = HashMap::new();
    for (ds, (s, e, version, _)) in listed.keys() {
        spans
            .entry(ds.clone())
            .or_default()
            .insert((*s, *e, version.clone()));
    }
    let covers: HashMap<String, Coverage> = spans
        .into_iter()
        .map(|(ds, spans)| (ds, Coverage::new(spans)))
        .collect();
    let mut blocks: Vec<(String, String)> = Vec::new();
    for c in &mut discovery.candidates {
        let key = match (
            millis(&c.start),
            millis(&c.end),
            c.partition.as_deref().and_then(|p| p.parse::<u64>().ok()),
        ) {
            (Some(s), Some(e), Some(p)) => (s, e, c.version.clone(), p),
            _ => continue,
        };
        let span = (key.0, key.1);
        match listed.get_mut(&(c.data_source.clone(), key)) {
            Some((u, matched)) => {
                c.shard = Some(u.shard.clone());
                *matched = true;
            }
            None if covers
                .get(&c.data_source)
                .is_some_and(|used| used.supersedes(span, &c.version)) =>
            {
                discovery.superseded.insert(c.ident.clone());
            }
            None => blocks.push((
                c.data_source.clone(),
                format!(
                    "the artifact of segment {} is not a used segment in --druid-segments, and \
                     no newer used segments cover its whole interval (Druid keeps the files of \
                     dropped segments until a kill task)",
                    c.id
                ),
            )),
        }
    }
    // Taken before the superseded artifacts leave the candidates: a data
    // source with only old files must still miss its listed segments.
    let with_artifacts: BTreeSet<String> = discovery
        .candidates
        .iter()
        .map(|c| c.data_source.clone())
        .collect();
    let skipped = &discovery.superseded;
    discovery.candidates.retain(|c| !skipped.contains(&c.ident));
    for ((ds, (_, _, version, p)), (u, matched)) in &listed {
        if !matched && with_artifacts.contains(ds) {
            blocks.push((
                ds.clone(),
                format!(
                    "the used segment {}/{} {version} partition {p} has no artifact in the tree",
                    u.start, u.end
                ),
            ));
        }
    }
    blocks.sort();
    for (ds, reason) in blocks {
        discovery.block(&ds, reason);
    }
}

/// The distinct (start, end, version) of the used segments of one data
/// source, sorted, with the highest end up to each of them.
struct Coverage {
    spans: Vec<(i64, i64, String)>,
    max_end: Vec<i64>,
}

impl Coverage {
    fn new(spans: BTreeSet<(i64, i64, String)>) -> Self {
        let spans: Vec<_> = spans.into_iter().collect();
        let mut high = i64::MIN;
        let max_end = spans
            .iter()
            .map(|(_, e, _)| {
                high = high.max(*e);
                high
            })
            .collect();
        Self { spans, max_end }
    }

    /// Whether used segments of versions HIGHER than `version` together
    /// cover the whole interval.  Druid compares versions as Java strings
    /// (UTF-16); for ASCII that is Rust's order, and anything else is not
    /// judged.
    fn supersedes(&self, (start, end): (i64, i64), version: &str) -> bool {
        if start >= end || !version.is_ascii() {
            return false;
        }
        // Everything before `from` ends at or before `start`.
        let from = self.max_end.partition_point(|e| *e <= start);
        let mut covered = start;
        for (s, e, v) in &self.spans[from..] {
            if *s > covered {
                break;
            }
            if v.is_ascii() && v.as_str() > version {
                covered = covered.max(*e);
            }
            if covered >= end {
                return true;
            }
        }
        false
    }
}

/// The columns of one segment with their types.
pub(crate) type SegmentColumns = Vec<(String, String)>;

/// The reason of a column-type conflict between segments (dry pass).
pub(crate) fn mixed_types(conflict: &str) -> String {
    format!("{conflict} — FerroDruid answers queries on such a column differently from Druid")
}

/// The reason of a column-type conflict that only the second pass saw.
/// `failure` is what already failed for the segment, `uploaded` whether its
/// blob was written.
pub(crate) fn source_changed(conflict: &str, failure: Option<&str>, uploaded: bool) -> String {
    let mut reason = format!(
        "a source file changed while this command ran ({conflict}); keep the source unchanged \
         and run the command again"
    );
    if let Some(failure) = failure {
        reason = format!("{failure}; also, {reason}");
    }
    if uploaded {
        reason.push_str(" (its blob is an orphan the reload ignores)");
    }
    reason
}

/// The type name of a column the lenient reader dropped.
const DROPPED: &str = "unreadable (dropped)";

/// The column types of an opened segment, dropped columns included.
pub(crate) fn segment_columns(
    segment: &ferrodruid_segment::segment::SegmentData,
    dropped: &[String],
) -> SegmentColumns {
    use ferrodruid_segment::column::ColumnData;
    let mut out: SegmentColumns = dropped
        .iter()
        .map(|c| (c.clone(), DROPPED.to_string()))
        .collect();
    for (name, column) in &segment.columns {
        if dropped.contains(name) {
            continue;
        }
        let kind = match column {
            ColumnData::Long(_) | ColumnData::LongNullable(_, _) => "LONG",
            ColumnData::Float(_) => "FLOAT",
            ColumnData::Double(_) => "DOUBLE",
            ColumnData::String(_) | ColumnData::StringMulti(_) => "STRING",
            ColumnData::Complex(_) => "COMPLEX",
            ColumnData::ComplexTheta(_) => "COMPLEX<thetaSketch>",
            ColumnData::ComplexHyperUnique(_) => "COMPLEX<hyperUnique>",
        };
        out.push((name.clone(), kind.to_string()));
    }
    out
}

/// The type of every column of every data source seen so far, with the
/// segment that showed it first.
#[derive(Default)]
pub(crate) struct ColumnTypes(HashMap<(String, String), (String, String)>);

impl ColumnTypes {
    /// Record one segment and release its column list; `Err` when a column
    /// has another type than in an earlier segment of the data source.
    ///
    /// Both passes call it on the same value: the second pass reads every
    /// artifact again, so there an `Err` means that a file changed while the
    /// command ran (see [`source_changed`]).
    pub(crate) fn take(
        &mut self,
        data_source: &str,
        id: &str,
        columns: &mut SegmentColumns,
    ) -> Result<(), String> {
        let mut columns = std::mem::take(columns);
        columns.sort();
        for (column, kind) in columns {
            let (first, first_id) = self
                .0
                .entry((data_source.to_string(), column.clone()))
                .or_insert_with(|| (kind.clone(), id.to_string()));
            if *first != kind {
                return Err(format!(
                    "column {column:?} is {first} in segment {first_id} and {kind} in segment \
                     {id}"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_needs_higher_versions_over_the_whole_interval() {
        let used = |spans: &[(i64, i64, &str)]| {
            Coverage::new(
                spans
                    .iter()
                    .map(|(s, e, v)| (*s, *e, (*v).to_string()))
                    .collect(),
            )
        };
        let days = used(&[
            (0, 10, "v3"),
            (10, 20, "v2"),
            (20, 30, "v3"),
            (40, 50, "v3"),
        ]);
        assert!(days.supersedes((0, 10), "v2"));
        assert!(days.supersedes((0, 30), "v1"));
        assert!(days.supersedes((22, 28), "v2"));
        assert!(!days.supersedes((0, 30), "v2"), "the middle is not newer");
        assert!(!days.supersedes((0, 10), "v3"), "same version");
        assert!(!days.supersedes((20, 50), "v1"), "a hole at 30..40");
        assert!(!days.supersedes((40, 60), "v1"), "nothing after 50");
        assert!(!days.supersedes((30, 40), "v1"), "only neighbours");
        assert!(!days.supersedes((0, 10), "\u{e9}"), "not ASCII");
        assert!(!days.supersedes((10, 10), "v1"), "empty");
        // A long segment first must not hide behind a short one after it.
        let nested = used(&[(0, 100, "v2"), (10, 20, "v1")]);
        assert!(nested.supersedes((50, 60), "v1"));
        assert!(!used(&[]).supersedes((0, 1), "v1"));
    }

    #[test]
    fn a_changed_source_keeps_the_other_facts() {
        let plain = source_changed("C", None, false);
        assert!(plain.contains("changed while this command ran (C)"));
        assert!(!plain.contains("orphan"));
        assert!(source_changed("C", None, true).contains("its blob is an orphan"));
        assert!(source_changed("C", Some("disk full"), false).starts_with("disk full; also, a"));
    }

    /// The real pass reads the artifacts again: a type that changed since
    /// the dry pass is found, and the column list is released.
    #[test]
    fn column_types_hold_across_both_passes() {
        let column = |kind: &str| vec![("v".to_string(), kind.to_string())];
        let mut types = ColumnTypes::default();
        for id in ["a", "b", "a"] {
            let mut columns = column("LONG");
            assert_eq!(types.take("ds", id, &mut columns), Ok(()));
            assert!(columns.is_empty());
        }
        let err = types
            .take("ds", "b", &mut column("DOUBLE"))
            .expect_err("changed");
        assert!(err.contains("LONG") && err.contains("DOUBLE"), "{err}");
        assert_eq!(types.take("other", "b", &mut column("DOUBLE")), Ok(()));
    }
}
