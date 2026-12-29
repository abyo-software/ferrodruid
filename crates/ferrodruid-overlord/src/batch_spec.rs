// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! The parts of a native-batch spec that decide WHICH values end up in the
//! segment: `granularitySpec`, dimension discovery, `flattenSpec`,
//! `metricsSpec` and the parse-exception limit.
//!
//! Each option is either applied as Druid applies it (measured on Druid
//! 31.0.2) or refused by name, with a way around it. Nothing is ignored: an
//! ignored option here means values that silently go missing.
//! [`validate_batch_task_spec`] needs no input data, so the REST layer can
//! answer 400 before a task exists.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use ferrodruid_common::{DruidError, Result};
use ferrodruid_ingest_batch::{DimensionSchema, parse_dimension_entries};
use serde_json::Value;

use super::{
    SegmentGranularity, parse_iso_interval, parse_segment_granularity, replace_scope,
    segment_granularity_from_name, segment_granularity_from_period,
};
use crate::replace_plan::TimeRanges;

/// Check the value-deciding options of an `index` / `index_parallel` task
/// spec without reading its input.
///
/// Other task types are refused: nothing runs them, and the task would wait
/// forever. So is a spec without a `dataSchema`.
///
/// # Errors
///
/// [`DruidError::Ingestion`] naming the option that would lose or change
/// values, and what to use instead.
pub fn validate_batch_task_spec(spec: &Value) -> Result<()> {
    match spec.get("type").and_then(Value::as_str) {
        Some("index" | "index_parallel") => {}
        Some(other) => {
            return refuse(format!(
                "task type '{other}' is not supported (supported: index, index_parallel); \
                 to rewrite data, run an index_parallel task over the interval"
            ));
        }
        None => return refuse("the task has no 'type' (supported: index, index_parallel)"),
    }
    let inner = spec.get("spec").unwrap_or(spec);
    if get(inner, "dataSchema").is_none() || get(inner, "ioConfig").is_none() {
        return refuse("the task needs spec.dataSchema and spec.ioConfig");
    }
    BatchOptions::parse(inner).map(|_| ())
}

/// The checks of a batch spec for a streaming one: options that decide which
/// rows and values are stored, and that streaming ingestion does not apply.
pub(crate) fn check_streaming_spec(inner: &Value) -> Result<()> {
    let null = Value::Null;
    let data_schema = inner.get("dataSchema").unwrap_or(&null);
    let io_config = inner.get("ioConfig").unwrap_or(&null);
    let tuning = inner.get("tuningConfig").unwrap_or(&null);
    DimensionOptions::parse(data_schema, check_metrics(data_schema)?)?;
    let d = data_schema.get("dimensionsSpec").unwrap_or(&null);
    if get_bool(d, "dimensionsSpec", "includeAllDimensions")?.unwrap_or(false) {
        return refuse(
            "dimensionsSpec.includeAllDimensions is not supported by streaming ingestion; list \
             the dimensions",
        );
    }
    if data_schema
        .pointer("/granularitySpec/intervals")
        .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return refuse(
            "granularitySpec.intervals is not supported by streaming ingestion: rows outside of \
             them would be stored",
        );
    }
    // Not applied, one segment can span several buckets, but a name that Druid
    // does not know is a mistake.
    if let Some(name) = data_schema
        .pointer("/granularitySpec/segmentGranularity")
        .and_then(Value::as_str)
    {
        super::segment_granularity_from_name(name)?;
    }
    if data_schema
        .pointer("/timestampSpec/missingValue")
        .is_some_and(|v| !v.is_null())
    {
        return refuse("timestampSpec.missingValue is not supported by streaming ingestion");
    }
    for key in [
        "lateMessageRejectionPeriod",
        "lateMessageRejectionStartDateTime",
        "earlyMessageRejectionPeriod",
    ] {
        if get(io_config, key).is_some() {
            return refuse(format!(
                "ioConfig.{key} is not supported: the rows it rejects would be stored"
            ));
        }
    }
    if parse_exception_limit(tuning)?.is_some() {
        return refuse(
            "tuningConfig.maxParseExceptions / reportParseExceptions are not supported by \
             streaming ingestion, which skips unreadable records and counts them",
        );
    }
    Ok(())
}

/// Whether a spec asks for an append, and the time that its task can write or
/// replace at most: `granularitySpec.intervals`, if the spec has them.
pub(crate) fn declared(inner: &Value) -> (bool, Option<TimeRanges>) {
    let null = Value::Null;
    let data_schema = inner.get("dataSchema").unwrap_or(&null);
    let io_config = inner.get("ioConfig").unwrap_or(&null);
    let append = get(io_config, "appendToExisting") == Some(&Value::Bool(true));
    let time = TimeOptions::parse(data_schema, io_config);
    (append, time.ok().and_then(|time| time.intervals))
}

fn refuse<T>(msg: impl Into<String>) -> Result<T> {
    Err(DruidError::Ingestion(msg.into()))
}

/// `null` counts as absent, as everywhere in Druid's JSON.
fn get<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key).filter(|x| !x.is_null())
}

fn get_bool(v: &Value, section: &str, key: &str) -> Result<Option<bool>> {
    match get(v, key) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(other) => refuse(format!("{section}.{key} must be a boolean, got: {other}")),
    }
}

/// The value-deciding options of one batch spec.
#[derive(Debug)]
pub(crate) struct BatchOptions {
    pub(crate) time: TimeOptions,
    pub(crate) dimensions: DimensionOptions,
    pub(crate) flatten: Option<Flatten>,
    /// Rows with an unparseable number the task tolerates (`None`: any
    /// number, Druid's default).
    pub(crate) max_parse_exceptions: Option<usize>,
}

impl BatchOptions {
    /// `inner` is the object that holds `dataSchema` / `ioConfig`.
    pub(crate) fn parse(inner: &Value) -> Result<Self> {
        let data_schema = inner.get("dataSchema").unwrap_or(&Value::Null);
        let io_config = inner.get("ioConfig").unwrap_or(&Value::Null);
        let tuning = inner.get("tuningConfig").unwrap_or(&Value::Null);
        let metrics = check_metrics(data_schema)?;
        Ok(Self {
            time: TimeOptions::parse(data_schema, io_config)?,
            dimensions: DimensionOptions::parse(data_schema, metrics)?,
            flatten: Flatten::parse(io_config)?,
            max_parse_exceptions: parse_exception_limit(tuning)?,
        })
    }
}

// ---------------------------------------------------------------------------
// granularitySpec + dropExisting
// ---------------------------------------------------------------------------

/// More segments than this are refused instead of written by one task.  Every
/// segment has files and a metadata row of its own.
pub(crate) const MAX_SEGMENTS_PER_TASK: usize = 10_000;

/// What the columns of a task's segments take in memory for being there: every
/// segment has each of them, with its name, whether or not it has a value for
/// it. A few rows can ask for gigabytes of that.
#[derive(Debug, Default)]
pub(crate) struct ColumnBudget {
    bytes: usize,
}

impl ColumnBudget {
    /// Count the copies of the names of the datasource and the task that
    /// `segments` more segments have, in their ids and rows.
    ///
    /// # Errors
    ///
    /// As [`Self::take`].
    pub(crate) fn take_names(
        &mut self,
        segments: usize,
        data_source: &str,
        task_id: &str,
    ) -> Result<()> {
        let names = 16 * data_source.len() + 8 * task_id.len();
        let bytes = segments.saturating_mul(names);
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes > Self::MAX_BYTES {
            return refuse(format!(
                "the task would write {segments} segments, too many to hold in memory with a \
                 datasource name of {} bytes and a task id of {}; use a coarser \
                 segmentGranularity",
                data_source.len(),
                task_id.len()
            ));
        }
        Ok(())
    }

    const MAX_BYTES: usize = 4 << 30;

    /// Count `segments` more segments with `columns`.
    ///
    /// # Errors
    ///
    /// The segments so far would take gigabytes for their columns alone.
    pub(crate) fn take<'a>(
        &mut self,
        segments: usize,
        columns: impl IntoIterator<Item = &'a String>,
    ) -> Result<()> {
        // The name is in a list of names and in the map of columns.
        let (count, row) = columns.into_iter().fold((0, 0), |(n, bytes), name| {
            (n + 1, bytes + 512 + 2 * name.len())
        });
        self.bytes = self.bytes.saturating_add(segments.saturating_mul(row));
        if self.bytes > Self::MAX_BYTES {
            return refuse(format!(
                "the task would write {segments} segments with {count} columns each, too many to \
                 hold in memory; use a coarser segmentGranularity, or list fewer dimensions and \
                 metrics"
            ));
        }
        Ok(())
    }
}

/// The rows of one new segment, see [`TimeOptions::split_into_segments`].
#[derive(Debug)]
pub(crate) struct SegmentRows {
    pub(crate) start: i64,
    pub(crate) end: i64,
    pub(crate) rows: Vec<(i64, Value)>,
    bucket_end: i64,
    ends_with_rows: bool,
}

/// How row timestamps are filtered, truncated and bucketed.
#[derive(Debug)]
pub(crate) struct TimeOptions {
    pub(crate) rollup: bool,
    /// `None`: keep the millisecond (`queryGranularity: none`).
    pub(crate) query: Option<SegmentGranularity>,
    /// `None` only for an append whose granularity FerroDruid does not know
    /// and does not need.
    pub(crate) segment: Option<SegmentGranularity>,
    /// `granularitySpec.intervals` widened to whole segment buckets, which
    /// is the extent Druid filters and replaces by.
    intervals: Option<TimeRanges>,
    drop_existing: bool,
}

impl TimeOptions {
    fn parse(data_schema: &Value, io_config: &Value) -> Result<Self> {
        let null = Value::Null;
        let g = data_schema.get("granularitySpec").unwrap_or(&null);
        // Druid reads any other type as uniform.
        if get(g, "type").and_then(Value::as_str) == Some("arbitrary") {
            return refuse(
                "granularitySpec.type arbitrary is not supported; use uniform with a \
                 segmentGranularity whose buckets have the edges of the intervals",
            );
        }
        let rollup = get_bool(g, "granularitySpec", "rollup")?.unwrap_or(true);
        let append = get_bool(io_config, "ioConfig", "appendToExisting")?.unwrap_or(false);
        let drop_existing = get_bool(io_config, "ioConfig", "dropExisting")?.unwrap_or(false);
        let query = match get(g, "queryGranularity") {
            None => None,
            Some(v) => parse_query_granularity(v)?,
        };
        let raw_intervals = match get(g, "intervals") {
            None => &[][..],
            Some(Value::Array(a)) => a.as_slice(),
            Some(other) => {
                return refuse(format!(
                    "granularitySpec.intervals must be an array of \"start/end\" strings, \
                     got: {other}"
                ));
            }
        };
        if drop_existing && append {
            return refuse(
                "ioConfig.dropExisting and ioConfig.appendToExisting cannot both be true",
            );
        }
        if drop_existing && raw_intervals.is_empty() {
            return refuse(
                "ioConfig.dropExisting: true needs granularitySpec.intervals (the time range \
                 to replace)",
            );
        }

        let segment = match parse_segment_granularity(g.get("segmentGranularity")) {
            Ok(s) => Some(s),
            // An append does not need to know the buckets: its rows go into
            // one segment then.
            Err(_) if append && query.is_none() && raw_intervals.is_empty() => None,
            Err(e) => return Err(e),
        };
        if query == Some(SegmentGranularity::All) && segment == Some(SegmentGranularity::All) {
            return refuse(
                "queryGranularity ALL together with segmentGranularity ALL is not supported; \
                 name the bucket to truncate to (for example queryGranularity YEAR)",
            );
        }
        let intervals = match (raw_intervals, segment) {
            ([], _) | (_, None) => None,
            (_, Some(SegmentGranularity::All)) => {
                return refuse(
                    "granularitySpec.intervals together with segmentGranularity ALL is not \
                     supported; use DAY, MONTH or YEAR with the same intervals",
                );
            }
            (raw, Some(segment)) => {
                let mut ranges = Vec::with_capacity(raw.len());
                for v in raw {
                    let Some(s) = v.as_str() else {
                        return refuse(format!(
                            "granularitySpec.intervals entry is not a string: {v}"
                        ));
                    };
                    let (start, end) = parse_iso_interval(s).map_err(|e| {
                        DruidError::Ingestion(format!(
                            "granularitySpec.intervals: {e} (write both ends as dates or \
                             RFC 3339 timestamps)"
                        ))
                    })?;
                    ranges.push(replace_scope(segment, start, end - 1)?);
                }
                Some(TimeRanges::new(ranges))
            }
        };
        Ok(Self {
            rollup,
            query,
            segment,
            intervals,
            drop_existing,
        })
    }

    /// The stored `__time` of a row, or `None` when the row lies outside
    /// `granularitySpec.intervals` and is therefore not ingested.
    pub(crate) fn row_time(&self, t: i64) -> Result<Option<i64>> {
        if self.intervals.as_ref().is_some_and(|r| !r.contains(t)) {
            return Ok(None);
        }
        let Some(query) = self.query else {
            return Ok(Some(t));
        };
        let truncated = replace_scope(query, t, t)?.0;
        // A row never leaves its segment bucket: DAY truncation inside HOUR
        // segments stops at the hour.
        let floor = match self.segment {
            Some(s) => replace_scope(s, t, t)?.0,
            None => i64::MIN,
        };
        Ok(Some(truncated.max(floor)))
    }

    /// Sort `rows` by time and split them into one group for each segment, with
    /// the interval of the segment.
    ///
    /// A segment has the interval of its `segmentGranularity` bucket, as in
    /// Druid.  It is that of the rows where there is no bucket (an append
    /// with an unknown granularity) or the bucket has no end (ALL).
    pub(crate) fn split_into_segments(
        &self,
        mut rows: Vec<(i64, Value)>,
    ) -> Result<Vec<SegmentRows>> {
        rows.sort_by_key(|(t, _)| *t);
        let mut groups: Vec<SegmentRows> = Vec::new();
        for (t, row) in rows {
            match groups.last_mut() {
                Some(group) if t < group.bucket_end => {
                    if group.ends_with_rows {
                        group.end = t.saturating_add(1);
                    }
                    group.rows.push((t, row));
                }
                _ => {
                    if groups.len() == MAX_SEGMENTS_PER_TASK {
                        return refuse(format!(
                            "the rows fall into more than {MAX_SEGMENTS_PER_TASK} \
                             segmentGranularity buckets, and each would be a segment; use a \
                             coarser segmentGranularity"
                        ));
                    }
                    let bucket = match self.segment {
                        Some(segment) => replace_scope(segment, t, t)?,
                        None => (i64::MIN, i64::MAX),
                    };
                    let has_dates = |t| DateTime::<Utc>::from_timestamp_millis(t).is_some();
                    let ends_with_rows = !(has_dates(bucket.0) && has_dates(bucket.1));
                    groups.push(SegmentRows {
                        start: if ends_with_rows { t } else { bucket.0 },
                        end: if ends_with_rows {
                            t.saturating_add(1)
                        } else {
                            bucket.1
                        },
                        rows: vec![(t, row)],
                        bucket_end: bucket.1,
                        ends_with_rows,
                    });
                }
            }
        }
        Ok(groups)
    }

    /// Whether the task replaces buckets that it has no rows for.
    pub(crate) fn drops_existing(&self) -> bool {
        self.drop_existing
    }

    /// What an `appendToExisting: false` task over rows at `times` replaces.
    pub(crate) fn replace_ranges(&self, times: &[i64]) -> Result<TimeRanges> {
        let Some(segment) = self.segment else {
            return Err(DruidError::Internal(
                "replace without a segmentGranularity".to_string(),
            ));
        };
        let written = TimeRanges::buckets_of(segment, times)?;
        Ok(match (&self.intervals, self.drop_existing) {
            (Some(r), true) => written.union(r),
            _ => written,
        })
    }
}

/// `queryGranularity`: a name, or an object.
fn parse_query_granularity(v: &Value) -> Result<Option<SegmentGranularity>> {
    let parsed = match v {
        Value::String(s) => segment_granularity_from_name(s),
        Value::Object(o) => match o.get("type").and_then(Value::as_str).unwrap_or("") {
            "none" => return Ok(None),
            "all" => Ok(SegmentGranularity::All),
            "period" => {
                check_period_is_utc(v, "queryGranularity")?;
                match o.get("period").and_then(Value::as_str) {
                    Some(p) => segment_granularity_from_period(p),
                    None => refuse("queryGranularity period object needs a 'period' string"),
                }
            }
            _ => refuse(""),
        },
        _ => refuse(""),
    };
    match parsed {
        // One-millisecond buckets are no truncation at all.
        Ok(SegmentGranularity::Fixed { millis: 1, .. }) => Ok(None),
        Ok(g) => Ok(Some(g)),
        Err(_) => refuse(format!(
            "unsupported queryGranularity {v} (supported: none, second, minute, five_minute, \
             ten_minute, fifteen_minute, thirty_minute, hour, six_hour, eight_hour, day, week, \
             month, quarter, year, all, or {{\"type\":\"period\",\"period\":\"PT1H\"}} with the \
             same lengths)"
        )),
    }
}

/// A period granularity counts in UTC here. Another zone, or an origin that
/// moves the bucket edges, is refused instead of ignored.
pub(crate) fn check_period_is_utc(v: &Value, field: &str) -> Result<()> {
    if let Some(tz) = get(v, "timeZone")
        && !tz
            .as_str()
            .is_some_and(|z| matches!(z, "UTC" | "Etc/UTC" | "Z" | "+00:00"))
    {
        return refuse(format!(
            "{field} with timeZone {tz} is not supported (buckets are UTC); use a UTC period, \
             and apply the zone at query time with TIME_FLOOR(__time, 'P1D', NULL, '<zone>')"
        ));
    }
    if let Some(origin) = get(v, "origin") {
        // An origin on a bucket edge moves nothing.
        let on_edge = || {
            let at = DateTime::parse_from_rfc3339(origin.as_str()?)
                .ok()?
                .timestamp_millis();
            let period = segment_granularity_from_period(get(v, "period")?.as_str()?).ok()?;
            Some(replace_scope(period, at, at).ok()?.0 == at)
        };
        if on_edge() != Some(true) {
            return refuse(format!(
                "{field} with origin {origin} is not supported: its buckets differ from those \
                 without an origin"
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// dimensionsSpec
// ---------------------------------------------------------------------------

/// Discovered dimensions without a value, over all rows, that a task can have in
/// any case. Beyond, they must not be far more than the values.
const MAX_DISCOVERED_CELLS: usize = 20_000_000;

/// Declared dimensions plus, when Druid would discover more, the rule for
/// which input fields are not dimensions.
#[derive(Debug)]
pub(crate) struct DimensionOptions {
    declared: Vec<DimensionSchema>,
    metric_inputs: HashSet<String>,
    /// `Some`: discover string dimensions from the rows, except these.
    not_discovered: Option<HashSet<String>>,
    timestamp_column: String,
}

impl DimensionOptions {
    fn parse(data_schema: &Value, metrics: MetricColumns) -> Result<Self> {
        let null = Value::Null;
        let d = data_schema.get("dimensionsSpec").unwrap_or(&null);
        let declared = match get(d, "dimensions") {
            None => Vec::new(),
            Some(Value::Array(a)) => {
                let mut dims = parse_dimension_entries(a)?;
                // It is the time column in any case, as in Druid.
                dims.retain(|d| d.name != "__time");
                dims
            }
            Some(other) => {
                return refuse(format!(
                    "dimensionsSpec.dimensions must be an array, got: {other}"
                ));
            }
        };
        let mut exclusions: HashSet<String> = HashSet::new();
        match get(d, "dimensionExclusions") {
            None => {}
            Some(Value::Array(a)) if a.iter().all(Value::is_string) => {
                exclusions.extend(a.iter().filter_map(Value::as_str).map(String::from));
            }
            Some(other) => {
                return refuse(format!(
                    "dimensionsSpec.dimensionExclusions must be an array of strings, got: {other}"
                ));
            }
        }
        if get(d, "spatialDimensions").is_some_and(|s| s.as_array().is_none_or(|a| !a.is_empty())) {
            return refuse(
                "dimensionsSpec.spatialDimensions is not supported; ingest the coordinates as \
                 double dimensions",
            );
        }
        let mut seen: HashSet<&str> = HashSet::new();
        for dim in &declared {
            if exclusions.contains(&dim.name) {
                return refuse(format!(
                    "dimension '{}' is both in dimensionsSpec.dimensions and in \
                     dimensionExclusions",
                    dim.name
                ));
            }
            if !seen.insert(&dim.name) || metrics.outputs.contains(&dim.name) {
                return refuse(format!(
                    "column '{}' is declared twice in dimensionsSpec / metricsSpec; one of the \
                     two would be lost",
                    dim.name
                ));
            }
        }
        let include_all = get_bool(d, "dimensionsSpec", "includeAllDimensions")?.unwrap_or(false);
        let discovers = declared.is_empty() || include_all;
        if get_bool(d, "dimensionsSpec", "useSchemaDiscovery")?.unwrap_or(false) {
            return refuse(
                "dimensionsSpec.useSchemaDiscovery (typed discovery) is not supported; list the \
                 dimensions with their types, or leave it out to discover string dimensions",
            );
        }
        let timestamp_column = data_schema
            .pointer("/timestampSpec/column")
            .and_then(Value::as_str)
            .unwrap_or("__time")
            .to_string();
        let not_discovered = discovers.then(|| {
            let mut skip = exclusions;
            skip.extend(declared.iter().map(|d| d.name.clone()));
            skip.extend(metrics.inputs.iter().cloned());
            skip.extend(metrics.outputs);
            skip.insert("__time".to_string());
            skip.insert(timestamp_column.clone());
            skip
        });
        Ok(Self {
            declared,
            metric_inputs: metrics.inputs,
            not_discovered,
            timestamp_column,
        })
    }

    /// Whether the spec asks for the Parquet column `column` of Arrow type
    /// `data_type`: as the time, a dimension, an aggregator input, or by discovery —
    /// which leaves nested values out, in Druid too.
    pub(crate) fn requests(&self, column: &str, data_type: &str) -> bool {
        let nested = data_type.contains("Struct") || data_type.contains("Map");
        column == self.timestamp_column
            || self.metric_inputs.contains(column)
            || self.declared.iter().any(|d| d.name == column)
            || (!nested
                && self
                    .not_discovered
                    .as_ref()
                    .is_some_and(|skip| !skip.contains(column)))
    }

    /// The dimensions of a task over `rows`: the declared ones, then — where
    /// Druid discovers — every other field that holds a value, as a string
    /// dimension, in order of first appearance. A nested object in a row of
    /// such a field becomes null.
    ///
    /// # Errors
    ///
    /// Far more columns than a table can have in this shape: every row holds
    /// a value, or a null, for each.
    pub(crate) fn resolve(
        self,
        rows: &mut [(i64, Value)],
        flatten: Option<&Flatten>,
    ) -> Result<Vec<DimensionSchema>> {
        let Some(mut skip) = self.not_discovered else {
            return Ok(self.declared);
        };
        let mut dims = self.declared;
        let declared = dims.len();
        let total = rows.len();
        let mut found: HashSet<String> = HashSet::new();
        let mut values = 0_usize;
        for (_, row) in rows.iter() {
            let Some(row) = row.as_object() else { continue };
            let mut add = |name: &str, value: Option<&Value>| {
                if !value.is_some_and(is_dimension_value) {
                    return;
                }
                if found.contains(name) {
                    values += 1;
                } else if !skip.contains(name) {
                    values += 1;
                    skip.insert(name.to_string());
                    found.insert(name.to_string());
                    dims.push(DimensionSchema::string(name.to_string()));
                }
            };
            let flat = flatten.map_or(&[][..], |f| &f.fields);
            for field in flat {
                add(&field.name, row.get(&field.name));
            }
            if flatten.is_none_or(|f| f.discover) {
                for (name, value) in row {
                    add(name, Some(value));
                }
            }
        }
        let empty = found.len().saturating_mul(total).saturating_sub(values);
        if empty > MAX_DISCOVERED_CELLS && empty / 4 > values {
            return refuse(format!(
                "the {total} rows have {} different fields, and each would become a dimension \
                 though most rows have no value for most of them; list the dimensions, or \
                 exclude fields with dimensionExclusions",
                found.len()
            ));
        }
        let objects = rows.iter_mut().filter_map(|(_, row)| row.as_object_mut());
        for row in objects {
            for dim in &dims[declared..] {
                if let Some(value) = row.get_mut(&dim.name)
                    && !is_dimension_value(value)
                {
                    *value = Value::Null;
                }
            }
        }
        Ok(dims)
    }
}

/// Discovery takes scalars and lists of scalars; nested objects need a
/// `flattenSpec`, in Druid as here.
fn is_dimension_value(v: &Value) -> bool {
    match v {
        Value::Null | Value::Object(_) => false,
        Value::Array(a) => !a.is_empty() && !a.iter().any(|e| e.is_array() || e.is_object()),
        _ => true,
    }
}

// ---------------------------------------------------------------------------
// flattenSpec
// ---------------------------------------------------------------------------

/// `inputFormat.flattenSpec` of JSON input: named paths into nested fields.
#[derive(Debug)]
pub(crate) struct Flatten {
    /// `useFieldDiscovery`: whether top-level fields are discovered as well.
    discover: bool,
    fields: Vec<FlattenField>,
}

#[derive(Debug)]
struct FlattenField {
    name: String,
    path: Vec<PathStep>,
}

#[derive(Debug, PartialEq, Eq)]
enum PathStep {
    Key(String),
    /// Negative counts from the end.
    Index(i64),
}

impl Flatten {
    fn parse(io_config: &Value) -> Result<Option<Self>> {
        let null = Value::Null;
        let format = io_config.get("inputFormat").unwrap_or(&null);
        let Some(spec) = get(format, "flattenSpec") else {
            return Ok(None);
        };
        let discover = get_bool(spec, "flattenSpec", "useFieldDiscovery")?.unwrap_or(true);
        let raw = match get(spec, "fields") {
            None => &[][..],
            Some(Value::Array(a)) => a.as_slice(),
            Some(other) => {
                return refuse(format!("flattenSpec.fields must be an array, got: {other}"));
            }
        };
        let format_type = format.get("type").and_then(Value::as_str).unwrap_or("");
        if format_type != "json" && !raw.is_empty() {
            return refuse(format!(
                "flattenSpec is supported for inputFormat json only, not {format_type:?}; \
                 write the nested values as top-level columns first"
            ));
        }
        let fields = raw
            .iter()
            .map(FlattenField::parse)
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(Self { discover, fields }))
    }

    /// Add the flattened fields to every row. A path that leads nowhere is
    /// null, as in Druid.
    pub(crate) fn apply(&self, rows: &mut [Value]) {
        for row in rows {
            let values: Vec<Value> = self
                .fields
                .iter()
                .map(|f| f.read(row).cloned().unwrap_or(Value::Null))
                .collect();
            if let Some(obj) = row.as_object_mut() {
                for (field, value) in self.fields.iter().zip(values) {
                    obj.insert(field.name.clone(), value);
                }
            }
        }
    }
}

impl FlattenField {
    fn parse(v: &Value) -> Result<Self> {
        let text = |key: &str| get(v, key).and_then(Value::as_str);
        if let Some(name) = v.as_str() {
            return Ok(Self {
                name: name.to_string(),
                path: vec![PathStep::Key(name.to_string())],
            });
        }
        let Some(name) = text("name") else {
            return refuse(format!("flattenSpec field needs a 'name' string: {v}"));
        };
        let path = match text("type") {
            Some("root") => vec![PathStep::Key(text("expr").unwrap_or(name).to_string())],
            Some("path") => match text("expr") {
                Some(expr) => parse_path(expr).ok_or_else(|| {
                    DruidError::Ingestion(format!(
                        "flattenSpec field '{name}': path {expr:?} is not supported (supported: \
                         $.a.b, $['a'] and $.a[0]; no wildcards, filters, slices or functions)"
                    ))
                })?,
                None => return refuse(format!("flattenSpec path field '{name}' needs an 'expr'")),
            },
            other => {
                return refuse(format!(
                    "flattenSpec field '{name}' has type {other:?}, which is not supported; use \
                     a \"path\" field (for example {{\"type\":\"path\",\"name\":\"{name}\",\
                     \"expr\":\"$.a.b\"}})"
                ));
            }
        };
        Ok(Self {
            name: name.to_string(),
            path,
        })
    }

    fn read<'a>(&self, row: &'a Value) -> Option<&'a Value> {
        self.path.iter().try_fold(row, |v, step| match step {
            PathStep::Key(k) => v.as_object()?.get(k),
            PathStep::Index(i) => {
                let a = v.as_array()?;
                let at = if *i < 0 {
                    a.len()
                        .checked_sub(usize::try_from(i.unsigned_abs()).ok()?)?
                } else {
                    usize::try_from(*i).ok()?
                };
                a.get(at)
            }
        })
    }
}

/// The definite subset of JSONPath: `$`, then `.key`, `['key']`, `["key"]`
/// or `[n]` steps. `None` for anything else.
fn parse_path(expr: &str) -> Option<Vec<PathStep>> {
    let mut rest = expr.trim().strip_prefix('$')?;
    let mut steps = Vec::new();
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix('.') {
            let end = r.find(['.', '[']).unwrap_or(r.len());
            let key = &r[..end];
            if key.is_empty() || key.contains(['*', '(', ')', '?', '@', ' ', '\'', '"', ']']) {
                return None;
            }
            steps.push(PathStep::Key(key.to_string()));
            rest = &r[end..];
        } else {
            let r = rest.strip_prefix('[')?;
            let quote = r.chars().next().filter(|c| matches!(c, '\'' | '"'));
            if let Some(q) = quote {
                let body = &r[1..];
                let end = body.find(q)?;
                let key = &body[..end];
                if key.is_empty() || key.contains('\\') {
                    return None;
                }
                steps.push(PathStep::Key(key.to_string()));
                rest = body[end + 1..].strip_prefix(']')?;
            } else {
                let end = r.find(']')?;
                steps.push(PathStep::Index(r[..end].trim().parse().ok()?));
                rest = &r[end + 1..];
            }
        }
    }
    (!steps.is_empty()).then_some(steps)
}

// ---------------------------------------------------------------------------
// metricsSpec + tuningConfig
// ---------------------------------------------------------------------------

/// Column names the aggregators read and write.
#[derive(Debug, Default)]
struct MetricColumns {
    inputs: HashSet<String>,
    outputs: HashSet<String>,
}

/// Aggregators the batch ingester computes. Any other one would store a sum,
/// or nothing at all, under the aggregator's name.
const SUPPORTED_AGGREGATORS: &str = "count, longSum, longMin, longMax, doubleSum, doubleMin, \
                                     doubleMax, floatSum, floatMin, floatMax";

fn check_metrics(data_schema: &Value) -> Result<MetricColumns> {
    let mut columns = MetricColumns::default();
    let specs = match get(data_schema, "metricsSpec") {
        None => return Ok(columns),
        Some(Value::Array(a)) => a,
        Some(other) => {
            return refuse(format!(
                "dataSchema.metricsSpec must be an array, got: {other}"
            ));
        }
    };
    for m in specs {
        let Some(name) = get(m, "name").and_then(Value::as_str) else {
            return refuse(format!("metricsSpec entry needs a 'name' string: {m}"));
        };
        let kind = get(m, "type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "count" => {}
            "longSum" | "longMin" | "longMax" | "doubleSum" | "doubleMin" | "doubleMax"
            | "floatSum" | "floatMin" | "floatMax" => {
                if get(m, "expression").is_some() {
                    return refuse(format!(
                        "metricsSpec '{name}': an aggregator over an 'expression' is not \
                         supported; write the computed value into the input rows and aggregate \
                         that field"
                    ));
                }
                let input = get(m, "fieldName").and_then(Value::as_str).unwrap_or(name);
                columns.inputs.insert(input.to_string());
            }
            other => {
                let instead = match other {
                    "filtered" => {
                        "keep the filter column as a dimension and filter at query time: a SQL \
                         WHERE clause, or a 'filtered' aggregator in a native query"
                    }
                    "expression" => {
                        "write the computed value into the input rows and aggregate that field"
                    }
                    "thetaSketch" | "HLLSketchBuild" | "HLLSketchMerge" | "hyperUnique"
                    | "cardinality" => {
                        "keep the field as a dimension and use APPROX_COUNT_DISTINCT or \
                         COUNT(DISTINCT ...) at query time"
                    }
                    "quantilesDoublesSketch"
                    | "approxHistogram"
                    | "approxHistogramFold"
                    | "fixedBucketsHistogram"
                    | "momentSketch"
                    | "tDigestSketch" => {
                        "keep the field as a double dimension with rollup disabled and use a \
                         quantilesDoublesSketch aggregator in a native query"
                    }
                    _ => {
                        "keep the field as a dimension with rollup disabled and aggregate at \
                         query time"
                    }
                };
                return refuse(format!(
                    "metricsSpec '{name}': aggregator type '{other}' is not supported at \
                     ingestion (supported: {SUPPORTED_AGGREGATORS}); {instead}"
                ));
            }
        }
        if name == "__time" || !columns.outputs.insert(name.to_string()) {
            return refuse(format!(
                "metricsSpec declares column '{name}' twice, or uses the reserved name __time"
            ));
        }
    }
    Ok(columns)
}

/// `maxParseExceptions` (negative or absent: no limit) and its shorthand
/// `reportParseExceptions: true` (a limit of 0).
fn parse_exception_limit(tuning: &Value) -> Result<Option<usize>> {
    if get_bool(tuning, "tuningConfig", "reportParseExceptions")?.unwrap_or(false) {
        return Ok(Some(0));
    }
    match get(tuning, "maxParseExceptions") {
        None => Ok(None),
        Some(v) => match v.as_i64() {
            Some(n) => Ok(usize::try_from(n).ok()),
            None => refuse(format!(
                "tuningConfig.maxParseExceptions must be an integer, got: {v}"
            )),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::ColumnBudget;

    #[test]
    fn segments_of_names_alone_are_refused() {
        let names: Vec<_> = (0..2_000).map(|i| format!("{i:01000}")).collect();
        let take = |segments, names: &[String]| ColumnBudget::default().take(segments, names);
        assert!(take(10_000, &names).is_err());
        assert!(take(100, &names).is_ok());
        assert!(take(10_000, &names[..100]).is_ok());
        let mut budget = ColumnBudget::default();
        let taken = (0..100).take_while(|_| budget.take(100, &names).is_ok());
        assert_eq!(taken.count(), 8, "it adds up");
        let long = "x".repeat(1 << 20);
        let take = |ds: &str, task: &str| ColumnBudget::default().take_names(10_000, ds, task);
        assert!(take("events", "index_events_1").is_ok());
        assert!(take(&long, "").is_err() && take("events", &long).is_err());
    }
}
