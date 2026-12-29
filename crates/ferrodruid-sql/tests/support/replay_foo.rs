// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Shared fixture for the Replay-trial B1-B4 regression tests: the 6-row
//! `foo` table of Apache Druid's Calcite tests, planned through
//! `plan_sql` and executed through `ferrodruid_query::execute_query`.

#![allow(dead_code)]

use ferrodruid_common::types::ColumnType;
use ferrodruid_query::{DruidQuery, QueryResult, execute_query};
use ferrodruid_segment::column::ColumnData;
use ferrodruid_segment::{SegmentData, SegmentDataBuilder};
use ferrodruid_sql::planner::{ColumnSchema, DataSourceSchema, plan_sql};

pub fn schema() -> DataSourceSchema {
    let col = |name: &str, column_type| ColumnSchema {
        name: name.to_string(),
        column_type,
    };
    DataSourceSchema {
        name: "foo".to_string(),
        dimensions: vec![col("dim1", ColumnType::String)],
        metrics: vec![
            col("cnt", ColumnType::Long),
            col("m1", ColumnType::Float),
            col("m2", ColumnType::Double),
        ],
        time_column: "__time".to_string(),
        join_schemas: Vec::new(),
    }
}

fn millis(day: &str) -> i64 {
    chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")
        .expect("day")
        .and_hms_opt(0, 0, 0)
        .expect("midnight")
        .and_utc()
        .timestamp_millis()
}

/// t / dim1 / m1 = m2 rows of Druid's `foo`; `cnt` is 1 on every row.
pub fn segment() -> SegmentData {
    let rows = [
        ("2000-01-01", "", 1.0),
        ("2000-01-02", "10.1", 2.0),
        ("2000-01-03", "2", 3.0),
        ("2001-01-01", "1", 4.0),
        ("2001-01-02", "def", 5.0),
        ("2001-01-03", "abc", 6.0),
    ];
    let mut seg = SegmentDataBuilder::new()
        .add_timestamp_column(rows.iter().map(|r| millis(r.0)).collect())
        .add_string_column("dim1", rows.iter().map(|r| r.1.to_string()).collect())
        .add_long_column("cnt", true, vec![1; rows.len()])
        .add_double_column("m2", true, rows.iter().map(|r| r.2).collect())
        .build()
        .expect("build foo");
    #[allow(clippy::cast_possible_truncation)]
    let m1: Vec<f32> = rows.iter().map(|r| r.2 as f32).collect();
    seg.columns.insert("m1".to_string(), ColumnData::Float(m1));
    seg.metrics.push("m1".to_string());
    seg
}

/// `foo_nulls` (1.5.3, Codex R1): a nullable STRING `dim1` and a nullable
/// DOUBLE `n`, for SQL three-valued logic over NULL CELLS.  Expected
/// counts are Druid 31.0.2 (ANSI) / 27.0.0 (legacy) on the same 6 rows,
/// ingested 2026-12-18 as datasource `foo_nulls`.
pub fn nulls_schema() -> DataSourceSchema {
    let col = |name: &str, column_type| ColumnSchema {
        name: name.to_string(),
        column_type,
    };
    DataSourceSchema {
        name: "foo_nulls".to_string(),
        dimensions: vec![
            col("dim1", ColumnType::String),
            col("n", ColumnType::Double),
        ],
        metrics: vec![col("cnt", ColumnType::Long)],
        time_column: "__time".to_string(),
        join_schemas: Vec::new(),
    }
}

/// dim1: a, b, NULL, abc, '', NULL;  n: 3, NULL, 7, 1, 10, NULL.
pub fn nulls_segment() -> SegmentData {
    let days = [
        "2000-01-01",
        "2000-01-02",
        "2000-01-03",
        "2000-01-04",
        "2000-01-05",
        "2000-01-06",
    ];
    let dim1 = [Some("a"), Some("b"), None, Some("abc"), Some(""), None];
    let n = [Some(3.0), None, Some(7.0), Some(1.0), Some(10.0), None];
    SegmentDataBuilder::new()
        .add_timestamp_column(days.iter().map(|d| millis(d)).collect())
        .add_string_column_nullable("dim1", dim1.iter().map(|v| v.map(str::to_string)).collect())
        .add_double_column_nullable("n", false, n.to_vec())
        .add_long_column("cnt", true, vec![1; days.len()])
        .build()
        .expect("build foo_nulls")
}

/// `SELECT COUNT(*) FROM foo_nulls WHERE <pred>` (exactly one row).
pub fn nulls_count_where(pred: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) AS c FROM foo_nulls WHERE {pred}");
    let stmt =
        ferrodruid_sql::parse_druid_sql(&sql).unwrap_or_else(|e| panic!("parse [{sql}]: {e}"));
    let q = plan_sql(&stmt, &nulls_schema())
        .unwrap_or_else(|e| panic!("plan [{sql}]: {e}"))
        .native_query;
    match execute_query(&q, &nulls_segment()).unwrap_or_else(|e| panic!("execute [{pred}]: {e}")) {
        QueryResult::Timeseries(rows) => one_count(&rows, pred),
        other => panic!("expected a timeseries result, got {other:?}"),
    }
}

/// The `c` of exactly one timeseries row (Druid answers one row for
/// granularity `all`, also when nothing matches).
fn one_count(rows: &[ferrodruid_query::timeseries::TimeseriesResult], pred: &str) -> i64 {
    assert_eq!(
        rows.len(),
        1,
        "WHERE {pred}: expected exactly one row, got {rows:?}"
    );
    rows[0]
        .result
        .get("c")
        .and_then(serde_json::Value::as_i64)
        .expect("c")
}

pub fn plan(pred: &str) -> DruidQuery {
    let sql = format!("SELECT COUNT(*) AS c FROM foo WHERE {pred}");
    let stmt =
        ferrodruid_sql::parse_druid_sql(&sql).unwrap_or_else(|e| panic!("parse [{sql}]: {e}"));
    plan_sql(&stmt, &schema())
        .unwrap_or_else(|e| panic!("plan [{sql}]: {e}"))
        .native_query
}

fn run(pred: &str) -> QueryResult {
    execute_query(&plan(pred), &segment()).unwrap_or_else(|e| panic!("execute [{pred}]: {e}"))
}

/// Number of timeseries rows the query answers (Druid: exactly 1 for
/// granularity `all`, even when nothing matches).
pub fn timeseries_rows(pred: &str) -> usize {
    match run(pred) {
        QueryResult::Timeseries(rows) => rows.len(),
        other => panic!("expected a timeseries result, got {other:?}"),
    }
}

/// `SELECT COUNT(*) FROM foo WHERE <pred>` (exactly one row).
pub fn count_where(pred: &str) -> i64 {
    match run(pred) {
        QueryResult::Timeseries(rows) => one_count(&rows, pred),
        other => panic!("expected a timeseries result, got {other:?}"),
    }
}
