// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! 1.5.3 (Codex R4): a numeric `bound` compares exactly beyond 2^53 on
//! every execution path — the typed timeseries fast path and the scan row
//! path must agree (`9007199254740993 > 9007199254740992`).

use ferrodruid_query::{DruidQuery, QueryResult, execute_query};
use ferrodruid_segment::SegmentDataBuilder;
use serde_json::json;

fn segment() -> ferrodruid_segment::SegmentData {
    SegmentDataBuilder::new()
        .add_timestamp_column(vec![0, 1, 2])
        .add_long_column(
            "big",
            true,
            vec![9_007_199_254_740_993, 9_007_199_254_740_992, 1],
        )
        .build()
        .expect("segment")
}

fn filter() -> serde_json::Value {
    json!({"type": "bound", "dimension": "big", "lower": "9007199254740992",
           "lowerStrict": true, "ordering": "numeric"})
}

#[test]
fn numeric_bound_beyond_2_pow_53_is_exact_on_every_path() {
    let ts: DruidQuery = serde_json::from_value(json!({
        "queryType": "timeseries", "dataSource": "t", "granularity": "all",
        "intervals": ["1970-01-01T00:00:00.000Z/2100-01-01T00:00:00.000Z"],
        "filter": filter(),
        "aggregations": [{"type": "count", "name": "c"}]
    }))
    .expect("timeseries");
    let QueryResult::Timeseries(rows) = execute_query(&ts, &segment()).expect("run") else {
        panic!("timeseries");
    };
    assert_eq!(rows[0].result["c"], json!(1));
    let scan: DruidQuery = serde_json::from_value(json!({
        "queryType": "scan", "dataSource": "t", "resultFormat": "list",
        "intervals": ["1970-01-01T00:00:00.000Z/2100-01-01T00:00:00.000Z"],
        "filter": filter(), "columns": ["big"]
    }))
    .expect("scan");
    let QueryResult::Scan(res) = execute_query(&scan, &segment()).expect("run") else {
        panic!("scan");
    };
    assert_eq!(res.events.len(), 1);
}

fn count_and_scan(
    seg: &ferrodruid_segment::SegmentData,
    filter: serde_json::Value,
) -> (i64, usize) {
    let ts: DruidQuery = serde_json::from_value(json!({
        "queryType": "timeseries", "dataSource": "t", "granularity": "all",
        "intervals": ["1970-01-01T00:00:00.000Z/2100-01-01T00:00:00.000Z"],
        "filter": filter.clone(),
        "aggregations": [{"type": "count", "name": "c"}]
    }))
    .expect("timeseries");
    let QueryResult::Timeseries(rows) = execute_query(&ts, seg).expect("run") else {
        panic!("timeseries");
    };
    let scan: DruidQuery = serde_json::from_value(json!({
        "queryType": "scan", "dataSource": "t", "resultFormat": "list",
        "intervals": ["1970-01-01T00:00:00.000Z/2100-01-01T00:00:00.000Z"],
        "filter": filter
    }))
    .expect("scan");
    let QueryResult::Scan(res) = execute_query(&scan, seg).expect("run") else {
        panic!("scan");
    };
    (
        rows[0].result["c"].as_i64().expect("count"),
        res.events.len(),
    )
}

/// Codex R5: a FRACTIONAL endpoint on a LONG column compares exactly
/// (`1 >= 1.0000000000000001` is false), and a DOUBLE column compares as
/// doubles (the endpoint rounds like Druid's double predicate), on both
/// the typed and the row path.
#[test]
fn long_and_double_bounds_agree_across_paths() {
    let seg = SegmentDataBuilder::new()
        .add_timestamp_column(vec![0])
        .add_long_column("l", true, vec![1])
        .add_double_column("d", true, vec![9_007_199_254_740_992.0])
        .build()
        .expect("segment");
    let long_lower = json!({"type": "bound", "dimension": "l",
        "lower": "1.0000000000000001", "ordering": "numeric"});
    assert_eq!(count_and_scan(&seg, long_lower), (0, 0));
    let double_upper = json!({"type": "bound", "dimension": "d",
        "upper": "9007199254740993", "upperStrict": true, "ordering": "numeric"});
    assert_eq!(count_and_scan(&seg, double_upper), (0, 0));
}

/// Codex R6: an unparseable endpoint sorts below every number (a lower
/// `"abc"` keeps every LONG/DOUBLE row, an upper `"abc"` keeps none), and
/// DOUBLE endpoints compare like Java's `Double.compare` (NaN above every
/// number, -0.0 below 0.0) on the typed and the row path alike.
#[test]
fn unparseable_nan_and_signed_zero_endpoints() {
    let seg = SegmentDataBuilder::new()
        .add_timestamp_column(vec![0, 1])
        .add_long_column("l", true, vec![1, 2])
        .add_double_column("d", true, vec![1.0, -0.0])
        .build()
        .expect("segment");
    let b = |dim: &str, lower: Option<&str>, upper: Option<&str>| {
        let mut f = json!({"type": "bound", "dimension": dim, "ordering": "numeric"});
        if let Some(l) = lower {
            f["lower"] = json!(l);
        }
        if let Some(u) = upper {
            f["upper"] = json!(u);
        }
        f
    };
    assert_eq!(count_and_scan(&seg, b("l", Some("abc"), None)), (2, 2));
    assert_eq!(count_and_scan(&seg, b("l", None, Some("abc"))), (0, 0));
    assert_eq!(count_and_scan(&seg, b("d", Some("abc"), None)), (2, 2));
    assert_eq!(count_and_scan(&seg, b("d", Some("NaN"), None)), (0, 0));
    assert_eq!(count_and_scan(&seg, b("d", None, Some("NaN"))), (2, 2));
    assert_eq!(count_and_scan(&seg, b("d", Some("0"), None)), (1, 1));
}

/// Codex R7: DOUBLE endpoints parse like Guava `Doubles.tryParse` (Druid):
/// a `D` suffix is a number, a lower-case `nan` is not.
#[test]
fn double_endpoints_parse_like_guava() {
    let seg = SegmentDataBuilder::new()
        .add_timestamp_column(vec![0, 1])
        .add_double_column("d", true, vec![1.0, 2.0])
        .build()
        .expect("segment");
    let lower = json!({"type": "bound", "dimension": "d", "lower": "2D", "ordering": "numeric"});
    assert_eq!(count_and_scan(&seg, lower), (1, 1));
    let upper = json!({"type": "bound", "dimension": "d", "upper": "nan", "ordering": "numeric"});
    assert_eq!(count_and_scan(&seg, upper), (0, 0));
    // Codex R8: Java's double grammar has no BigDecimal limits (`1e2147483648` is
    // +Infinity), and a signed NaN is NaN.
    let upper =
        json!({"type": "bound", "dimension": "d", "upper": "1e2147483648", "ordering": "numeric"});
    assert_eq!(count_and_scan(&seg, upper), (2, 2));
    let lower = json!({"type": "bound", "dimension": "d", "lower": "-NaN", "ordering": "numeric"});
    assert_eq!(count_and_scan(&seg, lower), (0, 0));
}
