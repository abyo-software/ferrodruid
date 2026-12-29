// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! groupBy `having`, `limitSpec` and `subtotalsSpec` must run on complete
//! groups, whatever the segment layout.

mod multiseg_common;

use multiseg_common::{
    ALL_TIME, HOUR, Row, T0, assert_native, assert_native_refused, counted, native_ok,
    split_and_single,
};
use serde_json::{Value, json};

/// Totals: a=12, b=9, c=3, x=16.
fn skewed() -> Vec<Vec<Row>> {
    vec![
        counted(T0, &[("a", 10), ("b", 9), ("x", 8)]),
        counted(T0 + HOUR, &[("c", 3), ("a", 2), ("x", 8)]),
    ]
}

fn group_by(extra: Value) -> Value {
    let mut query = json!({
        "queryType": "groupBy", "dataSource": "ev", "intervals": [ALL_TIME],
        "granularity": "all", "dimensions": ["k"],
        "aggregations": [{"type": "count", "name": "cnt"},
                         {"type": "longSum", "name": "total", "fieldName": "v"}]
    });
    for (key, value) in extra.as_object().expect("object") {
        query[key] = value.clone();
    }
    query
}

async fn keys(query: &Value) -> Vec<(String, i64)> {
    let (split, single) = split_and_single(&skewed()).await;
    let read = |body: Value| -> Vec<(String, i64)> {
        body.as_array()
            .expect("rows")
            .iter()
            .map(|row| {
                let event = &row["event"];
                (
                    event["k"].as_str().unwrap_or("null").to_string(),
                    event["cnt"].as_i64().expect("cnt"),
                )
            })
            .collect()
    };
    let single = read(native_ok(&single, query).await);
    assert_eq!(read(native_ok(&split, query).await), single, "{query}");
    single
}

fn pairs(rows: &[(&str, i64)]) -> Vec<(String, i64)> {
    rows.iter().map(|(k, n)| ((*k).to_string(), *n)).collect()
}

#[tokio::test]
async fn having_greater_than_sees_the_whole_group() {
    let query =
        group_by(json!({"having": {"type": "greaterThan", "aggregation": "cnt", "value": 10}}));
    assert_eq!(keys(&query).await, pairs(&[("a", 12), ("x", 16)]));
}

#[tokio::test]
async fn having_less_than_sees_the_whole_group() {
    let query =
        group_by(json!({"having": {"type": "lessThan", "aggregation": "cnt", "value": 10}}));
    assert_eq!(keys(&query).await, pairs(&[("b", 9), ("c", 3)]));
}

#[tokio::test]
async fn having_equal_to_sees_the_whole_group() {
    let query =
        group_by(json!({"having": {"type": "equalTo", "aggregation": "total", "value": 16}}));
    assert_eq!(keys(&query).await, pairs(&[("x", 16)]));
}

#[tokio::test]
async fn having_on_a_post_aggregation_uses_merged_values() {
    let query = group_by(json!({
        "postAggregations": [{"type": "arithmetic", "name": "twice", "fn": "+", "fields": [
            {"type": "fieldAccess", "name": "a", "fieldName": "cnt"},
            {"type": "fieldAccess", "name": "b", "fieldName": "total"}]}],
        "having": {"type": "greaterThan", "aggregation": "twice", "value": 20}
    }));
    assert_eq!(keys(&query).await, pairs(&[("a", 12), ("x", 16)]));
}

#[tokio::test]
async fn limit_spec_orders_and_cuts_after_having() {
    let query = group_by(json!({
        "having": {"type": "greaterThan", "aggregation": "cnt", "value": 5},
        "limitSpec": {"type": "default", "limit": 2, "columns": [
            {"dimension": "cnt", "direction": "descending"}]}
    }));
    assert_eq!(keys(&query).await, pairs(&[("x", 16), ("a", 12)]));
}

#[tokio::test]
async fn limit_spec_offset_skips_rows_once() {
    let query = group_by(json!({
        "limitSpec": {"type": "default", "limit": 2, "offset": 1, "columns": [
            {"dimension": "cnt", "direction": "descending", "dimensionOrder": "numeric"}]}
    }));
    assert_eq!(keys(&query).await, pairs(&[("a", 12), ("b", 9)]));
}

/// A limit without an order keeps the first groups by dimension value.
#[tokio::test]
async fn limit_without_order_is_stable() {
    let query = group_by(json!({"limitSpec": {"type": "default", "limit": 2}}));
    assert_eq!(keys(&query).await, pairs(&[("a", 12), ("b", 9)]));
}

#[tokio::test]
async fn unknown_names_are_refused() {
    assert_native_refused(
        &skewed(),
        &group_by(json!({"having": {"type": "greaterThan", "aggregation": "nope", "value": 1}})),
        "nope",
    )
    .await;
    assert_native_refused(
        &skewed(),
        &group_by(
            json!({"limitSpec": {"type": "default", "limit": 1, "columns": [
            {"dimension": "nope", "direction": "ascending"}]}}),
        ),
        "nope",
    )
    .await;
}

/// A subtotal row nulls the dimensions it leaves out.  It must not absorb
/// the group of rows whose value really is null.
#[tokio::test]
async fn subtotal_rows_do_not_absorb_null_groups() {
    let mut none = Row::new(T0, "", 5);
    none.k = None;
    let segments = vec![
        vec![none.clone(), Row::new(T0 + 1, "a", 7)],
        vec![none, Row::new(T0 + 2, "a", 1)],
    ];
    let query = json!({
        "queryType": "groupBy", "dataSource": "ev", "intervals": [ALL_TIME],
        "granularity": "all", "dimensions": ["k"],
        "aggregations": [{"type": "longSum", "name": "total", "fieldName": "v"}],
        "subtotalsSpec": [["k"], []]
    });
    let event = |k: Value, total: i64| {
        json!({"version": "v1", "timestamp": "1970-01-01T00:00:00.000Z",
               "event": {"k": k, "total": total}})
    };
    assert_native(
        &segments,
        &query,
        json!([
            event(Value::Null, 10),
            event(json!("a"), 8),
            event(Value::Null, 18)
        ]),
    )
    .await;
}
