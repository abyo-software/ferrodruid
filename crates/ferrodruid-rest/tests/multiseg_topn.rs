// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! topN answers must not depend on how the rows are split into segments.

mod multiseg_common;

use multiseg_common::{
    ALL_TIME, HOUR, Row, T0, assert_native, assert_sql, counted, native_ok, split_and_single,
};
use serde_json::{Value, json};

fn skewed() -> Vec<Vec<Row>> {
    vec![
        counted(T0, &[("a", 10), ("b", 9), ("x", 8)]),
        counted(T0 + HOUR, &[("c", 10), ("d", 9), ("x", 8)]),
    ]
}

fn topn(dimension: Value, metric: Value, threshold: usize) -> Value {
    json!({
        "queryType": "topN", "dataSource": "ev", "intervals": [ALL_TIME],
        "granularity": "all", "dimension": dimension, "metric": metric,
        "threshold": threshold,
        "aggregations": [{"type": "count", "name": "cnt"}]
    })
}

/// `x` is third in each segment and first overall.
#[tokio::test]
async fn native_topn_finds_a_value_below_every_segment_threshold() {
    assert_native(
        &skewed(),
        &topn(json!("k"), json!("cnt"), 2),
        json!([{"timestamp": "2024-01-01T00:00:00.000Z",
                "result": [{"k": "x", "cnt": 16}, {"k": "a", "cnt": 10}]}]),
    )
    .await;
}

#[tokio::test]
async fn sql_group_order_limit_is_exact() {
    assert_sql(
        &skewed(),
        "SELECT k, COUNT(*) AS cnt FROM ev GROUP BY k ORDER BY cnt DESC LIMIT 2",
        json!([{"k": "x", "cnt": 16}, {"k": "a", "cnt": 10}]),
    )
    .await;
}

/// A value inside the top on one segment only must carry its full count.
#[tokio::test]
async fn native_topn_counts_the_rows_of_every_segment() {
    let segments = vec![
        counted(T0, &[("a", 10), ("b", 3)]),
        counted(T0 + HOUR, &[("c", 9), ("a", 2)]),
    ];
    assert_native(
        &segments,
        &topn(json!("k"), json!("cnt"), 1),
        json!([{"timestamp": "2024-01-01T00:00:00.000Z",
                "result": [{"k": "a", "cnt": 12}]}]),
    )
    .await;
}

/// Bottom-N needs the same care: a small count in one segment is not a
/// small count overall.
#[tokio::test]
async fn native_inverted_topn_is_exact() {
    let segments = vec![
        counted(T0, &[("a", 1), ("b", 5), ("c", 6)]),
        counted(T0 + HOUR, &[("a", 20), ("b", 5), ("c", 1)]),
    ];
    assert_native(
        &segments,
        &topn(
            json!("k"),
            json!({"type": "inverted", "metric": {"type": "numeric", "metric": "cnt"}}),
            1,
        ),
        json!([{"timestamp": "2024-01-01T00:00:00.000Z",
                "result": [{"k": "c", "cnt": 7}]}]),
    )
    .await;
}

fn coded(ts: i64, counts: &[(i64, usize)]) -> Vec<Row> {
    let mut rows = Vec::new();
    for (code, count) in counts {
        for _ in 0..*count {
            let mut row = Row::new(ts + rows.len() as i64, "k", 1);
            row.code = *code;
            rows.push(row);
        }
    }
    rows
}

/// A LONG dimension must merge by value.  The old merge read the key as a
/// string, so every number fell into one group.
#[tokio::test]
async fn native_topn_over_a_long_dimension_keeps_its_groups() {
    let segments = vec![
        coded(T0, &[(1, 5), (2, 4), (9, 3)]),
        coded(T0 + HOUR, &[(3, 5), (2, 4), (9, 3)]),
    ];
    assert_native(
        &segments,
        &topn(
            json!({"type": "default", "dimension": "code", "outputName": "code",
                   "outputType": "LONG"}),
            json!("cnt"),
            2,
        ),
        json!([{"timestamp": "2024-01-01T00:00:00.000Z",
                "result": [{"code": 2, "cnt": 8}, {"code": 9, "cnt": 6}]}]),
    )
    .await;
}

/// A null key and an empty-string key are two groups.
#[tokio::test]
async fn native_topn_keeps_null_and_empty_string_apart() {
    let mut with_null = counted(T0, &[("a", 1), ("n", 4)]);
    for row in &mut with_null {
        if row.k.as_deref() == Some("n") {
            row.k = None;
        }
    }
    let segments = vec![with_null, counted(T0 + HOUR, &[("a", 1), ("", 3)])];
    assert_native(
        &segments,
        &topn(json!("k"), json!("cnt"), 3),
        json!([{"timestamp": "2024-01-01T00:00:00.000Z",
                "result": [{"k": null, "cnt": 4}, {"k": "", "cnt": 3}, {"k": "a", "cnt": 2}]}]),
    )
    .await;
}

/// Paging by `previousStop`, forwards and backwards, visits every value once.
#[tokio::test]
async fn previous_stop_pages_through_every_value() {
    let segments = vec![
        counted(T0, &[("a", 1), ("c", 2), ("e", 3)]),
        counted(T0 + HOUR, &[("b", 4), ("c", 5), ("f", 6)]),
    ];
    let (split, single) = split_and_single(&segments).await;
    for app in [&split, &single] {
        for inverted in [false, true] {
            let mut stop: Option<String> = None;
            let mut seen: Vec<String> = Vec::new();
            for _ in 0..4 {
                let mut metric = json!({"type": "dimension", "ordering": "lexicographic"});
                if let Some(s) = &stop {
                    metric["previousStop"] = json!(s);
                }
                if inverted {
                    metric = json!({"type": "inverted", "metric": metric});
                }
                let body = native_ok(app, &topn(json!("k"), metric, 2)).await;
                let Some(rows) = body.get(0).and_then(|b| b["result"].as_array().cloned()) else {
                    break;
                };
                for row in &rows {
                    seen.push(row["k"].as_str().expect("key").to_string());
                }
                if rows.is_empty() {
                    break;
                }
                stop = seen.last().cloned();
            }
            let mut want = vec!["a", "b", "c", "e", "f"];
            if inverted {
                want.reverse();
            }
            assert_eq!(seen, want, "inverted = {inverted}");
        }
    }
}

/// Buckets come out in time order even when segment ids are not.
#[tokio::test]
async fn topn_buckets_are_in_time_order() {
    let segments = vec![counted(T0 + HOUR, &[("a", 2)]), counted(T0, &[("a", 1)])];
    let mut query = topn(json!("k"), json!("cnt"), 1);
    query["granularity"] = json!("hour");
    assert_native(
        &segments,
        &query,
        json!([
            {"timestamp": "2024-01-01T00:00:00.000Z", "result": [{"k": "a", "cnt": 1}]},
            {"timestamp": "2024-01-01T01:00:00.000Z", "result": [{"k": "a", "cnt": 2}]}
        ]),
    )
    .await;
}

/// A group whose metric is null ranks below every real value, including
/// negative ones.
#[tokio::test]
async fn null_metric_ranks_last() {
    let mut a = Row::new(T0, "neg", 0);
    a.nv = Some(-5);
    let segments = vec![vec![a], vec![Row::new(T0 + HOUR, "none", 0)]];
    let mut query = topn(json!("k"), json!("s"), 1);
    query["aggregations"] = json!([{"type": "longMax", "name": "s", "fieldName": "nv"}]);
    assert_native(
        &segments,
        &query,
        json!([{"timestamp": "2024-01-01T00:00:00.000Z", "result": [{"k": "neg", "s": -5}]}]),
    )
    .await;
}

/// `minTopNThreshold` is Druid's speed-for-accuracy switch.  FerroDruid is
/// exact unless the query asks for it, and refuses a value it can not read.
#[tokio::test]
async fn min_topn_threshold_is_opt_in() {
    let (split, _) = split_and_single(&skewed()).await;
    let mut query = topn(json!("k"), json!("cnt"), 2);
    let first = |body: &Value| body[0]["result"][0].clone();

    query["context"] = json!({"minTopNThreshold": 1});
    assert_eq!(
        first(&native_ok(&split, &query).await),
        json!({"k": "a", "cnt": 10})
    );
    query["context"] = json!({"minTopNThreshold": "1000"});
    assert_eq!(
        first(&native_ok(&split, &query).await),
        json!({"k": "x", "cnt": 16})
    );
    query["context"] = json!({"minTopNThreshold": "many"});
    let (status, body) = multiseg_common::native(&split, &query).await;
    assert!(!status.is_success(), "{status} {body}");
    assert!(body.to_string().contains("minTopNThreshold"), "{body}");
}
