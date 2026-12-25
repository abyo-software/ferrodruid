// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Timeseries, scan, window and search queries over several segments.

mod multiseg_common;

use multiseg_common::{ALL_TIME, HOUR, Row, T0, assert_native, assert_sql, counted};
use serde_json::{Value, json};

fn hour(hour: i64) -> String {
    format!("2024-01-01T{hour:02}:00:00.000Z")
}

fn hourly_query(extra: &Value) -> Value {
    let mut query = json!({
        "queryType": "timeseries", "dataSource": "ev", "intervals": [ALL_TIME],
        "granularity": "hour", "aggregations": [{"type": "count", "name": "c"}]
    });
    if let (Some(query), Some(extra)) = (query.as_object_mut(), extra.as_object()) {
        query.extend(extra.clone());
    }
    query
}

fn buckets(rows: &[(i64, i64)]) -> Value {
    json!(
        rows.iter()
            .map(|(h, c)| json!({"timestamp": hour(*h), "result": {"c": c}}))
            .collect::<Vec<_>>()
    )
}

/// The newest rows are in the first segment, and hour 2 is in both.
fn out_of_order() -> Vec<Vec<Row>> {
    vec![
        [
            counted(T0 + 5 * HOUR, &[("a", 2)]),
            counted(T0 + 2 * HOUR, &[("a", 1)]),
        ]
        .concat(),
        [
            counted(T0 + HOUR, &[("a", 3)]),
            counted(T0 + 2 * HOUR, &[("a", 4)]),
        ]
        .concat(),
    ]
}

#[tokio::test]
async fn timeseries_is_in_time_order_with_gaps_filled_once() {
    assert_native(
        &out_of_order(),
        &hourly_query(&json!({})),
        buckets(&[(1, 3), (2, 5), (3, 0), (4, 0), (5, 2)]),
    )
    .await;
    assert_native(
        &out_of_order(),
        &hourly_query(&json!({"descending": true})),
        buckets(&[(5, 2), (4, 0), (3, 0), (2, 5), (1, 3)]),
    )
    .await;
    assert_native(
        &out_of_order(),
        &hourly_query(&json!({"descending": true, "context": {"skipEmptyBuckets": true}})),
        buckets(&[(5, 2), (2, 5), (1, 3)]),
    )
    .await;
}

/// A segment without a matching row reported a bucket at the interval start.
#[tokio::test]
async fn timeseries_has_no_bucket_from_a_segment_without_matches() {
    let segments = vec![
        counted(T0 + 7 * HOUR, &[("a", 1)]),
        counted(T0 + 8 * HOUR, &[("b", 2)]),
    ];
    assert_native(
        &segments,
        &hourly_query(&json!({"filter": {"type": "selector", "dimension": "k", "value": "b"}})),
        buckets(&[(8, 2)]),
    )
    .await;
}

/// An exact distinct count over a gap failed instead of reporting 0.
#[tokio::test]
async fn timeseries_distinct_count_of_an_empty_bucket_is_zero() {
    assert_native(
        &out_of_order(),
        &hourly_query(&json!({"aggregations": [
            {"type": "cardinality", "name": "c", "fields": ["k"], "byRow": false}
        ]})),
        buckets(&[(1, 1), (2, 1), (3, 0), (4, 0), (5, 1)]),
    )
    .await;
}

// ---------------------------------------------------------------------------
// First / last, sums and extremes
// ---------------------------------------------------------------------------

/// Row times run against both the row order and the segment order.
fn first_last_rows() -> Vec<Vec<Row>> {
    let row = |h: i64, k: &str, v: i64, city: &str| {
        let mut row = Row::new(T0 + h * HOUR, k, v);
        row.city = city.to_string();
        // `code` orders the other way round, for the two-argument forms.
        row.code = 100 - h;
        row
    };
    vec![
        vec![
            row(5, "a", 50, "e"),
            row(9, "a", 90, "i"),
            row(6, "a", 60, "f"),
        ],
        vec![
            row(7, "a", 70, "g"),
            row(2, "a", 20, "b"),
            row(3, "b", 30, "c"),
        ],
    ]
}

#[tokio::test]
async fn earliest_and_latest_go_by_time() {
    let expected = json!([{"f": 20, "l": 90, "cf": "b", "cl": "i"}]);
    assert_sql(
        &first_last_rows(),
        "SELECT EARLIEST(v) AS f, LATEST(v) AS l, EARLIEST(city) AS cf, LATEST(city) AS cl FROM ev",
        expected,
    )
    .await;
    assert_sql(
        &first_last_rows(),
        "SELECT k, EARLIEST(v) AS f, LATEST(v) AS l, EARLIEST(v) + LATEST(v) AS s \
         FROM ev GROUP BY k ORDER BY k",
        json!([
            {"k": "a", "f": 20, "l": 90, "s": 110.0},
            {"k": "b", "f": 30, "l": 30, "s": 60.0}
        ]),
    )
    .await;
    assert_sql(
        &first_last_rows(),
        "SELECT k, LATEST(v) AS l FROM ev GROUP BY k ORDER BY l LIMIT 1",
        json!([{"k": "b", "l": 30}]),
    )
    .await;
}

#[tokio::test]
async fn earliest_and_latest_by_another_column() {
    assert_sql(
        &first_last_rows(),
        "SELECT k, EARLIEST(v, code) AS f, LATEST(v, code) AS l FROM ev GROUP BY k ORDER BY k",
        json!([{"k": "a", "f": 90, "l": 20}, {"k": "b", "f": 30, "l": 30}]),
    )
    .await;
}

#[tokio::test]
async fn filtered_last_goes_by_time() {
    assert_native(
        &first_last_rows(),
        &json!({
            "queryType": "timeseries", "dataSource": "ev", "intervals": [ALL_TIME],
            "granularity": "all",
            "aggregations": [{
                "type": "filtered",
                "filter": {"type": "selector", "dimension": "k", "value": "a"},
                "aggregator": {"type": "longLast", "name": "l", "fieldName": "v"}
            }]
        }),
        json!([{"timestamp": "1970-01-01T00:00:00.000Z", "result": {"l": 90}}]),
    )
    .await;
}

/// `f64` can not hold these; the merge used to go through it.
#[tokio::test]
async fn large_integers_stay_exact() {
    let big = (1_i64 << 60) + 1;
    let segments = vec![
        vec![Row::new(T0, "a", big)],
        vec![
            Row::new(T0 + HOUR, "a", big + 1),
            Row::new(T0 + HOUR, "a", 1),
        ],
    ];
    assert_native(
        &segments,
        &json!({
            "queryType": "groupBy", "dataSource": "ev", "intervals": [ALL_TIME],
            "granularity": "all", "dimensions": ["k"],
            "aggregations": [
                {"type": "longSum", "name": "s", "fieldName": "v"},
                {"type": "longMax", "name": "hi", "fieldName": "v"}
            ]
        }),
        json!([{
            "version": "v1", "timestamp": "1970-01-01T00:00:00.000Z",
            "event": {"k": "a", "s": 2 * big + 2, "hi": big + 1}
        }]),
    )
    .await;
}

// ---------------------------------------------------------------------------
// Scan, window and search
// ---------------------------------------------------------------------------

/// Rows with `v` = 0..8 in time order, the even ones in the first segment.
fn interleaved() -> Vec<Vec<Row>> {
    let rows = |start: i64| -> Vec<Row> {
        (start..8)
            .step_by(2)
            .map(|v| Row::new(T0 + v * HOUR, if v < 5 { "a" } else { "b" }, v))
            .collect()
    };
    vec![rows(0), rows(1)]
}

fn values(name: &str, list: &[i64]) -> Value {
    json!(list.iter().map(|v| json!({name: v})).collect::<Vec<_>>())
}

/// Each segment skipped `offset` rows of its own.
#[tokio::test]
async fn scan_offset_counts_merged_rows() {
    for (tail, expected) in [
        ("ORDER BY __time LIMIT 3 OFFSET 2", vec![2, 3, 4]),
        ("ORDER BY __time DESC LIMIT 2 OFFSET 1", vec![6, 5]),
        ("ORDER BY __time OFFSET 6", vec![6, 7]),
        ("ORDER BY __time OFFSET 9", vec![]),
    ] {
        assert_sql(
            &interleaved(),
            &format!("SELECT v FROM ev {tail}"),
            values("v", &expected),
        )
        .await;
    }
}

/// Windows were computed inside each segment.
#[tokio::test]
async fn windows_range_over_all_segments() {
    assert_sql(
        &interleaved(),
        "SELECT v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM ev ORDER BY v",
        json!(
            [1, 2, 3, 4, 5, 1, 2, 3]
                .iter()
                .enumerate()
                .map(|(v, rn)| json!({"v": v, "rn": rn, "k": if v < 5 { "a" } else { "b" }}))
                .collect::<Vec<_>>()
        ),
    )
    .await;
    assert_sql(
        &interleaved(),
        "SELECT v, LAG(v) OVER (ORDER BY v) AS prev FROM ev ORDER BY v DESC LIMIT 2 OFFSET 1",
        json!([{"v": 6, "prev": 5}, {"v": 5, "prev": 4}]),
    )
    .await;
}

fn search(limit: usize, sort: &str) -> Value {
    json!({
        "queryType": "search", "dataSource": "ev", "intervals": [ALL_TIME],
        "searchDimensions": ["k"], "query": {"type": "insensitive_contains", "value": "a"},
        "limit": limit, "sort": {"type": sort}
    })
}

fn hits(list: &[(&str, u64)]) -> Value {
    let hits: Vec<Value> = list
        .iter()
        .map(|(value, count)| json!({"dimension": "k", "value": value, "count": count}))
        .collect();
    json!([{"timestamp": "1970-01-01T00:00:00.000Z", "result": hits}])
}

/// The limit cut each segment's hits, not the answer, and `strlen` was lost.
#[tokio::test]
async fn search_limit_and_sort_apply_to_the_merged_hits() {
    let segments = vec![
        counted(T0, &[("aaa", 1), ("ab", 2)]),
        counted(T0 + HOUR, &[("aa", 1), ("ab", 4), ("a", 1)]),
    ];
    assert_native(
        &segments,
        &search(2, "lexicographic"),
        hits(&[("a", 1), ("aa", 1)]),
    )
    .await;
    assert_native(
        &segments,
        &search(3, "strlen"),
        hits(&[("a", 1), ("aa", 1), ("ab", 6)]),
    )
    .await;
}

// ---------------------------------------------------------------------------
// Time boundary
// ---------------------------------------------------------------------------

#[tokio::test]
async fn time_boundary_covers_all_segments() {
    let segments = interleaved();
    for (bound, result) in [
        (json!(null), json!({"minTime": hour(0), "maxTime": hour(7)})),
        (json!("maxTime"), json!({"maxTime": hour(7)})),
        (json!("minTime"), json!({"minTime": hour(0)})),
    ] {
        assert_native(
            &segments,
            &json!({"queryType": "timeBoundary", "dataSource": "ev", "bound": bound}),
            json!([{"timestamp": hour(0), "result": result}]),
        )
        .await;
    }
}
