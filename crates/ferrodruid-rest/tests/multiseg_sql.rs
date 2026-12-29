// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! SQL HAVING, ORDER BY, LIMIT and OFFSET over several segments.

mod multiseg_common;

use multiseg_common::{HOUR, Row, T0, assert_sql, assert_sql_refused, counted};
use serde_json::{Value, json};

/// Counts: a=12, b=9, c=3, x=16.  `v` is 1 per row, so SUM(v) = COUNT(*).
fn skewed() -> Vec<Vec<Row>> {
    vec![
        counted(T0, &[("a", 10), ("b", 9), ("x", 8)]),
        counted(T0 + HOUR, &[("c", 3), ("a", 2), ("x", 8)]),
    ]
}

/// Check a HAVING condition by the keys it keeps.
async fn assert_having(condition: &str, keys: &[&str]) {
    let expected: Vec<Value> = keys.iter().map(|k| json!({"k": k})).collect();
    assert_sql(
        &skewed(),
        &format!("SELECT k FROM ev GROUP BY k HAVING {condition} ORDER BY k"),
        json!(expected),
    )
    .await;
}

// ---------------------------------------------------------------------------
// HAVING names
// ---------------------------------------------------------------------------

/// The alias is not `cnt`, which is the only name that used to work.
#[tokio::test]
async fn having_count_star_with_any_alias() {
    assert_sql(
        &skewed(),
        "SELECT k, COUNT(*) AS trips FROM ev GROUP BY k HAVING COUNT(*) > 10 ORDER BY k",
        json!([{"k": "a", "trips": 12}, {"k": "x", "trips": 16}]),
    )
    .await;
}

/// An unrelated aggregate that happens to be called `cnt` must not be used.
#[tokio::test]
async fn having_does_not_match_by_a_guessed_name() {
    let mut segments = skewed();
    for row in segments.iter_mut().flatten() {
        row.v = 100;
    }
    assert_sql(
        &segments,
        "SELECT k, SUM(v) AS cnt FROM ev GROUP BY k HAVING COUNT(*) > 12 ORDER BY k",
        json!([{"k": "x", "cnt": 1600}]),
    )
    .await;
}

#[tokio::test]
async fn having_aggregate_that_is_not_selected() {
    assert_having("COUNT(*) > 10", &["a", "x"]).await;
    assert_having("SUM(v) < 10", &["b", "c"]).await;
    assert_having("AVG(v) = 1 AND COUNT(*) < 4", &["c"]).await;
    assert_having(
        "COUNT(DISTINCT city) = 1 AND MAX(v) = 1",
        &["a", "b", "c", "x"],
    )
    .await;
    assert_having("SUM(v) / COUNT(*) = 1 AND COUNT(*) = 16", &["x"]).await;
}

/// A hidden HAVING aggregate stays out of the answer.
#[tokio::test]
async fn having_helpers_are_not_returned() {
    assert_sql(
        &skewed(),
        "SELECT k, MIN(v) AS lo FROM ev GROUP BY k HAVING COUNT(*) >= 16",
        json!([{"k": "x", "lo": 1}]),
    )
    .await;
}

#[tokio::test]
async fn having_bounds_are_inclusive_where_sql_says_so() {
    assert_having("COUNT(*) >= 12", &["a", "x"]).await;
    assert_having("COUNT(*) > 12", &["x"]).await;
    assert_having("COUNT(*) <= 9", &["b", "c"]).await;
    assert_having("COUNT(*) < 9", &["c"]).await;
    assert_having("COUNT(*) = 9", &["b"]).await;
    assert_having("COUNT(*) <> 9", &["a", "c", "x"]).await;
    assert_having("12 <= COUNT(*)", &["a", "x"]).await;
    assert_having("COUNT(*) BETWEEN 9 AND 12", &["a", "b"]).await;
    assert_having("COUNT(*) NOT BETWEEN 9 AND 12", &["c", "x"]).await;
    assert_having("COUNT(*) IN (3, 16)", &["c", "x"]).await;
    assert_having("COUNT(*) NOT IN (3, 16)", &["a", "b"]).await;
    assert_having("NOT (COUNT(*) > 9 OR COUNT(*) < 4)", &["b"]).await;
}

/// A null aggregate satisfies no comparison, negated or not.
#[tokio::test]
async fn having_null_aggregate_is_never_true() {
    let mut a = Row::new(T0, "a", 1);
    a.x = Some(5.0);
    let segments = vec![vec![a], vec![Row::new(T0 + HOUR, "b", 1)]];
    for condition in ["MAX(x) > 1", "NOT (MAX(x) < 1)", "MAX(x) <> 1"] {
        assert_sql(
            &segments,
            &format!("SELECT k FROM ev GROUP BY k HAVING {condition}"),
            json!([{"k": "a"}]),
        )
        .await;
    }
}

#[tokio::test]
async fn having_on_a_numeric_group_key() {
    let mut segments = skewed();
    for (i, row) in segments.iter_mut().flatten().enumerate() {
        row.code = i64::try_from(i % 3).expect("small");
    }
    assert_sql(
        &segments,
        "SELECT code FROM ev GROUP BY code HAVING code >= 1 ORDER BY code",
        json!([{"code": 1}, {"code": 2}]),
    )
    .await;
}

/// A name that resolves to nothing is an error, not an empty answer.
#[tokio::test]
async fn having_that_can_not_be_resolved_is_refused() {
    for (condition, needle) in [
        ("nope > 1", "nope"),
        ("city > 1", "city"),
        ("k > 1", "k"),
        ("COUNT(*) > 'ten'", "HAVING"),
        ("COUNT(*) > SUM(v)", "HAVING"),
    ] {
        assert_sql_refused(
            &skewed(),
            &format!("SELECT k, COUNT(*) AS c FROM ev GROUP BY k HAVING {condition}"),
            needle,
        )
        .await;
    }
    assert_sql_refused(&skewed(), "SELECT k FROM ev HAVING k > 1", "HAVING").await;
}

// ---------------------------------------------------------------------------
// HAVING, ORDER BY, LIMIT and OFFSET must survive every query type
// ---------------------------------------------------------------------------

/// This shape became a topN, which has no HAVING, and lost the condition.
#[tokio::test]
async fn having_with_order_and_limit_is_kept() {
    assert_sql(
        &skewed(),
        "SELECT k, COUNT(*) AS c FROM ev GROUP BY k HAVING COUNT(*) < 13 ORDER BY c DESC LIMIT 2",
        json!([{"k": "a", "c": 12}, {"k": "b", "c": 9}]),
    )
    .await;
}

#[tokio::test]
async fn offset_is_applied_to_grouped_queries() {
    assert_sql(
        &skewed(),
        "SELECT k, COUNT(*) AS c FROM ev GROUP BY k ORDER BY c DESC LIMIT 2 OFFSET 1",
        json!([{"k": "a", "c": 12}, {"k": "b", "c": 9}]),
    )
    .await;
    assert_sql(
        &skewed(),
        "SELECT k, COUNT(*) AS c FROM ev GROUP BY k ORDER BY c DESC OFFSET 3",
        json!([{"k": "c", "c": 3}]),
    )
    .await;
}

/// The second ORDER BY key decides between equal counts.
#[tokio::test]
async fn every_order_by_key_counts() {
    let mut rows = counted(T0, &[("a", 2), ("b", 2), ("c", 2)]);
    for row in &mut rows {
        row.v = match row.k.as_deref() {
            Some("a") => 1,
            Some("b") => 3,
            _ => 2,
        };
    }
    let (first, second) = rows.split_at(3);
    assert_sql(
        &[first.to_vec(), second.to_vec()],
        "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM ev GROUP BY k ORDER BY c DESC, s DESC LIMIT 2",
        json!([{"k": "b", "c": 2, "s": 6}, {"k": "c", "c": 2, "s": 4}]),
    )
    .await;
}

/// Four hourly buckets with 1, 4, 2 and 3 rows, stored out of time order.
fn hourly() -> Vec<Vec<Row>> {
    vec![
        [
            counted(T0 + 2 * HOUR, &[("a", 2)]),
            counted(T0 + HOUR, &[("a", 3)]),
        ]
        .concat(),
        [counted(T0, &[("a", 1)]), counted(T0 + HOUR, &[("a", 1)])].concat(),
        counted(T0 + 3 * HOUR, &[("a", 3)]),
    ]
}

fn bucket(hour: i64, count: i64) -> Value {
    json!({"t": format!("2024-01-01T{hour:02}:00:00.000Z"), "c": count})
}

const BY_HOUR: &str = "SELECT TIME_FLOOR(__time, 'PT1H') AS t, COUNT(*) AS c FROM ev GROUP BY 1";

#[tokio::test]
async fn time_buckets_come_out_in_time_order() {
    let all = json!([bucket(0, 1), bucket(1, 4), bucket(2, 2), bucket(3, 3)]);
    assert_sql(&hourly(), BY_HOUR, all.clone()).await;
    assert_sql(&hourly(), &format!("{BY_HOUR} ORDER BY t"), all).await;
}

#[tokio::test]
async fn time_buckets_honour_order_limit_offset_and_having() {
    for (tail, expected) in [
        (
            "ORDER BY t DESC",
            json!([bucket(3, 3), bucket(2, 2), bucket(1, 4), bucket(0, 1)]),
        ),
        (
            "ORDER BY c DESC LIMIT 2",
            json!([bucket(1, 4), bucket(3, 3)]),
        ),
        (
            "ORDER BY t LIMIT 2 OFFSET 1",
            json!([bucket(1, 4), bucket(2, 2)]),
        ),
        ("LIMIT 1", json!([bucket(0, 1)])),
        ("HAVING COUNT(*) > 2", json!([bucket(1, 4), bucket(3, 3)])),
        ("ORDER BY 2 LIMIT 1", json!([bucket(0, 1)])),
    ] {
        assert_sql(&hourly(), &format!("{BY_HOUR} {tail}"), expected).await;
    }
}

/// Ordering by the time bucket next to another dimension was ignored.
#[tokio::test]
async fn time_bucket_and_dimension_can_be_ordered_by_time() {
    assert_sql(
        &hourly(),
        "SELECT TIME_FLOOR(__time, 'PT1H') AS t, k, COUNT(*) AS c FROM ev GROUP BY 1, 2 \
         ORDER BY t DESC LIMIT 2",
        json!([
            {"t": "2024-01-01T03:00:00.000Z", "k": "a", "c": 3},
            {"t": "2024-01-01T02:00:00.000Z", "k": "a", "c": 2}
        ]),
    )
    .await;
}

/// A total is one row, so these two ask for no rows at all.
#[tokio::test]
async fn limit_zero_and_offset_apply_to_a_total() {
    for tail in ["LIMIT 0", "OFFSET 1"] {
        assert_sql(
            &skewed(),
            &format!("SELECT COUNT(*) AS c FROM ev {tail}"),
            json!([]),
        )
        .await;
    }
    assert_sql(
        &skewed(),
        "SELECT COUNT(*) AS c FROM ev ORDER BY c LIMIT 5",
        json!([{"c": 40}]),
    )
    .await;
}

/// `useApproximateTopN: false` plans a groupBy, as in Druid.
#[tokio::test]
async fn use_approximate_topn_selects_the_native_query() {
    let app = multiseg_common::app(&skewed()).await;
    let query = "SELECT k, COUNT(*) AS c FROM ev GROUP BY k ORDER BY c DESC LIMIT 2";
    for (flag, kind) in [
        (json!(true), "topN"),
        (json!(false), "groupBy"),
        (json!("false"), "groupBy"),
    ] {
        let context = json!({"useApproximateTopN": flag});
        let (_, plan) =
            multiseg_common::sql_ctx(&app, &format!("EXPLAIN PLAN FOR {query}"), context.clone())
                .await;
        assert!(plan.to_string().contains(kind), "{flag}: {plan}");
        let (_, rows) = multiseg_common::sql_ctx(&app, query, context).await;
        assert_eq!(rows, json!([{"k": "x", "c": 16}, {"k": "a", "c": 12}]));
    }
    let (status, body) =
        multiseg_common::sql_ctx(&app, query, json!({"useApproximateTopN": "maybe"})).await;
    assert!(status.is_client_error(), "{status} {body}");
}

// ---------------------------------------------------------------------------
// Clauses that used to be dropped
// ---------------------------------------------------------------------------

#[tokio::test]
async fn select_distinct_returns_each_value_once() {
    let segments = skewed();
    assert_sql(
        &segments,
        "SELECT DISTINCT k FROM ev ORDER BY k",
        json!([{"k": "a"}, {"k": "b"}, {"k": "c"}, {"k": "x"}]),
    )
    .await;
    assert_sql(
        &segments,
        "SELECT DISTINCT k AS name, city FROM ev WHERE k <> 'a' ORDER BY name DESC LIMIT 2",
        json!([{"name": "x", "city": "c"}, {"name": "c", "city": "c"}]),
    )
    .await;
}

#[tokio::test]
async fn clauses_that_nothing_applies_are_refused() {
    let segments = skewed();
    for (query, needle) in [
        ("SELECT DISTINCT * FROM ev", "DISTINCT"),
        ("SELECT DISTINCT k FROM ev GROUP BY k, city", "DISTINCT"),
        ("SELECT k FROM ev, other", "several tables"),
        ("SELECT k FROM ev FETCH FIRST 2 ROWS ONLY", "FETCH"),
        (
            "SELECT k, COUNT(*) AS n FROM ev GROUP BY k ORDER BY k NULLS LAST",
            "NULLS",
        ),
        ("SELECT ARRAY_AGG(v ORDER BY v) AS l FROM ev", "ORDER BY"),
    ] {
        assert_sql_refused(&segments, query, needle).await;
    }
}

#[tokio::test]
async fn order_by_may_repeat_the_time_bucket() {
    let segments = skewed();
    let bucket = "TIME_FLOOR(__time, 'PT1H')";
    for (direction, expected) in [
        (
            "",
            json!([{"t": "2024-01-01T00:00:00.000Z", "n": 27}, {"t": "2024-01-01T01:00:00.000Z", "n": 13}]),
        ),
        (
            " DESC LIMIT 1",
            json!([{"t": "2024-01-01T01:00:00.000Z", "n": 13}]),
        ),
    ] {
        assert_sql(
            &segments,
            &format!(
                "SELECT {bucket} AS t, COUNT(*) AS n FROM ev GROUP BY {bucket} \
                 ORDER BY {bucket}{direction}"
            ),
            expected,
        )
        .await;
    }
}

#[tokio::test]
async fn string_agg_keeps_whole_values_over_segments() {
    let segments = vec![
        vec![Row::new(T0, "x", 1)],
        vec![
            Row::new(T0 + HOUR, "a,b", 1),
            Row::new(T0 + HOUR + 1, "y", 1),
        ],
    ];
    for (limit, expected) in [(4, "x"), (5, "x,a,b"), (7, "x,a,b,y")] {
        assert_sql(
            &segments,
            &format!("SELECT STRING_AGG(k, ',', {limit}) AS l FROM ev"),
            json!([{"l": expected}]),
        )
        .await;
    }
}
