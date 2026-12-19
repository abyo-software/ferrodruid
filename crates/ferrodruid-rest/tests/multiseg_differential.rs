// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Differential test: random queries over the same rows, split over several
//! segments and all in one.  Both layouts must give the same answer, in the
//! same order.  A second check compares grouped SQL with totals counted
//! directly from the rows, so that a bug shared by both layouts shows too.
//!
//! The seeds are fixed; a failure prints the seed and the query.

mod multiseg_common;

use std::collections::BTreeMap;

use axum::Router;
use axum::http::StatusCode;
use multiseg_common::{ALL_TIME, HOUR, Row, T0, native, split_and_single, sql};
use serde_json::{Value, json};

const DATASETS: u64 = 12;
const QUERIES: usize = 150;

/// SplitMix64: small, seeded and the same on every platform.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % n as u64).expect("small")
    }

    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + i64::try_from(self.below(usize::try_from(high - low).expect("range"))).expect("fits")
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    /// `count` different items, in random order.
    fn sample<T: Clone>(&mut self, items: &[T], count: usize) -> Vec<T> {
        let mut pool = items.to_vec();
        (0..count.min(items.len()))
            .map(|_| pool.swap_remove(self.below(pool.len())))
            .collect()
    }
}

/// Segments whose busiest keys differ from segment to segment, with every
/// timestamp used once and fractions that add up exactly in any order.
fn dataset(rng: &mut Rng) -> Vec<Vec<Row>> {
    let segments = 2 + rng.below(4);
    let keys = 4 + rng.below(40);
    let mut serial = 0;
    (0..segments)
        .map(|segment| {
            let favourite = rng.below(keys);
            let start = T0 + i64::try_from(segment).expect("small") * 5 * HOUR;
            (0..40 + rng.below(160))
                .map(|_| {
                    serial += 1;
                    let key = if rng.one_in(3) {
                        favourite
                    } else {
                        rng.below(keys)
                    };
                    let ts = start + rng.range(0, 7) * HOUR + serial * 1000;
                    let mut row = Row::new(ts, &format!("k{key}"), rng.range(-50, 200));
                    if rng.one_in(15) {
                        row.k = None;
                    } else if rng.one_in(20) {
                        row.k = Some(String::new());
                    }
                    row.city = format!("c{}", rng.below(5));
                    row.code = rng.range(0, 6);
                    row.nv = (!rng.one_in(3)).then(|| rng.range(-9, 99));
                    row.x = Some(rng.range(-400, 4000) as f64 / 4.0);
                    row
                })
                .collect()
        })
        .collect()
}

const AGGREGATES: &[&str] = &[
    "COUNT(*)",
    "COUNT(nv)",
    "SUM(v)",
    "SUM(x)",
    "MIN(v)",
    "MAX(v)",
    "MIN(nv)",
    "MAX(nv)",
    "SUM(nv)",
    "MIN(x)",
    "MAX(x)",
    "AVG(v)",
    "AVG(x)",
    "COUNT(DISTINCT city)",
    "COUNT(DISTINCT code)",
    "APPROX_COUNT_DISTINCT(k)",
    "EARLIEST(v)",
    "LATEST(v)",
    "EARLIEST(x)",
    "LATEST(nv)",
    "SUM(v) * 2 + COUNT(*)",
    "SUM(v) / COUNT(*)",
];

fn where_clause(rng: &mut Rng) -> String {
    let condition = match rng.below(8) {
        0 => format!("city = 'c{}'", rng.below(6)),
        1 => format!("city <> 'c{}'", rng.below(5)),
        2 => format!("v > {}", rng.range(-40, 150)),
        3 => "k IS NOT NULL".to_string(),
        4 => format!("code IN ({}, {})", rng.below(6), rng.below(6)),
        5 => "__time >= TIMESTAMP '2024-01-01 04:00:00'".to_string(),
        _ => return String::new(),
    };
    format!(" WHERE {condition}")
}

fn comparison(rng: &mut Rng, operand: &str) -> String {
    let low = rng.range(-20, 60);
    match rng.below(8) {
        0 => format!("{operand} BETWEEN {low} AND {}", low + rng.range(1, 400)),
        1 => format!("NOT ({operand} > {})", low * 10),
        2 => format!("{low} < {operand}"),
        _ => {
            let op = *rng.pick(&[">", ">=", "<", "<=", "<>", "="]);
            format!("{operand} {op} {low}")
        }
    }
}

fn paging(rng: &mut Rng) -> String {
    let mut text = String::new();
    if !rng.one_in(4) {
        text += &format!(" LIMIT {}", 1 + rng.below(12));
        if rng.one_in(3) {
            text += &format!(" OFFSET {}", rng.below(6));
        }
    }
    text
}

fn grouped_sql(rng: &mut Rng) -> String {
    let count = rng.below(3);
    let keys = rng.sample(&["k", "city", "code", "TIME_FLOOR(__time, 'PT1H')"], count);
    let count = 1 + rng.below(3);
    let aggregates = rng.sample(AGGREGATES, count);
    let mut columns: Vec<String> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| format!("{key} AS d{i}"))
        .collect();
    columns.extend(
        aggregates
            .iter()
            .enumerate()
            .map(|(i, agg)| format!("{agg} AS a{i}")),
    );
    let mut text = format!("SELECT {} FROM ev{}", columns.join(", "), where_clause(rng));
    if keys.is_empty() {
        return text;
    }
    text += &format!(" GROUP BY {}", keys.join(", "));
    if rng.one_in(2) {
        // An alias, a selected aggregate, or one that is not selected.
        let operand = match rng.below(3) {
            0 => format!("a{}", rng.below(aggregates.len())),
            1 => (*rng.pick(&aggregates)).to_string(),
            _ => (*rng.pick(&AGGREGATES[..14])).to_string(),
        };
        text += &format!(" HAVING {}", comparison(rng, &operand));
        if rng.one_in(3) {
            let joiner = *rng.pick(&["AND", "OR"]);
            text += &format!(" {joiner} {}", comparison(rng, "COUNT(*)"));
        }
    }
    if !rng.one_in(5) {
        let mut names: Vec<String> = (0..keys.len()).map(|i| format!("d{i}")).collect();
        names.extend((0..aggregates.len()).map(|i| format!("a{i}")));
        let count = 1 + rng.below(2);
        let order: Vec<String> = rng
            .sample(&names, count)
            .iter()
            .map(|name| format!("{name} {}", rng.pick(&["ASC", "DESC"])))
            .collect();
        text += &format!(" ORDER BY {}", order.join(", "));
    }
    text + &paging(rng)
}

fn random_sql(rng: &mut Rng) -> String {
    match rng.below(12) {
        0 => format!(
            "SELECT __time, k, v, x FROM ev{} ORDER BY __time {}{}",
            where_clause(rng),
            rng.pick(&["ASC", "DESC"]),
            paging(rng)
        ),
        1 => format!(
            "SELECT DISTINCT {} FROM ev{} ORDER BY 1{}",
            rng.pick(&["k", "city", "code"]),
            where_clause(rng),
            paging(rng)
        ),
        2 => format!(
            "SELECT __time, city, v, {} OVER (PARTITION BY city ORDER BY __time) AS w FROM ev{}",
            rng.pick(&["ROW_NUMBER()", "SUM(v)", "LAG(v)", "COUNT(*)"]),
            where_clause(rng),
        ),
        3 => format!(
            "SELECT k, city, SUM(v) AS s FROM ev GROUP BY {} HAVING COUNT(*) > {}",
            rng.pick(&[
                "ROLLUP(k, city)",
                "CUBE(k, city)",
                "GROUPING SETS ((k), (city), ())"
            ]),
            rng.below(8)
        ),
        _ => grouped_sql(rng),
    }
}

fn native_aggregators() -> Value {
    json!([
        {"type": "count", "name": "n"},
        {"type": "longSum", "name": "s", "fieldName": "v"},
        {"type": "longMin", "name": "lo", "fieldName": "nv"},
        {"type": "doubleMax", "name": "hi", "fieldName": "x"},
        {"type": "longFirst", "name": "first", "fieldName": "v"},
        {"type": "stringLast", "name": "last", "fieldName": "city", "maxStringBytes": 64},
        {"type": "cardinality", "name": "cities", "fields": ["city"]},
        {"type": "filtered", "name": "fs",
         "filter": {"type": "selector", "dimension": "city", "value": "c2"},
         "aggregator": {"type": "doubleSum", "name": "fs", "fieldName": "x"}},
    ])
}

fn native_having(rng: &mut Rng) -> Value {
    let leaf = |rng: &mut Rng| {
        json!({
            "type": *rng.pick(&["greaterThan", "lessThan"]),
            "aggregation": *rng.pick(&["n", "s", "lo", "cities", "mean"]),
            "value": rng.range(0, 80),
        })
    };
    match rng.below(4) {
        0 => json!({"type": "not", "havingSpec": leaf(rng)}),
        1 => json!({"type": "and", "havingSpecs": [leaf(rng), leaf(rng)]}),
        2 => json!({"type": "or", "havingSpecs": [leaf(rng), leaf(rng)]}),
        _ => leaf(rng),
    }
}

fn random_native(rng: &mut Rng) -> Value {
    let intervals = match rng.below(4) {
        0 => json!(["2024-01-01T02:00:00Z/2024-01-01T09:30:00Z"]),
        1 => json!([
            "2024-01-01T01:00:00Z/2024-01-01T06:00:00Z",
            "2024-01-01T11:00:00Z/2024-01-01T13:00:00Z"
        ]),
        _ => json!([ALL_TIME]),
    };
    let mut query = json!({
        "dataSource": "ev", "intervals": intervals,
        "granularity": *rng.pick(&["all", "all", "hour"]),
        "aggregations": native_aggregators(),
        "postAggregations": [{"type": "arithmetic", "name": "mean", "fn": "/", "fields": [
            {"type": "fieldAccess", "name": "s", "fieldName": "s"},
            {"type": "fieldAccess", "name": "n", "fieldName": "n"}]}],
    });
    if rng.one_in(3) {
        query["filter"] = json!({"type": "selector", "dimension": "city",
                                 "value": format!("c{}", rng.below(6))});
    }
    match rng.below(6) {
        0 | 1 => {
            query["queryType"] = json!("topN");
            query["dimension"] = json!(*rng.pick(&["k", "city", "code"]));
            query["threshold"] = json!(1 + rng.below(8));
            let metric = *rng.pick(&["n", "s", "lo", "hi", "mean", "cities"]);
            query["metric"] = match rng.below(4) {
                0 => json!({"type": "inverted",
                            "metric": {"type": "numeric", "metric": metric}}),
                1 => json!({"type": "dimension", "ordering": "lexicographic",
                            "previousStop": format!("k{}", rng.below(9))}),
                _ => json!(metric),
            };
        }
        2 | 3 => {
            query["queryType"] = json!("groupBy");
            let count = 1 + rng.below(2);
            query["dimensions"] = json!(rng.sample(&["k", "city", "code"], count));
            if rng.one_in(2) {
                query["having"] = native_having(rng);
            }
            if !rng.one_in(3) {
                let direction = *rng.pick(&["ascending", "descending"]);
                query["limitSpec"] = json!({
                    "type": "default", "limit": 1 + rng.below(10), "offset": rng.below(4),
                    "columns": [{"dimension": *rng.pick(&["n", "s", "mean", "hi"]),
                                 "direction": direction, "dimensionOrder": "numeric"}]
                });
            }
        }
        4 => {
            query["queryType"] = json!("timeseries");
            query["descending"] = json!(rng.one_in(2));
            query["context"] = json!({"skipEmptyBuckets": rng.one_in(2)});
        }
        _ => {
            query = json!({
                "queryType": "scan", "dataSource": "ev", "intervals": query["intervals"],
                "columns": ["__time", "k", "v"], "resultFormat": "compactedList",
                "order": *rng.pick(&["ascending", "descending"]),
                "limit": 1 + rng.below(40), "offset": rng.below(30)
            });
        }
    }
    query
}

/// Rows in a fixed order, for answers whose order the query leaves open.
fn unordered(body: &Value) -> Vec<String> {
    let mut rows: Vec<String> = body
        .as_array()
        .map(|rows| rows.iter().map(Value::to_string).collect())
        .unwrap_or_default();
    rows.sort();
    rows
}

/// A scan answer as one list of rows: the split into batches is free.
fn scan_rows(body: &Value) -> Vec<Value> {
    body.as_array()
        .into_iter()
        .flatten()
        .flat_map(|batch| batch["events"].as_array().cloned().unwrap_or_default())
        .collect()
}

#[tokio::test]
async fn sql_answers_do_not_depend_on_the_segment_layout() {
    let mut answered = 0;
    for seed in 0..DATASETS {
        let mut rng = Rng(seed);
        let (split, single) = split_and_single(&dataset(&mut rng)).await;
        for _ in 0..QUERIES {
            let query = random_sql(&mut rng);
            let one = sql(&single, &query).await;
            let many = sql(&split, &query).await;
            assert_eq!(many.0, one.0, "seed {seed}: {query}\n{}\n{}", many.1, one.1);
            if one.0 != StatusCode::OK {
                continue;
            }
            answered += 1;
            if query.contains("ORDER BY") && !query.contains("OVER") {
                assert_eq!(many.1, one.1, "seed {seed}: {query}");
            } else if query.contains("LIMIT") {
                let rows = |body: &Value| body.as_array().map(Vec::len);
                assert_eq!(rows(&many.1), rows(&one.1), "seed {seed}: {query}");
            } else {
                assert_eq!(
                    unordered(&many.1),
                    unordered(&one.1),
                    "seed {seed}: {query}"
                );
            }
        }
    }
    let asked = usize::try_from(DATASETS).expect("small") * QUERIES;
    assert!(answered * 10 >= asked * 9, "{answered} of {asked} answered");
}

#[tokio::test]
async fn native_answers_do_not_depend_on_the_segment_layout() {
    let mut answered = 0;
    for seed in 100..100 + DATASETS {
        let mut rng = Rng(seed);
        let (split, single) = split_and_single(&dataset(&mut rng)).await;
        for _ in 0..QUERIES {
            let query = random_native(&mut rng);
            let one = native(&single, &query).await;
            let many = native(&split, &query).await;
            assert_eq!(many.0, one.0, "seed {seed}: {query}\n{}\n{}", many.1, one.1);
            if one.0 != StatusCode::OK {
                continue;
            }
            answered += 1;
            if query["queryType"] == "scan" {
                assert_eq!(
                    scan_rows(&many.1),
                    scan_rows(&one.1),
                    "seed {seed}: {query}"
                );
            } else if query["queryType"] == "groupBy" && query.get("limitSpec").is_none() {
                assert_eq!(
                    unordered(&many.1),
                    unordered(&one.1),
                    "seed {seed}: {query}"
                );
            } else {
                assert_eq!(many.1, one.1, "seed {seed}: {query}");
            }
        }
    }
    let asked = usize::try_from(DATASETS).expect("small") * QUERIES;
    assert!(answered * 10 >= asked * 9, "{answered} of {asked} answered");
}

/// Count, sum and largest `v` per key, straight from the rows.
fn totals(segments: &[Vec<Row>]) -> BTreeMap<String, (i64, i64, i64)> {
    let mut totals = BTreeMap::new();
    for row in segments.iter().flatten() {
        let Some(key) = &row.k else { continue };
        let entry = totals.entry(key.clone()).or_insert((0, 0, i64::MIN));
        entry.0 += 1;
        entry.1 += row.v;
        entry.2 = entry.2.max(row.v);
    }
    totals
}

#[tokio::test]
async fn grouped_sql_matches_totals_counted_from_the_rows() {
    for seed in 200..200 + DATASETS {
        let mut rng = Rng(seed);
        let segments = dataset(&mut rng);
        let (split, single) = split_and_single(&segments).await;
        let totals = totals(&segments);
        for _ in 0..40 {
            let floor = rng.range(0, 20);
            let limit = 1 + rng.below(10);
            let offset = rng.below(4);
            let mut rows: Vec<(&String, &(i64, i64, i64))> = totals
                .iter()
                .filter(|(_, total)| total.0 >= floor)
                .collect();
            let (order, descending) = *rng.pick(&[("n", true), ("s", true), ("s", false)]);
            let rank = |total: &(i64, i64, i64)| if order == "n" { total.0 } else { total.1 };
            rows.sort_by(|a, b| {
                let by_rank = rank(a.1).cmp(&rank(b.1));
                let by_rank = if descending {
                    by_rank.reverse()
                } else {
                    by_rank
                };
                by_rank.then_with(|| a.0.cmp(b.0))
            });
            let expected: Vec<Value> = rows
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|(k, (n, s, top))| json!({"k": k, "n": n, "s": s, "top": top}))
                .collect();
            let query = format!(
                "SELECT k, COUNT(*) AS n, SUM(v) AS s, MAX(v) AS top FROM ev \
                 WHERE k IS NOT NULL GROUP BY k HAVING COUNT(*) >= {floor} \
                 ORDER BY {order} {}, k LIMIT {limit} OFFSET {offset}",
                if descending { "DESC" } else { "ASC" }
            );
            check_totals(&[&split, &single], seed, &query, &expected).await;
        }
    }
}

async fn check_totals(apps: &[&Router], seed: u64, query: &str, expected: &[Value]) {
    for app in apps {
        let (status, body) = sql(app, query).await;
        assert_eq!(status, StatusCode::OK, "seed {seed}: {query}\n{body}");
        assert_eq!(body, json!(expected), "seed {seed}: {query}");
    }
}
