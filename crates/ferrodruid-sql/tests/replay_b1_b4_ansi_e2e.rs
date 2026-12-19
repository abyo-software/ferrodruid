// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! 1.5.3 regression tests for the Replay-trial silent wrong answers B1-B4
//! (ANSI null mode, the default).  Every case returned HTTP 200 with a
//! wrong count in v1.5.2.
//!
//! Fixture: the 6-row `foo` table of Apache Druid's own Calcite tests
//! (`dim1` STRING, `cnt` LONG, `m1` FLOAT, `m2` DOUBLE).  Expected counts
//! are Apache Druid 31.0.2 (ANSI) on the same rows, captured live
//! 2026-12-18 (`replaytrial/druid-compat:31.0.2`, datasource
//! `foo_native`).  The legacy-null twin is `replay_b1_b4_legacy_e2e.rs`
//! (own process: the null mode is a process-global latch).

#[path = "support/replay_foo.rs"]
mod replay_foo;

use ferrodruid_query::DruidQuery;
use ferrodruid_query::filter::FilterSpec;
use replay_foo::{count_where, nulls_count_where, plan};

fn assert_counts(cases: &[(&str, i64)]) {
    for (pred, want) in cases {
        assert_eq!(count_where(pred), *want, "WHERE {pred}");
    }
}

/// B1: a string range comparison was planned as an `ordering: numeric`
/// bound, so every non-numeric string failed the f64 parse and matched
/// nothing (`dim1 < 'zzz'`: Druid 6, v1.5.2 0).
#[test]
fn b1_string_range_compare_is_lexicographic() {
    assert_counts(&[
        ("dim1 < 'zzz'", 6),
        ("dim1 >= 'a' AND dim1 < 'b'", 1),
        ("dim1 > '1'", 4),
        ("dim1 <= 'abc'", 5),
        ("dim1 < '2'", 3),
        ("dim1 BETWEEN 'a' AND 'b'", 1),
        ("dim1 NOT BETWEEN 'a' AND 'b'", 5),
        // A numeric literal casts the string column (Druid: numeric).
        ("dim1 > 1", 2),
        // A string literal against a numeric column is cast to a number.
        ("m1 > '2'", 4),
        ("cnt < 2", 6),
    ]);
}

#[test]
fn b1_plan_orders_string_bounds_lexicographically() {
    let DruidQuery::Timeseries(ts) = plan("dim1 < 'zzz'") else {
        panic!("expected a timeseries plan");
    };
    let Some(FilterSpec::Bound { ordering, .. }) = ts.filter else {
        panic!("expected a bound filter, got {:?}", ts.filter);
    };
    assert_eq!(ordering.as_deref(), Some("lexicographic"));
    let DruidQuery::Timeseries(ts) = plan("m1 >= 2.5") else {
        panic!("expected a timeseries plan");
    };
    let Some(FilterSpec::Bound { ordering, .. }) = ts.filter else {
        panic!("expected a bound filter, got {:?}", ts.filter);
    };
    assert_eq!(ordering.as_deref(), Some("numeric"));
}

/// B2: numeric equality across types string-compared "1" with "1.0" in
/// ANSI mode (`cnt = 1.0`: Druid 6, v1.5.2 0).
#[test]
fn b2_numeric_equality_across_types() {
    assert_counts(&[
        ("cnt = 1.0", 6),
        ("cnt = 1", 6),
        ("m1 = 1", 1),
        ("m1 = 1.0", 1),
        ("m2 = 1", 1),
        ("cnt <> 1.0", 0),
        ("m1 <> 1", 5),
        ("m1 IN (1, 2.0)", 2),
        ("cnt IN (1.0)", 6),
    ]);
}

/// B3: `__time` compared with a string literal (`__time >= '2000-01-01
/// 00:00:00'`: Druid 6, v1.5.2 0) — Druid casts the literal to a
/// timestamp.
#[test]
fn b3_time_vs_string_literal_is_cast_to_timestamp() {
    assert_counts(&[
        ("__time >= '2000-01-01 00:00:00'", 6),
        ("__time < '2001-01-01'", 3),
        ("__time BETWEEN '2000-01-01' AND '2000-01-02'", 2),
        ("__time = '2000-01-01 00:00:00'", 1),
        ("__time > '2000-01-01T00:00:00Z'", 5),
        ("__time >= TIMESTAMP '2000-01-02 00:00:00'", 5),
    ]);
}

#[test]
fn b3_unparseable_time_literal_fails_instead_of_matching_nothing() {
    let stmt = ferrodruid_sql::parse_druid_sql(
        "SELECT COUNT(*) AS c FROM foo WHERE __time >= 'not a time'",
    )
    .expect("parse");
    let err = ferrodruid_sql::plan_sql(&stmt, &replay_foo::schema())
        .expect_err("an uncastable literal must fail the query");
    assert!(err.to_string().contains("TIMESTAMP"), "{err}");
}

/// B4: SQL three-valued logic with NULL in an IN list (`IN (NULL)`:
/// Druid 0, v1.5.2 1; `NOT IN ('abc', NULL)`: Druid 0, v1.5.2 4).
#[test]
fn b4_null_in_list_follows_three_valued_logic() {
    assert_counts(&[
        ("dim1 IN (NULL)", 0),
        ("dim1 IN ('abc', NULL)", 1),
        ("dim1 NOT IN ('abc', NULL)", 0),
        ("dim1 IN ('abc', NULL) OR dim1 = 'def'", 2),
        ("NOT (dim1 IN (NULL))", 0),
        ("NOT (dim1 NOT IN ('abc', NULL))", 1),
        ("dim1 NOT IN ('abc')", 5),
        ("dim1 IN ('', 'abc')", 2),
        ("m1 IN (1, NULL)", 1),
        ("m1 NOT IN (1, NULL)", 0),
        ("dim1 = NULL", 0),
        ("dim1 <> NULL", 0),
        ("NOT (dim1 = NULL)", 0),
        ("dim1 IS NULL", 0),
    ]);
}

/// The empty-match shape: `COUNT(*)` over a filter that matches nothing
/// answers one row with 0 (Druid), also when the filter compiles to the
/// typed fast path (a numeric bound, or the `false` filter B4 plans).
#[test]
fn empty_match_count_answers_zero_not_an_empty_result() {
    for pred in ["cnt > 100", "m1 > 100", "dim1 IN (NULL)"] {
        assert_eq!(replay_foo::timeseries_rows(pred), 1, "WHERE {pred}");
        assert_eq!(count_where(pred), 0, "WHERE {pred}");
    }
}

/// 1.5.3 (Codex R1): SQL three-valued logic over NULL CELLS in ANSI mode —
/// a comparison with a NULL cell is UNKNOWN, so neither it nor an
/// enclosing NOT is TRUE for that row (`n <> 3`: Druid 3, v1.5.2 5).
#[test]
fn null_cells_follow_three_valued_logic_under_not() {
    for (pred, want) in [
        ("n <> 3", 3),
        ("NOT (n > 3)", 2),
        ("n NOT BETWEEN NULL AND 5", 2),
        ("NOT (n BETWEEN NULL AND 5)", 2),
        ("n BETWEEN NULL AND 5", 0),
        ("n NOT IN (3)", 3),
        ("NOT (n IN (3, 7))", 2),
        ("dim1 NOT LIKE 'a%'", 2),
        ("NOT (dim1 LIKE 'a%')", 2),
        ("n BETWEEN 1 AND 7", 3),
        ("n NOT BETWEEN 1 AND 7", 1),
        ("NOT (n = 3 OR n IS NULL)", 3),
        ("NOT (n = 3 AND dim1 = 'a')", 4),
        ("dim1 <> 'a'", 3),
        ("NOT (dim1 = 'a')", 3),
        ("dim1 NOT IN ('a', 'b')", 2),
        ("NOT (NOT (n > 3))", 2),
        ("n IS NULL", 2),
        ("dim1 IS NULL", 2),
        ("n = '3'", 1),
        ("n > '2'", 3),
        ("NOT (dim1 < 'b')", 1),
        ("n NOT IN (3, NULL)", 0),
        ("NOT (n NOT IN (3, NULL))", 1),
        ("dim1 IN ('a', NULL) OR n > 5", 3),
    ] {
        assert_eq!(nulls_count_where(pred), want, "WHERE {pred}");
    }
}

/// 1.5.3 (Codex R1): literal typing without a schema (MSQ, role-split)
/// keeps a numeric ordering for a numeric-looking string, and a numeric
/// CAST of a string literal stays numeric.
#[test]
fn literal_typing_without_schema_and_with_numeric_casts() {
    let ordering_of = |sql: &str, schema: &ferrodruid_sql::planner::DataSourceSchema| {
        let stmt = ferrodruid_sql::parse_druid_sql(sql).expect("parse");
        let planned = ferrodruid_sql::plan_sql(&stmt, schema).expect("plan");
        let DruidQuery::Timeseries(ts) = planned.native_query else {
            panic!("timeseries");
        };
        let Some(FilterSpec::Bound { ordering, .. }) = ts.filter else {
            panic!("bound, got {:?}", ts.filter);
        };
        ordering
    };
    let empty = ferrodruid_sql::planner::DataSourceSchema {
        name: "t".to_string(),
        dimensions: Vec::new(),
        metrics: Vec::new(),
        time_column: "__time".to_string(),
        join_schemas: Vec::new(),
    };
    assert_eq!(
        ordering_of("SELECT COUNT(*) AS c FROM t WHERE n > '2'", &empty).as_deref(),
        Some("numeric")
    );
    assert_eq!(
        ordering_of("SELECT COUNT(*) AS c FROM t WHERE s < 'zzz'", &empty).as_deref(),
        Some("lexicographic")
    );
    assert_eq!(
        ordering_of(
            "SELECT COUNT(*) AS c FROM foo WHERE dim1 > CAST('2' AS BIGINT)",
            &replay_foo::schema()
        )
        .as_deref(),
        Some("numeric")
    );
    // `dim1 > 2` numerically: "10.1" only ("" and "def"/"abc" are not numbers).
    assert_eq!(count_where("dim1 > CAST('2' AS BIGINT)"), 1);
}

/// 1.5.3 (Codex R1): a JOIN inside a UNION ALL branch fails closed instead
/// of running the branch without its join.
#[test]
fn join_inside_union_all_fails_closed() {
    let stmt = ferrodruid_sql::parse_druid_sql(
        "SELECT a.dim1 FROM foo a JOIN foo b ON a.dim1 = b.dim1 UNION ALL SELECT dim1 FROM foo",
    )
    .expect("parse");
    let err = ferrodruid_sql::plan_sql(&stmt, &replay_foo::schema()).expect_err("must fail");
    assert!(err.to_string().contains("UNION ALL"), "{err}");
}

/// 1.5.3 (Codex R2, checked against Druid 31.0.2 on foo): an integer CAST
/// truncates, a failed numeric CAST is NULL, and a numeric comparison of
/// a string column orders non-numbers before every number.
#[test]
fn numeric_casts_and_numeric_order_of_strings() {
    assert_counts(&[
        ("m1 = CAST('2.5' AS BIGINT)", 1),
        ("m1 > CAST('foo' AS BIGINT)", 0),
        ("NOT (dim1 > CAST('2' AS BIGINT))", 5),
        ("NOT (dim1 > 2)", 5),
        ("dim1 <= 2", 5),
        ("dim1 > 2", 1),
    ]);
    let stmt = ferrodruid_sql::parse_druid_sql(
        "SELECT COUNT(*) AS c FROM foo WHERE __time >= CAST(CAST('-9223372036854775808' AS BIGINT) AS DATE)",
    )
    .expect("parse");
    assert!(ferrodruid_sql::plan_sql(&stmt, &replay_foo::schema()).is_err());
}

/// 1.5.3 (Codex R3, Druid 31.0.2 on foo): CAST conversion like Druid's
/// ExprEval — nested numeric casts truncate, 'true' is 1, and truncation
/// (not rounding) is what an integer CAST does.
#[test]
fn druid_cast_conversion() {
    assert_counts(&[
        ("m1 = CAST(CAST('2.5' AS DOUBLE) AS BIGINT)", 1),
        ("cnt = CAST('true' AS BIGINT)", 6),
        ("m1 = 2 AND m1 = CAST('2.5' AS BIGINT)", 1),
        ("m1 > CAST('1.9' AS BIGINT)", 5),
        ("m1 > CAST('-1.5' AS BIGINT)", 6),
    ]);
}

/// 1.5.3 (Codex R4): a DOUBLE cast materializes the double (an integer
/// beyond 2^53 rounds), booleans and numbers are not trimmed, and the
/// folded literals are pinned directly.
#[test]
fn cast_literals_fold_like_druid() {
    let lower_of = |pred: &str| {
        let DruidQuery::Timeseries(ts) = plan(pred) else {
            panic!("timeseries");
        };
        match ts.filter {
            Some(FilterSpec::Bound { lower, .. }) => lower,
            Some(FilterSpec::Selector { value, .. }) => value.map(|v| v.to_string()),
            other => panic!("unexpected filter {other:?}"),
        }
    };
    assert_eq!(
        lower_of("m1 > CAST('-1.5' AS BIGINT)").as_deref(),
        Some("-1")
    );
    assert_eq!(
        lower_of("cnt > CAST(CAST('9007199254740993' AS DOUBLE) AS BIGINT)").as_deref(),
        Some("9007199254740992")
    );
    assert_counts(&[
        ("m1 = 2 AND m1 = CAST(CAST('2.5' AS DOUBLE) AS BIGINT)", 1),
        ("cnt = CAST(' true ' AS BIGINT)", 0),
    ]);
}

/// Codex R5 (Druid 31.0.2 on foo): FLOAT casts evaluate as DOUBLE, and a
/// padded numeric string is a failed cast (NULL: also NOT is not TRUE).
#[test]
fn float_cast_and_padded_numbers() {
    let DruidQuery::Timeseries(ts) = plan("cnt > CAST(CAST('16777217' AS FLOAT) AS BIGINT)") else {
        panic!("timeseries");
    };
    let Some(FilterSpec::Bound { lower, .. }) = ts.filter else {
        panic!("bound, got {:?}", ts.filter);
    };
    assert_eq!(lower.as_deref(), Some("16777217"));
    assert_counts(&[
        ("cnt = CAST(' 1 ' AS BIGINT)", 0),
        ("NOT (cnt = CAST(' 1 ' AS BIGINT))", 0),
    ]);
}

/// Codex R6: a VARCHAR CAST of a folded number is a string again, so the
/// comparison stays lexicographic (`dim1 < '2'` on foo: 3, Druid 31).
#[test]
fn varchar_cast_of_a_number_stays_lexicographic() {
    let DruidQuery::Timeseries(ts) = plan("dim1 < CAST(CAST('2' AS BIGINT) AS VARCHAR)") else {
        panic!("timeseries");
    };
    let Some(FilterSpec::Bound { ordering, .. }) = ts.filter else {
        panic!("bound, got {:?}", ts.filter);
    };
    assert_eq!(ordering.as_deref(), Some("lexicographic"));
    assert_counts(&[("dim1 < CAST(CAST('2' AS BIGINT) AS VARCHAR)", 3)]);
}

/// Codex R7 (Druid 27 and 31 on foo_nulls: 0 / 0 / 0): a range comparison
/// with NULL is UNKNOWN; and VARCHAR casts use Druid's string forms.
#[test]
fn null_range_operands_and_varchar_string_forms() {
    for pred in ["n >= NULL", "n >= NULL AND n <= 5", "NOT (n >= NULL)"] {
        assert_eq!(nulls_count_where(pred), 0, "WHERE {pred}");
    }
    let upper_of = |pred: &str| {
        let DruidQuery::Timeseries(ts) = plan(pred) else {
            panic!("timeseries");
        };
        let Some(FilterSpec::Bound {
            upper, ordering, ..
        }) = ts.filter
        else {
            panic!("bound, got {:?}", ts.filter);
        };
        (upper, ordering)
    };
    assert_eq!(
        upper_of("dim1 < CAST(TIMESTAMP '2024-01-01 00:00:00' AS VARCHAR)"),
        (
            Some("2024-01-01 00:00:00".to_string()),
            Some("lexicographic".to_string())
        )
    );
    assert_eq!(
        upper_of("dim1 < CAST(CAST('10000000' AS DOUBLE) AS VARCHAR)").0,
        Some("1.0E7".to_string())
    );
}

/// Full-diff review: a numeric CAST accepts Guava's `D` suffix.
#[test]
fn numeric_cast_accepts_a_double_suffix() {
    assert_counts(&[("cnt = CAST('1D' AS BIGINT)", 6)]);
}

/// Codex additional round 1: a suffixed CAST literal is parsed as a double
/// (rounding beyond 2^53), and embedded whitespace is a failed cast.
#[test]
fn suffixed_cast_literals_parse_as_doubles() {
    let DruidQuery::Timeseries(ts) = plan("cnt > CAST('9007199254740993D' AS BIGINT)") else {
        panic!("timeseries");
    };
    let Some(FilterSpec::Bound { lower, .. }) = ts.filter else {
        panic!("bound, got {:?}", ts.filter);
    };
    assert_eq!(lower.as_deref(), Some("9007199254740992"));
    assert_counts(&[("cnt = CAST('1 D' AS BIGINT)", 0)]);
}
