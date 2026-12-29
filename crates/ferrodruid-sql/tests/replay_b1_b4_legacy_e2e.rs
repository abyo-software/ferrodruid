// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! 1.5.3 regression tests for the Replay-trial silent wrong answers B1-B4
//! under the LEGACY null latch (`useDefaultValueForNull=true`).
//!
//! **This test binary latches the process-global legacy-null mode ON**;
//! the ANSI twin is `replay_b1_b4_ansi_e2e.rs`.  Expected counts are
//! Apache Druid 27.0.0 (legacy null mode) on the same 6 `foo` rows,
//! captured live 2026-12-18 (`replaytrial/druid-compat:27.0.0`).

#[path = "support/replay_foo.rs"]
mod replay_foo;

use ferrodruid_query::DruidQuery;
use ferrodruid_query::filter::FilterSpec;
use replay_foo::{count_where, nulls_count_where};

fn latch_legacy() {
    assert!(
        ferrodruid_common::null_mode::init_legacy_null_mode(true),
        "this test binary requires the legacy-null latch"
    );
}

fn assert_counts(cases: &[(&str, i64)]) {
    latch_legacy();
    for (pred, want) in cases {
        assert_eq!(count_where(pred), *want, "WHERE {pred}");
    }
}

/// B1 legacy: lexicographic, and the ''(=null) row compares as ''.
#[test]
fn b1_legacy_string_range_compare_is_lexicographic() {
    assert_counts(&[
        ("dim1 < 'zzz'", 6),
        ("dim1 >= 'a' AND dim1 < 'b'", 1),
        ("dim1 > '1'", 4),
        ("dim1 <= 'abc'", 5),
        ("dim1 < '2'", 3),
        ("dim1 BETWEEN 'a' AND 'b'", 1),
        ("dim1 NOT BETWEEN 'a' AND 'b'", 5),
        ("dim1 > 1", 2),
    ]);
}

#[test]
fn b2_legacy_numeric_equality_across_types() {
    assert_counts(&[
        ("cnt = 1.0", 6),
        ("m1 = 1", 1),
        ("m2 = 1", 1),
        ("cnt <> 1.0", 0),
        ("m1 IN (1, 2.0)", 2),
    ]);
}

#[test]
fn b3_legacy_time_vs_string_literal_is_cast_to_timestamp() {
    assert_counts(&[
        ("__time >= '2000-01-01 00:00:00'", 6),
        ("__time < '2001-01-01'", 3),
        ("__time BETWEEN '2000-01-01' AND '2000-01-02'", 2),
        ("__time > '2000-01-01T00:00:00Z'", 5),
    ]);
}

/// B4 legacy: Druid 27 folds NULL literals for string columns by SQL
/// three-valued logic too; a NUMERIC NULL literal is the numeric default
/// under legacy (`m1 NOT IN (1, NULL)`: Druid 27 answers 5).
#[test]
fn b4_legacy_null_in_list() {
    assert_counts(&[
        ("dim1 IN (NULL)", 0),
        ("dim1 IN ('abc', NULL)", 1),
        ("dim1 NOT IN ('abc', NULL)", 0),
        ("dim1 IN ('abc', NULL) OR dim1 = 'def'", 2),
        ("NOT (dim1 IN (NULL))", 0),
        ("dim1 NOT IN ('abc')", 5),
        ("dim1 IS NULL", 1),
        ("m1 NOT IN (1, NULL)", 5),
    ]);
}

/// 1.5.3 (Codex R1): legacy NULL cells read as ''/0 (Druid 27 answers);
/// `NOT BETWEEN NULL AND 5` on a numeric column is `n > 5` there too.
/// `m1 NOT IN (1, NULL)` keeps ignoring the NULL entry: Druid 27 answers
/// `value NOT IN (1, NULL)` = `value NOT IN (1)` = 20 on the R1 data,
/// zero-valued rows included.
#[test]
fn legacy_null_cells() {
    latch_legacy();
    for (pred, want) in [
        ("n <> 3", 5),
        ("NOT (n > 3)", 4),
        ("n NOT BETWEEN NULL AND 5", 2),
        ("NOT (n BETWEEN NULL AND 5)", 2),
        ("n BETWEEN NULL AND 5", 0),
        ("n NOT IN (3)", 5),
        ("dim1 NOT LIKE 'a%'", 4),
        ("n NOT BETWEEN 1 AND 7", 3),
        ("dim1 <> 'a'", 5),
        ("dim1 NOT IN ('a', 'b')", 4),
        ("n IS NULL", 0),
        ("dim1 IS NULL", 3),
        ("n NOT IN (3, NULL)", 5),
        ("NOT (dim1 < 'b')", 1),
    ] {
        assert_eq!(nulls_count_where(pred), want, "WHERE {pred}");
    }
}

/// 1.5.3 (Codex R2, Druid 27.0.0 on foo): a failed numeric CAST is the
/// legacy default 0, and a numeric comparison orders the ''/null row
/// before every number.
#[test]
fn legacy_failed_cast_is_zero() {
    assert_counts(&[
        ("m1 > CAST('foo' AS BIGINT)", 6),
        ("m1 = CAST('2.5' AS BIGINT)", 1),
        ("dim1 <= 2", 5),
    ]);
}

/// 1.5.3 (Codex R3, Druid 27.0.0 on foo).
#[test]
fn legacy_druid_cast_conversion() {
    assert_counts(&[
        ("cnt = CAST('true' AS BIGINT)", 6),
        ("m1 = 2 AND m1 = CAST('2.5' AS BIGINT)", 1),
        ("m1 > CAST('1.9' AS BIGINT)", 5),
    ]);
}

/// Codex R5 (Druid 27.0.0 on foo): a padded numeric string is a failed
/// cast, which is 0 under the legacy null mode.
#[test]
fn legacy_padded_number_cast_is_zero() {
    assert_counts(&[
        ("cnt = CAST(' 1 ' AS BIGINT)", 0),
        ("NOT (cnt = CAST(' 1 ' AS BIGINT))", 6),
    ]);
}

/// Codex R6: the legacy failed cast is exactly the numeric 0.
#[test]
fn legacy_failed_cast_plans_zero() {
    latch_legacy();
    let DruidQuery::Timeseries(ts) = replay_foo::plan("cnt = CAST(' 1 ' AS BIGINT)") else {
        panic!("timeseries");
    };
    let Some(FilterSpec::Selector { value, .. }) = ts.filter else {
        panic!("selector, got {:?}", ts.filter);
    };
    assert_eq!(value, Some(serde_json::json!(0)));
}

/// Codex R7 (Druid 27.0.0 on foo_nulls): a range comparison with NULL is
/// UNKNOWN in legacy mode too, also on a numeric column.
#[test]
fn legacy_null_range_operands() {
    latch_legacy();
    for pred in [
        "n >= NULL",
        "n >= NULL AND n <= 5",
        "NOT (n >= NULL)",
        "n < NULL",
    ] {
        assert_eq!(nulls_count_where(pred), 0, "WHERE {pred}");
    }
}
