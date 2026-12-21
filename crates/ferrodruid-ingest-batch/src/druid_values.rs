// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! How Druid reads JSON values as dimensions and as aggregator inputs.
//!
//! Measured on Druid 31.0.2. The two differ: `" 6"`, `"1,000"` and `"1.9"`
//! are NULL in a LONG dimension, and 6, 1000 and 1 for `longSum`.

use std::sync::LazyLock;

use ferrodruid_common::java::double_to_string;
use serde_json::Value;

/// Marks the text of a floating-point value that is not finite, so that it is
/// not taken for the text `NaN` of a string column. Input can hold any text, so
/// the mark is another one in every process; it is never stored.
static NOT_FINITE: LazyLock<String> = LazyLock::new(|| {
    use std::hash::BuildHasher as _;
    let random = || std::hash::RandomState::new().hash_one(std::process::id());
    format!("\u{10FFFF}{:016x}{:016x}:", random(), random())
});

/// A floating-point value of a binary format. JSON has no number for one that
/// is not finite: it becomes a marked text, which a numeric column refuses and
/// a string column stores without the mark.
pub(crate) fn from_double(v: f64) -> Value {
    serde_json::Number::from_f64(v).map_or_else(
        || {
            let text = if v.is_nan() {
                "NaN"
            } else if v > 0.0 {
                "Infinity"
            } else {
                "-Infinity"
            };
            Value::String(format!("{}{text}", *NOT_FINITE))
        },
        Value::Number,
    )
}

/// Whether `v` was a floating-point value that is not finite.
pub(crate) fn is_not_finite(v: &Value) -> bool {
    v.as_str()
        .is_some_and(|s| s.starts_with(NOT_FINITE.as_str()))
}

fn unmarked(s: &str) -> &str {
    s.strip_prefix(NOT_FINITE.as_str()).unwrap_or(s)
}

/// `v` for a message.
pub(crate) fn shown(v: &Value) -> String {
    v.to_string().replace(NOT_FINITE.as_str(), "")
}

/// The value of a LONG dimension. Numbers are cut to the range of LONG, a
/// string must be a whole number in this range.
pub(crate) fn dim_long(v: &Value) -> Option<i64> {
    match v {
        Value::Bool(b) => Some(i64::from(*b)),
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(to_long)),
        Value::String(s) => whole_number(s),
        _ => None,
    }
}

/// The value of a DOUBLE or FLOAT dimension. It may not be finite.
pub(crate) fn dim_double(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => parse_double(s),
        _ => None,
    }
}

/// The text of a value in a string dimension, as Java prints it. `None`: NULL.
pub(crate) fn dim_text(v: &Value) -> Option<String> {
    (!v.is_null()).then(|| java_text(v))
}

fn java_text(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::String(s) => unmarked(s).to_owned(),
        Value::Number(n) => n
            .as_i64()
            .map(|i| i.to_string())
            .or_else(|| n.as_f64().map(double_to_string))
            .unwrap_or_else(|| n.to_string()),
        Value::Array(a) => {
            let items: Vec<String> = a.iter().map(java_text).collect();
            format!("[{}]", items.join(", "))
        }
        Value::Object(o) => {
            let items: Vec<String> = o
                .iter()
                .map(|(k, v)| format!("{k}={}", java_text(v)))
                .collect();
            format!("{{{}}}", items.join(", "))
        }
    }
}

/// A metric value in the domain of its aggregator.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum MetricValue {
    Long(i64),
    Double(f64),
}

/// The input of a `long*` aggregator.
pub(crate) fn metric_long(v: &Value) -> Option<i64> {
    metric_number(v).map(|n| match n {
        MetricValue::Long(l) => l,
        MetricValue::Double(d) => to_long(d),
    })
}

/// The input of a `double*` or `float*` aggregator. It may not be finite.
#[allow(clippy::cast_precision_loss)]
pub(crate) fn metric_double(v: &Value) -> Option<f64> {
    metric_number(v).map(|n| match n {
        MetricValue::Long(l) => l as f64,
        MetricValue::Double(d) => d,
    })
}

fn metric_number(v: &Value) -> Option<MetricValue> {
    match v {
        Value::Number(n) => n
            .as_i64()
            .map(MetricValue::Long)
            .or_else(|| n.as_f64().map(MetricValue::Double)),
        Value::String(s) => {
            // Java's `trim`, then every comma goes.
            let s = s.trim_matches(|c: char| c <= ' ').replace(',', "");
            s.parse()
                .map(MetricValue::Long)
                .ok()
                .or_else(|| parse_double(&s).map(MetricValue::Double))
        }
        _ => None,
    }
}

/// Java's `(long) d`: cut to the range, NaN is 0.
#[allow(clippy::cast_possible_truncation)]
fn to_long(d: f64) -> i64 {
    d as i64
}

/// `[+-]digits[.digits][e[+-]digits]` split into sign, digits and the number
/// of digits before the point. `None`: something else.
fn decimal(s: &str) -> Option<(bool, String, i64)> {
    let negative = s.starts_with('-');
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mantissa, exponent) = match s.split_once(['e', 'E']) {
        Some((m, e)) => {
            let digits = e.strip_prefix(['+', '-']).unwrap_or(e);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (m, e.parse::<i32>().ok()?)
        }
        None => (s, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let point = i64::try_from(whole.len()).ok()? + i64::from(exponent);
    Some((negative, digits, point))
}

/// An exact whole number in the range of LONG.
fn whole_number(s: &str) -> Option<i64> {
    let (negative, digits, point) = decimal(s)?;
    let leading = digits.bytes().take_while(|b| *b == b'0').count();
    let digits = digits[leading..].trim_end_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let point = usize::try_from(point - i64::try_from(leading).ok()?).ok()?;
    if digits.len() > point || point > 19 {
        return None;
    }
    let sign = if negative { "-" } else { "" };
    format!("{sign}{digits:0<point$}").parse().ok()
}

/// Java's `Double.valueOf` without its hexadecimal form.
fn parse_double(s: &str) -> Option<f64> {
    let s = unmarked(s);
    match s.strip_prefix(['+', '-']).unwrap_or(s) {
        "NaN" => return Some(f64::NAN),
        "Infinity" if s.starts_with('-') => return Some(f64::NEG_INFINITY),
        "Infinity" => return Some(f64::INFINITY),
        _ => {}
    }
    let s = s.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(s);
    decimal(s)?;
    s.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Only this process knows the mark of a value that is not finite.
    #[test]
    fn a_text_is_not_taken_for_a_marked_one() {
        let text = json!("\u{10FFFF}abc");
        assert_eq!(dim_text(&text).as_deref(), Some("\u{10FFFF}abc"));
        assert!(!is_not_finite(&json!("\u{10FFFF}NaN")));
        let nan = from_double(f64::NAN);
        assert!(is_not_finite(&nan));
        assert_eq!(dim_text(&nan).as_deref(), Some("NaN"));
        assert_eq!(shown(&nan), "\"NaN\"");
    }

    /// Value, LONG dimension, DOUBLE dimension, `longSum`, `doubleSum`.
    type Case = (Value, Option<i64>, Option<f64>, Option<i64>, Option<f64>);

    #[test]
    fn numbers_are_read_as_in_druid() {
        const MAX: i64 = i64::MAX;
        const INF: f64 = f64::INFINITY;
        let e19 = 9.223_372_036_854_776e18;
        let cases: Vec<Case> = vec![
            (json!(" 6"), None, None, Some(6), Some(6.0)),
            (json!("6 "), None, None, Some(6), Some(6.0)),
            (json!("+7"), Some(7), Some(7.0), Some(7), Some(7.0)),
            (json!("-8"), Some(-8), Some(-8.0), Some(-8), Some(-8.0)),
            (json!("8.0"), Some(8), Some(8.0), Some(8), Some(8.0)),
            (json!("1e3"), Some(1000), Some(1e3), Some(1000), Some(1e3)),
            (json!("1d"), None, Some(1.0), Some(1), Some(1.0)),
            (json!("5L"), None, None, None, None),
            (json!("1,000"), None, None, Some(1000), Some(1e3)),
            (json!("0x10"), None, None, None, None),
            (
                json!(MAX.to_string()),
                Some(MAX),
                Some(e19),
                Some(MAX),
                Some(e19),
            ),
            (
                json!("9223372036854775808"),
                None,
                Some(e19),
                Some(MAX),
                Some(e19),
            ),
            (
                json!("9007199254740993.0"),
                Some(9_007_199_254_740_993),
                Some(9_007_199_254_740_992.0),
                Some(9_007_199_254_740_992),
                Some(9_007_199_254_740_992.0),
            ),
            (json!("1.9"), None, Some(1.9), Some(1), Some(1.9)),
            (json!("-1.9"), None, Some(-1.9), Some(-1), Some(-1.9)),
            (json!("inf"), None, None, None, None),
            (json!("nan"), None, None, None, None),
            (json!("Infinity"), None, Some(INF), Some(MAX), Some(INF)),
            (
                json!("-Infinity"),
                None,
                Some(-INF),
                Some(i64::MIN),
                Some(-INF),
            ),
            (json!("1e400"), None, Some(INF), Some(MAX), Some(INF)),
            (json!(".5"), None, Some(0.5), Some(0), Some(0.5)),
            (json!("5."), Some(5), Some(5.0), Some(5), Some(5.0)),
            (json!("true"), None, None, None, None),
            (json!(""), None, None, None, None),
            (json!(true), Some(1), None, None, None),
            (json!(false), Some(0), None, None, None),
            (json!(-1.9), Some(-1), Some(-1.9), Some(-1), Some(-1.9)),
            (
                json!(9_223_372_036_854_775_808_u64),
                Some(MAX),
                Some(e19),
                Some(MAX),
                Some(e19),
            ),
            (
                json!(-1e30),
                Some(i64::MIN),
                Some(-1e30),
                Some(i64::MIN),
                Some(-1e30),
            ),
            (json!([3]), None, None, None, None),
            (json!({"a": 1}), None, None, None, None),
            (json!(null), None, None, None, None),
        ];
        for (v, long, double, long_sum, double_sum) in cases {
            assert_eq!(dim_long(&v), long, "LONG dimension {v}");
            assert_eq!(dim_double(&v), double, "DOUBLE dimension {v}");
            assert_eq!(metric_long(&v), long_sum, "longSum {v}");
            assert_eq!(metric_double(&v), double_sum, "doubleSum {v}");
        }
        assert!(dim_double(&json!("NaN")).is_some_and(f64::is_nan));
        assert_eq!(metric_long(&json!("NaN")), Some(0));
    }

    #[test]
    fn whole_numbers_are_exact() {
        for (s, want) in [
            ("-9223372036854775808", Some(i64::MIN)),
            ("-9223372036854775809", None),
            ("9223372036854775807.0", Some(i64::MAX)),
            ("9223372036854775807.9", None),
            ("92233720368547758.07e2", Some(i64::MAX)),
            ("000000000000000000000012", Some(12)),
            ("120e-1", Some(12)),
            ("125e-1", None),
            ("0e999999999", Some(0)),
            ("1e999999999", None),
            ("1e99999999999", None),
            ("1e", None),
            (".", None),
            ("--1", None),
        ] {
            assert_eq!(whole_number(s), want, "{s}");
        }
    }

    #[test]
    fn texts_are_those_of_java() {
        for (v, want) in [
            (json!(1e8), "1.0E8"),
            (json!(12_345_678.9), "1.23456789E7"),
            (json!(0.0001), "1.0E-4"),
            (json!(-0.0), "-0.0"),
            (json!(1), "1"),
            (
                json!(12_345_678_901_234_567_890_u64),
                "1.2345678901234567E19",
            ),
            (json!(true), "true"),
            (
                json!({"a": 1, "b": [1, "x", null, 250_000_000.0], "c": {"d": true}}),
                "{a=1, b=[1, x, null, 2.5E8], c={d=true}}",
            ),
        ] {
            assert_eq!(dim_text(&v).as_deref(), Some(want));
        }
        assert_eq!(dim_text(&Value::Null), None);
    }
}
