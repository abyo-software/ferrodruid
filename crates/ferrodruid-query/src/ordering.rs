// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Comparison rules shared by topN ranking and groupBy ordering.
//!
//! The per-segment execution and the broker merge both rank through these
//! functions, so an answer can not depend on how the rows were split into
//! segments.

use std::cmp::Ordering;

use serde_json::Value;

use ferrodruid_common::error::{DruidError, Result};

use crate::helpers::{is_sketch_envelope, numeric_agg_cell};

/// How text values are ordered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SortOrder {
    /// By characters.
    Lexicographic,
    /// By numeric value; text that is not a number comes first.
    Numeric,
    /// By length, then by characters.
    Strlen,
}

impl SortOrder {
    /// Read a Druid sort order name.  Absent means lexicographic.
    ///
    /// # Errors
    ///
    /// Returns [`DruidError::Query`] for an order this engine does not
    /// implement, because any other order would select the wrong rows as soon
    /// as a limit applies.
    pub(crate) fn parse(name: Option<&str>) -> Result<Self> {
        match name {
            None | Some("lexicographic") => Ok(Self::Lexicographic),
            Some("numeric") => Ok(Self::Numeric),
            Some("strlen") => Ok(Self::Strlen),
            Some(other) => Err(DruidError::Query(format!(
                "sort order '{other}' is not supported; use lexicographic, numeric or strlen"
            ))),
        }
    }

    /// Compare two text values.  Equal only when the texts are equal, so the
    /// order is total.
    pub(crate) fn compare_text(self, a: &str, b: &str) -> Ordering {
        let primary = match self {
            Self::Lexicographic => Ordering::Equal,
            Self::Numeric => NumericRank::of_text(a).cmp(&NumericRank::of_text(b)),
            Self::Strlen => a.chars().count().cmp(&b.chars().count()),
        };
        primary.then_with(|| a.cmp(b))
    }
}

/// The rank of one numeric cell.  Null (and anything that is not a number)
/// ranks below every number, which is also how SQL orders it: last in a
/// descending order and first in an ascending one.
///
/// A sketch envelope ranks by its `estimate` ([`numeric_agg_cell`]).  Two
/// integers compare as integers, so sums above 2^53 keep their order.
#[derive(Debug, Clone, Copy)]
pub(crate) enum NumericRank {
    /// No value.
    Null,
    /// An integer.
    Long(i64),
    /// A finite floating-point number.
    Double(f64),
}

impl NumericRank {
    /// Rank of a result cell.
    pub(crate) fn of(value: Option<&Value>) -> Self {
        let Some(value) = value else {
            return Self::Null;
        };
        if let Some(n) = value.as_i64() {
            return Self::Long(n);
        }
        numeric_agg_cell(value).map_or(Self::Null, Self::from_f64)
    }

    /// Rank of a text value under a numeric order.
    fn of_text(text: &str) -> Self {
        if let Ok(n) = text.parse::<i64>() {
            return Self::Long(n);
        }
        text.parse::<f64>().map_or(Self::Null, Self::from_f64)
    }

    /// A non-finite number is written as JSON null, so it ranks as null too.
    pub(crate) fn from_f64(value: f64) -> Self {
        if value.is_finite() {
            Self::Double(value)
        } else {
            Self::Null
        }
    }

    /// `true` when there is no number to rank.
    pub(crate) fn is_null(self) -> bool {
        matches!(self, Self::Null)
    }

    /// A total order: numbers by value, then exactly where `f64` rounds two
    /// large integers to the same number.
    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
    pub(crate) fn cmp(&self, other: &Self) -> Ordering {
        let parts = |rank: &Self| match rank {
            Self::Null => None,
            Self::Long(n) => Some((*n as f64, i128::from(*n))),
            Self::Double(f) => Some((*f, *f as i128)),
        };
        match (parts(self), parts(other)) {
            (Some((a, exact_a)), Some((b, exact_b))) => a
                .partial_cmp(&b)
                .unwrap_or(Ordering::Equal)
                .then_with(|| exact_a.cmp(&exact_b)),
            (a, b) => a.is_some().cmp(&b.is_some()),
        }
    }
}

/// Compare two cells of one output column under `order`, null first.
///
/// Numbers and sketch estimates compare by value when `order` is numeric or
/// when the column is a metric (`is_metric`).  A numeric dimension in
/// lexicographic order compares by its text, as Druid documents.
pub(crate) fn compare_cells(
    a: Option<&Value>,
    b: Option<&Value>,
    order: SortOrder,
    is_metric: bool,
) -> Ordering {
    let a = a.filter(|v| !v.is_null());
    let b = b.filter(|v| !v.is_null());
    let (Some(a), Some(b)) = (a, b) else {
        return a.is_some().cmp(&b.is_some());
    };
    let (rank_a, rank_b) = (NumericRank::of(Some(a)), NumericRank::of(Some(b)));
    let by_value =
        is_metric || order == SortOrder::Numeric || is_sketch_envelope(a) || is_sketch_envelope(b);
    if by_value && !(rank_a.is_null() && rank_b.is_null()) {
        let text_rank = |v: &Value, rank: NumericRank| match v.as_str() {
            Some(s) if !is_metric => NumericRank::of_text(s),
            _ => rank,
        };
        return text_rank(a, rank_a).cmp(&text_rank(b, rank_b));
    }
    // A text aggregate (`stringFirst`) has no declared order of its own.
    let order = if is_metric {
        SortOrder::Lexicographic
    } else {
        order
    };
    let text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_owned);
    match (a.as_str(), b.as_str()) {
        (Some(a), Some(b)) => order.compare_text(a, b),
        _ => order.compare_text(&text(a), &text(b)),
    }
}

/// The natural order of two values of one grouping dimension: null first,
/// numbers by value, text by characters.
pub(crate) fn compare_dimension_values(a: Option<&Value>, b: Option<&Value>) -> Ordering {
    let kind = |v: Option<&Value>| match v {
        None | Some(Value::Null) => 0u8,
        Some(Value::Bool(_)) => 1,
        Some(Value::Number(_)) => 2,
        Some(Value::String(_)) => 3,
        Some(_) => 4,
    };
    kind(a).cmp(&kind(b)).then_with(|| match (a, b) {
        (Some(Value::Bool(a)), Some(Value::Bool(b))) => a.cmp(b),
        (Some(a @ Value::Number(_)), Some(b @ Value::Number(_))) => {
            NumericRank::of(Some(a)).cmp(&NumericRank::of(Some(b)))
        }
        (Some(Value::String(a)), Some(Value::String(b))) => a.cmp(b),
        (Some(a), Some(b)) if kind(Some(a)) == 4 => a.to_string().cmp(&b.to_string()),
        _ => Ordering::Equal,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn numeric_order_reads_text_numbers() {
        let cmp = |a: &str, b: &str| {
            compare_cells(Some(&json!(a)), Some(&json!(b)), SortOrder::Numeric, false)
        };
        assert_eq!(cmp("9", "10"), Ordering::Less);
        assert_eq!(cmp("abc", "-5"), Ordering::Less);
        assert_eq!(cmp("abc", "abd"), Ordering::Less);
    }

    #[test]
    fn large_integers_keep_their_order() {
        let a = json!(9_007_199_254_740_993_i64);
        let b = json!(9_007_199_254_740_992_i64);
        assert_eq!(
            compare_cells(Some(&a), Some(&b), SortOrder::Lexicographic, true),
            Ordering::Greater
        );
    }

    #[test]
    fn metric_numbers_compare_by_value_without_a_declared_order() {
        assert_eq!(
            compare_cells(
                Some(&json!(9)),
                Some(&json!(10)),
                SortOrder::Lexicographic,
                true
            ),
            Ordering::Less
        );
    }

    #[test]
    fn unknown_order_is_refused() {
        assert!(SortOrder::parse(Some("version")).is_err());
        assert!(SortOrder::parse(None).is_ok());
    }
}
