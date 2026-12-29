// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Filter specification parsing and evaluation for Druid Native Queries.
//!
//! Filters narrow the set of rows that a query operates on.  The [`FilterSpec`]
//! enum covers all filter types defined by the Druid Native Query API.

use std::collections::HashMap;

use regex::Regex;
use serde::{Deserialize, Serialize};

use ferrodruid_common::error::{DruidError, Result};
use ferrodruid_common::types::SearchQuerySpec;
use ferrodruid_segment::SegmentData;
use ferrodruid_segment::column::ColumnData;

use crate::helpers::deserialize_intervals;

// ---------------------------------------------------------------------------
// FilterSpec
// ---------------------------------------------------------------------------

/// A Druid filter specification.
///
/// Filters are evaluated per-row against a map of column name to JSON value.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum FilterSpec {
    /// Matches rows where a dimension equals the given value.
    #[serde(rename = "selector")]
    Selector {
        /// The dimension to match against.
        dimension: String,
        /// The value to match (null means match null/missing).
        value: Option<serde_json::Value>,
    },
    /// Matches rows where a dimension is one of the given values.
    #[serde(rename = "in")]
    In {
        /// The dimension to match against.
        dimension: String,
        /// The set of acceptable values.
        values: Vec<serde_json::Value>,
    },
    /// Matches rows where a dimension falls within a bound.
    #[serde(rename = "bound")]
    Bound {
        /// The dimension to match against.
        dimension: String,
        /// Lower bound value (inclusive by default).
        #[serde(default)]
        lower: Option<String>,
        /// Upper bound value (inclusive by default).
        #[serde(default)]
        upper: Option<String>,
        /// If true, the lower bound is exclusive.
        #[serde(default, rename = "lowerStrict")]
        lower_strict: Option<bool>,
        /// If true, the upper bound is exclusive.
        #[serde(default, rename = "upperStrict")]
        upper_strict: Option<bool>,
        /// Ordering type: "lexicographic", "alphanumeric", "numeric", or "strlen".
        #[serde(default)]
        ordering: Option<String>,
    },
    /// Matches rows where a column falls within a typed range.
    #[serde(rename = "range")]
    Range {
        /// The column to match against.
        column: String,
        /// The value type for comparison (e.g. "LONG", "DOUBLE", "STRING").
        #[serde(rename = "matchValueType")]
        match_value_type: String,
        /// Lower bound value.
        #[serde(default)]
        lower: Option<serde_json::Value>,
        /// Upper bound value.
        #[serde(default)]
        upper: Option<serde_json::Value>,
        /// If true, the lower bound is exclusive.
        #[serde(default, rename = "lowerOpen")]
        lower_open: Option<bool>,
        /// If true, the upper bound is exclusive.
        #[serde(default, rename = "upperOpen")]
        upper_open: Option<bool>,
    },
    /// Matches rows where a dimension matches a SQL LIKE pattern.
    #[serde(rename = "like")]
    Like {
        /// The dimension to match against.
        dimension: String,
        /// The LIKE pattern (% and _ are wildcards).
        pattern: String,
        /// Optional escape character for literal % and _.
        #[serde(default)]
        escape: Option<String>,
    },
    /// Matches rows where a dimension matches a regular expression.
    #[serde(rename = "regex")]
    Regex {
        /// The dimension to match against.
        dimension: String,
        /// The regular expression pattern.
        pattern: String,
    },
    /// Matches rows where a dimension matches a search query.
    #[serde(rename = "search")]
    Search {
        /// The dimension to match against.
        dimension: String,
        /// The search query specification.
        query: SearchQuerySpec,
    },
    /// Logical AND of multiple filters.
    #[serde(rename = "and")]
    And {
        /// The child filters (all must match).
        fields: Vec<FilterSpec>,
    },
    /// Logical OR of multiple filters.
    #[serde(rename = "or")]
    Or {
        /// The child filters (at least one must match).
        fields: Vec<FilterSpec>,
    },
    /// Logical NOT of a filter.
    #[serde(rename = "not")]
    Not {
        /// The child filter to negate.
        field: Box<FilterSpec>,
    },
    /// Matches rows where a dimension's timestamp falls within one of the given intervals.
    #[serde(rename = "interval")]
    Interval {
        /// The dimension to match against (typically `__time`).
        dimension: String,
        /// ISO-8601 intervals (e.g. `"2024-01-01/2024-02-01"`).
        ///
        /// Accepts both a single ISO `"start/end"` string and an array of
        /// such strings (TG-4-finding-001, W2-D pydruid/druid-go compat).
        #[serde(deserialize_with = "deserialize_intervals")]
        intervals: Vec<String>,
    },
    /// Matches rows using an expression (not yet evaluated — always matches).
    #[serde(rename = "expression")]
    Expression {
        /// The expression string.
        expression: String,
    },
    /// Matches rows where two (or more) named columns hold equal values.
    ///
    /// Druid's `columnComparison` filter compares the values of the listed
    /// `dimensions` against one another (using the same numeric/string
    /// coercion as [`Self::Selector`]) and matches when every listed column
    /// holds the same value in the row.  An empty or single-element list
    /// trivially matches (there is nothing to disagree).
    #[serde(rename = "columnComparison")]
    ColumnComparison {
        /// The columns whose values must all be equal for the row to match.
        dimensions: Vec<String>,
    },
    /// Always matches.
    #[serde(rename = "true")]
    True,
    /// Never matches.
    #[serde(rename = "false")]
    False,
    /// Matches rows where a column is null.
    #[serde(rename = "null")]
    Null {
        /// The column to check for null.
        column: String,
    },
    /// `BLOOM_FILTER_TEST(col, base64)` — probe `dimension` against a
    /// serialized bloom filter (CL-4 / W1-H R4).  Matches when the
    /// dimension value is reported as (probably) present by the decoded
    /// FerroDruid bloom filter envelope.  Strict byte-eq with Apache
    /// Hive `BloomKFilter` is a documented residual; FerroDruid
    /// round-trip with `BLOOM_FILTER` aggregator is guaranteed.
    #[serde(rename = "bloomFilter")]
    BloomFilter {
        /// The dimension to probe.
        dimension: String,
        /// Base64-encoded FerroDruid bloom filter envelope.
        #[serde(rename = "base64Filter")]
        base64_filter: String,
    },
    /// `MV_FILTER_ONLY(col, ARRAY[v1, v2, ...])` — keep only rows where
    /// the multi-value column has at least one value listed in `values`
    /// (CL-4 / W1-H R5).  Null / empty multi-values do not match.
    #[serde(rename = "mvFilterOnly")]
    MvFilterOnly {
        /// The multi-value column.
        dimension: String,
        /// Values to keep.
        values: Vec<serde_json::Value>,
    },
    /// `MV_FILTER_NONE(col, ARRAY[v1, v2, ...])` — keep only rows where
    /// the multi-value column has NO value listed in `values`
    /// (CL-4 / W1-H R5).  Null / empty multi-values *do* match (no
    /// banned value present).
    #[serde(rename = "mvFilterNone")]
    MvFilterNone {
        /// The multi-value column.
        dimension: String,
        /// Values to drop.
        values: Vec<serde_json::Value>,
    },
}

impl FilterSpec {
    /// Evaluate this filter against a single row represented as a column-name-to-value map.
    ///
    /// Returns `true` if the row matches the filter.
    pub fn matches(&self, row: &HashMap<String, serde_json::Value>) -> bool {
        match self {
            Self::Selector { dimension, value } => {
                let row_val = row.get(dimension);
                // W-B legacy null mode: a `''` selector VALUE is the null
                // selector — `selector(col, "")` and `selector(col, null)`
                // are one filter (oracle native_filter_selector_empty_strcol
                // = native_filter_selector_null_strcol = 3 on the fixture;
                // ANSI: 2 vs 1).  Row values arrive already canonicalized
                // (`''` reads as JSON null under legacy), so normalizing
                // the filter value completes the equivalence.
                let value: Option<&serde_json::Value> = match value {
                    Some(v) if v.as_str() == Some("") && ferrodruid_common::legacy_null_mode() => {
                        None
                    }
                    other => other.as_ref(),
                };
                match (row_val, value) {
                    (None, None) | (Some(serde_json::Value::Null), None) => true,
                    (None, Some(fv)) | (Some(serde_json::Value::Null), Some(fv)) => fv.is_null(),
                    // A multi-value row (JSON array) with elements is never
                    // null; an EMPTY MV row matches the null selector
                    // (Druid `[]`/null equivalence — defensive: empty MV
                    // rows normally materialise as JSON null already).
                    // W-B legacy (H2): a `''` element canonicalizes to a
                    // null ELEMENT (`column_value_at`), and the merged
                    // `''`/null selector matches it by the usual
                    // any-element rule.  ANSI arrays carry no null
                    // elements from the read path, so ANSI behavior is
                    // unchanged.
                    (Some(serde_json::Value::Array(a)), None) => {
                        a.is_empty()
                            || (ferrodruid_common::legacy_null_mode()
                                && a.iter().any(serde_json::Value::is_null))
                    }
                    (Some(rv), None) => rv.is_null(),
                    // compat-11: an MV row matches when ANY element equals
                    // the filter value (Druid selector-on-MV semantics);
                    // scalar rows keep the unchanged comparison.
                    (Some(rv), Some(fv)) => row_value_equals(rv, fv),
                }
            }

            Self::In { dimension, values } => {
                let row_val = row.get(dimension);
                // W-B legacy null mode: a `''` entry in the IN list matches
                // the merged ''/null rows exactly like a null entry (oracle
                // native_filter_in_strcol_a_empty =
                // native_filter_in_strcol_a_null = 4; ANSI: 3 vs 2).
                let null_in_list = |vs: &[serde_json::Value]| {
                    let legacy = ferrodruid_common::legacy_null_mode();
                    vs.iter()
                        .any(|v| v.is_null() || (legacy && v.as_str() == Some("")))
                };
                match row_val {
                    None | Some(serde_json::Value::Null) => null_in_list(values),
                    // Defensive `[]`-as-null (see the Selector arm).
                    Some(serde_json::Value::Array(a)) if a.is_empty() => null_in_list(values),
                    // compat-11: an MV row matches when ANY element is in
                    // the set (Druid IN-on-MV semantics).
                    // W-B legacy (H2): a canonicalized `''`(=null) MV
                    // element matches a `''` IN entry through the merged
                    // `''`/null rule (a bare null entry already matches a
                    // null element via `row_value_equals`, in any mode).
                    Some(rv) => {
                        let legacy_null_element = ferrodruid_common::legacy_null_mode()
                            && matches!(rv, serde_json::Value::Array(a)
                                if a.iter().any(serde_json::Value::is_null))
                            && null_in_list(values);
                        legacy_null_element || values.iter().any(|v| row_value_equals(rv, v))
                    }
                }
            }

            Self::Bound {
                dimension,
                lower,
                upper,
                lower_strict,
                upper_strict,
                ordering,
            } => {
                // compat-11: an MV row (JSON array) matches when ANY element
                // satisfies the bound; scalar rows contribute exactly one
                // candidate, preserving the unchanged single-value logic.
                let is_numeric = ordering.as_deref().is_some_and(|o| o == "numeric");
                if is_numeric {
                    let legacy = ferrodruid_common::legacy_null_mode();
                    let mut values: Vec<serde_json::Value> = match row.get(dimension) {
                        None | Some(serde_json::Value::Null) => Vec::new(),
                        Some(serde_json::Value::Array(elems)) => elems
                            .iter()
                            .filter_map(|e| match e {
                                // Legacy: a null ('') element is ''.
                                serde_json::Value::Null if legacy => {
                                    Some(serde_json::Value::String(String::new()))
                                }
                                serde_json::Value::Null => None,
                                other => Some(other.clone()),
                            })
                            .collect(),
                        Some(v) => vec![v.clone()],
                    };
                    if values.is_empty() {
                        if !legacy {
                            return false;
                        }
                        // Legacy: a null row is '' (not a number: it sorts
                        // before every number — Druid 27 `dim1 <= 2` = 5).
                        values.push(serde_json::Value::String(String::new()));
                    }
                    return values.iter().any(|v| {
                        numeric_bound_matches(
                            v,
                            lower.as_deref(),
                            upper.as_deref(),
                            lower_strict.unwrap_or(false),
                            upper_strict.unwrap_or(false),
                        )
                    });
                }
                let mut candidates = if ferrodruid_common::legacy_null_mode() {
                    // Legacy: a null (= '') MV element is a '' candidate (for
                    // both orderings: '' is not a number, so it sorts first).
                    match row.get(dimension) {
                        Some(serde_json::Value::Array(elems)) => {
                            elems.iter().map(value_to_string).collect()
                        }
                        other => row_value_strings(other),
                    }
                } else {
                    row_value_strings(row.get(dimension))
                };
                if candidates.is_empty() {
                    // W-B legacy null mode: null and '' are one value, so a
                    // null row is compared as '' by a lexicographic bound —
                    // Druid's legacy BoundFilter matches a null row exactly
                    // when '' satisfies the bound (no lower bound, or a
                    // non-strict '' lower bound).  1.5.3 / Replay-trial B1:
                    // `dim1 < 'zzz'` counts the ''/null row under Druid 27.
                    // (Numeric ordering too: '' is not a number, so it sorts
                    // before every number — Druid 27 `dim1 <= 2` = 5.)
                    if ferrodruid_common::legacy_null_mode() {
                        candidates.push(String::new());
                    } else {
                        return false;
                    }
                }
                // Lexicographic ordering (numeric returned above).
                let matches_one = |row_str: &str| -> bool {
                    // lexicographic ordering
                    if let Some(lo) = lower {
                        if lower_strict.unwrap_or(false) {
                            if utf16_cmp(row_str, lo) != std::cmp::Ordering::Greater {
                                return false;
                            }
                        } else if utf16_cmp(row_str, lo) == std::cmp::Ordering::Less {
                            return false;
                        }
                    }
                    if let Some(hi) = upper {
                        if upper_strict.unwrap_or(false) {
                            if utf16_cmp(row_str, hi) != std::cmp::Ordering::Less {
                                return false;
                            }
                        } else if utf16_cmp(row_str, hi) == std::cmp::Ordering::Greater {
                            return false;
                        }
                    }
                    true
                };
                candidates.iter().any(|s| matches_one(s))
            }

            Self::Range {
                column,
                match_value_type,
                lower,
                upper,
                lower_open,
                upper_open,
            } => {
                let row_val = row.get(column);
                // compat-11: explode an MV row into per-element candidates
                // (any element in range matches); scalars pass through as
                // the single candidate, preserving single-value behaviour.
                let candidates: Vec<serde_json::Value> = match row_val {
                    None | Some(serde_json::Value::Null) => Vec::new(),
                    Some(serde_json::Value::Array(elems)) => {
                        elems.iter().filter(|e| !e.is_null()).cloned().collect()
                    }
                    Some(v) => vec![v.clone()],
                };
                if candidates.is_empty() {
                    return false;
                }
                let is_numeric = matches!(match_value_type.as_str(), "LONG" | "DOUBLE" | "FLOAT");
                let matches_one = |rv: &serde_json::Value| -> bool {
                    if is_numeric {
                        let rv_f = match value_to_f64(rv) {
                            Some(v) => v,
                            None => return false,
                        };
                        if let Some(lo) = lower {
                            let lo_f = match value_to_f64(lo) {
                                Some(v) => v,
                                None => return false,
                            };
                            if lower_open.unwrap_or(false) {
                                if rv_f <= lo_f {
                                    return false;
                                }
                            } else if rv_f < lo_f {
                                return false;
                            }
                        }
                        if let Some(hi) = upper {
                            let hi_f = match value_to_f64(hi) {
                                Some(v) => v,
                                None => return false,
                            };
                            if upper_open.unwrap_or(false) {
                                if rv_f >= hi_f {
                                    return false;
                                }
                            } else if rv_f > hi_f {
                                return false;
                            }
                        }
                        true
                    } else {
                        let rv_s = value_to_string(rv);
                        if let Some(lo) = lower {
                            let lo_s = value_to_string(lo);
                            if lower_open.unwrap_or(false) {
                                if rv_s.as_str() <= lo_s.as_str() {
                                    return false;
                                }
                            } else if rv_s.as_str() < lo_s.as_str() {
                                return false;
                            }
                        }
                        if let Some(hi) = upper {
                            let hi_s = value_to_string(hi);
                            if upper_open.unwrap_or(false) {
                                if rv_s.as_str() >= hi_s.as_str() {
                                    return false;
                                }
                            } else if rv_s.as_str() > hi_s.as_str() {
                                return false;
                            }
                        }
                        true
                    }
                };
                candidates.iter().any(matches_one)
            }

            Self::Like {
                dimension,
                pattern,
                escape,
            } => {
                // compat-11: any MV element matching the pattern matches.
                let candidates = row_value_strings(row.get(dimension));
                if candidates.is_empty() {
                    return false;
                }
                let regex_pat = like_to_regex(pattern, escape.as_deref());
                Regex::new(&regex_pat)
                    .map(|re| candidates.iter().any(|s| re.is_match(s)))
                    .unwrap_or(false)
            }

            Self::Regex { dimension, pattern } => {
                // compat-11: any MV element matching the pattern matches.
                let candidates = row_value_strings(row.get(dimension));
                if candidates.is_empty() {
                    return false;
                }
                Regex::new(pattern)
                    .map(|re| candidates.iter().any(|s| re.is_match(s)))
                    .unwrap_or(false)
            }

            Self::Search { dimension, query } => {
                // compat-11: any MV element matching the search matches.
                let candidates = row_value_strings(row.get(dimension));
                candidates.iter().any(|s| search_query_matches(query, s))
            }

            Self::And { fields } => fields.iter().all(|f| f.matches(row)),
            Self::Or { fields } => fields.iter().any(|f| f.matches(row)),
            Self::Not { field } => !field.matches(row),

            Self::Interval {
                dimension,
                intervals,
            } => {
                let row_val = row.get(dimension);
                let ts_millis = match row_val {
                    Some(serde_json::Value::Number(n)) => n.as_i64(),
                    _ => None,
                };
                let ts_millis = match ts_millis {
                    Some(v) => v,
                    None => return false,
                };
                intervals
                    .iter()
                    .any(|iv_str| interval_contains(iv_str, ts_millis))
            }

            Self::Expression { expression } => evaluate_expression(expression, row),

            Self::ColumnComparison { dimensions } => {
                // A row matches when every listed column holds an equal value.
                // Null is handled explicitly (like the Selector arm): all-null
                // columns match, but a null compared against a non-null does
                // NOT match. Nulls must not be routed through string coercion,
                // which would coerce null -> "" and falsely equate null with the
                // empty string. Fewer than two columns trivially match.
                let is_null =
                    |dim: &String| matches!(row.get(dim), None | Some(serde_json::Value::Null));
                let mut iter = dimensions.iter();
                let Some(first) = iter.next() else {
                    return true;
                };
                let first_null = is_null(first);
                let first_val = row.get(first).cloned().unwrap_or(serde_json::Value::Null);
                iter.all(|dim| {
                    let dim_null = is_null(dim);
                    // Both null -> equal; exactly one null -> not equal; neither
                    // null -> compare values (with the usual number/string
                    // coercion).
                    match (first_null, dim_null) {
                        (true, true) => true,
                        (true, false) | (false, true) => false,
                        (false, false) => {
                            let v = row.get(dim).cloned().unwrap_or(serde_json::Value::Null);
                            values_equal(&first_val, &v)
                        }
                    }
                })
            }

            Self::True => true,
            Self::False => false,

            Self::Null { column } => {
                match row.get(column) {
                    None | Some(serde_json::Value::Null) => true,
                    // W-B legacy (H2): an MV row containing the
                    // canonicalized `''`(=null) element is null-matching
                    // under the merged `''`/null semantics (any-element
                    // rule, same as the null selector; an empty array is
                    // defensive — it normally materialises as JSON null).
                    // ANSI arrays never matched here and still don't.
                    Some(serde_json::Value::Array(a)) if ferrodruid_common::legacy_null_mode() => {
                        a.is_empty() || a.iter().any(serde_json::Value::is_null)
                    }
                    _ => false,
                }
            }

            Self::BloomFilter {
                dimension,
                base64_filter,
            } => {
                let Ok(filter) = ferrodruid_aggregator::decode_bloom_filter(base64_filter) else {
                    // A malformed base64 filter is a query bug, not a
                    // per-row data issue: surface it via `validate()` rather
                    // than silently letting it match (handled here as
                    // defence-in-depth: fail CLOSED on per-row eval).
                    return false;
                };
                // compat-11 R2: ELEMENT-AWARE probing (mirrors the R1 IN
                // fix) — an MV row matches when ANY non-null element is
                // (probably) in the bloom; pre-fix the row's JSON-array
                // TEXT was probed, so a bloom containing "a" rejected
                // `["a","b"]`.  Scalars contribute exactly one candidate
                // (unchanged).  A null / missing / empty-MV row yields no
                // candidates and never matches — the FerroDruid bloom
                // envelope has no null representation (the BLOOM_FILTER
                // aggregator skips nulls), so no bloom is null-inclusive;
                // this is the selector/IN null rule with an always-null-
                // free value set.
                let candidates = row_value_strings(row.get(dimension));
                candidates.iter().any(|s| filter.test(s))
            }

            Self::MvFilterOnly { dimension, values } => {
                mv_filter_matches(row, dimension, values, true)
            }
            Self::MvFilterNone { dimension, values } => {
                mv_filter_matches(row, dimension, values, false)
            }
        }
    }

    /// Validate that this filter is well-formed *before* row iteration.
    ///
    /// DD R40: an `expression` filter whose body failed to tokenize/parse (or
    /// used an unsupported construct, e.g. `"tenant == 'acme' &&"` or a function
    /// call) used to fall through to `true` in [`evaluate_expression`], so the
    /// filter silently matched EVERY row — dropping the intended constraint
    /// entirely (a data-exposure / wrong-aggregation risk).  Filters are now
    /// validated up front so a malformed expression is *rejected* with
    /// [`DruidError::Query`] rather than matching everything.  Validation
    /// recurses through the boolean combinators (`and` / `or` / `not`) so a
    /// malformed expression nested inside them is also caught.  As defence in
    /// depth, [`evaluate_expression`] additionally fails CLOSED (returns
    /// `false`) on any residual per-row parse/eval failure.
    ///
    /// An empty expression is treated as "no constraint" (match all) and is
    /// therefore valid, preserving the long-standing behaviour exercised by
    /// `expression_empty_string_defaults_to_true`.
    ///
    /// # Errors
    ///
    /// Returns [`DruidError::Query`] when an `expression` filter (possibly
    /// nested under `and`/`or`/`not`) cannot be parsed.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Expression { expression } => validate_expression(expression),
            Self::And { fields } | Self::Or { fields } => {
                for f in fields {
                    f.validate()?;
                }
                Ok(())
            }
            Self::Not { field } => field.validate(),
            // CL-4 / W1-H R4: reject a malformed `base64Filter` up front
            // so a query bug surfaces as a hard error rather than as a
            // silently-matching-nothing filter on every row.
            Self::BloomFilter { base64_filter, .. } => {
                ferrodruid_aggregator::decode_bloom_filter(base64_filter)
                    .map(|_| ())
                    .map_err(|reason| {
                        DruidError::Query(format!(
                            "bloomFilter filter rejected: {reason}; \
                             produce the base64 envelope from BLOOM_FILTER(expr, n)"
                        ))
                    })
            }
            _ => Ok(()),
        }
    }

    /// **W3-SL1-B step 3 (Task #31)** — typed fast-path matcher that
    /// bypasses the `HashMap<String, Value>` row map by reading
    /// [`ColumnData`] cells directly from the segment.
    ///
    /// Returns `Some(true)` / `Some(false)` when this filter tree is
    /// fully typed-supported for the given segment; returns `None`
    /// when any variant in the tree needs the row-map path (Regex,
    /// Search, Interval, Expression, ColumnComparison, Like,
    /// BloomFilter, MvFilter*, string-dictionary comparisons, etc.).
    ///
    /// **Typed decidability is ROW-DEPENDENT, not a per-filter-type
    /// property**: `And`/`Or` short-circuit below, so a decidable clause
    /// can settle one row's answer without ever visiting an undecidable
    /// sibling that a *different* row would reach (2026-07-19 High). A
    /// `Some(..)` at one row therefore certifies NOTHING about other
    /// rows — never use a single-row probe to gate a whole-segment scan
    /// that treats `None` as a non-match. Vectorized fast paths must
    /// gate on the structural [`Self::compile_typed`] instead (see
    /// `crate::helpers::compile_vectorized_filter`); per-row callers
    /// must route `None` to the row-map path as shown below.
    ///
    /// Callers use the return value to decide whether to skip the
    /// per-row `build_row_update_only` call:
    ///
    /// ```ignore
    /// if let Some(filter) = &self.filter {
    ///     match filter.matches_typed(segment, row_idx) {
    ///         Some(true) => { /* keep — populate row map next */ }
    ///         Some(false) => continue,               // skip row (fast reject)
    ///         None => {
    ///             build_row_update_only(segment, row_idx, &mut row);
    ///             virtual_columns.augment_row(&mut row);
    ///             if !filter.matches(&row) { continue; }
    ///         }
    ///     }
    /// }
    /// ```
    ///
    /// For the W2-C TPC-H shape: Q1 has no filter so the caller never
    /// calls this; Q3 has an `interval` filter that the caller's own
    /// `intervals`-check loop handles; Q6 filter is `And { fields:
    /// [Bound(l_quantity, numeric), Bound(l_discount, numeric)] }`
    /// which this fast path covers, eliminating one
    /// `build_row_update_only` call for every rejected row (~99 %
    /// of the 60 M-row scan on Q6).
    #[must_use]
    pub fn matches_typed(&self, segment: &SegmentData, row_idx: usize) -> Option<bool> {
        // W-B legacy null mode: typed evaluation reads raw column slices
        // and would diverge from the legacy row-map semantics (numeric
        // NULLs must read as the 0/0.0 defaults, e.g. a NaN-null double
        // MUST pass `bound(d >= 0)`).  Legacy is a migration-compat mode,
        // not a perf mode — force every filter onto the row-map path,
        // which reads through the ONE legacy canonicalization point
        // (`column_value_at`).  Perf twins are a documented follow-on.
        if ferrodruid_common::legacy_null_mode() {
            return None;
        }
        match self {
            Self::And { fields } => {
                for f in fields {
                    let ok = f.matches_typed(segment, row_idx)?;
                    if !ok {
                        return Some(false);
                    }
                }
                Some(true)
            }
            Self::Or { fields } => {
                for f in fields {
                    let ok = f.matches_typed(segment, row_idx)?;
                    if ok {
                        return Some(true);
                    }
                }
                Some(false)
            }
            Self::Not { field } => Some(!field.matches_typed(segment, row_idx)?),
            Self::True => Some(true),
            Self::False => Some(false),
            Self::Bound {
                dimension,
                lower,
                upper,
                lower_strict,
                upper_strict,
                ordering,
            } => {
                let is_numeric = ordering.as_deref().is_some_and(|o| o == "numeric");
                if !is_numeric {
                    return None; // lexicographic path stays on row map
                }
                let col = segment.columns.get(dimension)?;
                if matches!(col, ColumnData::Long(_))
                    && !long_bounds_exact_in_f64(lower.as_deref(), upper.as_deref())
                {
                    return None; // f64 would round: the row path compares exactly
                }
                if matches!(col, ColumnData::Double(_) | ColumnData::Float(_))
                    && !float_bounds_plain(lower.as_deref(), upper.as_deref())
                {
                    return None;
                }
                let rv = match col {
                    ColumnData::Long(v) => *v.get(row_idx)? as f64,
                    ColumnData::Double(v) => *v.get(row_idx)?,
                    ColumnData::Float(v) => *v.get(row_idx)? as f64,
                    _ => return None,
                };
                // NaN is the in-band SQL-NULL marker for double/float
                // columns.  Null never matches a bound — and without this
                // check NaN would *pass* (every NaN comparison is false, so
                // neither reject branch fires), diverging from the row-map
                // path where NaN renders as JSON null and the Bound arm
                // rejects it.
                if rv.is_nan() {
                    return Some(false);
                }
                if let Some(lo) = lower {
                    let lo_f: f64 = guava_parse_double(lo)?;
                    if lower_strict.unwrap_or(false) {
                        if rv <= lo_f {
                            return Some(false);
                        }
                    } else if rv < lo_f {
                        return Some(false);
                    }
                }
                if let Some(hi) = upper {
                    let hi_f: f64 = guava_parse_double(hi)?;
                    if upper_strict.unwrap_or(false) {
                        if rv >= hi_f {
                            return Some(false);
                        }
                    } else if rv > hi_f {
                        return Some(false);
                    }
                }
                Some(true)
            }
            _ => None,
        }
    }

    /// Compile this filter into a [`CompiledFilter`] that borrows the segment's
    /// column slices directly and pre-parses all numeric bounds, so per-row
    /// evaluation is branch-light with no `HashMap` lookup or string parse.
    ///
    /// Returns `None` for any filter shape [`Self::matches_typed`] cannot decide
    /// from typed columns (lexicographic bounds, string selectors, etc.), so
    /// callers fall back to the row-map path with identical semantics. The set
    /// of accepted shapes matches `matches_typed` exactly: `And`/`Or`/`Not`,
    /// `True`/`False`, and numeric `Bound`.
    #[must_use]
    pub fn compile_typed<'a>(&self, segment: &'a SegmentData) -> Option<CompiledFilter<'a>> {
        // W-B legacy null mode: same gate as [`Self::matches_typed`] — the
        // compiled fast path reads raw slices and must not run under
        // legacy semantics; `None` sends every caller (including
        // `compile_vectorized_filter`) to the row-map fallback.
        if ferrodruid_common::legacy_null_mode() {
            return None;
        }
        match self {
            Self::And { fields } => Some(CompiledFilter::And(
                fields
                    .iter()
                    .map(|f| f.compile_typed(segment))
                    .collect::<Option<Vec<_>>>()?,
            )),
            Self::Or { fields } => Some(CompiledFilter::Or(
                fields
                    .iter()
                    .map(|f| f.compile_typed(segment))
                    .collect::<Option<Vec<_>>>()?,
            )),
            Self::Not { field } => {
                Some(CompiledFilter::Not(Box::new(field.compile_typed(segment)?)))
            }
            Self::True => Some(CompiledFilter::Const(true)),
            Self::False => Some(CompiledFilter::Const(false)),
            Self::Bound {
                dimension,
                lower,
                upper,
                lower_strict,
                upper_strict,
                ordering,
            } => {
                if !ordering.as_deref().is_some_and(|o| o == "numeric") {
                    return None;
                }
                let column = segment.columns.get(dimension)?;
                if matches!(column, ColumnData::Long(_))
                    && !long_bounds_exact_in_f64(lower.as_deref(), upper.as_deref())
                {
                    return None;
                }
                if matches!(column, ColumnData::Double(_) | ColumnData::Float(_))
                    && !float_bounds_plain(lower.as_deref(), upper.as_deref())
                {
                    return None;
                }
                let col = match column {
                    ColumnData::Long(v) => NumCol::Long(v.as_slice()),
                    ColumnData::Double(v) => NumCol::Double(v.as_slice()),
                    ColumnData::Float(v) => NumCol::Float(v.as_slice()),
                    _ => return None,
                };
                // Pre-parse the bounds once (was `lo.parse()` per row).
                let lo = match lower {
                    Some(s) => Some(guava_parse_double(s)?),
                    None => None,
                };
                let hi = match upper {
                    Some(s) => Some(guava_parse_double(s)?),
                    None => None,
                };
                Some(CompiledFilter::Bound {
                    col,
                    lo,
                    lo_strict: lower_strict.unwrap_or(false),
                    hi,
                    hi_strict: upper_strict.unwrap_or(false),
                })
            }
            _ => None,
        }
    }

    /// compat-11 R2: comprehensive PLAN-TIME multi-value (MV) filter guard.
    ///
    /// Walks this filter tree once per query (the filter twin of
    /// [`crate::helpers::ensure_aggregations_not_multi_value`]) and rejects
    /// any filter whose target column is a genuine `StringMulti` segment
    /// column but whose variant has NO element-aware implementation.
    /// Pre-fix, those variants silently compared the row's stringified
    /// JSON-array text (`["a","b"]` → `"[\"a\",\"b\"]"`) — wrong matches,
    /// never an error.
    ///
    /// The element-aware allowlist (verified any-element semantics —
    /// selector, in, bound, range, like, regex, search, bloomFilter — plus
    /// the MV-native mvFilterOnly / mvFilterNone, null (an MV row's
    /// null-ness is well-defined: empty row == null), and the column-free
    /// true / false) is enumerated EXPLICITLY below, and the match is
    /// exhaustive on purpose: a future filter variant will not compile
    /// until a deliberate MV decision is made here, so it can never
    /// silently stringify.  Rejected on MV today: `columnComparison`
    /// (Druid overlap semantics pending), `expression` (element-wise
    /// scalar application pending), and `interval` (element-wise timestamp
    /// parse pending).
    ///
    /// A dimension shadowed by a virtual column is exempt — the row map
    /// resolves the virtual column's (scalar) output, never the raw MV
    /// array, and virtual columns *referencing* MV columns are already
    /// rejected by
    /// [`crate::virtual_columns::VirtualColumns::ensure_no_multi_value_refs`].
    /// Single-value columns are entirely unaffected.
    ///
    /// # Errors
    ///
    /// Returns [`DruidError::Query`] naming the filter type and the first
    /// multi-value column it targets.
    pub(crate) fn ensure_multi_value_supported(
        &self,
        segment: &SegmentData,
        virtual_columns: &crate::virtual_columns::VirtualColumns,
    ) -> Result<()> {
        let is_mv = |name: &str| -> bool {
            !virtual_columns.names().any(|n| n == name)
                && matches!(segment.columns.get(name), Some(ColumnData::StringMulti(_)))
        };
        self.ensure_multi_value_supported_inner(&is_mv)
    }

    /// Recursive walk for [`Self::ensure_multi_value_supported`]; `is_mv`
    /// reports whether a name resolves to an unshadowed `StringMulti`
    /// segment column.
    fn ensure_multi_value_supported_inner(&self, is_mv: &dyn Fn(&str) -> bool) -> Result<()> {
        match self {
            // ELEMENT-AWARE (any-element) — the R1/R2-verified set.  Keep
            // this list in sync with the doc above.
            Self::Selector { .. }
            | Self::In { .. }
            | Self::Bound { .. }
            | Self::Range { .. }
            | Self::Like { .. }
            | Self::Regex { .. }
            | Self::Search { .. }
            | Self::BloomFilter { .. }
            // MV-native by definition.
            | Self::MvFilterOnly { .. }
            | Self::MvFilterNone { .. }
            // An MV row's null-ness is well-defined (empty row == null);
            // no stringification is possible.
            | Self::Null { .. }
            // No column access at all.
            | Self::True
            | Self::False => Ok(()),

            Self::And { fields } | Self::Or { fields } => {
                for f in fields {
                    f.ensure_multi_value_supported_inner(is_mv)?;
                }
                Ok(())
            }
            Self::Not { field } => field.ensure_multi_value_supported_inner(is_mv),

            // NOT element-aware — fail loud when targeting an MV column.
            Self::Interval { dimension, .. } => reject_mv_filter("interval", dimension, is_mv),
            Self::ColumnComparison { dimensions } => {
                for dim in dimensions {
                    reject_mv_filter("columnComparison", dim, is_mv)?;
                }
                Ok(())
            }
            Self::Expression { expression } => {
                for col in expression_column_refs(expression) {
                    reject_mv_filter("expression", &col, is_mv)?;
                }
                Ok(())
            }
        }
    }
}

/// Error when `name` is an unshadowed multi-value column targeted by a
/// filter variant with no element-aware MV implementation.
fn reject_mv_filter(filter_type: &str, name: &str, is_mv: &dyn Fn(&str) -> bool) -> Result<()> {
    if is_mv(name) {
        return Err(DruidError::Query(format!(
            "{filter_type} filter over a multi-value dimension `{name}` is not supported yet \
             (element-wise MV support for this filter is a follow-on)"
        )));
    }
    Ok(())
}

/// The column identifiers referenced by an expression filter body.
///
/// Uses the same tokenizer as evaluation, so the guard sees exactly the
/// identifiers [`evaluate_expression`] would resolve against the row map
/// (`null` / `true` / `false` are literals, not columns).  A body that
/// fails to tokenize contributes no references — [`FilterSpec::validate`]
/// rejects it loudly on its own.
fn expression_column_refs(expr: &str) -> Vec<String> {
    let Some(tokens) = tokenize_expr(expr) else {
        return Vec::new();
    };
    tokens
        .into_iter()
        .filter_map(|t| match t {
            ExprToken::Ident(id) if !matches!(id.as_str(), "null" | "true" | "false") => Some(id),
            _ => None,
        })
        .collect()
}

/// A numeric column slice borrowed from a segment, tagged with its physical
/// type so bound comparisons coerce to `f64` without a per-row enum lookup by
/// name.
#[derive(Debug, Clone, Copy)]
pub enum NumCol<'a> {
    /// 64-bit integer column.
    Long(&'a [i64]),
    /// 64-bit float column.
    Double(&'a [f64]),
    /// 32-bit float column.
    Float(&'a [f32]),
}

impl NumCol<'_> {
    /// Read row `row` as `f64`, or `None` if out of bounds.
    #[inline]
    fn get(&self, row: usize) -> Option<f64> {
        match self {
            #[allow(clippy::cast_precision_loss)]
            NumCol::Long(v) => v.get(row).map(|&x| x as f64),
            NumCol::Double(v) => v.get(row).copied(),
            NumCol::Float(v) => v.get(row).map(|&x| f64::from(x)),
        }
    }
}

/// A [`FilterSpec`] pre-resolved against a segment: column slices are borrowed
/// directly and numeric bounds are already parsed, so [`Self::eval`] is a tight
/// per-row predicate with no `HashMap` lookup or string parsing. Built by
/// [`FilterSpec::compile_typed`]; semantics are identical to
/// [`FilterSpec::matches_typed`] over the shapes it accepts.
#[derive(Debug)]
pub enum CompiledFilter<'a> {
    /// Conjunction: all children must pass.
    And(Vec<CompiledFilter<'a>>),
    /// Disjunction: any child passes.
    Or(Vec<CompiledFilter<'a>>),
    /// Negation.
    Not(Box<CompiledFilter<'a>>),
    /// Constant truth value (`True`/`False` filters).
    Const(bool),
    /// Numeric range bound over a resolved column slice.
    Bound {
        /// The resolved column slice.
        col: NumCol<'a>,
        /// Pre-parsed lower bound.
        lo: Option<f64>,
        /// Whether the lower bound is exclusive.
        lo_strict: bool,
        /// Pre-parsed upper bound.
        hi: Option<f64>,
        /// Whether the upper bound is exclusive.
        hi_strict: bool,
    },
}

impl CompiledFilter<'_> {
    /// Evaluate the predicate for row `row`. Out-of-bounds numeric reads count
    /// as non-matches (matching `matches_typed`'s `?`-on-`None` behaviour).
    #[inline]
    #[must_use]
    pub fn eval(&self, row: usize) -> bool {
        match self {
            CompiledFilter::And(fs) => fs.iter().all(|f| f.eval(row)),
            CompiledFilter::Or(fs) => fs.iter().any(|f| f.eval(row)),
            CompiledFilter::Not(f) => !f.eval(row),
            CompiledFilter::Const(b) => *b,
            CompiledFilter::Bound {
                col,
                lo,
                lo_strict,
                hi,
                hi_strict,
            } => {
                let Some(rv) = col.get(row) else {
                    return false;
                };
                // NaN = SQL NULL: never matches a bound (mirrors
                // `matches_typed` and the row-map path — see the note there).
                if rv.is_nan() {
                    return false;
                }
                if let Some(lo) = lo {
                    if *lo_strict {
                        if rv <= *lo {
                            return false;
                        }
                    } else if rv < *lo {
                        return false;
                    }
                }
                if let Some(hi) = hi {
                    if *hi_strict {
                        if rv >= *hi {
                            return false;
                        }
                    } else if rv > *hi {
                        return false;
                    }
                }
                true
            }
        }
    }
}

/// Helper for `MV_FILTER_ONLY` / `MV_FILTER_NONE` filter evaluation.
///
/// `keep_listed = true` is `MV_FILTER_ONLY` (match when *any* row value
/// is in `values`).  `keep_listed = false` is `MV_FILTER_NONE` (match
/// when *none* of the row values are in `values`).  Multi-value columns
/// are represented as JSON arrays; a single non-array value is treated
/// as a one-element array.  Null / missing values:
///
/// * MV_FILTER_ONLY: a null / missing / empty MV column does NOT match
///   (no value to keep).
/// * MV_FILTER_NONE: a null / missing / empty MV column DOES match
///   (vacuously: no banned values present).
fn mv_filter_matches(
    row: &HashMap<String, serde_json::Value>,
    dimension: &str,
    values: &[serde_json::Value],
    keep_listed: bool,
) -> bool {
    let row_val = row.get(dimension);
    let row_arr: Vec<serde_json::Value> = match row_val {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(a)) => a.clone(),
        Some(other) => vec![other.clone()],
    };
    if row_arr.is_empty() {
        // MV_FILTER_ONLY: no value to keep -> not a match.
        // MV_FILTER_NONE: no banned value present -> vacuous match.
        return !keep_listed;
    }
    let any_in_list = row_arr
        .iter()
        .any(|rv| values.iter().any(|v| literal_equals(rv, v)));
    if keep_listed {
        any_in_list
    } else {
        !any_in_list
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Multi-value-aware row-value equality (compat-11): an MV row (JSON
/// array) matches when ANY element equals the filter value — a null
/// element only matches a null filter value; scalar rows use the plain
/// [`values_equal`] coercion unchanged.
fn row_value_equals(rv: &serde_json::Value, fv: &serde_json::Value) -> bool {
    match rv {
        serde_json::Value::Array(elems) => elems.iter().any(|e| {
            if e.is_null() {
                fv.is_null()
            } else {
                literal_equals(e, fv)
            }
        }),
        _ => literal_equals(rv, fv),
    }
}

/// Equality of a row value with a selector / `in` FILTER VALUE (1.5.3).
///
/// * Two JSON numbers compare NUMERICALLY in both null modes, so a LONG
///   cell `1` equals the DOUBLE literal `1.0` and a FLOAT cell `1.0` the
///   INTEGER literal `1` (Replay-trial B2: the ANSI path fell through to
///   the string coercion, "1" vs "1.0", and `cnt = 1.0` matched nothing).
///   Exact: integers never round-trip through f64.
/// * ANSI: SQL NULL is not the empty string — a JSON-null filter value no
///   longer string-coerces to "" and matches `''` rows (B4).  Legacy mode
///   merges ''/null on purpose (handled by the callers).
///
/// `columnComparison` keeps [`values_equal`]: Druid compares those columns
/// as strings.
fn literal_equals(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    if let (serde_json::Value::Number(na), serde_json::Value::Number(nb)) = (a, b) {
        return legacy_numbers_equal(na, nb);
    }
    // A numeric cell against a STRING selector value (native `"value":
    // "3.0"`): Druid converts the value to the column's number type, so an
    // exact decimal match counts (full-diff review).
    // (Row value first: a STRING column keeps the string comparison.)
    if let (serde_json::Value::Number(n), serde_json::Value::String(lit)) = (a, b)
        && (druid_decimal(lit).is_some() || guava_parse_double(lit).is_some())
    {
        return legacy_number_equals_literal(n, lit);
    }
    if !ferrodruid_common::legacy_null_mode() && (a.is_null() != b.is_null()) {
        return false;
    }
    values_equal(a, b)
}

/// The candidate strings a row value contributes to a string-domain
/// predicate (bound / like / regex / search), compat-11: an MV row (JSON
/// array) contributes each non-null element (Druid any-element matching);
/// a scalar contributes itself; null/missing contributes nothing (never
/// matches).
fn row_value_strings(row_val: Option<&serde_json::Value>) -> Vec<String> {
    match row_val {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(elems)) => elems
            .iter()
            .filter(|e| !e.is_null())
            .map(value_to_string)
            .collect(),
        Some(v) => vec![value_to_string(v)],
    }
}

/// Compare two JSON values for equality, coercing numbers and strings.
fn values_equal(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    if a == b {
        return true;
    }
    // Numbers: selector / `in` / MV filter values take the numeric rule in
    // [`literal_equals`] (in both null modes, incl. the legacy `0.0` =
    // `0` case of oracle ext_count_d_eq_0.json); `columnComparison`
    // compares the string forms, as Druid does (1.5.3, Codex R2).
    // Coerce: compare string representations for cross-type comparison.
    let sa = value_to_string(a);
    let sb = value_to_string(b);
    sa == sb
}

/// W-B legacy equality between a canonicalized numeric row value and a
/// role-split wire STRING literal (H2).
///
/// The role-split wire filter (`ferrodruid-rpc`'s `EqualsFilter`)
/// carries its literal as a string; under the latch a numeric cell must
/// compare NUMERICALLY against it (`0.0` matches `"0"`), through the
/// SAME exact-integer rule as the single-binary Selector path
/// ([`legacy_numbers_equal`]) — never through a lossy f64 round-trip —
/// so the two paths cannot diverge on a legacy filter answer.  The
/// literal parses like a JSON number (i64, then u64, then f64); a
/// non-numeric literal never equals a numeric cell.
#[must_use]
pub fn legacy_number_equals_literal(n: &serde_json::Number, literal: &str) -> bool {
    // A DOUBLE cell: Druid converts the literal to a double (Guava parse)
    // and compares the bits (`-0.0` != `0.0`; `"9007199254740993"` rounds
    // onto 2^53; Codex additional round 1).
    if n.is_f64() {
        return match (n.as_f64(), guava_parse_double(literal)) {
            (Some(x), Some(y)) => x.to_bits() == y.to_bits(),
            _ => false,
        };
    }
    // An integer cell against a decimal literal compares EXACTLY (no f64
    // round trip: `9007199254740992` != `"9007199254740993.0"`; full-diff
    // review); a Guava-only spelling (`"3D"`) converts through the double.
    if druid_decimal(literal).is_none()
        && let Some(f) = guava_parse_double(literal)
    {
        return f.fract() == 0.0
            && n.as_i64().is_some_and(|i| {
                #[allow(clippy::cast_precision_loss)]
                let same = (i as f64) == f && (f as i128) == i128::from(i);
                same
            });
    }
    if !n.is_f64()
        && literal.parse::<i64>().is_err()
        && literal.parse::<u64>().is_err()
        && let (Some(x), Some(y)) = (druid_decimal(&n.to_string()), druid_decimal(literal))
    {
        return decimal_cmp(&x, &y) == std::cmp::Ordering::Equal;
    }
    let lit = if let Ok(i) = literal.parse::<i64>() {
        serde_json::Number::from(i)
    } else if let Ok(u) = literal.parse::<u64>() {
        serde_json::Number::from(u)
    } else if let Ok(f) = literal.parse::<f64>() {
        match serde_json::Number::from_f64(f) {
            Some(x) => x,
            // NaN / infinity spellings have no JSON-number identity.
            None => return false,
        }
    } else {
        return false;
    };
    legacy_numbers_equal(n, &lit)
}

/// Exact numeric equality for the W-B legacy branch of [`values_equal`].
///
/// Integer operands compare as integers — NEVER through f64, which
/// collapses neighbours beyond 2^53 (the compat-10 silent-precision-loss
/// species: `9007199254740992 == 9007199254740993` must be FALSE, or
/// selector/IN return extra rows).  The legacy null->0 coercion only
/// needs *numeric* equality across widths (`0` matches `0.0`), so:
///
/// * i64 ↔ i64 and u64 ↔ u64 compare exactly;
/// * disjoint integer ranges (a beyond-`i64::MAX` u64 vs a negative
///   i64) are never equal;
/// * a float operand equals an integer only when it is an in-range
///   integral double that converts back to the same integer;
/// * float ↔ float keeps the plain IEEE comparison (`serde_json`
///   numbers are never NaN).
fn legacy_numbers_equal(a: &serde_json::Number, b: &serde_json::Number) -> bool {
    if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
        return x == y;
    }
    if let (Some(x), Some(y)) = (a.as_u64(), b.as_u64()) {
        return x == y;
    }
    if !a.is_f64() && !b.is_f64() {
        // Both integers, but in disjoint ranges: never equal.
        return false;
    }
    if a.is_f64() && b.is_f64() {
        return a.as_f64() == b.as_f64();
    }
    // Exactly one float operand: exact integer-vs-double comparison.
    let (int_side, float_side) = if a.is_f64() { (b, a) } else { (a, b) };
    let Some(f) = float_side.as_f64() else {
        return false;
    };
    if let Some(i) = int_side.as_i64() {
        return f64_equals_i64(f, i);
    }
    if let Some(u) = int_side.as_u64() {
        return f64_equals_u64(f, u);
    }
    false
}

/// True iff the double `f` is exactly the integer `i`.
///
/// In-range (|f| < 2^63) integral doubles truncate to i64 exactly, so
/// the round-trip comparison is precision-loss-free; anything integral
/// but out of range can never equal an i64.
fn f64_equals_i64(f: f64, i: i64) -> bool {
    // -(2^63) == i64::MIN (exact); the exclusive 2^63 end excludes overflow.
    #[allow(clippy::cast_possible_truncation)]
    let eq = f.fract() == 0.0
        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f)
        && (f as i64) == i;
    eq
}

/// True iff the double `f` is exactly the (beyond-`i64::MAX`) integer `u`.
fn f64_equals_u64(f: f64, u: u64) -> bool {
    // The exclusive 2^64 end excludes overflow.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let eq =
        f.fract() == 0.0 && (0.0..18_446_744_073_709_551_616.0).contains(&f) && (f as u64) == u;
    eq
}

/// Whether a LONG column's numeric bound can be compared in `f64` without
/// changing the answer: every endpoint is an integer of magnitude < 2^53
/// (strictly below: a row beyond 2^53 rounds onto 2^53 itself; a
/// fractional or larger endpoint takes the exact row path; Codex R4/R5).
fn long_bounds_exact_in_f64(lower: Option<&str>, upper: Option<&str>) -> bool {
    const EXACT: u64 = 9_007_199_254_740_992;
    [lower, upper]
        .into_iter()
        .flatten()
        .all(|b| b.parse::<i64>().is_ok_and(|v| v.unsigned_abs() < EXACT))
}

/// One candidate of a `numeric` bound (1.5.3), by the row value's type,
/// as Druid's typed predicates do: a LONG value compares EXACTLY with the
/// decimal endpoint (Druid's BigDecimal thresholds), a DOUBLE/FLOAT value
/// compares as a double with the endpoint parsed as a double, and a
/// STRING value uses the NUMERIC comparator ([`druid_numeric_cmp`]).  An
/// endpoint that is not a number matches no LONG/DOUBLE value.
fn numeric_bound_matches(
    v: &serde_json::Value,
    lower: Option<&str>,
    upper: Option<&str>,
    lower_strict: bool,
    upper_strict: bool,
) -> bool {
    use std::cmp::Ordering;
    let within = |cmp: &dyn Fn(&str) -> Option<Ordering>| -> bool {
        // An endpoint that does not parse sorts below every number (Druid
        // 31 BoundDimFilter): an unparseable LOWER bound keeps every value,
        // an unparseable UPPER bound keeps none (Codex R6).
        if let Some(lo) = lower {
            match cmp(lo) {
                Some(Ordering::Greater) | None => {}
                Some(Ordering::Equal) if !lower_strict => {}
                _ => return false,
            }
        }
        if let Some(hi) = upper {
            match cmp(hi) {
                Some(Ordering::Less) => {}
                Some(Ordering::Equal) if !upper_strict => {}
                _ => return false,
            }
        }
        true
    };
    match v {
        serde_json::Value::Number(n) if n.is_f64() => {
            let rv = n.as_f64().unwrap_or(f64::NAN);
            within(&|b| guava_parse_double(b).map(|bf| java_double_cmp(rv, bf)))
        }
        serde_json::Value::Number(n) => {
            let Some(rv) = druid_decimal(&n.to_string()) else {
                return false;
            };
            within(&|b| druid_decimal(b).map(|bd| decimal_cmp(&rv, &bd)))
        }
        other => {
            let rs = value_to_string(other);
            within(&|b| Some(druid_numeric_cmp(&rs, b)))
        }
    }
}

/// Guava `Doubles.tryParse` (Druid's DOUBLE bound endpoint parser; Codex
/// R7): decimal or exponent notation with an optional `f`/`F`/`d`/`D`
/// suffix, `NaN` and `[+-]Infinity` spelled exactly; no whitespace.  (Hex
/// floating literals are not accepted here.)
fn guava_parse_double(s: &str) -> Option<f64> {
    match s {
        "NaN" | "+NaN" | "-NaN" => return Some(f64::NAN),
        "Infinity" | "+Infinity" => return Some(f64::INFINITY),
        "-Infinity" => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    let body = s.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(s);
    // Java's decimal floating-point grammar (no BigDecimal scale limits:
    // `1e400` is Infinity, Codex R8).
    let b = body.as_bytes();
    let mut i = usize::from(matches!(b.first(), Some(b'+' | b'-')));
    let int_start = i;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    let mut digits = i > int_start;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let f = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        digits |= i > f;
    }
    if !digits {
        return None;
    }
    if i < b.len() && matches!(b[i], b'e' | b'E') {
        i += 1;
        if i < b.len() && matches!(b[i], b'+' | b'-') {
            i += 1;
        }
        let e = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == e {
            return None;
        }
    }
    if i != b.len() {
        return None;
    }
    body.parse::<f64>().ok()
}

/// Java `String.compareTo` order (UTF-16 code units), as Druid's
/// lexicographic comparators use: a supplementary character sorts before
/// U+E000..U+FFFF, unlike Rust's UTF-8 byte order (full-diff review).
fn utf16_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Java's `Double.compare`: NaN equals NaN and sorts above every number,
/// `-0.0` sorts below `0.0` (Codex R6).
fn java_double_cmp(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.total_cmp(&b),
    }
}

/// Whether a DOUBLE/FLOAT typed fast path can compare these endpoints with
/// plain `<` / `>=`: every endpoint parses, and none is NaN or a zero
/// (where Java's `Double.compare` differs from IEEE `<`); else the row
/// path decides (Codex R6).
fn float_bounds_plain(lower: Option<&str>, upper: Option<&str>) -> bool {
    [lower, upper]
        .into_iter()
        .flatten()
        .all(|b| guava_parse_double(b).is_some_and(|f| !f.is_nan() && f != 0.0))
}

/// A string parsed like Java's `BigDecimal(String)` — Druid's NUMERIC
/// comparator's number test (no trimming; `NaN` / `inf` are not numbers):
/// `[+-]digits[.digits][e[+-]digits]` (or `.digits`).  Returns the sign,
/// the significant digits without leading/trailing zeros, and the
/// exponent such that the value is `0.DIGITS x 10^exp`; an all-zero
/// number has no digits.
fn druid_decimal(s: &str) -> Option<(bool, Vec<u8>, i64)> {
    let b = s.as_bytes();
    let mut i = 0;
    let neg = match b.first() {
        Some(b'-') => {
            i = 1;
            true
        }
        Some(b'+') => {
            i = 1;
            false
        }
        _ => false,
    };
    let mut int_digits = Vec::new();
    while i < b.len() && b[i].is_ascii_digit() {
        int_digits.push(b[i]);
        i += 1;
    }
    let mut frac_digits = Vec::new();
    if i < b.len() && b[i] == b'.' {
        i += 1;
        while i < b.len() && b[i].is_ascii_digit() {
            frac_digits.push(b[i]);
            i += 1;
        }
    }
    if int_digits.is_empty() && frac_digits.is_empty() {
        return None;
    }
    let mut exp: i64 = 0;
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        let start = i;
        if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        if i == b.len() || !b[i..].iter().all(u8::is_ascii_digit) {
            return None;
        }
        // Leading exponent zeros are redundant (`1e0000000000001` = 10).
        let neg_exp = b[start] == b'-';
        let digits = s[i..].trim_start_matches('0');
        if digits.len() > 12 {
            return None;
        }
        let magnitude: i64 = if digits.is_empty() {
            0
        } else {
            digits.parse().ok()?
        };
        exp = if neg_exp { -magnitude } else { magnitude };
        i = b.len();
    }
    if i != b.len() {
        return None;
    }
    // Java's BigDecimal scale (fraction digits - exponent) is an `int`
    // (Codex R5/R6: `1e2147483648` and `1e-2147483648` are not numbers).
    let scale = i64::try_from(frac_digits.len()).ok()? - exp;
    if i32::try_from(exp).is_err() || i32::try_from(scale).is_err() {
        return None;
    }
    // value = 0.(int_digits frac_digits) x 10^(len(int_digits) + exp);
    // normalized with slices (linear, no repeated front removal).
    let all: Vec<u8> = int_digits.iter().chain(&frac_digits).copied().collect();
    let first = all.iter().position(|d| *d != b'0');
    let Some(first) = first else {
        return Some((false, Vec::new(), 0));
    };
    let last = all.iter().rposition(|d| *d != b'0').unwrap_or(first);
    let point = i64::try_from(int_digits.len()).ok()? + exp - i64::try_from(first).ok()?;
    Some((neg, all[first..=last].to_vec(), point))
}

/// Druid's `numeric` bound ordering (StringComparators.NUMERIC): numbers
/// compare by exact decimal value, a non-number sorts before every
/// number, two non-numbers compare as strings.
fn druid_numeric_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (druid_decimal(a), druid_decimal(b)) {
        (Some(x), Some(y)) => decimal_cmp(&x, &y),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (None, None) => utf16_cmp(a, b),
    }
}

/// Compare two [`druid_decimal`] values exactly.
fn decimal_cmp(x: &(bool, Vec<u8>, i64), y: &(bool, Vec<u8>, i64)) -> std::cmp::Ordering {
    let sign = |v: &(bool, Vec<u8>, i64)| {
        if v.1.is_empty() {
            0
        } else if v.0 {
            -1
        } else {
            1
        }
    };
    let (sx, sy) = (sign(x), sign(y));
    if sx != sy || sx == 0 {
        return sx.cmp(&sy);
    }
    // Same sign, both non-zero: compare magnitudes.
    let magnitude = x.2.cmp(&y.2).then_with(|| x.1.cmp(&y.1));
    if sx < 0 {
        magnitude.reverse()
    } else {
        magnitude
    }
}

/// Convert a JSON value to a string representation.
fn value_to_string(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Null => String::new(),
        _ => v.to_string(),
    }
}

/// Extract an f64 from a JSON value.
fn value_to_f64(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// Convert a SQL LIKE pattern to a regex pattern string.
fn like_to_regex(pattern: &str, escape: Option<&str>) -> String {
    let esc_char = escape.and_then(|e| e.chars().next());
    let mut re = String::from("^");
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        if Some(c) == esc_char {
            if let Some(next) = chars.next() {
                re.push_str(&regex::escape(&next.to_string()));
            }
        } else if c == '%' {
            re.push_str(".*");
        } else if c == '_' {
            re.push('.');
        } else {
            re.push_str(&regex::escape(&c.to_string()));
        }
    }
    re.push('$');
    re
}

/// Check if a search query matches a string value.
fn search_query_matches(query: &SearchQuerySpec, val: &str) -> bool {
    match query {
        SearchQuerySpec::Contains { value } => val.contains(value.as_str()),
        SearchQuerySpec::InsensitiveContains { value } => {
            val.to_lowercase().contains(&value.to_lowercase())
        }
        SearchQuerySpec::Fragment {
            values,
            case_sensitive,
        } => {
            if *case_sensitive {
                values.iter().all(|frag| val.contains(frag.as_str()))
            } else {
                let lower = val.to_lowercase();
                values
                    .iter()
                    .all(|frag| lower.contains(&frag.to_lowercase()))
            }
        }
        SearchQuerySpec::Regex { pattern } => Regex::new(pattern)
            .map(|re| re.is_match(val))
            .unwrap_or(false),
    }
}

/// Check if a timestamp in epoch-millis falls within an ISO-8601 interval string.
fn interval_contains(interval_str: &str, ts_millis: i64) -> bool {
    let parts: Vec<&str> = interval_str.splitn(2, '/').collect();
    if parts.len() != 2 {
        return false;
    }
    // DD R48: reuse the shared bound parser so the interval FILTER accepts the
    // same forms as top-level query intervals — including the bare `YYYY-MM-DD`
    // (UTC-midnight) date form, which this path previously rejected, causing a
    // valid `{"type":"interval","intervals":["2024-01-01/2024-01-02"]}` to match
    // no rows.
    match (
        crate::helpers::parse_iso_millis(parts[0].trim()),
        crate::helpers::parse_iso_millis(parts[1].trim()),
    ) {
        (Some(s_millis), Some(e_millis)) => ts_millis >= s_millis && ts_millis < e_millis,
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Expression evaluator
// ---------------------------------------------------------------------------

/// Evaluate a Druid expression filter string against a row.
///
/// Supports a simplified expression mini-language:
/// - Comparisons: `==`, `!=`, `>`, `<`, `>=`, `<=`
/// - Logical: `&&`, `||`, `!`
/// - Column references (bare identifiers)
/// - String literals (`'...'`), numeric literals
/// - Parentheses for grouping
/// - Null checks: `col == null`, `col != null`
fn evaluate_expression(expr: &str, row: &HashMap<String, serde_json::Value>) -> bool {
    // An empty expression carries no constraint — match all (preserves the
    // long-standing `expression_empty_string_defaults_to_true` behaviour).
    if expr.trim().is_empty() {
        return true;
    }
    let tokens = match tokenize_expr(expr) {
        Some(t) => t,
        // DD R40: a tokenize failure used to default to `true`, so a malformed
        // expression matched EVERY row and silently dropped the filter. Fail
        // CLOSED instead. (Well-formed filters are also rejected up front by
        // `FilterSpec::validate`; this is the per-row defence in depth.)
        None => return false,
    };
    let mut pos = 0;
    match parse_or(&tokens, &mut pos, row) {
        Some(v) if pos == tokens.len() => v,
        // DD R40: parse failure, leftover tokens, or eval failure now fail
        // CLOSED (was: default to match).
        _ => false,
    }
}

/// Validate that an expression filter body parses to completion.
///
/// DD R40: runs the same tokenizer/parser as [`evaluate_expression`] against an
/// empty row (column references are irrelevant to *structural* validity — an
/// unknown column resolves to `Null` either way).  A failure to tokenize, a
/// parse that returns `None`, or leftover tokens means the expression is
/// malformed or uses an unsupported construct, so we fail CLOSED with a
/// [`DruidError::Query`] rather than letting it silently match every row.
///
/// An empty expression is "no constraint" and is therefore accepted.
///
/// # Errors
///
/// Returns [`DruidError::Query`] when `expr` is non-empty and cannot be parsed.
fn validate_expression(expr: &str) -> Result<()> {
    if expr.trim().is_empty() {
        return Ok(());
    }
    let tokens = tokenize_expr(expr)
        .ok_or_else(|| DruidError::Query(format!("malformed expression filter: `{expr}`")))?;
    let empty: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pos = 0;
    match parse_or(&tokens, &mut pos, &empty) {
        Some(_) if pos == tokens.len() => Ok(()),
        _ => Err(DruidError::Query(format!(
            "malformed or unsupported expression filter: `{expr}`"
        ))),
    }
}

/// Token types for the expression mini-language.
#[derive(Debug, Clone, PartialEq)]
enum ExprToken {
    /// An identifier (column name or `null` / `true` / `false`).
    Ident(String),
    /// A numeric literal.
    Number(f64),
    /// A string literal (content without quotes).
    StringLit(String),
    /// Operator token.
    Op(String),
    /// Left parenthesis.
    LParen,
    /// Right parenthesis.
    RParen,
}

/// Tokenize an expression string.
fn tokenize_expr(input: &str) -> Option<Vec<ExprToken>> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];

        // Skip whitespace.
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }

        // Parentheses.
        if c == '(' {
            tokens.push(ExprToken::LParen);
            i += 1;
            continue;
        }
        if c == ')' {
            tokens.push(ExprToken::RParen);
            i += 1;
            continue;
        }

        // String literal.
        if c == '\'' {
            i += 1;
            let mut s = String::new();
            while i < chars.len() && chars[i] != '\'' {
                s.push(chars[i]);
                i += 1;
            }
            if i < chars.len() {
                i += 1; // skip closing quote
            }
            tokens.push(ExprToken::StringLit(s));
            continue;
        }

        // Two-char operators.
        if i + 1 < chars.len() {
            let two: String = chars[i..=i + 1].iter().collect();
            match two.as_str() {
                "==" | "!=" | ">=" | "<=" | "&&" | "||" => {
                    tokens.push(ExprToken::Op(two));
                    i += 2;
                    continue;
                }
                _ => {}
            }
        }

        // Single-char operators.
        if matches!(c, '>' | '<' | '!') {
            tokens.push(ExprToken::Op(c.to_string()));
            i += 1;
            continue;
        }

        // Numeric literal (including negative).
        if c.is_ascii_digit() || (c == '-' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit())
        {
            let start = i;
            if c == '-' {
                i += 1;
            }
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            let num_str: String = chars[start..i].iter().collect();
            match num_str.parse::<f64>() {
                Ok(n) => tokens.push(ExprToken::Number(n)),
                Err(_) => return None,
            }
            continue;
        }

        // Identifier.
        if c.is_alphanumeric() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let ident: String = chars[start..i].iter().collect();
            tokens.push(ExprToken::Ident(ident));
            continue;
        }

        // Unknown character — skip.
        i += 1;
    }

    Some(tokens)
}

/// Parse an OR expression: `and_expr (|| and_expr)*`
fn parse_or(
    tokens: &[ExprToken],
    pos: &mut usize,
    row: &HashMap<String, serde_json::Value>,
) -> Option<bool> {
    let mut result = parse_and(tokens, pos, row)?;
    while *pos < tokens.len() {
        if tokens[*pos] == ExprToken::Op("||".to_string()) {
            *pos += 1;
            let rhs = parse_and(tokens, pos, row)?;
            result = result || rhs;
        } else {
            break;
        }
    }
    Some(result)
}

/// Parse an AND expression: `not_expr (&& not_expr)*`
fn parse_and(
    tokens: &[ExprToken],
    pos: &mut usize,
    row: &HashMap<String, serde_json::Value>,
) -> Option<bool> {
    let mut result = parse_not(tokens, pos, row)?;
    while *pos < tokens.len() {
        if tokens[*pos] == ExprToken::Op("&&".to_string()) {
            *pos += 1;
            let rhs = parse_not(tokens, pos, row)?;
            result = result && rhs;
        } else {
            break;
        }
    }
    Some(result)
}

/// Parse a NOT expression: `!primary | primary`
fn parse_not(
    tokens: &[ExprToken],
    pos: &mut usize,
    row: &HashMap<String, serde_json::Value>,
) -> Option<bool> {
    if *pos < tokens.len() && tokens[*pos] == ExprToken::Op("!".to_string()) {
        *pos += 1;
        let val = parse_primary(tokens, pos, row)?;
        Some(!val)
    } else {
        parse_primary(tokens, pos, row)
    }
}

/// Resolved value for expression evaluation.
#[derive(Debug, Clone)]
enum ExprValue {
    /// A numeric value.
    Num(f64),
    /// A string value.
    Str(String),
    /// A boolean value.
    Bool(bool),
    /// A null value.
    Null,
}

/// Parse a primary expression: parenthesized or comparison.
fn parse_primary(
    tokens: &[ExprToken],
    pos: &mut usize,
    row: &HashMap<String, serde_json::Value>,
) -> Option<bool> {
    if *pos >= tokens.len() {
        return None;
    }

    // Parenthesized expression.
    if tokens[*pos] == ExprToken::LParen {
        *pos += 1;
        let result = parse_or(tokens, pos, row)?;
        if *pos < tokens.len() && tokens[*pos] == ExprToken::RParen {
            *pos += 1;
        }
        return Some(result);
    }

    // Resolve the left-hand side.
    let lhs = resolve_value(tokens, pos, row)?;

    // Check for a comparison operator.
    if let Some(ExprToken::Op(op)) = tokens.get(*pos) {
        let op_str = op.clone();
        if matches!(op_str.as_str(), "==" | "!=" | ">" | "<" | ">=" | "<=") {
            *pos += 1;
            let rhs = resolve_value(tokens, pos, row)?;
            return Some(compare_values(&lhs, &op_str, &rhs));
        }
    }

    // No comparison — treat as a boolean value.
    Some(value_is_truthy(&lhs))
}

/// Resolve a token into an [`ExprValue`].
fn resolve_value(
    tokens: &[ExprToken],
    pos: &mut usize,
    row: &HashMap<String, serde_json::Value>,
) -> Option<ExprValue> {
    if *pos >= tokens.len() {
        return None;
    }

    let token = &tokens[*pos];
    *pos += 1;

    match token {
        ExprToken::Number(n) => Some(ExprValue::Num(*n)),
        ExprToken::StringLit(s) => Some(ExprValue::Str(s.clone())),
        ExprToken::Ident(ident) => {
            match ident.as_str() {
                "null" => Some(ExprValue::Null),
                "true" => Some(ExprValue::Bool(true)),
                "false" => Some(ExprValue::Bool(false)),
                _ => {
                    // Column reference.
                    match row.get(ident) {
                        None | Some(serde_json::Value::Null) => Some(ExprValue::Null),
                        Some(serde_json::Value::Number(n)) => {
                            Some(ExprValue::Num(n.as_f64().unwrap_or(0.0)))
                        }
                        Some(serde_json::Value::String(s)) => Some(ExprValue::Str(s.clone())),
                        Some(serde_json::Value::Bool(b)) => Some(ExprValue::Bool(*b)),
                        Some(other) => Some(ExprValue::Str(other.to_string())),
                    }
                }
            }
        }
        _ => None,
    }
}

/// Compare two expression values with the given operator.
fn compare_values(lhs: &ExprValue, op: &str, rhs: &ExprValue) -> bool {
    // Null comparisons.
    if matches!(lhs, ExprValue::Null) || matches!(rhs, ExprValue::Null) {
        return match op {
            "==" => matches!(lhs, ExprValue::Null) && matches!(rhs, ExprValue::Null),
            "!=" => !(matches!(lhs, ExprValue::Null) && matches!(rhs, ExprValue::Null)),
            _ => false, // ordering with null is always false
        };
    }

    // Try numeric comparison first.
    if let (Some(l), Some(r)) = (expr_value_to_f64(lhs), expr_value_to_f64(rhs)) {
        return match op {
            "==" => (l - r).abs() < f64::EPSILON,
            "!=" => (l - r).abs() >= f64::EPSILON,
            ">" => l > r,
            "<" => l < r,
            ">=" => l >= r,
            "<=" => l <= r,
            _ => false,
        };
    }

    // Fall back to string comparison.
    let l_str = expr_value_to_string(lhs);
    let r_str = expr_value_to_string(rhs);
    match op {
        "==" => l_str == r_str,
        "!=" => l_str != r_str,
        ">" => l_str > r_str,
        "<" => l_str < r_str,
        ">=" => l_str >= r_str,
        "<=" => l_str <= r_str,
        _ => false,
    }
}

/// Convert an [`ExprValue`] to f64 if possible.
fn expr_value_to_f64(v: &ExprValue) -> Option<f64> {
    match v {
        ExprValue::Num(n) => Some(*n),
        ExprValue::Str(s) => s.parse().ok(),
        ExprValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        ExprValue::Null => None,
    }
}

/// Convert an [`ExprValue`] to a string.
fn expr_value_to_string(v: &ExprValue) -> String {
    match v {
        ExprValue::Num(n) => n.to_string(),
        ExprValue::Str(s) => s.clone(),
        ExprValue::Bool(b) => b.to_string(),
        ExprValue::Null => String::new(),
    }
}

/// Check if an expression value is truthy.
fn value_is_truthy(v: &ExprValue) -> bool {
    match v {
        ExprValue::Bool(b) => *b,
        ExprValue::Num(n) => *n != 0.0,
        ExprValue::Str(s) => !s.is_empty(),
        ExprValue::Null => false,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn interval_contains_accepts_date_only_bounds() {
        // DD R48: a bare YYYY-MM-DD interval filter must match a ts within the
        // range (previously rejected -> matched nothing -> empty/wrong results).
        // 2024-01-01T12:00:00Z = 1_704_110_400_000 ms is inside 2024-01-01/2024-01-02.
        let mid = 1_704_110_400_000;
        assert!(interval_contains("2024-01-01/2024-01-02", mid));
        // A ts outside the date-only range does not match.
        assert!(!interval_contains(
            "2024-01-01/2024-01-02",
            1_700_000_000_000
        ));
        // RFC3339 form still works.
        assert!(interval_contains(
            "2024-01-01T00:00:00Z/2024-01-02T00:00:00Z",
            mid
        ));
    }

    fn row(pairs: &[(&str, serde_json::Value)]) -> HashMap<String, serde_json::Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn selector_match() {
        let f = FilterSpec::Selector {
            dimension: "city".into(),
            value: Some(json!("Tokyo")),
        };
        assert!(f.matches(&row(&[("city", json!("Tokyo"))])));
    }

    #[test]
    fn column_comparison_equal_columns_match() {
        let f: FilterSpec = serde_json::from_value(json!({
            "type": "columnComparison",
            "dimensions": ["a", "b"]
        }))
        .expect("deser columnComparison");
        // Equal values (string vs string) match.
        assert!(f.matches(&row(&[("a", json!("x")), ("b", json!("x"))])));
        // Unequal values do not match.
        assert!(!f.matches(&row(&[("a", json!("x")), ("b", json!("y"))])));
        // Numeric/string coercion: 1 == "1".
        assert!(f.matches(&row(&[("a", json!(1)), ("b", json!("1"))])));
        // Two absent columns are both null and compare equal.
        assert!(f.matches(&row(&[("c", json!("x"))])));
        // Three-column comparison requires all equal.
        let f3: FilterSpec = serde_json::from_value(json!({
            "type": "columnComparison",
            "dimensions": ["a", "b", "c"]
        }))
        .expect("deser");
        assert!(f3.matches(&row(&[("a", json!(2)), ("b", json!(2)), ("c", json!(2))])));
        assert!(!f3.matches(&row(&[("a", json!(2)), ("b", json!(2)), ("c", json!(3))])));
    }

    /// DD R10 A#5: columnComparison must not equate null with the empty string.
    /// Routing nulls through string coercion mapped null -> "", so `null` vs ""
    /// falsely matched. Null is now handled explicitly: all-null matches, any
    /// null-vs-non-null does not.
    /// 1.5.3: a `numeric` bound sorts a value that is not a number before
    /// every number, as Druid's NUMERIC comparator does (`'abc' <= 2`).
    #[test]
    fn numeric_bound_orders_non_numbers_first() {
        let b = |lower: Option<&str>, upper: Option<&str>| FilterSpec::Bound {
            dimension: "s".to_string(),
            lower: lower.map(str::to_string),
            upper: upper.map(str::to_string),
            lower_strict: Some(true),
            upper_strict: Some(false),
            ordering: Some("numeric".to_string()),
        };
        let r = |v: &str| row(&[("s", serde_json::json!(v))]);
        assert!(b(None, Some("2")).matches(&r("abc")));
        assert!(!b(Some("2"), None).matches(&r("abc")));
        assert!(b(None, Some("2")).matches(&r("")));
        assert!(b(Some("2"), None).matches(&r("10")));
        assert!(!b(None, Some("2")).matches(&r("10")));
        // Symmetric (Codex R3): a number is above a non-number bound, and
        // Rust's `NaN` spelling is not a number.
        assert!(b(Some("abc"), None).matches(&r("10")));
        assert!(!b(None, Some("abc")).matches(&r("10")));
        assert!(b(None, Some("2")).matches(&r("NaN")));
        assert!(!b(Some("2"), None).matches(&r("inf")));
        // Java BigDecimal parsing (Codex R4): no trimming, exact decimals.
        assert!(b(None, Some("2")).matches(&r(" 10 ")));
        assert!(b(Some("9007199254740992"), None).matches(&r("9007199254740993.0")));
        assert!(!b(Some("9007199254740993"), None).matches(&r("9007199254740993.0")));
        assert!(b(Some("-1e3"), None).matches(&r("-999.5")));
        assert!(!b(Some("0.5"), None).matches(&r("5e-1")));
        // Codex R5: an exponent beyond Java's int range is not a number,
        // and long zero runs parse (linearly).
        assert!(!b(Some("10"), None).matches(&r("1e2147483648")));
        let zeros = format!("{}1", "0".repeat(100_000));
        assert!(b(Some("0.5"), None).matches(&r(&zeros)));
        // Codex R6: the scale must fit too, and exponent zeros are padding.
        assert!(!b(Some("0"), None).matches(&r("1e-2147483648")));
        assert!(b(Some("9"), None).matches(&r("1e0000000000001")));
    }

    /// ANSI: an `mvFilterOnly` null entry does not match a `''` element.
    #[test]
    fn mv_filter_null_entry_does_not_match_empty_string() {
        let r = row(&[("tags", serde_json::json!([""]))]);
        let only = FilterSpec::MvFilterOnly {
            dimension: "tags".to_string(),
            values: vec![serde_json::Value::Null],
        };
        assert!(!only.matches(&r));
        let none = FilterSpec::MvFilterNone {
            dimension: "tags".to_string(),
            values: vec![serde_json::Value::Null],
        };
        assert!(none.matches(&r));
    }

    /// Full-diff review: a native STRING selector value on a numeric cell
    /// compares as an exact number (`3` = `"3.0"`, but 2^53 is not
    /// `"9007199254740993.0"`); a STRING cell keeps the string compare; and
    /// lexicographic bounds use Java's UTF-16 order.
    #[test]
    fn string_selector_values_on_numbers_and_utf16_order() {
        let sel = |dim: &str, v: &str| FilterSpec::Selector {
            dimension: dim.to_string(),
            value: Some(serde_json::json!(v)),
        };
        let r = row(&[
            ("n", serde_json::json!(3)),
            ("big", serde_json::json!(9_007_199_254_740_992_i64)),
            ("s", serde_json::json!("3.0")),
        ]);
        assert!(sel("n", "3.0").matches(&r));
        assert!(!sel("big", "9007199254740993.0").matches(&r));
        assert!(sel("big", "9007199254740992.0").matches(&r));
        let num_sel = FilterSpec::Selector {
            dimension: "s".to_string(),
            value: Some(serde_json::json!(3)),
        };
        assert!(!num_sel.matches(&r), "a STRING cell stays a string compare");
        assert!(!crate::filter::legacy_number_equals_literal(
            &serde_json::Number::from(9_007_199_254_740_992_i64),
            "9007199254740993.0"
        ));
        let lex = FilterSpec::Bound {
            dimension: "e".to_string(),
            lower: None,
            upper: Some("\u{E000}".to_string()),
            lower_strict: None,
            upper_strict: Some(true),
            ordering: Some("lexicographic".to_string()),
        };
        assert!(lex.matches(&row(&[("e", serde_json::json!("\u{1F600}"))])));
        // Codex additional round 1: DOUBLE cells convert the literal to a
        // double and compare bits; Guava spellings convert too.
        let d = row(&[
            ("d", serde_json::json!(9_007_199_254_740_992.0_f64)),
            ("z", serde_json::json!(-0.0_f64)),
            ("t", serde_json::json!(3.0_f64)),
            ("l", serde_json::json!(3)),
        ]);
        assert!(sel("d", "9007199254740993").matches(&d));
        assert!(!sel("z", "0.0").matches(&d));
        assert!(sel("t", "3D").matches(&d));
        assert!(sel("l", "3D").matches(&d));
    }

    /// 1.5.3: selector / in values compare numbers numerically (B2), but
    /// `columnComparison` keeps Druid's string comparison (`1` vs `1.0`
    /// differ there), and an ANSI null `in` entry does not match `''`.
    #[test]
    fn numeric_literal_equality_is_scoped_to_selector_and_in() {
        let r = row(&[
            ("l", serde_json::json!(1)),
            ("d", serde_json::json!(1.0)),
            ("s", serde_json::json!("")),
        ]);
        let sel = |dim: &str, v: serde_json::Value| FilterSpec::Selector {
            dimension: dim.to_string(),
            value: Some(v),
        };
        assert!(sel("l", serde_json::json!(1.0)).matches(&r));
        assert!(sel("d", serde_json::json!(1)).matches(&r));
        let cmp = FilterSpec::ColumnComparison {
            dimensions: vec!["l".to_string(), "d".to_string()],
        };
        assert!(!cmp.matches(&r), "columnComparison compares as strings");
        let in_null = FilterSpec::In {
            dimension: "s".to_string(),
            values: vec![serde_json::Value::Null],
        };
        assert!(!in_null.matches(&r), "ANSI: a null entry does not match ''");
    }

    #[test]
    fn column_comparison_null_not_equal_to_empty_string() {
        let f: FilterSpec = serde_json::from_value(json!({
            "type": "columnComparison",
            "dimensions": ["colA", "colB"]
        }))
        .expect("deser columnComparison");

        // colA = null, colB = "" must NOT match (the regression).
        assert!(
            !f.matches(&row(&[("colA", json!(null)), ("colB", json!(""))])),
            "null must not equal empty string"
        );
        // A missing column (also null) vs "" must NOT match either.
        assert!(!f.matches(&row(&[("colB", json!(""))])));

        // colA = null, colB = null must match.
        assert!(f.matches(&row(&[("colA", json!(null)), ("colB", json!(null))])));

        // colA = "x", colB = "x" must match.
        assert!(f.matches(&row(&[("colA", json!("x")), ("colB", json!("x"))])));

        // null vs a non-empty, non-null value must not match.
        assert!(!f.matches(&row(&[("colA", json!(null)), ("colB", json!("x"))])));
    }

    #[test]
    fn selector_no_match() {
        let f = FilterSpec::Selector {
            dimension: "city".into(),
            value: Some(json!("Tokyo")),
        };
        assert!(!f.matches(&row(&[("city", json!("Osaka"))])));
    }

    #[test]
    fn selector_null() {
        let f = FilterSpec::Selector {
            dimension: "city".into(),
            value: None,
        };
        assert!(f.matches(&row(&[])));
        assert!(f.matches(&row(&[("city", json!(null))])));
        assert!(!f.matches(&row(&[("city", json!("Tokyo"))])));
    }

    #[test]
    fn in_match() {
        let f = FilterSpec::In {
            dimension: "country".into(),
            values: vec![json!("US"), json!("JP")],
        };
        assert!(f.matches(&row(&[("country", json!("JP"))])));
    }

    #[test]
    fn in_no_match() {
        let f = FilterSpec::In {
            dimension: "country".into(),
            values: vec![json!("US"), json!("JP")],
        };
        assert!(!f.matches(&row(&[("country", json!("DE"))])));
    }

    #[test]
    fn bound_numeric() {
        let f = FilterSpec::Bound {
            dimension: "age".into(),
            lower: Some("18".into()),
            upper: Some("65".into()),
            lower_strict: Some(false),
            upper_strict: Some(true),
            ordering: Some("numeric".into()),
        };
        assert!(f.matches(&row(&[("age", json!(18))])));
        assert!(f.matches(&row(&[("age", json!(30))])));
        assert!(!f.matches(&row(&[("age", json!(65))])));
        assert!(!f.matches(&row(&[("age", json!(10))])));
    }

    #[test]
    fn bound_lexicographic() {
        let f = FilterSpec::Bound {
            dimension: "name".into(),
            lower: Some("b".into()),
            upper: Some("d".into()),
            lower_strict: None,
            upper_strict: None,
            ordering: None,
        };
        assert!(f.matches(&row(&[("name", json!("c"))])));
        assert!(f.matches(&row(&[("name", json!("b"))])));
        assert!(f.matches(&row(&[("name", json!("d"))])));
        assert!(!f.matches(&row(&[("name", json!("a"))])));
        assert!(!f.matches(&row(&[("name", json!("e"))])));
    }

    #[test]
    fn like_percent() {
        let f = FilterSpec::Like {
            dimension: "page".into(),
            pattern: "Main%".into(),
            escape: None,
        };
        assert!(f.matches(&row(&[("page", json!("MainPage"))])));
        assert!(f.matches(&row(&[("page", json!("Main"))])));
        assert!(!f.matches(&row(&[("page", json!("Other"))])));
    }

    #[test]
    fn regex_filter() {
        let f = FilterSpec::Regex {
            dimension: "page".into(),
            pattern: "^Main.*$".into(),
        };
        assert!(f.matches(&row(&[("page", json!("MainPage"))])));
        assert!(!f.matches(&row(&[("page", json!("Other"))])));
    }

    #[test]
    fn and_filter() {
        let f = FilterSpec::And {
            fields: vec![
                FilterSpec::Selector {
                    dimension: "a".into(),
                    value: Some(json!("1")),
                },
                FilterSpec::Selector {
                    dimension: "b".into(),
                    value: Some(json!("2")),
                },
            ],
        };
        assert!(f.matches(&row(&[("a", json!("1")), ("b", json!("2"))])));
        assert!(!f.matches(&row(&[("a", json!("1")), ("b", json!("3"))])));
    }

    #[test]
    fn or_filter() {
        let f = FilterSpec::Or {
            fields: vec![
                FilterSpec::Selector {
                    dimension: "a".into(),
                    value: Some(json!("1")),
                },
                FilterSpec::Selector {
                    dimension: "a".into(),
                    value: Some(json!("2")),
                },
            ],
        };
        assert!(f.matches(&row(&[("a", json!("1"))])));
        assert!(f.matches(&row(&[("a", json!("2"))])));
        assert!(!f.matches(&row(&[("a", json!("3"))])));
    }

    #[test]
    fn not_filter() {
        let f = FilterSpec::Not {
            field: Box::new(FilterSpec::Selector {
                dimension: "a".into(),
                value: Some(json!("1")),
            }),
        };
        assert!(!f.matches(&row(&[("a", json!("1"))])));
        assert!(f.matches(&row(&[("a", json!("2"))])));
    }

    #[test]
    fn true_false_filters() {
        let t = FilterSpec::True;
        let f = FilterSpec::False;
        assert!(t.matches(&row(&[])));
        assert!(!f.matches(&row(&[])));
    }

    #[test]
    fn null_filter() {
        let f = FilterSpec::Null { column: "x".into() };
        assert!(f.matches(&row(&[])));
        assert!(f.matches(&row(&[("x", json!(null))])));
        assert!(!f.matches(&row(&[("x", json!(1))])));
    }

    #[test]
    fn filter_json_round_trip() {
        let f = FilterSpec::And {
            fields: vec![
                FilterSpec::Selector {
                    dimension: "city".into(),
                    value: Some(json!("Tokyo")),
                },
                FilterSpec::Not {
                    field: Box::new(FilterSpec::Regex {
                        dimension: "page".into(),
                        pattern: "^test".into(),
                    }),
                },
            ],
        };
        let json = serde_json::to_string(&f).expect("serialize");
        let back: FilterSpec = serde_json::from_str(&json).expect("deserialize");
        // Verify it still works
        assert!(back.matches(&row(&[
            ("city", json!("Tokyo")),
            ("page", json!("MainPage")),
        ])));
    }

    #[test]
    fn range_numeric() {
        let f = FilterSpec::Range {
            column: "price".into(),
            match_value_type: "DOUBLE".into(),
            lower: Some(json!(10.0)),
            upper: Some(json!(100.0)),
            lower_open: Some(false),
            upper_open: Some(true),
        };
        assert!(f.matches(&row(&[("price", json!(10.0))])));
        assert!(f.matches(&row(&[("price", json!(50.5))])));
        assert!(!f.matches(&row(&[("price", json!(100.0))])));
        assert!(!f.matches(&row(&[("price", json!(5.0))])));
    }

    #[test]
    fn search_filter_contains() {
        let f = FilterSpec::Search {
            dimension: "page".into(),
            query: SearchQuerySpec::Contains {
                value: "Main".into(),
            },
        };
        assert!(f.matches(&row(&[("page", json!("MainPage"))])));
        assert!(!f.matches(&row(&[("page", json!("Other"))])));
    }

    // -----------------------------------------------------------------------
    // Expression filter tests
    // -----------------------------------------------------------------------

    #[test]
    fn expression_simple_gt() {
        let f = FilterSpec::Expression {
            expression: "revenue > 100".into(),
        };
        assert!(f.matches(&row(&[("revenue", json!(200))])));
        assert!(!f.matches(&row(&[("revenue", json!(50))])));
        assert!(!f.matches(&row(&[("revenue", json!(100))])));
    }

    #[test]
    fn expression_string_equality() {
        let f = FilterSpec::Expression {
            expression: "city == 'tokyo'".into(),
        };
        assert!(f.matches(&row(&[("city", json!("tokyo"))])));
        assert!(!f.matches(&row(&[("city", json!("london"))])));
    }

    #[test]
    fn expression_and() {
        let f = FilterSpec::Expression {
            expression: "revenue > 50 && revenue < 200".into(),
        };
        assert!(f.matches(&row(&[("revenue", json!(100))])));
        assert!(!f.matches(&row(&[("revenue", json!(30))])));
        assert!(!f.matches(&row(&[("revenue", json!(250))])));
    }

    #[test]
    fn expression_or() {
        let f = FilterSpec::Expression {
            expression: "city == 'tokyo' || city == 'london'".into(),
        };
        assert!(f.matches(&row(&[("city", json!("tokyo"))])));
        assert!(f.matches(&row(&[("city", json!("london"))])));
        assert!(!f.matches(&row(&[("city", json!("paris"))])));
    }

    #[test]
    fn expression_not() {
        let f = FilterSpec::Expression {
            expression: "!(city == 'unknown')".into(),
        };
        assert!(f.matches(&row(&[("city", json!("tokyo"))])));
        assert!(!f.matches(&row(&[("city", json!("unknown"))])));
    }

    #[test]
    fn expression_null_check() {
        let f = FilterSpec::Expression {
            expression: "city != null".into(),
        };
        assert!(f.matches(&row(&[("city", json!("tokyo"))])));
        assert!(!f.matches(&row(&[])));
        assert!(!f.matches(&row(&[("city", json!(null))])));
    }

    #[test]
    fn expression_null_equals() {
        let f = FilterSpec::Expression {
            expression: "city == null".into(),
        };
        assert!(!f.matches(&row(&[("city", json!("tokyo"))])));
        assert!(f.matches(&row(&[])));
    }

    #[test]
    fn expression_parentheses() {
        let f = FilterSpec::Expression {
            expression: "(revenue > 100) && (city == 'tokyo')".into(),
        };
        assert!(f.matches(&row(&[("revenue", json!(200)), ("city", json!("tokyo")),])));
        assert!(!f.matches(&row(&[("revenue", json!(200)), ("city", json!("london")),])));
        assert!(!f.matches(&row(&[("revenue", json!(50)), ("city", json!("tokyo")),])));
    }

    #[test]
    fn expression_nested_logic() {
        let f = FilterSpec::Expression {
            expression: "(a > 1 && b < 2) || c == 'x'".into(),
        };
        // a > 1 && b < 2 => true
        assert!(f.matches(&row(
            &[("a", json!(5)), ("b", json!(1)), ("c", json!("y")),]
        )));
        // c == 'x' => true
        assert!(f.matches(&row(&[
            ("a", json!(0)),
            ("b", json!(10)),
            ("c", json!("x")),
        ])));
        // neither
        assert!(!f.matches(&row(&[
            ("a", json!(0)),
            ("b", json!(10)),
            ("c", json!("y")),
        ])));
    }

    #[test]
    fn expression_gte_lte() {
        let f = FilterSpec::Expression {
            expression: "x >= 10 && x <= 20".into(),
        };
        assert!(f.matches(&row(&[("x", json!(10))])));
        assert!(f.matches(&row(&[("x", json!(15))])));
        assert!(f.matches(&row(&[("x", json!(20))])));
        assert!(!f.matches(&row(&[("x", json!(9))])));
        assert!(!f.matches(&row(&[("x", json!(21))])));
    }

    #[test]
    fn expression_not_equals_string() {
        let f = FilterSpec::Expression {
            expression: "status != 'error'".into(),
        };
        assert!(f.matches(&row(&[("status", json!("ok"))])));
        assert!(!f.matches(&row(&[("status", json!("error"))])));
    }

    #[test]
    fn expression_empty_string_defaults_to_true() {
        let f = FilterSpec::Expression {
            expression: String::new(),
        };
        // Empty expression should default to matching (like the old behavior).
        assert!(f.matches(&row(&[])));
        // An empty expression carries no constraint, so it is valid.
        f.validate().expect("empty expression is valid");
    }

    #[test]
    fn malformed_expression_fails_closed_not_open() {
        // DD R40: a malformed / unsupported expression used to default to `true`
        // in `evaluate_expression`, so it matched EVERY row and silently dropped
        // the intended filter (data-exposure / wrong-aggregation risk). It must
        // now (a) be rejected by `validate()` and (b) NOT match all rows.
        for expr in [
            "tenant == 'acme' &&", // dangling operator
            "tenant == ",          // missing rhs
            "lower(tenant)",       // unsupported function call -> leftover tokens
            "&& tenant == 'acme'", // leading operator
        ] {
            let f = FilterSpec::Expression {
                expression: expr.to_owned(),
            };
            assert!(
                f.validate().is_err(),
                "malformed expression `{expr}` must be rejected by validate()"
            );
            // Per-row evaluation must fail CLOSED (match none), never open.
            assert!(
                !f.matches(&row(&[("tenant", json!("acme"))])),
                "malformed expression `{expr}` must NOT match (fail open)"
            );
            assert!(
                !f.matches(&row(&[("tenant", json!("other"))])),
                "malformed expression `{expr}` must NOT match (fail open)"
            );
        }

        // A malformed expression nested under `and`/`or`/`not` is also caught.
        let nested = FilterSpec::And {
            fields: vec![
                FilterSpec::True,
                FilterSpec::Expression {
                    expression: "x ==".to_owned(),
                },
            ],
        };
        assert!(
            nested.validate().is_err(),
            "malformed expression nested under `and` must be rejected"
        );

        // A well-formed expression still validates and behaves as before.
        let ok = FilterSpec::Expression {
            expression: "revenue > 100".to_owned(),
        };
        ok.validate().expect("well-formed expression is valid");
        assert!(ok.matches(&row(&[("revenue", json!(200))])));
        assert!(!ok.matches(&row(&[("revenue", json!(50))])));
    }

    // ----- CL-4 / W1-H R4: BLOOM_FILTER_TEST -----

    fn build_bloom(values: &[&str], num_entries: u64) -> String {
        use ferrodruid_aggregator::Aggregator as _;
        let mut agg = ferrodruid_aggregator::BloomFilterAggregator::new(num_entries);
        for v in values {
            agg.aggregate(Some(&json!(*v)));
        }
        let env = agg.get();
        env.get("bytes")
            .and_then(serde_json::Value::as_str)
            .expect("bloom envelope bytes")
            .to_owned()
    }

    #[test]
    fn bloom_filter_matches_inserted_value() {
        let b64 = build_bloom(&["alpha", "bravo", "charlie"], 1000);
        let f = FilterSpec::BloomFilter {
            dimension: "u".into(),
            base64_filter: b64,
        };
        assert!(f.matches(&row(&[("u", json!("alpha"))])));
        assert!(f.matches(&row(&[("u", json!("bravo"))])));
    }

    #[test]
    fn bloom_filter_rejects_absent_value() {
        let b64 = build_bloom(&["alpha"], 1000);
        let f = FilterSpec::BloomFilter {
            dimension: "u".into(),
            base64_filter: b64,
        };
        assert!(!f.matches(&row(&[("u", json!("absent-xyz-zzz-1234"))])));
    }

    /// Edge case: null / missing dimension fails closed (never matches).
    #[test]
    fn bloom_filter_null_dimension_is_no_match() {
        let b64 = build_bloom(&["alpha"], 100);
        let f = FilterSpec::BloomFilter {
            dimension: "u".into(),
            base64_filter: b64,
        };
        assert!(!f.matches(&row(&[("u", serde_json::Value::Null)])));
        assert!(!f.matches(&row(&[])));
    }

    #[test]
    fn bloom_filter_validate_rejects_malformed_base64() {
        let f = FilterSpec::BloomFilter {
            dimension: "u".into(),
            base64_filter: "not-base64!".into(),
        };
        f.validate().expect_err("bad base64 must reject");
        // Per-row evaluation also fails closed (defence in depth).
        assert!(!f.matches(&row(&[("u", json!("anything"))])));
    }

    // ----- CL-4 / W1-H R5: MV_FILTER_ONLY / MV_FILTER_NONE -----

    #[test]
    fn mv_filter_only_matches_when_any_value_in_set() {
        let f = FilterSpec::MvFilterOnly {
            dimension: "tags".into(),
            values: vec![json!("a"), json!("b")],
        };
        assert!(f.matches(&row(&[("tags", json!(["a", "x"]))])));
        assert!(f.matches(&row(&[("tags", json!(["b"]))])));
        assert!(!f.matches(&row(&[("tags", json!(["x", "y"]))])));
    }

    #[test]
    fn mv_filter_only_null_dim_is_no_match() {
        let f = FilterSpec::MvFilterOnly {
            dimension: "tags".into(),
            values: vec![json!("a")],
        };
        assert!(!f.matches(&row(&[("tags", serde_json::Value::Null)])));
        assert!(!f.matches(&row(&[("tags", json!([]))])));
        assert!(!f.matches(&row(&[])));
    }

    #[test]
    fn mv_filter_only_single_string_treated_as_one_element() {
        let f = FilterSpec::MvFilterOnly {
            dimension: "tags".into(),
            values: vec![json!("solo")],
        };
        assert!(f.matches(&row(&[("tags", json!("solo"))])));
        assert!(!f.matches(&row(&[("tags", json!("other"))])));
    }

    #[test]
    fn mv_filter_none_matches_when_no_value_in_set() {
        let f = FilterSpec::MvFilterNone {
            dimension: "tags".into(),
            values: vec![json!("spam"), json!("banned")],
        };
        assert!(f.matches(&row(&[("tags", json!(["clean"]))])));
        assert!(!f.matches(&row(&[("tags", json!(["spam"]))])));
        assert!(!f.matches(&row(&[("tags", json!(["clean", "banned"]))])));
    }

    /// Edge case: null / empty MV column DOES match MV_FILTER_NONE
    /// (vacuously: no banned value present).
    #[test]
    fn mv_filter_none_null_dim_is_vacuous_match() {
        let f = FilterSpec::MvFilterNone {
            dimension: "tags".into(),
            values: vec![json!("spam")],
        };
        assert!(f.matches(&row(&[("tags", serde_json::Value::Null)])));
        assert!(f.matches(&row(&[("tags", json!([]))])));
        assert!(f.matches(&row(&[])));
    }

    // -----------------------------------------------------------------------
    // compat-11: multi-value dimensions — plain selector / in / bound /
    // like / regex match ANY element (Druid MV semantics)
    // -----------------------------------------------------------------------

    /// Selector `tag = "a"` over the fixture rows
    /// `[["a","b"], ["a"], null, ["c","a"]]` matches rows 0, 1 and 3
    /// (any-element), and `tag = "b"` matches only row 0.
    #[test]
    fn selector_matches_any_mv_element() {
        let f = FilterSpec::Selector {
            dimension: "tag".into(),
            value: Some(json!("a")),
        };
        assert!(f.matches(&row(&[("tag", json!(["a", "b"]))])), "row 0");
        assert!(f.matches(&row(&[("tag", json!("a"))])), "row 1 (scalar)");
        assert!(!f.matches(&row(&[("tag", json!(null))])), "row 2 (null)");
        assert!(f.matches(&row(&[("tag", json!(["c", "a"]))])), "row 3");

        let f_b = FilterSpec::Selector {
            dimension: "tag".into(),
            value: Some(json!("b")),
        };
        assert!(f_b.matches(&row(&[("tag", json!(["a", "b"]))])));
        assert!(!f_b.matches(&row(&[("tag", json!(["c", "a"]))])));
        assert!(!f_b.matches(&row(&[("tag", json!("a"))])));

        // Null selector: an MV row WITH values never matches; a null row
        // (how an empty MV row materialises) does.
        let f_null = FilterSpec::Selector {
            dimension: "tag".into(),
            value: None,
        };
        assert!(!f_null.matches(&row(&[("tag", json!(["a", "b"]))])));
        assert!(f_null.matches(&row(&[("tag", json!(null))])));
        // Defensive: a literal empty array is the `[]`/null equivalence.
        assert!(f_null.matches(&row(&[("tag", json!([]))])));
    }

    /// IN `{"b","c"}` over the fixture rows matches rows 0 (has b) and
    /// 3 (has c) but not the pure-"a" row.
    #[test]
    fn in_filter_matches_any_mv_element() {
        let f = FilterSpec::In {
            dimension: "tag".into(),
            values: vec![json!("b"), json!("c")],
        };
        assert!(f.matches(&row(&[("tag", json!(["a", "b"]))])), "row 0");
        assert!(!f.matches(&row(&[("tag", json!("a"))])), "row 1");
        assert!(!f.matches(&row(&[("tag", json!(null))])), "row 2");
        assert!(f.matches(&row(&[("tag", json!(["c", "a"]))])), "row 3");
    }

    /// Bound / Like / Regex over an MV row match when ANY element
    /// satisfies the predicate (never the JSON-serialized array text).
    #[test]
    fn string_predicates_match_any_mv_element() {
        let bound = FilterSpec::Bound {
            dimension: "tag".into(),
            lower: Some("b".into()),
            upper: Some("c".into()),
            lower_strict: None,
            upper_strict: None,
            ordering: None,
        };
        assert!(bound.matches(&row(&[("tag", json!(["a", "b"]))])));
        assert!(!bound.matches(&row(&[("tag", json!(["a", "x"]))])));

        let like = FilterSpec::Like {
            dimension: "tag".into(),
            pattern: "b%".into(),
            escape: None,
        };
        assert!(like.matches(&row(&[("tag", json!(["a", "bear"]))])));
        assert!(!like.matches(&row(&[("tag", json!(["a", "cat"]))])));

        let re = FilterSpec::Regex {
            dimension: "tag".into(),
            pattern: "^c".into(),
        };
        assert!(re.matches(&row(&[("tag", json!(["c", "a"]))])));
        assert!(!re.matches(&row(&[("tag", json!(["a", "b"]))])));
        // The regex must NOT be probed against the array's JSON text.
        let re_bracket = FilterSpec::Regex {
            dimension: "tag".into(),
            pattern: r"^\[".into(),
        };
        assert!(!re_bracket.matches(&row(&[("tag", json!(["a", "b"]))])));
    }
}
