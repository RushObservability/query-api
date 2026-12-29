pub mod aggregate;
pub mod binary;
pub mod compute;
pub mod eval;
pub mod scalar;
pub use crate::storage::queries::promql::sql;
pub mod translate;
pub mod types;

#[cfg(test)]
mod exec_tests;

// Re-export the public API
pub use eval::{evaluate_instant_query, evaluate_range_query, extract_metrics_from_expr};
pub use sql::matchers_to_sql;
pub use types::build_label_set;

/// Evaluation errors the caller fixes by changing the query, as (start and end of
/// the evaluator's message, stable code, public message). The unified query API
/// returns these; every other evaluation error stays generic there.
const PUBLIC_ERRORS: [(&str, &str, &str, &str); 8] = [
    (
        "query exceeds ",
        " bytes",
        "promql_query_too_large",
        "PromQL query exceeds 16384 bytes",
    ),
    (
        "query has more than ",
        " operators and parentheses",
        "promql_too_many_operators",
        "PromQL query has more than 512 operators and parentheses",
    ),
    (
        "query has more than ",
        " selectors; split it into several queries",
        "promql_too_many_selectors",
        "PromQL query has more than 16 selectors; split it into several queries",
    ),
    (
        "query nests more than ",
        " levels deep",
        "promql_too_deeply_nested",
        "PromQL query nests more than 64 levels deep",
    ),
    (
        "found duplicate series for the match group ",
        "many-to-many matching not allowed: matching labels must be unique on one side",
        "promql_many_to_many_matching",
        "many-to-many matching is not allowed: the matching labels must be unique on one side",
    ),
    (
        "multiple matches for labels: ",
        "",
        "promql_ambiguous_matching",
        "several series match on the same labels: add group_left or group_right",
    ),
    (
        "vector matching produces more than ",
        " series; add label matchers",
        "promql_too_many_series",
        "vector matching produces too many series; add label matchers",
    ),
    (
        "range query exceeds ",
        " evaluation points; increase step",
        "promql_too_many_points",
        "range query exceeds 11000 evaluation points; increase the step",
    ),
];

/// The stable code and public message for an evaluation error the caller can fix.
pub fn public_error(error: &str) -> Option<(&'static str, &'static str)> {
    PUBLIC_ERRORS
        .iter()
        .find(|(start, end, ..)| error.starts_with(start) && error.ends_with(end))
        .map(|&(_, _, code, message)| (code, message))
}
