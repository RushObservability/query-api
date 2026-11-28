use super::types::TimeSeries;
use promql_parser::parser::token::{self, TokenType};
use promql_parser::parser::{BinModifier, LabelModifier, VectorMatchCardinality};
use std::collections::{BTreeMap, HashMap};

/// Apply a binary operation between two sets of time series.
/// Handles arithmetic (+, -, *, /, %, ^), comparison (==, !=, <, >, <=, >=),
/// and set operations (and, or, unless).
pub fn apply_binary_op(
    op: TokenType,
    lhs: Vec<TimeSeries>,
    rhs: Vec<TimeSeries>,
    modifier: &Option<BinModifier>,
    step_timestamps: &[f64],
) -> Result<Vec<TimeSeries>, String> {
    let return_bool = modifier.as_ref().map_or(false, |m| m.return_bool);

    // Set operations: and, or, unless
    let id = op.id();
    if id == token::T_LAND || id == token::T_LOR || id == token::T_LUNLESS {
        return Ok(apply_set_op(op, lhs, rhs, modifier, step_timestamps));
    }

    // Scalar on both sides (single series, single sample each)
    if is_scalar_result(&lhs) && is_scalar_result(&rhs) {
        return Ok(apply_scalar_binary(
            op,
            &lhs,
            &rhs,
            return_bool,
            step_timestamps,
        ));
    }

    // Scalar on one side: apply to each series on the other
    if is_scalar_result(&rhs) {
        return Ok(apply_vector_scalar(
            op,
            lhs,
            &rhs,
            return_bool,
            false,
            step_timestamps,
        ));
    }
    if is_scalar_result(&lhs) {
        return Ok(apply_vector_scalar(
            op,
            rhs,
            &lhs,
            return_bool,
            true,
            step_timestamps,
        ));
    }

    // Vector-vector matching
    apply_vector_vector(op, lhs, rhs, modifier, return_bool, step_timestamps)
}

fn is_scalar_result(series: &[TimeSeries]) -> bool {
    series.len() == 1 && series[0].labels.is_empty()
}

/// Both sides are scalars — produce a single scalar result.
fn apply_scalar_binary(
    op: TokenType,
    lhs: &[TimeSeries],
    rhs: &[TimeSeries],
    return_bool: bool,
    step_timestamps: &[f64],
) -> Vec<TimeSeries> {
    let lhs_map = sample_map(&lhs[0], step_timestamps);
    let rhs_map = sample_map(&rhs[0], step_timestamps);

    let samples: Vec<(f64, f64)> = step_timestamps
        .iter()
        .filter_map(|&t| {
            let l = lhs_map.get(&ordered_float(t))?;
            let r = rhs_map.get(&ordered_float(t))?;
            eval_binary_op(op, *l, *r, return_bool).map(|v| (t, v))
        })
        .collect();

    vec![TimeSeries {
        labels: BTreeMap::new(),
        samples,
    }]
}

/// One side is a vector, the other is a scalar.
fn apply_vector_scalar(
    op: TokenType,
    vector: Vec<TimeSeries>,
    scalar: &[TimeSeries],
    return_bool: bool,
    scalar_on_lhs: bool,
    step_timestamps: &[f64],
) -> Vec<TimeSeries> {
    let scalar_map = sample_map(&scalar[0], step_timestamps);

    vector
        .into_iter()
        .map(|ts| {
            let samples: Vec<(f64, f64)> = ts
                .samples
                .iter()
                .filter_map(|&(t, v)| {
                    let s = scalar_map
                        .get(&ordered_float(t))
                        .copied()
                        .unwrap_or(f64::NAN);
                    let (l, r) = if scalar_on_lhs { (s, v) } else { (v, s) };
                    eval_binary_op(op, l, r, return_bool).map(|result| (t, result))
                })
                .collect();
            TimeSeries {
                labels: ts.labels,
                samples,
            }
        })
        .filter(|ts| !ts.samples.is_empty())
        .collect()
}

/// Vector-vector binary operation with label matching.
///
/// Like Prometheus, matching is decided per step: at each step a signature may
/// have only one series on the "one" side (the right, or the left under
/// `group_right`), and in one-to-one matching only one on the left as well.
fn apply_vector_vector(
    op: TokenType,
    lhs: Vec<TimeSeries>,
    rhs: Vec<TimeSeries>,
    modifier: &Option<BinModifier>,
    return_bool: bool,
    step_timestamps: &[f64],
) -> Result<Vec<TimeSeries>, String> {
    let (match_labels, is_on) = match modifier {
        Some(m) => match &m.matching {
            Some(LabelModifier::Include(labels)) => (labels.labels.clone(), true),
            Some(LabelModifier::Exclude(labels)) => (labels.labels.clone(), false),
            None => (vec![], false),
        },
        None => (vec![], false),
    };

    let card = modifier
        .as_ref()
        .map(|m| &m.card)
        .cloned()
        .unwrap_or(VectorMatchCardinality::OneToOne);

    if lhs.is_empty() || rhs.is_empty() {
        return Ok(vec![]);
    }
    let one_is_left = matches!(card, VectorMatchCardinality::OneToMany(_));
    let (many, one) = if one_is_left {
        (&rhs, &lhs)
    } else {
        (&lhs, &rhs)
    };

    // Signature → step → (series on the "one" side, its value, matched yet).
    let mut one_by_sig: HashMap<_, BTreeMap<usize, (usize, f64, bool)>> = HashMap::new();
    for (i, ts) in one.iter().enumerate() {
        let sig = match_signature(&ts.labels, &match_labels, is_on);
        let steps = one_by_sig.entry(sig.clone()).or_default();
        for (k, v) in step_values(ts, step_timestamps) {
            if steps.insert(k, (i, v, false)).is_some() {
                return Err(format!(
                    "found duplicate series for the match group {sig:?} on the {} hand-side \
                     of the operation; many-to-many matching not allowed: matching labels \
                     must be unique on one side",
                    if one_is_left { "left" } else { "right" }
                ));
            }
        }
    }

    let max_series = crate::query_governor::active_budget()
        .map_or(500_000, |budget| budget.max_result_rows as usize);
    let mut results = Vec::new();

    for mts in many {
        let sig = match_signature(&mts.labels, &match_labels, is_on);
        let Some(steps) = one_by_sig.get_mut(&sig) else {
            continue;
        };

        // One output series per series this one met on the other side.
        let mut by_partner: BTreeMap<usize, Vec<(f64, f64)>> = BTreeMap::new();
        for (k, mv) in step_values(mts, step_timestamps) {
            let Some((oi, ov, matched)) = steps.get_mut(&k) else {
                continue;
            };
            let (l, r) = if one_is_left { (*ov, mv) } else { (mv, *ov) };
            let Some(v) = eval_binary_op(op, l, r, return_bool) else {
                continue;
            };
            if matches!(card, VectorMatchCardinality::OneToOne) {
                if *matched {
                    return Err("multiple matches for labels: many-to-one matching must be \
                         explicit (group_left/group_right)"
                        .to_string());
                }
                *matched = true;
            }
            by_partner
                .entry(*oi)
                .or_default()
                .push((step_timestamps[k], v));
        }

        for (oi, samples) in by_partner {
            if results.len() == max_series {
                return Err(format!(
                    "vector matching produces more than {max_series} series; add label matchers"
                ));
            }
            let (lts, rts) = if one_is_left {
                (&one[oi], mts)
            } else {
                (mts, &one[oi])
            };
            // Determine output labels based on cardinality
            let output_labels = match &card {
                VectorMatchCardinality::OneToOne => {
                    if is_on {
                        // Keep only the match labels from LHS
                        lts.labels
                            .iter()
                            .filter(|(k, _)| match_labels.contains(k))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect()
                    } else if !match_labels.is_empty() {
                        // ignoring: keep all LHS labels except the ignored ones
                        lts.labels
                            .iter()
                            .filter(|(k, _)| !match_labels.contains(k))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect()
                    } else {
                        // No modifier: match on all labels, keep LHS labels
                        lts.labels.clone()
                    }
                }
                VectorMatchCardinality::ManyToOne(extra) => {
                    // group_left: keep LHS labels + extra from RHS
                    let mut labels = lts.labels.clone();
                    for extra_label in &extra.labels {
                        if let Some(v) = rts.labels.get(extra_label) {
                            labels.insert(extra_label.clone(), v.clone());
                        }
                    }
                    labels
                }
                VectorMatchCardinality::OneToMany(extra) => {
                    // group_right: keep RHS labels + extra from LHS
                    let mut labels = rts.labels.clone();
                    for extra_label in &extra.labels {
                        if let Some(v) = lts.labels.get(extra_label) {
                            labels.insert(extra_label.clone(), v.clone());
                        }
                    }
                    labels
                }
                VectorMatchCardinality::ManyToMany => lts.labels.clone(),
            };

            results.push(TimeSeries {
                labels: output_labels,
                samples,
            });
        }
    }

    Ok(results)
}

/// Set operations: and, or, unless.
fn apply_set_op(
    op: TokenType,
    lhs: Vec<TimeSeries>,
    rhs: Vec<TimeSeries>,
    modifier: &Option<BinModifier>,
    _step_timestamps: &[f64],
) -> Vec<TimeSeries> {
    let (match_labels, is_on) = match modifier {
        Some(m) => match &m.matching {
            Some(LabelModifier::Include(labels)) => (labels.labels.clone(), true),
            Some(LabelModifier::Exclude(labels)) => (labels.labels.clone(), false),
            None => (vec![], false),
        },
        None => (vec![], false),
    };

    // Build RHS signature set
    let rhs_sigs: std::collections::HashSet<BTreeMap<String, String>> = rhs
        .iter()
        .map(|ts| match_signature(&ts.labels, &match_labels, is_on))
        .collect();

    let id = op.id();
    if id == token::T_LAND {
        // `and`: keep LHS series that have a match in RHS
        lhs.into_iter()
            .filter(|ts| {
                let sig = match_signature(&ts.labels, &match_labels, is_on);
                rhs_sigs.contains(&sig)
            })
            .collect()
    } else if id == token::T_LUNLESS {
        // `unless`: keep LHS series that do NOT have a match in RHS
        lhs.into_iter()
            .filter(|ts| {
                let sig = match_signature(&ts.labels, &match_labels, is_on);
                !rhs_sigs.contains(&sig)
            })
            .collect()
    } else if id == token::T_LOR {
        // `or`: all LHS series, plus RHS series without a match in LHS
        let lhs_sigs: std::collections::HashSet<BTreeMap<String, String>> = lhs
            .iter()
            .map(|ts| match_signature(&ts.labels, &match_labels, is_on))
            .collect();

        let mut result = lhs;
        for ts in rhs {
            let sig = match_signature(&ts.labels, &match_labels, is_on);
            if !lhs_sigs.contains(&sig) {
                result.push(ts);
            }
        }
        result
    } else {
        vec![]
    }
}

/// Build a match signature from a label set, used for vector matching.
fn match_signature(
    labels: &BTreeMap<String, String>,
    match_labels: &[String],
    is_on: bool,
) -> BTreeMap<String, String> {
    if is_on {
        // on(labels): match only on specified labels
        match_labels
            .iter()
            .filter_map(|l| labels.get(l).map(|v| (l.clone(), v.clone())))
            .collect()
    } else if !match_labels.is_empty() {
        // ignoring(labels): match on all labels except specified
        labels
            .iter()
            .filter(|(k, _)| !match_labels.contains(k) && k.as_str() != "__name__")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    } else {
        // Default: match on all labels (excluding __name__ for binary ops)
        labels
            .iter()
            .filter(|(k, _)| k.as_str() != "__name__")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

/// Build a timestamp → value map for a series, snapping to step timestamps.
fn sample_map(ts: &TimeSeries, step_timestamps: &[f64]) -> BTreeMap<i64, f64> {
    step_values(ts, step_timestamps)
        .into_iter()
        .map(|(k, v)| (ordered_float(step_timestamps[k]), v))
        .collect()
}

/// Step index → value: each step takes the last sample within half a step of it.
/// Walks the samples once, binary-searching the steps each one covers, instead of
/// scanning the samples once per step.
pub(super) fn step_values(ts: &TimeSeries, step_timestamps: &[f64]) -> BTreeMap<usize, f64> {
    let half_step = if step_timestamps.len() >= 2 {
        (step_timestamps[1] - step_timestamps[0]) / 2.0
    } else {
        5.0
    };

    let mut map = BTreeMap::new();
    for &(st, v) in &ts.samples {
        // Steps t with t - half_step <= st <= t + half_step; later samples win.
        let first = step_timestamps.partition_point(|&t| st > t + half_step);
        let end = step_timestamps.partition_point(|&t| st >= t - half_step);
        for k in first..end {
            map.insert(k, v);
        }
    }
    map
}

/// Convert f64 to i64 key for BTreeMap (multiply by 1000 for ms precision).
fn ordered_float(f: f64) -> i64 {
    (f * 1000.0) as i64
}

/// Evaluate a single binary operation between two scalar values.
fn eval_binary_op(op: TokenType, l: f64, r: f64, return_bool: bool) -> Option<f64> {
    let id = op.id();
    // Arithmetic
    if id == token::T_ADD {
        return Some(l + r);
    }
    if id == token::T_SUB {
        return Some(l - r);
    }
    if id == token::T_MUL {
        return Some(l * r);
    }
    if id == token::T_DIV {
        return if r == 0.0 {
            Some(f64::NAN)
        } else {
            Some(l / r)
        };
    }
    if id == token::T_MOD {
        return if r == 0.0 {
            Some(f64::NAN)
        } else {
            Some(l % r)
        };
    }
    if id == token::T_POW {
        return Some(l.powf(r));
    }
    // Comparison
    if id == token::T_EQLC {
        return comparison_op(l == r, l, return_bool);
    }
    if id == token::T_NEQ {
        return comparison_op(l != r, l, return_bool);
    }
    if id == token::T_LSS {
        return comparison_op(l < r, l, return_bool);
    }
    if id == token::T_GTR {
        return comparison_op(l > r, l, return_bool);
    }
    if id == token::T_LTE {
        return comparison_op(l <= r, l, return_bool);
    }
    if id == token::T_GTE {
        return comparison_op(l >= r, l, return_bool);
    }
    None
}

fn comparison_op(cond: bool, value: f64, return_bool: bool) -> Option<f64> {
    if return_bool {
        Some(if cond { 1.0 } else { 0.0 })
    } else if cond {
        Some(value)
    } else {
        None // filter out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use promql_parser::parser::{self, Expr};

    fn series(instance: &str, samples: &[(f64, f64)]) -> TimeSeries {
        TimeSeries {
            labels: [("instance".into(), instance.into())].into(),
            samples: samples.to_vec(),
        }
    }

    fn apply(query: &str, lhs: Vec<TimeSeries>, rhs: Vec<TimeSeries>) -> Result<usize, String> {
        let Expr::Binary(bin) = parser::parse(query).unwrap() else {
            panic!("{query} is not a binary expression");
        };
        apply_binary_op(bin.op, lhs, rhs, &bin.modifier, &[0.0, 60.0]).map(|out| out.len())
    }

    #[test]
    fn vector_matching_requires_one_series_per_signature_and_step() {
        let two = || vec![series("a", &[(0.0, 1.0)]), series("b", &[(0.0, 2.0)])];
        // on() gives every series the same signature; this used to pair every left
        // series with every right one.
        assert!(
            apply("x + on() y", two(), two())
                .unwrap_err()
                .contains("duplicate")
        );
        // group_left allows many on the left but still needs one on the right.
        assert!(apply("x + on() group_left y", two(), two()).is_err());
        assert_eq!(
            apply(
                "x + on() group_left y",
                two(),
                vec![series("a", &[(0.0, 1.0)])]
            ),
            Ok(2)
        );
        // The same signature at different steps (for example a relabelled series) still matches.
        let churn = vec![series("a", &[(0.0, 1.0)]), series("b", &[(60.0, 2.0)])];
        assert_eq!(apply("x + on() y", churn.clone(), churn), Ok(2));
    }

    #[tokio::test]
    async fn matching_errors_have_public_codes() {
        let two = || vec![series("a", &[(0.0, 1.0)]), series("b", &[(0.0, 2.0)])];
        let code = |error: String| super::super::public_error(&error).map(|(code, _)| code);
        assert_eq!(
            code(apply("x + on() y", two(), two()).unwrap_err()),
            Some("promql_many_to_many_matching")
        );
        // Unique on the right at each step, but both left series take the same match.
        let right = vec![series("a", &[(0.0, 1.0)])];
        assert_eq!(
            code(apply("x + on() y", two(), right).unwrap_err()),
            Some("promql_ambiguous_matching")
        );
        let mut budget = crate::query_governor::QueryGovernorConfig::default().interactive;
        budget.max_result_rows = 1;
        let error = crate::query_governor::with_budget(budget, async {
            apply("x + on(instance) y", two(), two())
        })
        .await
        .unwrap_err();
        assert_eq!(code(error), Some("promql_too_many_series"));
    }
}
