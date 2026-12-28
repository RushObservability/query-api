use clickhouse::Client;
use dashmap::DashMap;
use promql_parser::parser::{self, Expr};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use super::types::TimeSeries;
use super::{aggregate, binary, compute, scalar, sql, translate, types};
use crate::models::metrics::MetricSample;

/// Which metrics table(s) a metric name lives in. A metric is either a gauge or a
/// sum in practice, so half the per-selector scans always return 0 rows.
#[derive(Debug, Clone, Copy, PartialEq)]
enum MetricTable {
    Gauge,
    Sum,
    Both,
}

/// (tenant_id, metric_name) → which table(s) returned rows last time. Tenant-scoped:
/// different tenants may ship the same metric name with different types. 5-minute TTL
/// so a metric that starts emitting to the other table is picked up quickly.
static METRIC_TABLE_CACHE: LazyLock<DashMap<(String, String), (MetricTable, Instant)>> =
    LazyLock::new(DashMap::new);
const METRIC_TABLE_TTL: Duration = Duration::from_secs(300);
const METRIC_TABLE_CACHE_MAX: usize = 10_000;

/// Bound the grid before allocating it, including queries that never reach
/// ClickHouse (for example a scalar expression).
const MAX_RANGE_POINTS: usize = 11_000;

/// Same ceiling as the v1 query contract's metrics `query` option.
const MAX_QUERY_BYTES: usize = 16_384;

/// Operators and opening parentheses, counted before parsing: promql-parser
/// type-checks each binary node by walking its whole left operand, so parsing is
/// quadratic in a chain's length.
const MAX_QUERY_OPERATORS: usize = 512;

/// The evaluator recurses once per level on the worker's stack; a debug build
/// overflowed a 2 MiB stack at 192 levels.
const MAX_QUERY_DEPTH: usize = 64;

/// Every selector starts its own ClickHouse reads, and both operands of every
/// binary node are evaluated at once. The largest bundled query has 3.
const MAX_SELECTORS: usize = 16;

// ═══════════════════════════════════════════════════════════════════
// Public API
// ═══════════════════════════════════════════════════════════════════

/// Evaluate an instant query (single point in time).
pub async fn evaluate_instant_query(
    ch: &Client,
    query: &str,
    eval_time: f64,
    lookback: f64,
    tenant_id: &str,
) -> Result<Vec<TimeSeries>, String> {
    let expr = parse_query(query)?;
    if !eval_time.is_finite() || !lookback.is_finite() || lookback < 0.0 {
        return Err(
            "evaluation time and lookback must be finite, with a non-negative lookback".into(),
        );
    }
    let step_timestamps = vec![eval_time];
    evaluate(
        &expr,
        ch,
        eval_time - lookback,
        eval_time,
        &step_timestamps,
        tenant_id,
    )
    .await
}

/// Evaluate a range query (multiple points across a time range).
pub async fn evaluate_range_query(
    ch: &Client,
    query: &str,
    start: f64,
    end: f64,
    step: f64,
    tenant_id: &str,
) -> Result<Vec<TimeSeries>, String> {
    let expr = parse_query(query)?;
    let step_timestamps = generate_steps(start, end, step)?;
    // Staleness skirt for instant vectors; matrix selectors size their own window.
    evaluate(
        &expr,
        ch,
        start - prom_lookback_secs(),
        end,
        &step_timestamps,
        tenant_id,
    )
    .await
}

/// A card needs one stable series per metric. Pick it in ClickHouse before
/// returning samples, then use the same lookback and counter resets as PromQL.
pub(crate) async fn metric_previews(
    ch: &Client,
    tenant: &str,
    names: &[String],
    start: i64,
    end: i64,
) -> Result<Vec<TimeSeries>, String> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Sample {
        name: String,
        ts_ms: i64,
        value: f64,
    }
    let lookback = prom_lookback_secs();
    let steps = generate_steps(
        start as f64,
        end as f64,
        ((end - start) as f64 / 60.0).max(1.0),
    )?;
    let mut rows = crate::tenant_query(
        ch,
        "SELECT MetricName AS name, toUnixTimestamp64Milli(TimeUnix) AS ts_ms, Value AS value
         FROM (
           SELECT tenant_id, MetricName, ServiceName, Attributes, TimeUnix, Value FROM metrics_gauge
           UNION ALL
           SELECT tenant_id, MetricName, ServiceName, Attributes, TimeUnix, Value FROM metrics_sum
         )
         WHERE tenant_id = ? AND MetricName IN ?
           AND TimeUnix BETWEEN toDateTime64(?, 9) AND toDateTime64(?, 9)
         QUALIFY dense_rank() OVER (PARTITION BY MetricName ORDER BY ServiceName, Attributes) = 1
         ORDER BY MetricName, TimeUnix",
        tenant,
    )
    .bind(tenant)
    .bind(names)
    .bind(start.saturating_sub(lookback.max(300.0).ceil() as i64))
    .bind(end)
    .fetch::<Sample>()
    .map_err(metrics_query_error)?;
    let mut raw = BTreeMap::<String, Vec<(f64, f64)>>::new();
    while let Some(row) = rows.next().await.map_err(metrics_query_error)? {
        raw.entry(row.name)
            .or_default()
            .push((row.ts_ms as f64 / 1000.0, row.value));
    }
    let mut gauges = Vec::new();
    let mut counters = Vec::new();
    for (name, samples) in raw {
        // Match MetricsExplore.suggestedQuery, including dotted OTLP names.
        let counter = ["_total", "_count", "_bucket", "_sum"]
            .iter()
            .any(|suffix| name.ends_with(suffix));
        let series = TimeSeries {
            labels: BTreeMap::from([("__name__".into(), name)]),
            samples,
        };
        if counter {
            counters.push(series)
        } else {
            gauges.push(series)
        }
    }
    let mut results = step_align_series(gauges, &steps, lookback);
    results.extend(
        evaluate_range_at_steps(&counters, types::RangeFunc::Rate, 300.0, &steps, None).await,
    );
    Ok(results)
}

/// Parse a query that fits the size, operator, selector and depth caps.
fn parse_query(query: &str) -> Result<Expr, String> {
    if query.len() > MAX_QUERY_BYTES {
        return Err(format!("query exceeds {MAX_QUERY_BYTES} bytes"));
    }
    // Every binary, unary, call, aggregation and parenthesis node needs one of these.
    let operators = query.chars().filter(|c| "+-*/%^<>=!(".contains(*c)).count()
        + query
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .filter(|word| {
                ["and", "or", "unless", "atan2"]
                    .iter()
                    .any(|op| word.eq_ignore_ascii_case(op))
            })
            .count();
    if operators > MAX_QUERY_OPERATORS {
        return Err(format!(
            "query has more than {MAX_QUERY_OPERATORS} operators and parentheses"
        ));
    }
    let expr = parser::parse(query).map_err(|e| format!("{e}"))?;
    let (selectors, depth) = selectors_and_depth(&expr);
    if selectors > MAX_SELECTORS {
        return Err(format!(
            "query has more than {MAX_SELECTORS} selectors; split it into several queries"
        ));
    }
    if depth > MAX_QUERY_DEPTH {
        return Err(format!(
            "query nests more than {MAX_QUERY_DEPTH} levels deep"
        ));
    }
    Ok(expr)
}

// ═══════════════════════════════════════════════════════════════════
// Recursive evaluator
// ═══════════════════════════════════════════════════════════════════

/// Recursively evaluate a promql-parser Expr tree.
fn evaluate<'a>(
    expr: &'a Expr,
    ch: &'a Client,
    query_start: f64,
    query_end: f64,
    step_timestamps: &'a [f64],
    tenant_id: &'a str,
) -> Pin<Box<dyn Future<Output = Result<Vec<TimeSeries>, String>> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            Expr::VectorSelector(vs) => {
                query_clickhouse(
                    ch,
                    vs,
                    query_start,
                    query_end,
                    step_timestamps,
                    true,
                    tenant_id,
                )
                .await
            }

            Expr::MatrixSelector(ms) => {
                // MatrixSelector wraps a VectorSelector with a range duration.
                // Each step t needs the raw samples in (t - range, t], so fetch from
                // the first step minus the range and keep ALL raw samples.
                let range_secs = ms.range.as_secs_f64();
                let first_step = step_timestamps.first().copied().unwrap_or(query_end);
                let adjusted_start = first_step - range_secs;
                query_clickhouse(
                    ch,
                    &ms.vs,
                    adjusted_start,
                    query_end,
                    step_timestamps,
                    false,
                    tenant_id,
                )
                .await
            }

            Expr::Call(call) => {
                let func_name = call.func.name;

                // Check if it's a range function
                if let Some(range_func) = translate::to_range_func(func_name) {
                    return evaluate_range_call(
                        &call.args.args,
                        range_func,
                        func_name,
                        ch,
                        query_start,
                        query_end,
                        step_timestamps,
                        tenant_id,
                    )
                    .await;
                }

                // Check if it's a scalar function
                if let Some(scalar_func) = translate::to_scalar_func(func_name) {
                    return evaluate_scalar_call(
                        &call.args.args,
                        scalar_func,
                        func_name,
                        ch,
                        query_start,
                        query_end,
                        step_timestamps,
                        tenant_id,
                    )
                    .await;
                }

                Err(format!("unsupported function: {func_name}"))
            }

            Expr::Aggregate(agg) => {
                let op = translate::to_agg_op(agg.op)?;
                let (by_labels, without) = translate::extract_label_modifier(&agg.modifier);

                let inner = evaluate(
                    &agg.expr,
                    ch,
                    query_start,
                    query_end,
                    step_timestamps,
                    tenant_id,
                )
                .await?;

                // Extract param (e.g., for quantile, topk, bottomk)
                let param = match &agg.param {
                    Some(p) => extract_number_literal(p),
                    None => None,
                };

                Ok(aggregate::aggregate_series(
                    inner,
                    op,
                    &by_labels,
                    without,
                    step_timestamps,
                    param,
                ))
            }

            Expr::Binary(bin) => {
                // Evaluate both sides in parallel
                let (lhs_result, rhs_result) = tokio::join!(
                    evaluate(
                        &bin.lhs,
                        ch,
                        query_start,
                        query_end,
                        step_timestamps,
                        tenant_id
                    ),
                    evaluate(
                        &bin.rhs,
                        ch,
                        query_start,
                        query_end,
                        step_timestamps,
                        tenant_id
                    ),
                );

                let lhs = lhs_result?;
                let rhs = rhs_result?;

                binary::apply_binary_op(bin.op, lhs, rhs, &bin.modifier, step_timestamps)
            }

            Expr::Unary(unary) => {
                let mut inner = evaluate(
                    &unary.expr,
                    ch,
                    query_start,
                    query_end,
                    step_timestamps,
                    tenant_id,
                )
                .await?;
                // Negate all values
                for ts in &mut inner {
                    for sample in &mut ts.samples {
                        sample.1 = -sample.1;
                    }
                }
                Ok(inner)
            }

            Expr::Paren(paren) => {
                evaluate(
                    &paren.expr,
                    ch,
                    query_start,
                    query_end,
                    step_timestamps,
                    tenant_id,
                )
                .await
            }

            Expr::NumberLiteral(num) => {
                // Return a scalar series with the literal value at each step
                let samples: Vec<(f64, f64)> =
                    step_timestamps.iter().map(|&t| (t, num.val)).collect();
                Ok(vec![TimeSeries {
                    labels: BTreeMap::new(),
                    samples,
                }])
            }

            Expr::StringLiteral(_) => {
                Err("string literals are not supported in evaluation".to_string())
            }

            Expr::Subquery(_) => Err("subqueries are not yet supported".to_string()),

            Expr::Extension(_) => Err("extension expressions are not supported".to_string()),
        }
    }) // Box::pin
}

/// Evaluate a Call node that wraps a range function (rate, increase, *_over_time, etc.).
async fn evaluate_range_call(
    args: &[Box<Expr>],
    range_func: types::RangeFunc,
    func_name: &str,
    ch: &Client,
    query_start: f64,
    query_end: f64,
    step_timestamps: &[f64],
    tenant_id: &str,
) -> Result<Vec<TimeSeries>, String> {
    // Range functions expect their first arg to be a MatrixSelector (or nested expr).
    // Some have an additional numeric parameter (quantile_over_time, predict_linear).

    let (matrix_arg_idx, param) = match func_name {
        "quantile_over_time" => {
            // quantile_over_time(scalar, matrix)
            let p = args.first().and_then(|a| extract_number_literal(a));
            (1, p)
        }
        "predict_linear" => {
            // predict_linear(matrix, scalar)
            let p = args.get(1).and_then(|a| extract_number_literal(a));
            (0, p)
        }
        _ => (0, None),
    };

    let matrix_arg = args
        .get(matrix_arg_idx)
        .ok_or_else(|| format!("{func_name} requires a matrix argument"))?;

    // Extract the range duration from the matrix selector
    let range_secs = match matrix_arg.as_ref() {
        Expr::MatrixSelector(ms) => ms.range.as_secs_f64(),
        _ => 300.0, // default 5m
    };

    // Evaluate the inner expression to get raw series
    let raw_series = evaluate(
        matrix_arg,
        ch,
        query_start,
        query_end,
        step_timestamps,
        tenant_id,
    )
    .await?;

    // Apply range function at each step
    Ok(evaluate_range_at_steps(&raw_series, range_func, range_secs, step_timestamps, param).await)
}

/// Evaluate a Call node that wraps a scalar function (abs, ceil, histogram_quantile, etc.).
async fn evaluate_scalar_call(
    args: &[Box<Expr>],
    scalar_func: types::ScalarFunc,
    func_name: &str,
    ch: &Client,
    query_start: f64,
    query_end: f64,
    step_timestamps: &[f64],
    tenant_id: &str,
) -> Result<Vec<TimeSeries>, String> {
    // Classify based on function argument patterns
    let (inner_expr, extra_args): (&Expr, Vec<f64>) = match func_name {
        "histogram_quantile" => {
            // histogram_quantile(scalar, vector_expr)
            if args.len() != 2 {
                return Err("histogram_quantile requires 2 arguments".to_string());
            }
            let phi = extract_number_literal(&args[0]).unwrap_or(0.5);
            (&args[1], vec![phi])
        }
        "clamp_min" => {
            if args.len() != 2 {
                return Err("clamp_min requires 2 arguments".to_string());
            }
            let min_val = extract_number_literal(&args[1]).unwrap_or(0.0);
            (&args[0], vec![min_val])
        }
        "clamp_max" => {
            if args.len() != 2 {
                return Err("clamp_max requires 2 arguments".to_string());
            }
            let max_val = extract_number_literal(&args[1]).unwrap_or(0.0);
            (&args[0], vec![max_val])
        }
        "clamp" => {
            if args.len() != 3 {
                return Err("clamp requires 3 arguments".to_string());
            }
            let min_val = extract_number_literal(&args[1]).unwrap_or(0.0);
            let max_val = extract_number_literal(&args[2]).unwrap_or(0.0);
            (&args[0], vec![min_val, max_val])
        }
        "round" => {
            if args.is_empty() || args.len() > 2 {
                return Err("round requires 1 or 2 arguments".to_string());
            }
            let extra = if args.len() == 2 {
                vec![extract_number_literal(&args[1]).unwrap_or(1.0)]
            } else {
                vec![]
            };
            (&args[0], extra)
        }
        _ => {
            // Unary scalar function: func(expr)
            if args.is_empty() {
                return Err(format!("{func_name} requires at least 1 argument"));
            }
            (&args[0], vec![])
        }
    };

    let inner_series = evaluate(
        inner_expr,
        ch,
        query_start,
        query_end,
        step_timestamps,
        tenant_id,
    )
    .await?;
    Ok(scalar::apply_scalar_func(
        inner_series,
        scalar_func,
        &extra_args,
    ))
}

// ═══════════════════════════════════════════════════════════════════
// ClickHouse query
// ═══════════════════════════════════════════════════════════════════

/// Query ClickHouse for a VectorSelector, returning TimeSeries.
/// Prometheus lookback-delta (staleness): an instant value at step `t` is the latest
/// sample in `(t - STALENESS_SECS, t]`. Default 5m — matches Prometheus and means a
/// sparsely-scraped series still yields a value at every step (a connected line in
/// Grafana rather than isolated points).
const STALENESS_SECS: f64 = 300.0;

/// Effective lookback/staleness window. Defaults to STALENESS_SECS (5m, the Prometheus
/// default); override with RUSH_PROM_LOOKBACK_SECS. Lowering it makes a stopped series'
/// flat carry-forward tail end sooner (closer to its last real sample) — at the cost of
/// gaps for any live series scraped slower than this value. Used for BOTH the bucketing
/// carry window and the selector fetch skirt so they stay consistent.
fn prom_lookback_secs() -> f64 {
    use std::sync::OnceLock;
    static V: OnceLock<f64> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("RUSH_PROM_LOOKBACK_SECS")
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|&v| v >= 1.0)
            .unwrap_or(STALENESS_SECS)
    })
}

/// A failed read (including a read-limit overflow) must not look like "no data".
fn metrics_query_error(error: clickhouse::error::Error) -> String {
    tracing::error!(%error, "promql metrics query failed");
    "metrics query failed; narrow the time range or add label matchers".to_string()
}

/// When `align` is true, step-align samples to step_timestamps (for instant vectors).
/// When false, return all raw samples (for range vectors used by rate/increase/etc).
async fn query_clickhouse(
    ch: &Client,
    vs: &promql_parser::parser::VectorSelector,
    start_secs: f64,
    end_secs: f64,
    step_timestamps: &[f64],
    align: bool,
    tenant_id: &str,
) -> Result<Vec<TimeSeries>, String> {
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let mut where_parts = vec![
        format!("tenant_id = '{escaped_tenant}'"),
        format!("TimeUnix >= toDateTime64({}, 9)", start_secs as i64),
        format!("TimeUnix <= toDateTime64({}, 9)", end_secs as i64),
    ];

    // Extract metric name from matchers
    if let Some(name) = &vs.name {
        if !name.is_empty() {
            where_parts.push(format!(
                "MetricName = '{}'",
                crate::query_builder::escape_string_literal(&name)
            ));
        }
    }

    // Also check for __name__ matcher
    for m in &vs.matchers.matchers {
        if m.name == "__name__" {
            // Already handled by vs.name for Equal matches,
            // but handle regex and other ops here
            where_parts.extend(sql::matchers_to_sql(&[m.clone()]));
            continue;
        }
        where_parts.extend(sql::matchers_to_sql(&[m.clone()]));
    }

    let where_clause = where_parts.join(" AND ");

    // ── SQL-side step bucketing for the align=true (instant-vector) path ──
    //
    // rate()/increase()/delta() and the *_over_time range functions reach this code with
    // align=false (via MatrixSelector); they need every adjacent RAW sample for
    // counter-reset detection, so that path below still streams all raw rows.
    //
    // The align=true path only ever needs ONE value per series per step: the latest
    // sample (by TimeUnix) inside the centered window [t - half_step, t + half_step].
    // That is reproducible server-side with a per-step argMax(Value, TimeUnix) (see
    // make_bucketed_sql), so we push it down — turning "stream N raw samples to Rust"
    // into "stream one row per (series, step)". We deliberately read RAW here (not the
    // rollups): the rollups bucket by left-aligned wall-clock toStartOfInterval, which
    // does NOT match the centered, arbitrary-grid windows step_align_series uses, so the
    // rollups are not numerically identical for this path.
    //
    // grid_step / grid_start come from the step grid; these are f64s we control (never
    // user SQL).
    let grid_step: f64 = if step_timestamps.len() >= 2 {
        step_timestamps[1] - step_timestamps[0]
    } else {
        // Single step (instant query): the whole [start,end] lookback window collapses to
        // one bucket. Model it as a single step wide enough that every in-window sample
        // maps to k=0.
        2.0 * (end_secs - start_secs).max(5.0)
    };
    let grid_start: f64 = step_timestamps.first().copied().unwrap_or(start_secs);
    // Backward staleness window for the as-of lookup. Range queries use the 5m default;
    // a single-step instant query uses its own [start,end] lookback span.
    let staleness: f64 = if step_timestamps.len() >= 2 {
        prom_lookback_secs()
    } else {
        (end_secs - start_secs).max(5.0)
    };

    // Raw-streaming SQL (align=false): all samples, ordered by series then time.
    let make_raw_sql = |table: &str| {
        format!(
            "SELECT MetricName, ServiceName, Attributes, \
             toInt64(toUnixTimestamp64Milli(TimeUnix)) AS ts_ms, Value \
             FROM {table} \
             WHERE {where_clause} \
             ORDER BY MetricName, ServiceName, Attributes, TimeUnix"
        )
    };

    // Bucketed SQL (align=true): one argMax-by-time value per (series, step k), matching
    // Prometheus instant-vector semantics (latest sample in the backward window
    // (t_k - staleness, t_k]).
    //
    // Each sample at time st is the as-of value for every step t_k it can carry forward
    // to, i.e. st <= t_k <= st + staleness. It emits that full set of step indices via
    // arrayJoin(range(klo, khi+1)), where
    //     klo = ceil ((st - grid_start) / grid_step)              [first step >= st]
    //     khi = floor((st + staleness - grid_start) / grid_step)  [last step <= st+staleness]
    // Then argMax(Value, TimeUnix) per (series, k) picks, for each step, the latest sample
    // whose carry-forward window covers it — i.e. the most recent sample at or before t_k
    // within staleness. Out-of-grid k are dropped in Rust.
    //
    // staleness and grid_start/grid_step are f64s we control (never user SQL).
    let make_bucketed_sql = |table: &str| {
        format!(
            "SELECT MetricName, ServiceName, Attributes, k AS ts_ms, \
             argMax(Value, TimeUnix) AS Value FROM ( \
                SELECT MetricName, ServiceName, Attributes, Value, TimeUnix, \
                arrayJoin(range( \
                    toInt64(ceil ((toFloat64(toUnixTimestamp64Nano(TimeUnix)) / 1e9 - {grid_start}) / {grid_step})), \
                    toInt64(floor((toFloat64(toUnixTimestamp64Nano(TimeUnix)) / 1e9 + {staleness} - {grid_start}) / {grid_step})) + 1 \
                )) AS k \
                FROM {table} WHERE {where_clause} \
             ) \
             GROUP BY MetricName, ServiceName, Attributes, k \
             ORDER BY MetricName, ServiceName, Attributes, k"
        )
    };

    let make_sql = |table: &str| {
        if align {
            make_bucketed_sql(table)
        } else {
            make_raw_sql(table)
        }
    };

    // Table-routing cache (tenant, metric) → gauge/sum/both: skip the table that
    // never has this metric. Only usable when the selector names a metric.
    let cache_key: Option<(String, String)> = vs
        .name
        .as_ref()
        .filter(|n| !n.is_empty())
        .map(|n| (tenant_id.to_string(), n.clone()));
    let cached_choice = cache_key.as_ref().and_then(|k| {
        METRIC_TABLE_CACHE
            .get(k)
            .filter(|e| e.1.elapsed() < METRIC_TABLE_TTL)
            .map(|e| e.0)
    });

    let (gauge_rows, sum_rows) = match cached_choice {
        Some(MetricTable::Gauge) => {
            let rows = crate::tenant_query(ch, &make_sql("metrics_gauge"), tenant_id)
                .fetch_all::<MetricSample>()
                .await
                .map_err(metrics_query_error)?;
            (rows, Vec::new())
        }
        Some(MetricTable::Sum) => {
            let rows = crate::tenant_query(ch, &make_sql("metrics_sum"), tenant_id)
                .fetch_all::<MetricSample>()
                .await
                .map_err(metrics_query_error)?;
            (Vec::new(), rows)
        }
        _ => {
            // Cache miss (or 'both'): query both tables in parallel.
            let (gauge_res, sum_res) = tokio::join!(
                crate::tenant_query(ch, &make_sql("metrics_gauge"), tenant_id)
                    .fetch_all::<MetricSample>(),
                crate::tenant_query(ch, &make_sql("metrics_sum"), tenant_id)
                    .fetch_all::<MetricSample>(),
            );
            let gauge_rows = gauge_res.map_err(metrics_query_error)?;
            let sum_rows = sum_res.map_err(metrics_query_error)?;

            // Record which table(s) actually had data (only on a true miss, and only
            // when at least one table returned rows — an empty result tells us nothing).
            if cached_choice.is_none() {
                if let Some(key) = cache_key {
                    let observed = match (!gauge_rows.is_empty(), !sum_rows.is_empty()) {
                        (true, false) => Some(MetricTable::Gauge),
                        (false, true) => Some(MetricTable::Sum),
                        (true, true) => Some(MetricTable::Both),
                        (false, false) => None,
                    };
                    if let Some(observed) = observed {
                        if METRIC_TABLE_CACHE.len() > METRIC_TABLE_CACHE_MAX {
                            // Evict only expired entries; clear() would also wipe hot ones.
                            METRIC_TABLE_CACHE.retain(|_, v| v.1.elapsed() < METRIC_TABLE_TTL);
                            if METRIC_TABLE_CACHE.len() > METRIC_TABLE_CACHE_MAX {
                                METRIC_TABLE_CACHE.clear(); // backstop: still over cap after pruning
                            }
                        }
                        METRIC_TABLE_CACHE.insert(key, (observed, Instant::now()));
                    }
                }
            }
            (gauge_rows, sum_rows)
        }
    };

    if align {
        // Bucketed path: ts_ms holds the step bucket index k; value is the per-bucket
        // argMax. Map k → step_timestamps[k] (dropping out-of-grid indices). This is
        // exactly what step_align_series would have produced from the raw samples, but
        // computed server-side.
        Ok(bucketed_rows_to_series(
            &gauge_rows,
            &sum_rows,
            step_timestamps,
        ))
    } else {
        // Return all raw samples for MatrixSelector (range vectors).
        Ok(rows_to_series(&gauge_rows, &sum_rows))
    }
}

/// Convert SQL-bucketed rows (one row per series per step bucket, `ts_ms` reused as the
/// integer bucket index k, `value` = argMax-by-time within the bucket) into TimeSeries
/// with samples placed at `step_timestamps[k]`. Bucket indices outside `[0, n)` (carry
/// targets that fall before the first or after the last step) are dropped — exactly as
/// step_align_series drops them.
///
/// Mirrors `rows_to_series`: series sorted by label set, samples step-time-sorted,
/// identical label sets merged (e.g. same labels in both tables, or distinct raw keys
/// that collapse after empty-value attributes are dropped). When a merge produces two
/// values at the same step (only possible across gauge+sum tables for the same label
/// set), the later one by step order wins — same effective last-write behavior.
fn bucketed_rows_to_series(
    gauge_rows: &[MetricSample],
    sum_rows: &[MetricSample],
    step_timestamps: &[f64],
) -> Vec<TimeSeries> {
    let n = step_timestamps.len() as i64;
    let mut series: Vec<TimeSeries> = Vec::new();

    for rows in [gauge_rows, sum_rows] {
        let mut prev_key: Option<(&str, &str, &[(String, String)])> = None;
        for s in rows {
            let k = s.ts_ms; // bucket index reused in the ts_ms slot
            if k < 0 || k >= n {
                continue; // outside the step grid (lookback skirt) — dropped
            }
            let key = (
                s.metric_name.as_str(),
                s.service_name.as_str(),
                s.attributes.as_slice(),
            );
            if prev_key != Some(key) {
                series.push(TimeSeries {
                    labels: types::build_label_set(&s.metric_name, &s.service_name, &s.attributes),
                    samples: Vec::new(),
                });
                prev_key = Some(key);
            }
            series
                .last_mut()
                .expect("series pushed above")
                .samples
                .push((step_timestamps[k as usize], s.value));
        }
    }

    // Merge duplicate label sets and restore label-sorted output order, matching
    // rows_to_series. Samples within a series are sorted by step time.
    series.sort_by(|a, b| a.labels.cmp(&b.labels));
    let mut merged: Vec<TimeSeries> = Vec::with_capacity(series.len());
    for ts in series {
        match merged.last_mut() {
            Some(last) if last.labels == ts.labels => {
                last.samples.extend(ts.samples);
                last.samples
                    .sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
            }
            _ => merged.push(ts),
        }
    }
    merged
}

/// Convert raw sample rows into TimeSeries. Rows must arrive ordered by
/// (MetricName, ServiceName, Attributes, TimeUnix) — the SQL guarantees this — so a
/// label BTreeMap is allocated once per distinct series (key-change detection) instead
/// of once per sample row, as group_into_series used to require.
///
/// Output matches the old `group_into_series` exactly: series sorted by label set,
/// samples time-sorted, and series with identical label sets (e.g. the same labels
/// appearing in both tables, or raw keys that collapse to the same label set after
/// empty-value attributes are dropped) merged together.
fn rows_to_series(gauge_rows: &[MetricSample], sum_rows: &[MetricSample]) -> Vec<TimeSeries> {
    let mut series: Vec<TimeSeries> = Vec::new();

    for rows in [gauge_rows, sum_rows] {
        let mut prev_key: Option<(&str, &str, &[(String, String)])> = None;
        for s in rows {
            let key = (
                s.metric_name.as_str(),
                s.service_name.as_str(),
                s.attributes.as_slice(),
            );
            if prev_key != Some(key) {
                series.push(TimeSeries {
                    labels: types::build_label_set(&s.metric_name, &s.service_name, &s.attributes),
                    samples: Vec::new(),
                });
                prev_key = Some(key);
            }
            series
                .last_mut()
                .expect("series pushed above")
                .samples
                .push((s.ts_ms as f64 / 1000.0, s.value));
        }
    }

    // Merge duplicate label sets (rare) and restore the label-sorted output order the
    // previous BTreeMap-based grouping produced.
    series.sort_by(|a, b| a.labels.cmp(&b.labels));
    let mut merged: Vec<TimeSeries> = Vec::with_capacity(series.len());
    for ts in series {
        match merged.last_mut() {
            Some(last) if last.labels == ts.labels => {
                last.samples.extend(ts.samples);
                last.samples
                    .sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
            }
            _ => merged.push(ts),
        }
    }
    merged
}

/// Snap raw series to step timestamps with Prometheus lookback-delta semantics: each
/// step `t` takes the latest sample in `(t - staleness, t]`.
///
/// Executable reference for the SQL-side bucketing (see `query_clickhouse`); tests pin
/// the SQL bucket-index formula against this function.
fn step_align_series(
    series: Vec<TimeSeries>,
    step_timestamps: &[f64],
    staleness: f64,
) -> Vec<TimeSeries> {
    // Two-pointer merge: samples are time-sorted and steps ascending, so one forward pass
    // finds, for each step t, the latest sample with st <= t; keep it if st >= t - staleness.
    series
        .into_iter()
        .map(|ts| {
            let mut samples: Vec<(f64, f64)> = Vec::with_capacity(step_timestamps.len());
            let mut i = 0usize; // count of samples known to be <= the current step t
            for &t in step_timestamps {
                while i < ts.samples.len() && ts.samples[i].0 <= t {
                    i += 1;
                }
                if i > 0 {
                    let (st, v) = ts.samples[i - 1];
                    if st >= t - staleness {
                        samples.push((t, v));
                    }
                }
            }
            TimeSeries {
                labels: ts.labels,
                samples,
            }
        })
        .collect()
}

// ═══════════════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════════════

/// Evaluate a range function at each step timestamp over a sliding window.
async fn evaluate_range_at_steps(
    raw_series: &[TimeSeries],
    func: types::RangeFunc,
    range_secs: f64,
    step_timestamps: &[f64],
    param: Option<f64>,
) -> Vec<TimeSeries> {
    let mut result = Vec::with_capacity(raw_series.len());
    // Both samples and evaluation steps are sorted by timestamp. Advance
    // each boundary once; selection costs O(samples + steps) per series.
    for ts in raw_series {
        let mut left = 0;
        let mut right = 0;
        let mut samples = Vec::with_capacity(step_timestamps.len());
        for (index, &t) in step_timestamps.iter().enumerate() {
            while right < ts.samples.len() && ts.samples[right].0 <= t {
                right += 1;
                if right % 4096 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            // Preserve the existing inclusive lower and upper bounds.
            while left < right && ts.samples[left].0 < t - range_secs {
                left += 1;
                if left % 4096 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            if let Some(value) = compute::evaluate_range_func(func, &ts.samples[left..right], param)
            {
                samples.push((t, value));
            }
            if index % 64 == 0 {
                tokio::task::yield_now().await;
            }
        }
        result.push(TimeSeries {
            labels: ts.labels.clone(),
            samples,
        });
    }
    result
}

/// Extract a number literal from an Expr node.
fn extract_number_literal(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::NumberLiteral(n) => Some(n.val),
        Expr::Unary(u) => extract_number_literal(&u.expr).map(|v| -v),
        _ => None,
    }
}

fn generate_steps(start: f64, end: f64, step: f64) -> Result<Vec<f64>, String> {
    if !start.is_finite() || !end.is_finite() {
        return Err("range timestamps must be finite".into());
    }
    if !step.is_finite() || step <= 0.0 {
        return Err("step must be finite and greater than zero".into());
    }
    if end < start {
        return Err("range end must not precede start".into());
    }
    let intervals = (end - start) / step;
    // Check the floating-point value before converting to usize or allocating.
    // The inclusive grid has floor(intervals) + 1 points.
    if !intervals.is_finite() || intervals >= MAX_RANGE_POINTS as f64 {
        return Err(format!(
            "range query exceeds {MAX_RANGE_POINTS} evaluation points; increase step"
        ));
    }
    let count = intervals.floor() as usize + 1;
    let mut timestamps = Vec::with_capacity(count);
    // Check one extra endpoint candidate: subtraction/division can round an
    // inclusive fractional endpoint just below an integer count. The loop is
    // still bounded to at most MAX_RANGE_POINTS + 1 iterations.
    for index in 0..=count {
        // Use an integer index instead of repeatedly adding step, which can
        // stop advancing at contemporary Unix timestamps for very small steps.
        let mut timestamp = start + index as f64 * step;
        if timestamp > end {
            if !timestamp.is_finite() || timestamp != end.next_up() {
                break;
            }
            // A single ULP of rounding must not drop an inclusive endpoint.
            timestamp = end;
        }
        if !timestamp.is_finite() || timestamps.last().is_some_and(|last| timestamp <= *last) {
            return Err("step is too small to advance the evaluation timestamp".into());
        }
        if timestamps.len() == MAX_RANGE_POINTS {
            return Err(format!(
                "range query exceeds {MAX_RANGE_POINTS} evaluation points; increase step"
            ));
        }
        timestamps.push(timestamp);
        if timestamp == end {
            break;
        }
    }
    Ok(timestamps)
}

/// Number of vector and matrix selectors (named or not), and nesting depth.
fn selectors_and_depth(expr: &Expr) -> (usize, usize) {
    let children: Vec<&Expr> = match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => return (1, 1),
        Expr::Call(call) => call.args.args.iter().map(|arg| &**arg).collect(),
        Expr::Aggregate(agg) => [Some(&*agg.expr), agg.param.as_deref()]
            .into_iter()
            .flatten()
            .collect(),
        Expr::Binary(bin) => vec![&*bin.lhs, &*bin.rhs],
        Expr::Unary(unary) => vec![&*unary.expr],
        Expr::Paren(paren) => vec![&*paren.expr],
        Expr::Subquery(subquery) => vec![&*subquery.expr],
        _ => vec![],
    };
    children
        .into_iter()
        .map(selectors_and_depth)
        .fold((0, 1), |(selectors, depth), (s, d)| {
            (selectors + s, depth.max(d + 1))
        })
}

/// Walk a promql-parser Expr tree and extract all metric names from VectorSelectors.
pub fn extract_metrics_from_expr(expr: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    collect_metrics(expr, &mut names);
    names.sort();
    names.dedup();
    names
}

fn collect_metrics(expr: &Expr, names: &mut Vec<String>) {
    match expr {
        Expr::VectorSelector(vs) => {
            if let Some(name) = &vs.name {
                if !name.is_empty() {
                    names.push(name.clone());
                }
            }
        }
        Expr::MatrixSelector(ms) => {
            if let Some(name) = &ms.vs.name {
                if !name.is_empty() {
                    names.push(name.clone());
                }
            }
        }
        Expr::Call(call) => {
            for arg in &call.args.args {
                collect_metrics(arg, names);
            }
        }
        Expr::Aggregate(agg) => {
            collect_metrics(&agg.expr, names);
            if let Some(param) = &agg.param {
                collect_metrics(param, names);
            }
        }
        Expr::Binary(bin) => {
            collect_metrics(&bin.lhs, names);
            collect_metrics(&bin.rhs, names);
        }
        Expr::Unary(u) => collect_metrics(&u.expr, names),
        Expr::Paren(p) => collect_metrics(&p.expr, names),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn clickhouse_failure_is_an_error_not_an_empty_result() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        let client = Client::default().with_url(mock.url());
        METRIC_TABLE_CACHE.insert(
            ("t".into(), "failing_total".into()),
            (MetricTable::Gauge, Instant::now()),
        );
        mock.add(handlers::failure(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        ));
        let result = evaluate_range_query(
            &client,
            "rate(failing_total[5m])",
            1e9,
            1e9 + 3600.0,
            15.0,
            "t",
        )
        .await;
        assert!(result.is_err(), "got {result:?}");
        // The unified query API keeps its generic message for a failed read.
        assert_eq!(super::super::public_error(&result.unwrap_err()), None);
    }

    fn range_series(samples: &[(f64, f64)]) -> TimeSeries {
        TimeSeries {
            labels: BTreeMap::new(),
            samples: samples.to_vec(),
        }
    }

    fn range_reference(
        raw: &[TimeSeries],
        func: types::RangeFunc,
        range: f64,
        steps: &[f64],
        param: Option<f64>,
    ) -> Vec<TimeSeries> {
        raw.iter()
            .map(|ts| TimeSeries {
                labels: ts.labels.clone(),
                samples: steps
                    .iter()
                    .filter_map(|&t| {
                        let window: Vec<_> = ts
                            .samples
                            .iter()
                            .copied()
                            .filter(|(st, _)| *st >= t - range && *st <= t)
                            .collect();
                        compute::evaluate_range_func(func, &window, param).map(|v| (t, v))
                    })
                    .collect(),
            })
            .collect()
    }

    fn assert_range_equal(expected: &[TimeSeries], actual: &[TimeSeries]) {
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual.labels, expected.labels);
            assert_eq!(actual.samples.len(), expected.samples.len());
            for ((at, av), (et, ev)) in actual.samples.iter().zip(&expected.samples) {
                assert_eq!(at, et);
                assert!(
                    av.to_bits() == ev.to_bits() || av.is_nan() && ev.is_nan(),
                    "{av} != {ev} at {at}"
                );
            }
        }
    }

    #[tokio::test]
    async fn sliding_ranges_preserve_all_functions_and_window_boundaries() {
        use types::RangeFunc::*;
        let functions = [
            Rate,
            Irate,
            Increase,
            SumOverTime,
            AvgOverTime,
            MinOverTime,
            MaxOverTime,
            CountOverTime,
            StddevOverTime,
            StdvarOverTime,
            QuantileOverTime,
            LastOverTime,
            FirstOverTime,
            Delta,
            Idelta,
            Deriv,
            PredictLinear,
            Changes,
            Resets,
            AbsentOverTime,
            PresentOverTime,
        ];
        let raw = vec![
            range_series(&[]),
            range_series(&[
                (0.0, 0.0),
                (0.25, 5.0),
                (1.0, 7.0),
                (1.0, 9.0),
                (3.0, 1.0),
                (4.0, f64::NAN),
                (5.0, f64::INFINITY),
                (10.0, -1.0),
            ]),
            range_series(
                &(0..400)
                    .filter(|i| i % 7 != 0)
                    .map(|i| (i as f64 * 0.25, (i % 23) as f64))
                    .collect::<Vec<_>>(),
            ),
        ];
        let steps = [
            -10.0, 0.0, 0.25, 1.0, 2.0, 3.0, 5.0, 10.0, 70.0, 100.0, 1000.0,
        ];
        for func in functions {
            for range in [0.0, 0.25, 1.0, 3.0, 10.0, 1000.0] {
                let expected = range_reference(&raw, func, range, &steps, Some(0.7));
                let actual = evaluate_range_at_steps(&raw, func, range, &steps, Some(0.7)).await;
                assert_range_equal(&expected, &actual);
            }
        }
    }

    #[tokio::test]
    async fn range_evaluation_yields_for_cancellation() {
        let raw = vec![range_series(
            &(0..100_000)
                .map(|i| (i as f64, i as f64))
                .collect::<Vec<_>>(),
        )];
        let steps = [99_999.0];
        let mut work = Box::pin(evaluate_range_at_steps(
            &raw,
            types::RangeFunc::Rate,
            100_000.0,
            &steps,
            None,
        ));
        assert!(futures_util::poll!(work.as_mut()).is_pending());
        drop(work);
    }

    #[tokio::test]
    #[ignore = "manual range evaluation benchmark"]
    async fn benchmark_sliding_ranges() {
        for (sample_count, step_count) in [(1_000, 100), (10_000, 1_000), (100_000, 1_000)] {
            let raw = vec![range_series(
                &(0..sample_count)
                    .map(|i| (i as f64, (i % 100) as f64))
                    .collect::<Vec<_>>(),
            )];
            let steps: Vec<_> = (0..step_count)
                .map(|i| (i * (sample_count / step_count)) as f64)
                .collect();
            let start = std::time::Instant::now();
            let expected = range_reference(&raw, types::RangeFunc::Rate, 30.0, &steps, None);
            let reference = start.elapsed();
            let start = std::time::Instant::now();
            let actual =
                evaluate_range_at_steps(&raw, types::RangeFunc::Rate, 30.0, &steps, None).await;
            let sliding = start.elapsed();
            assert_range_equal(&expected, &actual);
            eprintln!(
                "samples={sample_count} steps={step_count} reference_us={} sliding_us={}",
                reference.as_micros(),
                sliding.as_micros()
            );
        }
    }

    #[test]
    fn range_grid_rejects_invalid_inputs() {
        for (start, end, step) in [
            (0.0, 1.0, 0.0),
            (0.0, 1.0, -1.0),
            (0.0, 1.0, f64::NAN),
            (0.0, 1.0, f64::INFINITY),
            (f64::NAN, 1.0, 1.0),
            (0.0, f64::INFINITY, 1.0),
            (f64::NEG_INFINITY, 0.0, 1.0),
            (1.0, 0.0, 1.0),
        ] {
            assert!(generate_steps(start, end, step).is_err());
        }
    }

    #[test]
    fn range_grid_enforces_inclusive_point_limit_before_allocation() {
        let grid = generate_steps(0.0, (MAX_RANGE_POINTS - 1) as f64, 1.0).unwrap();
        assert_eq!(grid.len(), MAX_RANGE_POINTS);
        assert_eq!(grid.last(), Some(&((MAX_RANGE_POINTS - 1) as f64)));
        for (start, end, step) in [
            (0.0, MAX_RANGE_POINTS as f64, 1.0),
            (0.0, 86_400.0, 0.001),
            (-f64::MAX, f64::MAX, 1.0),
            (0.0, 1.0, f64::MIN_POSITIVE),
        ] {
            assert!(
                generate_steps(start, end, step)
                    .unwrap_err()
                    .contains("evaluation points")
            );
        }
    }

    #[test]
    fn range_grid_rejects_positive_steps_that_do_not_advance() {
        let start = 1_700_000_000.0;
        assert!(
            generate_steps(start, start + 0.000_001, 0.000_000_01)
                .unwrap_err()
                .contains("too small")
        );
    }

    #[test]
    fn range_grid_preserves_fractional_and_single_point_queries() {
        assert_eq!(generate_steps(10.0, 10.0, 15.0).unwrap(), vec![10.0]);
        assert_eq!(
            generate_steps(1_700_000_000.0, 1_700_000_001.0, 0.25).unwrap(),
            vec![
                1_700_000_000.0,
                1_700_000_000.25,
                1_700_000_000.5,
                1_700_000_000.75,
                1_700_000_001.0
            ]
        );
        assert_eq!(generate_steps(0.0, 5.0, 2.0).unwrap(), vec![0.0, 2.0, 4.0]);
        for start in [0.0, 1_700_000_000.0] {
            let grid = generate_steps(start, start + 0.3, 0.1).unwrap();
            assert_eq!(grid.len(), 4);
            assert_eq!(grid.last(), Some(&(start + 0.3)));
        }
    }

    #[tokio::test]
    async fn scalar_range_queries_are_subject_to_the_grid_limit() {
        let client = Client::default();
        for step in [0.0, -1.0, 0.001] {
            assert!(
                evaluate_range_query(&client, "1", 0.0, 86_400.0, step, "default")
                    .await
                    .is_err()
            );
        }
        let series = evaluate_range_query(&client, "1", 0.0, 30.0, 15.0, "default")
            .await
            .unwrap();
        assert_eq!(
            series[0].samples,
            vec![(0.0, 1.0), (15.0, 1.0), (30.0, 1.0)]
        );
    }

    #[tokio::test]
    async fn queries_with_too_many_selectors_are_rejected_before_reading() {
        let query = vec!["up"; MAX_SELECTORS + 1].join(" + ");
        let error = evaluate_instant_query(&Client::default(), &query, 1e9, 300.0, "t")
            .await
            .unwrap_err();
        assert!(error.contains("selectors"), "{error}");
    }

    #[tokio::test]
    async fn oversized_and_deeply_nested_queries_are_rejected() {
        let client = Client::default();
        let padded = format!("1{}", " ".repeat(MAX_QUERY_BYTES));
        let chain = |operators: usize| vec!["1"; operators + 1].join("+");
        for (query, reason) in [
            (padded, "bytes"),
            (chain(MAX_QUERY_OPERATORS + 1), "operators"),
            (chain(MAX_QUERY_DEPTH), "levels"),
        ] {
            let error = evaluate_range_query(&client, &query, 0.0, 30.0, 15.0, "t")
                .await
                .unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
    }

    #[tokio::test]
    async fn limit_errors_have_public_codes_and_other_errors_stay_generic() {
        let client = Client::default();
        let chain = |operators: usize| vec!["1"; operators + 1].join("+");
        for (query, code, limit) in [
            (
                format!("1{}", " ".repeat(MAX_QUERY_BYTES)),
                "promql_query_too_large",
                MAX_QUERY_BYTES,
            ),
            (
                chain(MAX_QUERY_OPERATORS + 1),
                "promql_too_many_operators",
                MAX_QUERY_OPERATORS,
            ),
            (
                vec!["up"; MAX_SELECTORS + 1].join(" + "),
                "promql_too_many_selectors",
                MAX_SELECTORS,
            ),
            (
                chain(MAX_QUERY_DEPTH),
                "promql_too_deeply_nested",
                MAX_QUERY_DEPTH,
            ),
        ] {
            let error = evaluate_range_query(&client, &query, 0.0, 30.0, 15.0, "t")
                .await
                .unwrap_err();
            let (public_code, message) = super::super::public_error(&error).expect(&error);
            assert_eq!(public_code, code);
            assert!(message.contains(&limit.to_string()), "{message}");
        }
        let error = generate_steps(0.0, 86_400.0, 0.001).unwrap_err();
        let (code, message) = super::super::public_error(&error).unwrap();
        assert_eq!(code, "promql_too_many_points");
        assert!(message.contains(&MAX_RANGE_POINTS.to_string()));

        for query in ["sum(", "nope_fn(up)", "\"text\""] {
            let error = evaluate_range_query(&client, query, 0.0, 30.0, 15.0, "t")
                .await
                .unwrap_err();
            assert_eq!(super::super::public_error(&error), None, "{error}");
        }
    }

    /// The largest queries the caps allow must parse, evaluate and drop within a
    /// test thread's 2 MiB stack, the same size as a Tokio worker's.
    #[tokio::test]
    async fn deepest_allowed_queries_fit_on_a_worker_stack() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        mock.add(handlers::record_ddl());
        mock.add(handlers::record_ddl());
        let client = Client::default().with_url(mock.url());
        let levels = MAX_QUERY_DEPTH - 1;
        // As many operators as allowed: parses, then fails the depth check.
        let longest = vec!["1"; MAX_QUERY_OPERATORS + 1].join("+");
        let error = evaluate_range_query(&client, &longest, 0.0, 30.0, 15.0, "t").await;
        assert!(error.unwrap_err().contains("levels"));
        let chain = vec!["1"; levels + 1].join("+");
        let series = evaluate_range_query(&client, &chain, 0.0, 30.0, 15.0, "t")
            .await
            .unwrap();
        assert_eq!(series[0].samples[0].1, levels as f64 + 1.0);
        let calls = format!("{}up{}", "abs(".repeat(levels), ")".repeat(levels));
        evaluate_range_query(&client, &calls, 0.0, 30.0, 15.0, "t")
            .await
            .unwrap();
    }

    /// Reference implementation of step alignment — the exact pre-optimization
    /// per-step reverse scan — used to pin the two-pointer rewrite's behavior.
    fn step_align_reference(
        series: Vec<TimeSeries>,
        step_timestamps: &[f64],
        staleness: f64,
    ) -> Vec<TimeSeries> {
        // Naive O(steps × samples) backward as-of lookup: latest sample in (t - staleness, t].
        series
            .into_iter()
            .map(|ts| {
                let samples: Vec<(f64, f64)> = step_timestamps
                    .iter()
                    .filter_map(|&t| {
                        ts.samples
                            .iter()
                            .rev()
                            .find(|(st, _)| *st <= t && *st >= t - staleness)
                            .map(|(_, v)| (t, *v))
                    })
                    .collect();
                TimeSeries {
                    labels: ts.labels,
                    samples,
                }
            })
            .collect()
    }

    fn series_with(samples: Vec<(f64, f64)>) -> Vec<TimeSeries> {
        vec![TimeSeries {
            labels: BTreeMap::new(),
            samples,
        }]
    }

    fn assert_align_matches_reference(samples: Vec<(f64, f64)>, steps: &[f64], lookback: f64) {
        let got = step_align_series(series_with(samples.clone()), steps, lookback);
        let want = step_align_reference(series_with(samples), steps, lookback);
        assert_eq!(got.len(), want.len());
        for (g, w) in got.iter().zip(want.iter()) {
            assert_eq!(g.samples, w.samples);
        }
    }

    #[test]
    fn step_align_matches_reference_on_regular_grid() {
        // 15s scrape on a 30s step grid.
        let samples: Vec<(f64, f64)> = (0..40).map(|i| (i as f64 * 15.0, i as f64)).collect();
        let steps: Vec<f64> = (0..20).map(|i| i as f64 * 30.0).collect();
        assert_align_matches_reference(samples, &steps, 30.0);
    }

    #[test]
    fn step_align_matches_reference_on_sparse_and_gappy_data() {
        // Irregular timestamps with gaps larger than the step.
        let samples = vec![
            (3.0, 1.0),
            (14.5, 2.0),
            (15.0, 2.5),
            (61.0, 3.0),
            (200.0, 4.0),
            (201.0, 5.0),
        ];
        let steps: Vec<f64> = (0..30).map(|i| i as f64 * 10.0).collect();
        assert_align_matches_reference(samples, &steps, 10.0);
    }

    #[test]
    fn step_align_matches_reference_for_instant_query_single_step() {
        // Single step timestamp → lookback window semantics.
        let samples = vec![(100.0, 1.0), (250.0, 2.0), (290.0, 3.0)];
        let steps = vec![300.0];
        assert_align_matches_reference(samples.clone(), &steps, 300.0);
        // And one where the only samples are outside the window.
        let far = vec![(1.0, 9.0)];
        assert_align_matches_reference(far, &steps, 5.0);
    }

    #[test]
    fn step_align_matches_reference_at_window_boundaries() {
        // Samples landing exactly on step timestamps and on the staleness boundary.
        let samples = vec![(5.0, 1.0), (15.0, 2.0), (25.0, 3.0)];
        let steps = vec![0.0, 10.0, 20.0, 30.0];
        assert_align_matches_reference(samples, &steps, 10.0);
    }

    #[test]
    fn step_align_empty_samples_yields_empty() {
        let steps = vec![0.0, 10.0];
        let got = step_align_series(series_with(vec![]), &steps, 10.0);
        assert!(got[0].samples.is_empty());
    }

    // ── rows_to_series ──

    fn sample(
        metric: &str,
        service: &str,
        attrs: &[(&str, &str)],
        ts_ms: i64,
        value: f64,
    ) -> MetricSample {
        MetricSample {
            metric_name: metric.to_string(),
            service_name: service.to_string(),
            attributes: attrs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ts_ms,
            value,
        }
    }

    /// rows_to_series must produce exactly what the old per-row group_into_series
    /// produced (label-sorted series, time-sorted samples, duplicates merged).
    fn assert_matches_group_into_series(gauge: Vec<MetricSample>, sum: Vec<MetricSample>) {
        let got = rows_to_series(&gauge, &sum);
        let all: Vec<(BTreeMap<String, String>, f64, f64)> = gauge
            .iter()
            .chain(sum.iter())
            .map(|s| {
                (
                    types::build_label_set(&s.metric_name, &s.service_name, &s.attributes),
                    s.ts_ms as f64 / 1000.0,
                    s.value,
                )
            })
            .collect();
        let want = types::group_into_series(all);
        assert_eq!(got.len(), want.len(), "series count mismatch");
        for (g, w) in got.iter().zip(want.iter()) {
            assert_eq!(g.labels, w.labels);
            assert_eq!(g.samples, w.samples);
        }
    }

    #[test]
    fn rows_to_series_groups_ordered_rows_per_series() {
        // Rows ordered by (metric, service, attrs, time) as the SQL guarantees.
        let gauge = vec![
            sample("cpu", "api", &[("host", "a")], 1_000, 1.0),
            sample("cpu", "api", &[("host", "a")], 2_000, 2.0),
            sample("cpu", "api", &[("host", "b")], 1_000, 3.0),
            sample("mem", "api", &[], 1_000, 4.0),
        ];
        assert_matches_group_into_series(gauge, vec![]);
    }

    #[test]
    fn rows_to_series_merges_same_labels_across_tables() {
        // Same label set in both tables must merge into one time-sorted series.
        let gauge = vec![
            sample("up", "api", &[], 2_000, 1.0),
            sample("up", "api", &[], 4_000, 1.0),
        ];
        let sum = vec![
            sample("up", "api", &[], 1_000, 0.0),
            sample("up", "api", &[], 3_000, 1.0),
        ];
        assert_matches_group_into_series(gauge, sum);
    }

    #[test]
    fn rows_to_series_merges_keys_that_collapse_to_same_label_set() {
        // Empty-valued attributes are dropped by build_label_set, so distinct raw
        // keys can collapse to the same label set and must be merged.
        let gauge = vec![
            sample("up", "api", &[("dc", "")], 2_000, 1.0),
            sample("up", "api", &[], 1_000, 0.0),
        ];
        assert_matches_group_into_series(gauge, vec![]);
    }

    #[test]
    fn rows_to_series_empty_input() {
        assert!(rows_to_series(&[], &[]).is_empty());
    }

    // ── SQL-side bucketing equivalence (Part B) ──
    //
    // These pin the new align=true server-side bucketing against step_align_series, the
    // pre-existing Rust reference. We replicate exactly what ClickHouse computes:
    //   1. bucket index k = ceil((st - grid_start)/grid_step - 0.5)   [the SQL expr]
    //   2. argMax(Value, TimeUnix) within each (series, k)            [the SQL GROUP BY]
    //   3. map k -> step_timestamps[k], drop k outside [0, n)         [bucketed_rows_to_series]
    // and assert the resulting samples equal step_align_series on the same raw input.

    /// Mirror of the SQL `make_bucketed_sql` aggregation, computed in Rust over raw
    /// samples: returns rows where ts_ms carries the integer bucket index and value is
    /// argMax-by-time within the bucket.
    fn bucketize_like_sql(
        raw: &[(f64, f64)],
        grid_start: f64,
        grid_step: f64,
        staleness: f64,
    ) -> Vec<MetricSample> {
        use std::collections::BTreeMap;
        // (bucket index) -> (best_time, value)
        let mut buckets: BTreeMap<i64, (f64, f64)> = BTreeMap::new();
        for &(st, v) in raw {
            // Each sample emits every step index in its forward carry window [st, st+staleness]
            // — mirrors arrayJoin(range(klo, khi+1)) in make_bucketed_sql.
            let klo = ((st - grid_start) / grid_step).ceil() as i64;
            let khi = ((st + staleness - grid_start) / grid_step).floor() as i64;
            for k in klo..=khi {
                buckets
                    .entry(k)
                    .and_modify(|(bt, bv)| {
                        if st >= *bt {
                            // argMax(Value, TimeUnix): latest time wins.
                            *bt = st;
                            *bv = v;
                        }
                    })
                    .or_insert((st, v));
            }
        }
        buckets
            .into_iter()
            .map(|(k, (_, v))| MetricSample {
                metric_name: "m".to_string(),
                service_name: "s".to_string(),
                attributes: vec![],
                ts_ms: k,
                value: v,
            })
            .collect()
    }

    fn assert_sql_bucketing_matches_step_align(samples: Vec<(f64, f64)>, steps: &[f64]) {
        assert!(steps.len() >= 2, "helper only covers multi-step grids");
        let grid_step = steps[1] - steps[0];
        let grid_start = steps[0];
        let staleness = STALENESS_SECS; // Prometheus default; exercises carry-forward
        let rows = bucketize_like_sql(&samples, grid_start, grid_step, staleness);
        let got = bucketed_rows_to_series(&rows, &[], steps);

        // Reference: step_align_series with the same backward staleness window.
        let want = step_align_series(series_with(samples), steps, staleness);

        let got_samples = got.first().map(|s| s.samples.clone()).unwrap_or_default();
        let want_samples = want.first().map(|s| s.samples.clone()).unwrap_or_default();
        assert_eq!(
            got_samples, want_samples,
            "grid_start={grid_start} grid_step={grid_step}"
        );
    }

    #[test]
    fn sql_bucketing_matches_step_align_regular_grid() {
        // 15s scrape on a 30s step grid (same fixture as the two-pointer test).
        let samples: Vec<(f64, f64)> = (0..40).map(|i| (i as f64 * 15.0, i as f64)).collect();
        let steps: Vec<f64> = (0..20).map(|i| i as f64 * 30.0).collect();
        assert_sql_bucketing_matches_step_align(samples, &steps);
    }

    #[test]
    fn sql_bucketing_matches_step_align_sparse_gappy() {
        let samples = vec![
            (3.0, 1.0),
            (14.5, 2.0),
            (15.0, 2.5),
            (61.0, 3.0),
            (200.0, 4.0),
            (201.0, 5.0),
        ];
        let steps: Vec<f64> = (0..30).map(|i| i as f64 * 10.0).collect();
        assert_sql_bucketing_matches_step_align(samples, &steps);
    }

    #[test]
    fn sql_bucketing_matches_step_align_at_boundaries() {
        // Samples landing exactly on step timestamps: the ceil(klo)/floor(khi) carry
        // window must include the same steps step_align_series does.
        let samples = vec![(5.0, 1.0), (15.0, 2.0), (25.0, 3.0)];
        let steps = vec![0.0, 10.0, 20.0, 30.0];
        assert_sql_bucketing_matches_step_align(samples, &steps);
    }

    #[test]
    fn sql_bucketing_drops_out_of_grid_indices() {
        // Samples far before the first step and after the last must be dropped (k<0 or
        // k>=n), exactly as step_align_series's window check drops them.
        let samples = vec![(-1000.0, 9.0), (5.0, 1.0), (10_000.0, 9.0)];
        let steps = vec![0.0, 10.0, 20.0];
        assert_sql_bucketing_matches_step_align(samples, &steps);
    }

    #[test]
    fn sql_bucketing_empty_yields_empty() {
        let steps = vec![0.0, 10.0, 20.0];
        let got = bucketed_rows_to_series(&[], &[], &steps);
        assert!(got.is_empty());
    }

    #[tokio::test]
    async fn range_functions_fetch_only_their_own_range_before_the_first_step() {
        use clickhouse::test::{Mock, handlers};
        fn lower_bound(sql: &str) -> i64 {
            let marker = "TimeUnix >= toDateTime64(";
            let rest = &sql[sql.find(marker).expect("lower bound") + marker.len()..];
            rest[..rest.find(',').unwrap()].trim().parse().unwrap()
        }
        let start = 1_800_000_000.0;
        let mock = Mock::new();
        let client = Client::default().with_url(mock.url());
        let range = [
            mock.add(handlers::record_ddl()),
            mock.add(handlers::record_ddl()),
        ];
        evaluate_range_query(
            &client,
            "rate(lookback_a_total[1h])",
            start,
            start + 21_600.0,
            60.0,
            "t",
        )
        .await
        .unwrap();
        let instant = [
            mock.add(handlers::record_ddl()),
            mock.add(handlers::record_ddl()),
        ];
        evaluate_instant_query(&client, "rate(lookback_b_total[1h])", start, 300.0, "t")
            .await
            .unwrap();
        for recorded in range.into_iter().chain(instant) {
            assert_eq!(lower_bound(&recorded.query().await), start as i64 - 3600);
        }
    }
}
