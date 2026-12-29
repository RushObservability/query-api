pub mod sql;
use crate::models::metrics::MetricSample;
use crate::promql::{
    eval::{evaluate_range_at_steps, generate_steps, prom_lookback_secs, step_align_series},
    types::{self, TimeSeries},
};
use clickhouse::Client;
use dashmap::DashMap;
use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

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

/// A failed read (including a read-limit overflow) must not look like "no data".
fn metrics_query_error(error: clickhouse::error::Error) -> String {
    tracing::error!(%error, "promql metrics query failed");
    "metrics query failed; narrow the time range or add label matchers".to_string()
}

/// When `align` is true, step-align samples to step_timestamps (for instant vectors).
/// When false, return all raw samples (for range vectors used by rate/increase/etc).
pub(crate) async fn read_selector(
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
pub(crate) fn bucketed_rows_to_series(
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
pub(crate) fn rows_to_series(
    gauge_rows: &[MetricSample],
    sum_rows: &[MetricSample],
) -> Vec<TimeSeries> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::promql::evaluate_range_query;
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
        assert_eq!(crate::promql::public_error(&result.unwrap_err()), None);
    }
}
