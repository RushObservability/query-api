use crate::handlers::logs::{LOG_ORDER, build_log_where};
use crate::query_builder::build_where_clause;
use axum::http::StatusCode;

const ROWS_PER_SERVICE: usize = 100;

pub(crate) fn evidence_queries(
    tenant_id: &str,
    from: &str,
    to: &str,
    service_count: usize,
) -> Result<(String, String), (StatusCode, String)> {
    // LIMIT BY prevents a busy service from consuming the entire result.
    // The outer limit lets ClickHouse stop once all services are full.
    let limit = ROWS_PER_SERVICE * service_count;
    let logs_where = build_log_where(&[], from, to, None, tenant_id)?
        .with_where_extra("ServiceName IN ?")
        .to_sql();
    let logs_sql = format!(
        "SELECT ?fields FROM logs {logs_where} ORDER BY {LOG_ORDER} \
         LIMIT {ROWS_PER_SERVICE} BY ServiceName LIMIT {limit}"
    );
    let spans_where = build_where_clause(&[], from, to)
        .with_prewhere_prefix("tenant_id = ?")
        .with_where_extra("service_name IN ? AND http_status_code = ?")
        .to_sql();
    let spans_sql = format!(
        "SELECT ?fields FROM spans {spans_where} ORDER BY timestamp DESC, span_id DESC \
         LIMIT {ROWS_PER_SERVICE} BY service_name LIMIT {limit}"
    );
    Ok((logs_sql, spans_sql))
}
/// Recent logs of the correlated services. `from`/`to` are formatted
/// `YYYY-MM-DD HH:MM:SS` times and `services` are already quoted literals.
/// `Timestamp` is not in the logs primary key, so the key columns bound the
/// read to the window instead of every partition.
pub(crate) fn correlation_logs_sql(
    escaped_tenant: &str,
    from: &str,
    to: &str,
    services: &[String],
    limit: u32,
) -> String {
    format!(
        "SELECT toString(Timestamp) as timestamp, \
                ServiceName as service_name, \
                SeverityText as severity_text, \
                Body as body, \
                TraceId as trace_id \
         FROM logs \
         WHERE tenant_id = '{escaped_tenant}' \
           AND TimestampDate >= toDate('{from}') AND TimestampDate <= toDate('{to}') \
           AND TimestampTime >= toDateTime('{from}') AND TimestampTime <= toDateTime('{to}') \
           AND Timestamp >= parseDateTimeBestEffort('{from}') \
           AND Timestamp <= parseDateTimeBestEffort('{to}') \
           AND ServiceName IN ({}) \
         ORDER BY Timestamp DESC \
         LIMIT {limit}",
        services.join(", ")
    )
}
pub(crate) fn service_buckets(
    escaped_tenant: &str,
    from_str: &str,
    to_str: &str,
    status_code: u16,
) -> String {
    format!(
        "SELECT service_name, \
                toString(toStartOfInterval(timestamp, INTERVAL 1 MINUTE)) as bucket, \
                count() as count \
         FROM spans \
         WHERE tenant_id = '{escaped_tenant}' \
           AND timestamp >= '{}' AND timestamp <= '{}' \
           AND http_status_code = {} \
         GROUP BY service_name, bucket \
         ORDER BY service_name, bucket",
        from_str, to_str, status_code
    )
}

use crate::query_builder::ERROR_SPAN;
use crate::{models::anomaly::AnomalyRule, timestamps::TimestampExt};
use clickhouse::Client;

#[derive(clickhouse::Row, serde::Deserialize)]
#[allow(dead_code)]
struct ApmBucket {
    bucket: u32,
    count: u64,
    error_count: u64,
    p50: f64,
    p95: f64,
    p99: f64,
}

/// Spans reach ClickHouse a few seconds after they end (collector and ingest
/// batching), so a minute is only scored once it has been closed this long.
const LATE_SPAN_GRACE_SECS: i64 = 30;

pub(crate) async fn fetch_apm_data(
    ch: &Client,
    rule: &AnomalyRule,
    now: &time::OffsetDateTime,
) -> anyhow::Result<Vec<(Vec<f64>, String)>> {
    // Only whole minutes that ended at least LATE_SPAN_GRACE_SECS ago. Scoring the
    // minute still filling up read as a sudden drop (and fed that low value
    // into the EWMA baseline), so steady traffic raised false anomalies.
    let cutoff = now.unix_timestamp() - LATE_SPAN_GRACE_SECS;
    let complete_before = time::OffsetDateTime::from_unix_timestamp(cutoff.div_euclid(60) * 60)?;
    // A stored out-of-range window would panic and stop the engine for every tenant.
    let from = complete_before
        .checked_sub(time::Duration::seconds(rule.window_secs))
        .ok_or_else(|| anyhow::anyhow!("window_secs {} is out of range", rule.window_secs))?
        .utc_seconds();
    let until = complete_before.utc_seconds();

    let escaped_tenant = crate::query_builder::escape_string_literal(&rule.tenant_id);
    let sql = format!(
        "SELECT toUnixTimestamp(toStartOfInterval(timestamp, INTERVAL '1' MINUTE)) as bucket, \
         count() as count, \
         countIf({ERROR_SPAN}) as error_count, \
         quantile(0.50)(duration_ns) as p50, \
         quantile(0.95)(duration_ns) as p95, \
         quantile(0.99)(duration_ns) as p99 \
         FROM spans \
         WHERE tenant_id = '{}' AND service_name = '{}' AND timestamp >= parseDateTimeBestEffort('{}') AND timestamp < parseDateTimeBestEffort('{}') \
         GROUP BY bucket ORDER BY bucket",
        escaped_tenant,
        crate::query_builder::escape_string_literal(&rule.service_name),
        from,
        until,
    );

    let rows = crate::tenant_query(ch, &sql, &rule.tenant_id)
        .fetch_all::<ApmBucket>()
        .await?;
    if rows.is_empty() {
        return Ok(vec![]);
    }

    let metric_label = format!("{}:{}", rule.service_name, rule.apm_metric);
    let values: Vec<f64> = rows
        .iter()
        .map(|r| {
            match rule.apm_metric.as_str() {
                "error_rate" => r.error_count as f64,
                "p50" => r.p50,
                "p95" => r.p95,
                "p99" => r.p99,
                _ => r.count as f64, // request_rate
            }
        })
        .collect();

    Ok(vec![(values, metric_label)])
}

pub(crate) fn eval_log_insert(eval_log_values: &[String]) -> String {
    format!(
        "INSERT INTO logs (tenant_id, Timestamp, SeverityText, SeverityNumber, ServiceName, Body, LogAttributes) VALUES {}",
        eval_log_values.join(", ")
    )
}
