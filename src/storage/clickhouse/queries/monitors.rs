use crate::{models::monitor::AutocompleteQuery, monitor_engine};
/// Escape a string value for safe use in a ClickHouse SQL LIKE pattern / literal
/// (delegates to the shared escaper, which also encodes `?`).
fn escape_ch(s: &str) -> String {
    crate::query_builder::escape_string_literal(s)
}

/// One query per source table for a data-backed autocomplete type, or `None`
/// for an unknown type. Every query only looks at the last day: it runs on each
/// keystroke, and when fewer than 20 values match, `LIMIT` cannot stop the scan
/// early, so an unbounded query read the whole retention window.
pub(crate) fn autocomplete_queries(
    params: &AutocompleteQuery,
    tenant_id: &str,
) -> Option<Vec<String>> {
    const METRICS_RECENT: &str = "TimeUnix >= now() - INTERVAL 1 DAY";
    const SPANS_RECENT: &str = "timestamp >= now() - INTERVAL 1 DAY";
    const LOGS_RECENT: &str = "TimestampDate >= toDate(now() - INTERVAL 1 DAY) \
                               AND TimestampTime >= now() - INTERVAL 1 DAY";
    let prefix = escape_ch(&params.prefix);
    let tenant_id = escape_ch(tenant_id);
    let metric = escape_ch(&params.metric);
    let metric_tables: &[&str] = if params.ac_type == "forecast_metric" {
        &["metrics_gauge"]
    } else {
        &["metrics_gauge", "metrics_sum", "metrics_histogram"]
    };
    let per_metric_table = |select: &str, filter: &str| {
        metric_tables
            .iter()
            .map(|table| {
                format!(
                    "SELECT DISTINCT {select} AS value FROM {table} \
                     WHERE tenant_id = '{tenant_id}' AND {METRICS_RECENT} AND {filter} \
                     LIMIT 20"
                )
            })
            .collect()
    };
    Some(match params.ac_type.as_str() {
        "metric" | "forecast_metric" => {
            per_metric_table("MetricName", &format!("MetricName LIKE '{prefix}%'"))
        }
        "label_key" => per_metric_table(
            "arrayJoin(mapKeys(Attributes))",
            &format!("MetricName = '{metric}' AND value LIKE '{prefix}%'"),
        ),
        "label_value" => per_metric_table(
            &format!("Attributes['{}']", escape_ch(&params.key)),
            &format!("MetricName = '{metric}' AND value LIKE '{prefix}%'"),
        ),
        "service" => vec![format!(
            "SELECT DISTINCT service_name AS value FROM spans \
             WHERE tenant_id = '{tenant_id}' AND {SPANS_RECENT} AND service_name LIKE '{prefix}%' \
             LIMIT 20"
        )],
        "endpoint" => {
            let mut conditions = vec![
                format!("tenant_id = '{tenant_id}'"),
                SPANS_RECENT.to_string(),
                format!("http_path LIKE '{prefix}%'"),
            ];
            if let Some(condition) =
                monitor_engine::apm_match_condition("service_name", &params.service)
            {
                conditions.push(condition);
            }
            vec![format!(
                "SELECT DISTINCT http_path AS value FROM spans WHERE {} LIMIT 20",
                conditions.join(" AND ")
            )]
        }
        "log_service" => vec![format!(
            "SELECT DISTINCT ServiceName AS value FROM logs \
             WHERE tenant_id = '{tenant_id}' AND {LOGS_RECENT} AND ServiceName LIKE '{prefix}%' \
             LIMIT 20"
        )],
        _ => return None,
    })
}
