use crate::models::query::Filter;
use crate::query_builder::{
    build_logs_where_clause, build_metrics_where_clause, build_where_clause,
};
/// Build the count SQL for one alert rule. The metrics variant pushes `count()`
/// into each UNION ALL leg (and sums the per-leg counts) instead of streaming
/// every TimeUnix value out of 5 tables just to count rows in the outer query.
pub(crate) fn build_alert_count_sql(
    signal_type: &str,
    filters: &[Filter],
    from: &str,
    to: &str,
) -> String {
    match signal_type {
        "metrics" => {
            let mc = build_metrics_where_clause(filters, from, to);
            let s = mc.to_sql();
            format!(
                "SELECT sum(c) as count FROM (\
                 SELECT count() AS c FROM observability.metrics_gauge {s} \
                 UNION ALL SELECT count() AS c FROM observability.metrics_sum {s} \
                 UNION ALL SELECT count() AS c FROM observability.metrics_histogram {s} \
                 UNION ALL SELECT count() AS c FROM observability.metrics_exp_histogram {s} \
                 UNION ALL SELECT count() AS c FROM observability.metrics_summary {s})"
            )
        }
        "logs" => {
            let lc = build_logs_where_clause(filters, from, to);
            format!(
                "SELECT count() as count FROM observability.logs {}",
                lc.to_sql()
            )
        }
        _ => {
            // "apm" (default) — query spans
            let wc = build_where_clause(filters, from, to);
            format!("SELECT count() as count FROM spans {}", wc.to_sql())
        }
    }
}
