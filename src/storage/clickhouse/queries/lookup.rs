use super::query::timeseries_interval_fn;
use crate::{
    handlers::{
        profiles::{ProfileQuery, ProfileSeries, StackResult},
        traces::MAX_TRACE_SPANS,
    },
    models::trace::WideEvent,
    storage::TelemetryRead,
};
use crate::{
    models::query::{CountBucket, CountQueryRequest, QueryRequest},
    query_builder::{ERROR_SPAN, build_where_clause_with_search, resolve_field},
};

#[derive(clickhouse::Row, serde::Deserialize)]
struct TraceTimeBounds {
    min_ns: i64,
    max_ns: i64,
    cnt: u64,
}

/// Time filter for the spans fetch from the `spans_by_trace` bounds. `None` means the
/// trace isn't indexed, so it doesn't exist: the MV fires on the same insert as `spans`
/// and expires with it, so a miss must not fall back to a whole-retention bloom scan.
/// lo/hi are server-computed i64 nanoseconds, padded ±5 min for clock skew.
fn trace_time_bound(bounds: &TraceTimeBounds) -> Option<String> {
    const PAD_NS: i64 = 300_000_000_000;
    if bounds.cnt == 0 {
        return None;
    }
    let lo = bounds.min_ns.saturating_sub(PAD_NS);
    let hi = bounds.max_ns.saturating_add(PAD_NS);
    Some(format!(
        " AND timestamp >= fromUnixTimestamp64Nano({lo}) AND timestamp <= fromUnixTimestamp64Nano({hi})"
    ))
}

/// Spans of one trace, earliest first, one row past the cap so truncation is detectable.
/// `escaped_tenant` must already be escaped; the trace id is bound as `?`.
pub(crate) fn trace_spans_sql(escaped_tenant: &str, time_bound: &str) -> String {
    format!(
        "SELECT ?fields FROM spans WHERE tenant_id = '{escaped_tenant}' AND trace_id = ?{time_bound} \
         ORDER BY timestamp ASC LIMIT {}",
        MAX_TRACE_SPANS + 1
    )
}

impl TelemetryRead for clickhouse::Client {
    async fn span_counts(
        &self,
        tenant_id: &str,
        req: &CountQueryRequest,
        interval: &str,
    ) -> anyhow::Result<Vec<CountBucket>> {
        let escaped_tenant = crate::query_builder::escape_string_literal(tenant_id);
        let clauses = build_where_clause_with_search(
            &req.filters,
            &req.time_range.from,
            &req.time_range.to,
            req.search.as_deref(),
        )
        .with_prewhere_prefix(&format!("tenant_id = '{escaped_tenant}'"));

        let interval_fn = timeseries_interval_fn(interval);

        let sql = format!(
            "SELECT toString({interval_fn}) as bucket, count() as count, \
         countIf({ERROR_SPAN}) as error_count \
         FROM spans {} \
         GROUP BY bucket \
         ORDER BY bucket ASC",
            clauses.to_sql(),
        );

        crate::tenant_query(self, &sql, tenant_id)
            .fetch_all::<CountBucket>()
            .await
            .map_err(Into::into)
    }
    async fn span_groups(
        &self,
        tenant_id: &str,
        req: &QueryRequest,
        field: &str,
    ) -> anyhow::Result<Vec<(String, u64)>> {
        let escaped_tenant = crate::query_builder::escape_string_literal(tenant_id);
        let clauses = build_where_clause_with_search(
            &req.filters,
            &req.time_range.from,
            &req.time_range.to,
            req.search.as_deref(),
        )
        .with_prewhere_prefix(&format!("tenant_id = '{escaped_tenant}'"));

        let sql = format!(
            "SELECT toString({}) as group_0, count() as count FROM spans {} \
         GROUP BY group_0 ORDER BY count DESC LIMIT {}",
            resolve_field(field),
            clauses.to_sql(),
            req.limit.min(1000),
        );
        crate::tenant_query(self, &sql, tenant_id)
            .fetch_all::<(String, u64)>()
            .await
            .map_err(Into::into)
    }

    /// Spans of one trace (at most `MAX_TRACE_SPANS + 1`), empty when it doesn't exist.
    /// `trace_id` must already be validated as 32 hex chars.
    async fn trace_rows(&self, tenant_id: &str, trace_id: &str) -> anyhow::Result<Vec<WideEvent>> {
        let escaped_tenant = crate::query_builder::escape_string_literal(tenant_id);

        // spans_by_trace is ORDER BY (tenant_id, trace_id, timestamp), so the bounds are a
        // primary-key lookup and the wide spans fetch then prunes to a handful of granules.
        let bounds = crate::tenant_query(
            self,
            &format!(
                "SELECT min(toUnixTimestamp64Nano(timestamp)) AS min_ns, \
                 max(toUnixTimestamp64Nano(timestamp)) AS max_ns, count() AS cnt \
                 FROM spans_by_trace \
                 PREWHERE tenant_id = '{escaped_tenant}' WHERE trace_id = ?"
            ),
            tenant_id,
        )
        .bind(trace_id)
        .fetch_one::<TraceTimeBounds>()
        .await;

        let time_bound = match &bounds {
            Ok(b) => match trace_time_bound(b) {
                Some(bound) => bound,
                None => return Ok(Vec::new()),
            },
            Err(e) => {
                // MV missing/unhealthy: fall back to the unbounded scan rather than 404ing.
                tracing::warn!(error = %e, signal = "traces", "spans_by_trace bounds lookup failed; falling back to unbounded scan");
                String::new()
            }
        };

        // Single WHERE (no explicit PREWHERE): `trace_id` is served by the `idx_trace_id`
        // bloom filter, which an explicit PREWHERE on tenant/time would defeat.
        // `optimize_move_to_prewhere` still promotes tenant/time to prewhere.
        crate::tenant_query(
            self,
            &trace_spans_sql(&escaped_tenant, &time_bound),
            tenant_id,
        )
        .bind(trace_id)
        .fetch_all::<WideEvent>()
        .await
        .map_err(Into::into)
    }

    async fn profile_series(
        &self,
        tenant: &str,
        q: &ProfileQuery,
    ) -> anyhow::Result<Vec<ProfileSeries>> {
        let sql = "SELECT DISTINCT service_name AS service, service_version AS version, pod, profile_type \
                   FROM profile_samples WHERE tenant_id = ? AND timestamp >= fromUnixTimestamp64Milli(?) \
                   AND timestamp < fromUnixTimestamp64Milli(?) ORDER BY service, version, pod, profile_type LIMIT 2001";
        crate::tenant_query(self, sql, tenant)
            .bind(tenant)
            .bind(q.from)
            .bind(q.to)
            .fetch_all::<ProfileSeries>()
            .await
            .map_err(Into::into)
    }
    async fn profile_stacks(
        &self,
        tenant: &str,
        q: &ProfileQuery,
    ) -> anyhow::Result<Vec<StackResult>> {
        let sql = "SELECT frames, sum(toFloat64(cpu_nanoseconds)) / 1e9 AS cpu_seconds FROM profile_samples FINAL WHERE tenant_id = ? AND timestamp >= fromUnixTimestamp64Milli(?) AND timestamp < fromUnixTimestamp64Milli(?) AND service_name = ? AND profile_type = ? AND (? = '' OR service_version = ?) AND (? = '' OR pod = ?) AND (? = '' OR trace_id = ?) AND (? = '' OR span_id = ?) GROUP BY frames ORDER BY cpu_seconds DESC LIMIT 2001";
        crate::tenant_query(self, sql, tenant)
            .bind(tenant)
            .bind(q.from)
            .bind(q.to)
            .bind(&q.service)
            .bind(&q.profile_type)
            .bind(&q.version)
            .bind(&q.version)
            .bind(&q.pod)
            .bind(&q.pod)
            .bind(q.trace_id.to_lowercase())
            .bind(q.trace_id.to_lowercase())
            .bind(q.span_id.to_lowercase())
            .bind(q.span_id.to_lowercase())
            .fetch_all::<StackResult>()
            .await
            .map_err(Into::into)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unindexed_trace_id_is_not_found_instead_of_scanning_retention() {
        let miss = TraceTimeBounds {
            min_ns: 0,
            max_ns: 0,
            cnt: 0,
        };
        assert_eq!(trace_time_bound(&miss), None);

        let hit = TraceTimeBounds {
            min_ns: 1_000_000_000_000,
            max_ns: 2_000_000_000_000,
            cnt: 3,
        };
        let bound = trace_time_bound(&hit).unwrap();
        assert!(
            bound.contains("fromUnixTimestamp64Nano(700000000000)"),
            "{bound}"
        );
        assert!(
            bound.contains("fromUnixTimestamp64Nano(2300000000000)"),
            "{bound}"
        );
    }

    #[test]
    fn trace_fetch_requests_one_row_beyond_the_cap() {
        let sql = trace_spans_sql("t", "");
        assert!(
            sql.ends_with(&format!("LIMIT {}", MAX_TRACE_SPANS + 1)),
            "{sql}"
        );
    }
}
