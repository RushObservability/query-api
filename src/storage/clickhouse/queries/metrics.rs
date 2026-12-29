use crate::timestamps::parse_rfc3339;
use axum::{
    Extension, Form, Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
};
use dashmap::DashMap;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use crate::AppState;
use crate::TenantContext;
use crate::models::metrics::*;
use crate::promql;

/// Short-TTL cache for Prometheus metadata endpoints (/labels, /label/{name}/values).
/// Grafana variable refresh hammers these with the same expressions; each miss costs
/// two 1h table scans. Keys embed the tenant_id so entries never cross tenants.
/// Keys are (endpoint, tenant, label, match) tuples, not joined strings, so a
/// tenant name or label containing a separator cannot collide with another key.
type PromMetaKey = (&'static str, String, String, String);
static PROM_META_CACHE: LazyLock<DashMap<PromMetaKey, (Vec<String>, Instant)>> =
    LazyLock::new(DashMap::new);
const PROM_META_TTL: Duration = Duration::from_secs(60);
const PROM_META_CACHE_MAX: usize = 10_000;

fn prom_meta_cache_get(key: &PromMetaKey) -> Option<Vec<String>> {
    PROM_META_CACHE
        .get(key)
        .filter(|e| e.1.elapsed() < PROM_META_TTL)
        .map(|e| e.0.clone())
}

fn prom_meta_cache_put(key: PromMetaKey, values: Vec<String>) {
    if PROM_META_CACHE.len() > PROM_META_CACHE_MAX {
        // Evict only expired entries first — clear() would also wipe hot entries
        // (keys embed client-controllable match exprs, so churn is expected).
        PROM_META_CACHE.retain(|_, v| v.1.elapsed() < PROM_META_TTL);
        if PROM_META_CACHE.len() > PROM_META_CACHE_MAX {
            PROM_META_CACHE.clear(); // backstop: still over cap after pruning
        }
    }
    PROM_META_CACHE.insert(key, (values, Instant::now()));
}

fn labels_cache_key(tenant: &str, match_expr: Option<&str>) -> PromMetaKey {
    (
        "labels",
        tenant.to_string(),
        String::new(),
        match_expr.unwrap_or("").to_string(),
    )
}

fn values_cache_key(tenant: &str, label: &str, match_expr: Option<&str>) -> PromMetaKey {
    (
        "values",
        tenant.to_string(),
        label.to_string(),
        match_expr.unwrap_or("").to_string(),
    )
}

// ═══ Prometheus-compatible API endpoints ═══

// ── /api/v1/query — instant query ──

#[derive(Debug, Deserialize)]
pub struct InstantQueryParams {
    pub query: String,
    pub time: Option<String>,
}

pub async fn prom_query(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<InstantQueryParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    prom_query_inner(state, params, &tenant.tenant_id).await
}

pub async fn prom_query_post(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Form(params): Form<InstantQueryParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    prom_query_inner(state, params, &tenant.tenant_id).await
}

async fn prom_query_inner(
    state: AppState,
    params: InstantQueryParams,
    tenant_id: &str,
) -> Result<Json<PromResponse<VectorData>>, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("promql_instant", "metrics");
    let start = std::time::Instant::now();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let eval_time = params
        .time
        .as_ref()
        .and_then(|t| t.parse::<f64>().ok())
        .unwrap_or(now);

    let query_len = params.query.chars().count();
    let series =
        promql::evaluate_instant_query(&state.ch, &params.query, eval_time, 300.0, tenant_id)
            .await
            .map_err(|e| {
                // Additive self-metric; never fails the request.
                state.self_metrics.record_query_and_search(
                    "promql_instant",
                    "metrics",
                    Some(query_len),
                    0,
                    start.elapsed().as_millis() as u64,
                    false,
                );
                (StatusCode::BAD_REQUEST, format!("PromQL error: {e}"))
            })?;

    // Return the latest value from each series
    let result: Vec<VectorResult> = series
        .iter()
        .filter_map(|ts| {
            ts.samples.last().map(|(t, v)| VectorResult {
                metric: ts.labels.clone(),
                value: (*t, format_value(*v)),
            })
        })
        .collect();

    // Only track usage if the query actually returned data
    if !result.is_empty() {
        let metric_names = crate::usage_tracker::extract_metrics_from_query(&params.query);
        for name in metric_names {
            state.usage.track(crate::usage_tracker::UsageEvent {
                tenant_id: tenant_id.to_string(),
                signal_name: name,
                signal_type: "metric".to_string(),
                source: "prom_api".to_string(),
                query_stats: None,
            });
        }
    }

    tracing::info!(
        signal = "metrics",
        tenant_id = %tenant_id,
        query = "promql",
        promql = %params.query,
        series_count = result.len(),
        duration_ms = start.elapsed().as_millis() as u64,
        "promql instant query completed"
    );

    // Self-metric: count of result series (one VectorResult per time series), not datapoints.
    state.self_metrics.record_query_and_search(
        "promql_instant",
        "metrics",
        Some(query_len),
        result.len() as u64,
        start.elapsed().as_millis() as u64,
        true,
    );

    Ok(Json(PromResponse {
        status: "success",
        data: VectorData {
            result_type: "vector",
            result,
        },
    }))
}

// ── /api/v1/query_range — range query ──

#[derive(Debug, Deserialize)]
pub struct RangeQueryParams {
    pub query: String,
    pub start: String,
    pub end: String,
    pub step: Option<String>,
}

pub async fn prom_query_range(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<RangeQueryParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    prom_query_range_inner(state, params, &tenant.tenant_id).await
}

pub async fn prom_query_range_post(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Form(params): Form<RangeQueryParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    prom_query_range_inner(state, params, &tenant.tenant_id).await
}

async fn prom_query_range_inner(
    state: AppState,
    params: RangeQueryParams,
    tenant_id: &str,
) -> Result<Json<PromResponse<MatrixData>>, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("promql_range", "metrics");
    let query_start = std::time::Instant::now();
    let start = parse_timestamp(&params.start)?;
    let end = parse_timestamp(&params.end)?;
    let step = params
        .step
        .as_deref()
        .map(parse_step)
        .transpose()
        .map_err(|error| (StatusCode::BAD_REQUEST, error))?
        .unwrap_or(15.0);

    let query_len = params.query.chars().count();
    let series =
        promql::evaluate_range_query(&state.ch, &params.query, start, end, step, tenant_id)
            .await
            .map_err(|e| {
                // Additive self-metric; never fails the request.
                state.self_metrics.record_query_and_search(
                    "promql_range",
                    "metrics",
                    Some(query_len),
                    0,
                    query_start.elapsed().as_millis() as u64,
                    false,
                );
                (StatusCode::BAD_REQUEST, format!("PromQL error: {e}"))
            })?;

    let result: Vec<MatrixResult> = series
        .into_iter()
        .map(|ts| MatrixResult {
            metric: ts.labels,
            values: ts
                .samples
                .iter()
                .map(|(t, v)| (*t, format_value(*v)))
                .collect(),
        })
        .collect();

    // Only track usage if the query actually returned data
    if !result.is_empty() {
        let metric_names = crate::usage_tracker::extract_metrics_from_query(&params.query);
        for name in metric_names {
            state.usage.track(crate::usage_tracker::UsageEvent {
                tenant_id: tenant_id.to_string(),
                signal_name: name,
                signal_type: "metric".to_string(),
                source: "prom_api".to_string(),
                query_stats: None,
            });
        }
    }

    tracing::info!(
        signal = "metrics",
        tenant_id = %tenant_id,
        query = "promql_range",
        promql = %params.query,
        series_count = result.len(),
        duration_ms = query_start.elapsed().as_millis() as u64,
        "promql range query completed"
    );

    // Self-metric: count of result series (one MatrixResult per time series), not datapoints.
    state.self_metrics.record_query_and_search(
        "promql_range",
        "metrics",
        Some(query_len),
        result.len() as u64,
        query_start.elapsed().as_millis() as u64,
        true,
    );

    Ok(Json(PromResponse {
        status: "success",
        data: MatrixData {
            result_type: "matrix",
            result,
        },
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricPreviews {
    pub names: Vec<String>,
    pub time_range: crate::models::query::TimeRange,
}

impl MetricPreviews {
    fn validate(&self) -> Result<(i64, i64), (StatusCode, String)> {
        if !(1..=24).contains(&self.names.len())
            || self.names.iter().any(|name| {
                name.trim().is_empty() || name.len() > 512 || name.chars().any(char::is_control)
            })
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "provide 1 to 24 metric names of up to 512 bytes each".into(),
            ));
        }
        let max_secs = crate::query_governor::active_budget().map_or(30 * 86400, |budget| {
            budget.max_time_range_secs.min(30 * 86400)
        });
        let range = crate::query_governor::ValidatedTimeRange::parse(
            &self.time_range.from,
            &self.time_range.to,
            max_secs,
        )
        .map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                "invalid preview time range".to_string(),
            )
        })?;
        Ok((range.from.unix_timestamp(), range.to.unix_timestamp()))
    }
}

/// POST /api/v1/query/metric-previews. One name-keyed sparkline per card,
/// with an empty array for a metric with no samples in this window.
pub async fn metric_previews(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(params): Json<MetricPreviews>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let (start, end) = params.validate()?;
    let _guard = state.self_metrics.query_guard("metric_previews", "metrics");
    let started = Instant::now();
    let series =
        promql::eval::metric_previews(&state.ch, &tenant.tenant_id, &params.names, start, end)
            .await;
    state.self_metrics.record_query_and_search(
        "metric_previews",
        "metrics",
        None,
        series.as_ref().map_or(0, |s| s.len() as u64),
        started.elapsed().as_millis() as u64,
        series.is_ok(),
    );
    let mut previews: BTreeMap<_, Vec<(f64, String)>> = params
        .names
        .into_iter()
        .map(|name| (name, Vec::new()))
        .collect();
    for ts in series.map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "metric previews unavailable".to_string(),
        )
    })? {
        let name = &ts.labels["__name__"];
        if !ts.samples.is_empty() {
            state.usage.track(crate::usage_tracker::UsageEvent {
                tenant_id: tenant.tenant_id.clone(),
                signal_name: name.clone(),
                signal_type: "metric".into(),
                source: "prom_api".into(),
                query_stats: None,
            });
        }
        previews.insert(
            name.clone(),
            ts.samples
                .into_iter()
                .map(|(t, v)| (t, format_value(v)))
                .collect(),
        );
    }
    Ok(Json(serde_json::json!({ "previews": previews })))
}

// ── /api/v1/series — series discovery ──

#[derive(Debug, Deserialize)]
pub struct SeriesParams {
    #[serde(rename = "match[]")]
    pub match_exprs: Option<Vec<String>>,
    pub start: Option<String>,
    pub end: Option<String>,
}

pub async fn prom_series(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<SeriesParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    prom_series_inner(state, params, &tenant.tenant_id).await
}

pub async fn prom_series_post(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Form(params): Form<SeriesParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    prom_series_inner(state, params, &tenant.tenant_id).await
}

async fn prom_series_inner(
    state: AppState,
    params: SeriesParams,
    tenant_id: &str,
) -> Result<Json<PromResponse<Vec<BTreeMap<String, String>>>>, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("promql_series", "metrics");
    let start = std::time::Instant::now();
    let match_exprs = params.match_exprs.unwrap_or_default();
    if match_exprs.is_empty() {
        state.self_metrics.record_query(
            "promql_series",
            "metrics",
            0,
            start.elapsed().as_millis() as u64,
            true,
        );
        return Ok(Json(PromResponse {
            status: "success",
            data: Vec::<BTreeMap<String, String>>::new(),
        }));
    }

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let start_secs = params
        .start
        .as_ref()
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(now_secs - 3600.0);
    let end_secs = params
        .end
        .as_ref()
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(now_secs);

    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let mut all_series = Vec::new();

    for expr_str in &match_exprs {
        // Parse with promql-parser and extract the VectorSelector
        let expr = match promql_parser::parser::parse(expr_str) {
            Ok(e) => e,
            Err(_) => continue,
        };

        let vs = match &expr {
            promql_parser::parser::Expr::VectorSelector(vs) => vs,
            _ => continue,
        };

        let mut where_parts = vec![
            format!("tenant_id = '{escaped_tenant}'"),
            format!("TimeUnix >= toDateTime64({}, 9)", start_secs as i64),
            format!("TimeUnix <= toDateTime64({}, 9)", end_secs as i64),
        ];
        if let Some(name) = &vs.name {
            if !name.is_empty() {
                where_parts.push(format!(
                    "MetricName = '{}'",
                    crate::query_builder::escape_string_literal(&name)
                ));
            }
        }
        // Add matchers (skip __name__ since we handle it via vs.name)
        let non_name_matchers: Vec<_> = vs
            .matchers
            .matchers
            .iter()
            .filter(|m| m.name != "__name__")
            .cloned()
            .collect();
        where_parts.extend(promql::matchers_to_sql(&non_name_matchers));

        let where_clause = where_parts.join(" AND ");

        // Query gauge and sum tables concurrently — one of them is almost always
        // empty for a given metric, so serializing the two round-trips just added
        // latency.
        let make_sql = |table: &str| {
            format!(
                "SELECT DISTINCT MetricName, ServiceName, Attributes \
                 FROM {table} \
                 WHERE {where_clause} \
                 LIMIT 1000"
            )
        };
        let (gauge_sql, sum_sql) = (make_sql("metrics_gauge"), make_sql("metrics_sum"));
        let (gauge_rows, sum_rows) = tokio::join!(
            crate::tenant_query(&state.ch, &gauge_sql, tenant_id).fetch_all::<SeriesRow>(),
            crate::tenant_query(&state.ch, &sum_sql, tenant_id).fetch_all::<SeriesRow>(),
        );

        for row in gauge_rows
            .unwrap_or_default()
            .into_iter()
            .chain(sum_rows.unwrap_or_default())
        {
            let labels =
                promql::build_label_set(&row.metric_name, &row.service_name, &row.attributes);
            all_series.push(labels);
        }
    }

    // Deduplicate
    all_series.sort();
    all_series.dedup();
    state.self_metrics.record_query(
        "promql_series",
        "metrics",
        all_series.len() as u64,
        start.elapsed().as_millis() as u64,
        true,
    );

    Ok(Json(PromResponse {
        status: "success",
        data: all_series,
    }))
}

// ── /api/v1/labels — label names ──

#[derive(Debug, Deserialize)]
pub struct LabelsParams {
    #[serde(rename = "match[]")]
    pub match_expr: Option<String>,
}

pub async fn prom_labels(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<LabelsParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("promql_metadata", "metrics");
    let start = std::time::Instant::now();
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);

    // 60s TTL cache keyed by (tenant, match expression).
    let cache_key = labels_cache_key(tenant_id, params.match_expr.as_deref());
    if let Some(cached) = prom_meta_cache_get(&cache_key) {
        state.self_metrics.record_query(
            "promql_metadata",
            "metrics",
            cached.len() as u64,
            start.elapsed().as_millis() as u64,
            true,
        );
        return Ok(Json(PromResponse {
            status: "success",
            data: cached,
        }));
    }

    // Return well-known labels plus discovered attribute keys
    let mut labels = vec![
        "__name__".to_string(),
        "service_name".to_string(),
        "job".to_string(),
    ];

    // Build optional metric filter — parse Prometheus match expression
    // e.g. {__name__="http_requests_total"} → MetricName = 'http_requests_total'
    // e.g. {__name__=~"http_.*"} → MetricName LIKE 'http_%'
    let metric_filter = params.match_expr.as_ref().and_then(|m| {
        let trimmed = m.trim().trim_start_matches('{').trim_end_matches('}');
        // Exact match: __name__="value"
        if let Some(val) = trimmed
            .strip_prefix("__name__=\"")
            .and_then(|s| s.strip_suffix('"'))
        {
            let escaped = crate::query_builder::escape_string_literal(&val);
            return Some(format!("AND MetricName = '{escaped}'"));
        }
        // Regex match: __name__=~"value"
        if let Some(val) = trimmed
            .strip_prefix("__name__=~\"")
            .and_then(|s| s.strip_suffix('"'))
        {
            let like = crate::query_builder::escape_string_literal(
                &val.replace(".*", "%").replace('.', "_"),
            );
            return Some(format!("AND MetricName LIKE '{like}'"));
        }
        // Fallback: treat as literal metric name
        if !trimmed.is_empty() {
            let escaped = crate::query_builder::escape_string_literal(&trimmed);
            return Some(format!("AND MetricName = '{escaped}'"));
        }
        None
    });

    // Discover attribute keys from gauge and sum tables, concurrently.
    let make_sql = |table: &str| {
        format!(
            "SELECT DISTINCT arrayJoin(mapKeys(Attributes)) AS name \
             FROM {table} \
             WHERE tenant_id = '{escaped_tenant}' \
             AND TimeUnix >= now() - INTERVAL 1 HOUR \
             {filter} \
             ORDER BY name \
             LIMIT 200",
            filter = metric_filter.as_deref().unwrap_or("")
        )
    };
    let (gauge_sql, sum_sql) = (make_sql("metrics_gauge"), make_sql("metrics_sum"));
    let (gauge_rows, sum_rows) = tokio::join!(
        crate::tenant_query(&state.ch, &gauge_sql, tenant_id).fetch_all::<LabelNameRow>(),
        crate::tenant_query(&state.ch, &sum_sql, tenant_id).fetch_all::<LabelNameRow>(),
    );

    for row in gauge_rows
        .unwrap_or_default()
        .into_iter()
        .chain(sum_rows.unwrap_or_default())
    {
        if !row.name.is_empty() && !labels.contains(&row.name) {
            labels.push(row.name);
        }
    }

    labels.sort();
    labels.dedup();

    prom_meta_cache_put(cache_key, labels.clone());
    state.self_metrics.record_query(
        "promql_metadata",
        "metrics",
        labels.len() as u64,
        start.elapsed().as_millis() as u64,
        true,
    );

    Ok(Json(PromResponse {
        status: "success",
        data: labels,
    }))
}

// ── /api/v1/label/{name}/values — label values ──

pub async fn prom_label_values(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(label_name): Path<String>,
    Query(params): Query<LabelsParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("promql_metadata", "metrics");
    let start = std::time::Instant::now();
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);

    // 60s TTL cache keyed by (tenant, label, match expression).
    let cache_key = values_cache_key(tenant_id, &label_name, params.match_expr.as_deref());
    if let Some(cached) = prom_meta_cache_get(&cache_key) {
        state.self_metrics.record_query(
            "promql_metadata",
            "metrics",
            cached.len() as u64,
            start.elapsed().as_millis() as u64,
            true,
        );
        return Ok(Json(PromResponse {
            status: "success",
            data: cached,
        }));
    }

    let mut values = Vec::new();

    let metric_filter = params.match_expr.as_ref().and_then(|m| {
        let trimmed = m.trim().trim_start_matches('{').trim_end_matches('}');
        if let Some(val) = trimmed
            .strip_prefix("__name__=\"")
            .and_then(|s| s.strip_suffix('"'))
        {
            let escaped = crate::query_builder::escape_string_literal(&val);
            return Some(format!("AND MetricName = '{escaped}'"));
        }
        if let Some(val) = trimmed
            .strip_prefix("__name__=~\"")
            .and_then(|s| s.strip_suffix('"'))
        {
            let like = crate::query_builder::escape_string_literal(
                &val.replace(".*", "%").replace('.', "_"),
            );
            return Some(format!("AND MetricName LIKE '{like}'"));
        }
        if !trimmed.is_empty() {
            let escaped = crate::query_builder::escape_string_literal(&trimmed);
            return Some(format!("AND MetricName = '{escaped}'"));
        }
        None
    });
    let filter = metric_filter.as_deref().unwrap_or("");

    let make_sql = |table: &str| match label_name.as_str() {
        "__name__" => format!(
            "SELECT DISTINCT MetricName AS value FROM {table} \
             WHERE tenant_id = '{escaped_tenant}' \
             AND TimeUnix >= now() - INTERVAL 1 HOUR \
             {filter} \
             ORDER BY value LIMIT 500"
        ),
        "service_name" | "job" => format!(
            "SELECT DISTINCT ServiceName AS value FROM {table} \
             WHERE tenant_id = '{escaped_tenant}' \
             AND TimeUnix >= now() - INTERVAL 1 HOUR \
             {filter} \
             ORDER BY value LIMIT 500"
        ),
        _ => {
            let escaped = crate::query_builder::escape_string_literal(&label_name);
            format!(
                "SELECT DISTINCT Attributes['{escaped}'] AS value FROM {table} \
                 WHERE tenant_id = '{escaped_tenant}' \
                 AND TimeUnix >= now() - INTERVAL 1 HOUR \
                   AND value != '' \
                 {filter} \
                 ORDER BY value LIMIT 500"
            )
        }
    };

    // Query gauge and sum tables concurrently.
    let (gauge_sql, sum_sql) = (make_sql("metrics_gauge"), make_sql("metrics_sum"));
    let (gauge_rows, sum_rows) = tokio::join!(
        crate::tenant_query(&state.ch, &gauge_sql, tenant_id).fetch_all::<LabelValueRow>(),
        crate::tenant_query(&state.ch, &sum_sql, tenant_id).fetch_all::<LabelValueRow>(),
    );

    for row in gauge_rows
        .unwrap_or_default()
        .into_iter()
        .chain(sum_rows.unwrap_or_default())
    {
        if !row.value.is_empty() && !values.contains(&row.value) {
            values.push(row.value);
        }
    }

    values.sort();
    values.dedup();

    prom_meta_cache_put(cache_key, values.clone());
    state.self_metrics.record_query(
        "promql_metadata",
        "metrics",
        values.len() as u64,
        start.elapsed().as_millis() as u64,
        true,
    );

    Ok(Json(PromResponse {
        status: "success",
        data: values,
    }))
}

// ═══ Helpers ═══

fn parse_timestamp(s: &str) -> Result<f64, (StatusCode, String)> {
    let timestamp = s
        .parse::<f64>()
        .map_err(|_| {
            // Try ISO 8601
            parse_rfc3339(s)
                .map(|dt| dt.unix_timestamp() as f64)
                .map_err(|e| {
                    (
                        StatusCode::BAD_REQUEST,
                        format!("invalid timestamp '{s}': {e}"),
                    )
                })
        })
        .or_else(|r| r)?;
    if !timestamp.is_finite() {
        return Err((StatusCode::BAD_REQUEST, "timestamp must be finite".into()));
    }
    Ok(timestamp)
}

fn parse_step(s: &str) -> Result<f64, String> {
    // Try plain number (seconds)
    if let Ok(n) = s.parse::<f64>() {
        return if n.is_finite() && n > 0.0 {
            Ok(n)
        } else {
            Err("step must be finite and greater than zero".into())
        };
    }
    // Try duration string
    let mut total = 0.0;
    let mut num = String::new();
    for c in s.chars() {
        if c.is_ascii_digit() || c == '.' {
            num.push(c);
        } else {
            let n: f64 = num.parse().map_err(|_| "invalid step".to_string())?;
            num.clear();
            total += match c {
                's' => n,
                'm' => n * 60.0,
                'h' => n * 3600.0,
                _ => return Err("invalid step".into()),
            };
        }
    }
    if num.is_empty() && total.is_finite() && total > 0.0 {
        Ok(total)
    } else {
        Err("invalid step".to_string())
    }
}

fn format_value(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            "+Inf".to_string()
        } else {
            "-Inf".to_string()
        }
    } else {
        format!("{v}")
    }
}

// ═══════════════════════════════════════════════════════════════════
// Tests — Tier 3: API param helpers + Prometheus response shape
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    // `use super::*;` re-exports the parent module's `use crate::models::metrics::*;`,
    // so PromResponse/VectorData/MatrixData/etc. are already in scope here.
    use super::*;

    #[test]
    fn metric_preview_batches_and_ranges_are_bounded() {
        let mut request = MetricPreviews {
            names: vec!["http.requests".into(); 24],
            time_range: crate::models::query::TimeRange {
                from: "1".into(),
                to: "61".into(),
            },
        };
        assert_eq!(request.validate().unwrap(), (1, 61));
        request.names.push("another".into());
        assert!(request.validate().is_err());
        for names in [
            vec![],
            vec![" ".into()],
            vec!["bad\nname".into()],
            vec!["x".repeat(513)],
        ] {
            request.names = names;
            assert!(request.validate().is_err());
        }
        request.names = vec!["gauge".into()];
        for to in ["0", "invalid", "2678400"] {
            request.time_range.to = to.into();
            assert!(request.validate().is_err());
        }
    }

    #[test]
    fn prom_meta_cache_keys_do_not_collide_across_tenants() {
        assert_ne!(
            labels_cache_key("x", Some("y|up")),
            labels_cache_key("x|y", Some("up"))
        );
        assert_ne!(
            values_cache_key("x", "y|job", Some("")),
            values_cache_key("x|y", "job", Some(""))
        );
        assert_ne!(values_cache_key("x", "", None), labels_cache_key("x", None));
    }

    // ── parse_step ──

    #[test]
    fn test_parse_step_plain_seconds() {
        assert_eq!(parse_step("15").unwrap(), 15.0);
    }

    #[test]
    fn test_parse_step_durations() {
        assert_eq!(parse_step("1m").unwrap(), 60.0);
        assert_eq!(parse_step("5m").unwrap(), 300.0);
        assert_eq!(parse_step("1h").unwrap(), 3600.0);
        assert_eq!(parse_step("1h30m").unwrap(), 5400.0);
    }

    #[test]
    fn test_parse_step_errors() {
        for value in [
            "",
            "abc",
            "0",
            "-1",
            "NaN",
            "inf",
            "-inf",
            "1e999",
            "0s",
            "-1m",
            "1mgarbage",
            "1m30",
        ] {
            assert!(parse_step(value).is_err(), "accepted {value}");
        }
    }

    // ── parse_timestamp ──

    #[test]
    fn test_parse_timestamp_unix_int() {
        assert_eq!(parse_timestamp("1577836800").unwrap(), 1577836800.0);
    }

    #[test]
    fn test_parse_timestamp_unix_float() {
        assert_eq!(parse_timestamp("1234.5").unwrap(), 1234.5);
    }

    #[test]
    fn test_parse_timestamp_rfc3339() {
        // 2020-01-01T00:00:00Z == 1577836800 unix seconds.
        assert_eq!(
            parse_timestamp("2020-01-01T00:00:00Z").unwrap(),
            1577836800.0
        );
    }

    #[test]
    fn test_parse_timestamp_error() {
        for value in ["garbage", "NaN", "inf", "-inf", "1e999"] {
            assert!(parse_timestamp(value).is_err(), "accepted {value}");
        }
    }

    // ── format_value ──

    #[test]
    fn test_format_value() {
        assert_eq!(format_value(f64::NAN), "NaN");
        assert_eq!(format_value(f64::INFINITY), "+Inf");
        assert_eq!(format_value(f64::NEG_INFINITY), "-Inf");
        assert_eq!(format_value(1.5), "1.5");
        assert_eq!(format_value(166.0), "166");
    }

    // ── Prometheus response shapes ──

    #[test]
    fn test_vector_response_shape() {
        let metric: BTreeMap<String, String> = [("__name__".to_string(), "up".to_string())].into();
        let resp = PromResponse {
            status: "success",
            data: VectorData {
                result_type: "vector",
                result: vec![VectorResult {
                    metric,
                    value: (1000.0, "1.5".into()),
                }],
            },
        };
        let v = serde_json::to_value(&resp).unwrap();
        assert_eq!(v["status"], "success");
        assert_eq!(v["data"]["resultType"], "vector");
        let value = &v["data"]["result"][0]["value"];
        assert!(value.is_array());
        assert_eq!(value[0], 1000.0);
        assert_eq!(value[1], "1.5");
        assert_eq!(v["data"]["result"][0]["metric"]["__name__"], "up");
    }

    #[test]
    fn test_matrix_response_shape() {
        let metric: BTreeMap<String, String> = [("__name__".to_string(), "up".to_string())].into();
        let resp = PromResponse {
            status: "success",
            data: MatrixData {
                result_type: "matrix",
                result: vec![MatrixResult {
                    metric,
                    values: vec![(1000.0, "1.5".into()), (1200.0, "2".into())],
                }],
            },
        };
        let v = serde_json::to_value(&resp).unwrap();
        assert_eq!(v["status"], "success");
        assert_eq!(v["data"]["resultType"], "matrix");
        let values = &v["data"]["result"][0]["values"];
        assert!(values.is_array());
        assert_eq!(values[0][0], 1000.0);
        assert_eq!(values[0][1], "1.5");
        assert_eq!(values[1][0], 1200.0);
        assert_eq!(values[1][1], "2");
        assert_eq!(v["data"]["result"][0]["metric"]["__name__"], "up");
    }
}
