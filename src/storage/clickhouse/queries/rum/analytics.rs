//! Web analytics reads: period overview, dimension breakdowns, per-page
//! vitals, the backend endpoints behind a page, and click/scroll heatmaps.

mod batch;
pub use batch::analytics_batch;

use axum::{Extension, Json, extract::State, http::StatusCode, response::IntoResponse};
use clickhouse::Row;
use serde::{Deserialize, Serialize};

use super::sessions::{BOUNCED, PER_SESSION, SessionStats, fetch_session_stats, session_clauses};
use super::{
    RumAppQuery, RumAppVitalRow, RumQueryRequest, RumVitalRow, build_rum_where, query_failed,
};
use crate::models::query::{Filter, FilterOp};
use crate::query_builder::{ERROR_SPAN, QueryClauses, escape_string_literal, sanitize_datetime};
use crate::timestamps::{TimestampExt, parse_rfc3339};
use crate::{AppState, TenantContext};

type ApiError = (StatusCode, String);

fn filter(field: &str, op: FilterOp, value: serde_json::Value) -> Filter {
    Filter {
        field: field.into(),
        op,
        value,
    }
}

#[derive(Serialize)]
struct Period {
    visitors: u64,
    sessions: u64,
    page_views: u64,
    bounce_rate: f64,
    avg_session_duration_ms: f64,
}

impl From<SessionStats> for Period {
    fn from(s: SessionStats) -> Self {
        Period {
            visitors: s.visitors,
            sessions: s.sessions,
            page_views: s.page_views,
            bounce_rate: s.bounce_rate,
            avg_session_duration_ms: s.avg_session_duration_ms,
        }
    }
}

/// The equal-length window that ends where `from..to` starts.
fn previous_window(from: &str, to: &str) -> Result<(String, String), ApiError> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            "time_range must be RFC 3339 with from before to".to_string(),
        )
    };
    let from = parse_rfc3339(from).map_err(|_| invalid())?;
    let to = parse_rfc3339(to).map_err(|_| invalid())?;
    let start = from
        .checked_sub(to - from)
        .filter(|t| t.year() >= 0 && *t < from)
        .ok_or_else(invalid)?;
    Ok((start.to_rfc3339(), from.to_rfc3339()))
}

/// POST /api/v1/rum/analytics/overview — this period against the previous one.
pub async fn analytics_overview(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumAppQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let query = req.scoped();
    let previous = previous_window(&query.time_range.from, &query.time_range.to)?;
    fetch_overview(&state.ch, &tenant.tenant_id, &query, previous)
        .await
        .map(Json)
}

async fn fetch_overview(
    ch: &clickhouse::Client,
    tenant_id: &str,
    query: &RumQueryRequest,
    (prev_from, prev_to): (String, String),
) -> Result<serde_json::Value, ApiError> {
    let (from, to) = (&query.time_range.from, &query.time_range.to);
    let (current, previous) = tokio::try_join!(
        fetch_session_stats(ch, tenant_id, &query.filters, from, to),
        fetch_session_stats(ch, tenant_id, &query.filters, &prev_from, &prev_to),
    )?;
    Ok(serde_json::json!({
        "current": Period::from(current),
        "previous": Period::from(previous),
    }))
}

/// Per-session array of the dimension's values: every viewed path for
/// `path`, a single value otherwise.
fn breakdown_values(dimension: &str) -> Option<&'static str> {
    Some(match dimension {
        "path" => "groupArrayIf(PagePath, EventType = 'pageview')",
        "entry_page" => "[argMinIf(PagePath, Timestamp, EventType = 'pageview')]",
        "exit_page" => "[argMaxIf(PagePath, Timestamp, EventType = 'pageview')]",
        "referrer" => "[argMin(Referrer, Timestamp)]",
        "referrer_domain" => "[domain(argMin(Referrer, Timestamp))]",
        "utm_source" => "[toString(argMin(UtmSource, Timestamp))]",
        "utm_medium" => "[toString(argMin(UtmMedium, Timestamp))]",
        "utm_campaign" => "[argMin(UtmCampaign, Timestamp)]",
        "browser" => "[toString(max(BrowserName))]",
        "os" => "[toString(max(OsName))]",
        "device" => "[toString(max(DeviceType))]",
        "country" => "[toString(max(Country))]",
        "language" => "[toString(max(Language))]",
        _ => return None,
    })
}

/// Visitors, sessions, page views and bounce rate per dimension value. For
/// `path` page views count views of that path; otherwise all page views of
/// the sessions with that value. Page dimensions skip sessions without one.
fn breakdown_sql(clauses: &QueryClauses, dimension: &str, limit: u64) -> Option<String> {
    let values = breakdown_values(dimension)?;
    let page_views = if dimension == "path" {
        "count()"
    } else {
        "sum(pv)"
    };
    let skip_empty = if matches!(dimension, "path" | "entry_page" | "exit_page") {
        "WHERE dim_value != ''"
    } else {
        ""
    };
    Some(format!(
        "SELECT toString(dim_value) AS value, uniqExact(visitor) AS visitors, \
         uniqExact(SessionId) AS sessions, {page_views} AS page_views, \
         uniqExactIf(SessionId, {BOUNCED}) / uniqExact(SessionId) AS bounce_rate \
         FROM ({PER_SESSION}, {values} AS dim_values FROM rum {} GROUP BY SessionId) \
         ARRAY JOIN dim_values AS dim_value {skip_empty} \
         GROUP BY dim_value ORDER BY visitors DESC, value LIMIT {}",
        clauses.to_sql(),
        limit.clamp(1, 500),
    ))
}

#[derive(Debug, Deserialize)]
pub struct BreakdownRequest {
    #[serde(flatten)]
    base: RumAppQuery,
    dimension: String,
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct BreakdownRow {
    value: String,
    visitors: u64,
    sessions: u64,
    page_views: u64,
    bounce_rate: f64,
}

/// POST /api/v1/rum/analytics/breakdown — top values of one dimension.
pub async fn analytics_breakdown(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<BreakdownRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let dimension = req.dimension;
    let query = req.base.scoped();
    let clauses = session_clauses(
        &query.filters,
        &query.time_range.from,
        &query.time_range.to,
        &tenant.tenant_id,
    );
    let sql = breakdown_sql(&clauses, &dimension, query.limit)
        .ok_or((StatusCode::BAD_REQUEST, "unsupported dimension".to_string()))?;
    let rows = crate::tenant_query(&state.ch, &sql, &tenant.tenant_id)
        .fetch_all::<BreakdownRow>()
        .await
        .map_err(query_failed("analytics_breakdown"))?;
    Ok(Json(serde_json::json!({ "rows": rows })))
}

#[derive(Debug, Deserialize)]
pub struct VitalsRequest {
    #[serde(flatten)]
    base: RumAppQuery,
    #[serde(default)]
    group_by: Option<String>,
    #[serde(default)]
    percentile: Option<u8>,
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct VitalPercentileRow {
    #[serde(rename = "PagePath", skip_serializing_if = "String::is_empty")]
    page_path: String,
    #[serde(rename = "VitalName")]
    vital_name: String,
    value: f64,
    samples: u64,
    good_pct: f64,
    needs_improvement_pct: f64,
    poor_pct: f64,
}

/// Web vitals at a percentile, per page when `by_page`.
fn vitals_sql(clauses: &QueryClauses, percentile: u8, by_page: bool, limit: u64) -> String {
    let page = if by_page { "PagePath" } else { "''" };
    let group = if by_page {
        "PagePath, VitalName"
    } else {
        "VitalName"
    };
    format!(
        "SELECT {page} AS page_path, VitalName, \
         quantile({})(VitalValue) AS value, count() AS samples, \
         countIf(VitalRating = 'good') * 100.0 / count() AS good_pct, \
         countIf(VitalRating = 'needs-improvement') * 100.0 / count() AS needs_improvement_pct, \
         countIf(VitalRating = 'poor') * 100.0 / count() AS poor_pct \
         FROM rum {} GROUP BY {group} ORDER BY samples DESC LIMIT {}",
        f64::from(percentile) / 100.0,
        clauses.to_sql(),
        limit.clamp(1, 1000),
    )
}

fn checked_percentile(percentile: Option<u8>) -> Result<u8, ApiError> {
    match percentile.unwrap_or(75) {
        p @ (75 | 90 | 99) => Ok(p),
        _ => Err((
            StatusCode::BAD_REQUEST,
            "percentile must be 75, 90 or 99".into(),
        )),
    }
}

/// POST /api/v1/rum/vitals — web vitals. Without `group_by`/`percentile` this
/// is the p75 rollup read. Grouping by app_name adds AppName to each p75 row
/// for apps with matching web vitals. Page grouping or p90/p99 return value rows.
pub async fn vitals(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<VitalsRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let percentile = checked_percentile(req.percentile)?;
    let query = req.base.scoped();
    let tenant_id = &tenant.tenant_id;
    let by_page = match req.group_by.as_deref() {
        None => false,
        Some("page_path") => true,
        Some("app_name") => {
            if percentile != 75 {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "app_name grouping requires p75".into(),
                ));
            }
            let rows = state
                .rum_rollups
                .fetch_all::<RumAppVitalRow>(
                    crate::rum_rollup::Kind::AppVitals,
                    &query,
                    tenant_id,
                    &state.ch,
                )
                .await
                .map_err(query_failed("vitals"))?;
            return Ok(Json(
                serde_json::json!({ "vitals": rows, "percentile": 75 }),
            ));
        }
        Some(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                "group_by must be page_path or app_name".into(),
            ));
        }
    };
    if percentile == 75 && !by_page {
        let rows = state
            .rum_rollups
            .fetch_all::<RumVitalRow>(
                crate::rum_rollup::Kind::Vitals,
                &query,
                tenant_id,
                &state.ch,
            )
            .await
            .map_err(query_failed("vitals"))?;
        return Ok(Json(
            serde_json::json!({ "vitals": rows, "percentile": 75 }),
        ));
    }
    let rows = fetch_vitals(&state.ch, tenant_id, &query, percentile, by_page).await?;
    Ok(Json(
        serde_json::json!({ "vitals": rows, "percentile": percentile }),
    ))
}

async fn fetch_vitals(
    ch: &clickhouse::Client,
    tenant_id: &str,
    query: &RumQueryRequest,
    percentile: u8,
    by_page: bool,
) -> Result<Vec<VitalPercentileRow>, ApiError> {
    let mut filters = query.filters.clone();
    filters.push(filter("EventType", FilterOp::Eq, "web_vital".into()));
    let clauses = build_rum_where(
        &filters,
        &query.time_range.from,
        &query.time_range.to,
        tenant_id,
    );
    let sql = vitals_sql(&clauses, percentile, by_page, query.limit);
    crate::tenant_query(ch, &sql, tenant_id)
        .fetch_all::<VitalPercentileRow>()
        .await
        .map_err(query_failed("vitals"))
}

#[derive(Debug, Deserialize)]
pub struct PageRequest {
    #[serde(flatten)]
    base: RumAppQuery,
    page_path: String,
    #[serde(default)]
    viewport_min: Option<u32>,
    #[serde(default)]
    viewport_max: Option<u32>,
}

impl PageRequest {
    /// The request's filters for one page and the given event types.
    fn page_filters(&self, event_types: &[&str]) -> Result<Vec<Filter>, ApiError> {
        if self.page_path.is_empty() {
            return Err((StatusCode::BAD_REQUEST, "page_path is required".into()));
        }
        let mut filters = self.base.query.filters.clone();
        if !self.base.app_name.is_empty() {
            filters.push(filter(
                "AppName",
                FilterOp::Eq,
                self.base.app_name.clone().into(),
            ));
        }
        filters.push(filter(
            "PagePath",
            FilterOp::Eq,
            self.page_path.clone().into(),
        ));
        filters.push(filter(
            "EventType",
            FilterOp::In,
            serde_json::json!(event_types),
        ));
        Ok(filters)
    }
}

/// Backend SERVER spans of the traces started by the page's fetch/XHR
/// calls. The synthetic browser span is a CLIENT span, so it is excluded.
fn page_backend_sql(rum: &QueryClauses, tenant: &str, from: &str, to: &str) -> String {
    format!(
        "SELECT toString(service_name) AS service, toString(span_name) AS name, count() AS count, \
         quantile(0.75)(duration_ns) / 1e6 AS p75_ms, countIf{ERROR_SPAN} / count() AS error_rate \
         FROM spans WHERE tenant_id = '{}' \
         AND timestamp >= parseDateTimeBestEffort('{}') - INTERVAL 1 MINUTE \
         AND timestamp <= parseDateTimeBestEffort('{}') + INTERVAL 5 MINUTE \
         AND kind IN ('SPAN_KIND_SERVER', 'SERVER') \
         AND trace_id IN (SELECT TraceId FROM rum {}) \
         GROUP BY service, name ORDER BY count DESC LIMIT 50",
        escape_string_literal(tenant),
        sanitize_datetime(from),
        sanitize_datetime(to),
        rum.to_sql(),
    )
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct EndpointRow {
    service: String,
    name: String,
    count: u64,
    p75_ms: f64,
    error_rate: f64,
}

/// POST /api/v1/rum/page-backend — the backend endpoints behind a page.
pub async fn page_backend(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<PageRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let mut filters = req.page_filters(&["resource"])?;
    filters.push(filter("TraceId", FilterOp::Ne, "".into()));
    let range = &req.base.query.time_range;
    let tenant_id = &tenant.tenant_id;
    let rum = build_rum_where(&filters, &range.from, &range.to, tenant_id);
    let sql = page_backend_sql(&rum, tenant_id, &range.from, &range.to);
    let endpoints = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<EndpointRow>()
        .await
        .map_err(query_failed("page_backend"))?;
    Ok(Json(serde_json::json!({ "endpoints": endpoints })))
}

/// Click positions bucketed to 0.01 of the viewport width and 10 px, counted
/// per source event type.
fn heatmap_clicks_sql(clauses: &QueryClauses) -> String {
    format!(
        "SELECT round(JSONExtractFloat(Attributes, 'x_pct'), 2) AS x_pct, \
         toInt64(floor(JSONExtractFloat(Attributes, 'y_px') / 10) * 10) AS y_px, \
         JSONExtractBool(Attributes, 'fixed') AS fixed, \
         countIf(EventType = 'heatmap') AS heatmap_clicks, \
         countIf(EventType = 'interaction') AS interaction_clicks, \
         countIf(EventType = 'frustration' AND InteractionType = 'rage_click') AS rage_clicks \
         FROM rum {} GROUP BY x_pct, y_px, fixed \
         ORDER BY heatmap_clicks + interaction_clicks + rage_clicks DESC LIMIT 20000",
        clauses
            .with_where_extra("JSONHas(Attributes, 'x_pct')")
            .to_sql()
    )
}

/// Sessions whose deepest scroll on the page reached each 10% step.
fn heatmap_scroll_sql(clauses: &QueryClauses) -> String {
    format!(
        "SELECT toUInt32(depth) AS depth_pct, countIf(max_scroll >= depth) AS sessions \
         FROM (SELECT SessionId, \
               max(least(100, greatest(0, JSONExtractFloat(Attributes, 'max_scroll_pct')))) AS max_scroll \
               FROM rum {} GROUP BY SessionId) \
         ARRAY JOIN range(0, 101, 10) AS depth GROUP BY depth ORDER BY depth",
        clauses.to_sql()
    )
}

#[derive(Debug, Row, Deserialize)]
struct ClickRow {
    x_pct: f64,
    y_px: i64,
    fixed: bool,
    heatmap_clicks: u64,
    interaction_clicks: u64,
    rage_clicks: u64,
}

#[derive(Debug, Serialize)]
struct ClickPoint {
    x_pct: f64,
    y_px: i64,
    count: u64,
    fixed: bool,
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct ScrollRow {
    depth_pct: u32,
    sessions: u64,
}

/// Heatmap events are every click when `trackHeatmaps` is on; otherwise fall
/// back to the interaction clicks that carry coordinates. Never both, which
/// would count interactive clicks twice.
fn click_points(rows: &[ClickRow]) -> (Vec<ClickPoint>, Vec<ClickPoint>) {
    let use_heatmap = rows.iter().any(|r| r.heatmap_clicks > 0);
    let points = |count: fn(&ClickRow) -> u64| {
        rows.iter()
            .filter(|r| count(r) > 0)
            .map(|r| ClickPoint {
                x_pct: r.x_pct,
                y_px: r.y_px,
                count: count(r),
                fixed: r.fixed,
            })
            .collect::<Vec<_>>()
    };
    let clicks = if use_heatmap {
        points(|r| r.heatmap_clicks)
    } else {
        points(|r| r.interaction_clicks)
    };
    (clicks, points(|r| r.rage_clicks))
}

/// POST /api/v1/rum/heatmap — clicks, rage clicks and scroll depth of a page.
pub async fn heatmap(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<PageRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let range = &req.base.query.time_range;
    let tenant_id = &tenant.tenant_id;
    let viewport = |column: &str| {
        let mut conditions = Vec::new();
        if let Some(min) = req.viewport_min {
            conditions.push(format!("{column} >= {min}"));
        }
        if let Some(max) = req.viewport_max {
            conditions.push(format!("{column} <= {max}"));
        }
        conditions
    };
    let mut clicks = build_rum_where(
        &req.page_filters(&["heatmap", "interaction", "frustration"])?,
        &range.from,
        &range.to,
        tenant_id,
    );
    for condition in viewport("JSONExtractUInt(Attributes, 'vw')") {
        clicks = clicks.with_where_extra(&condition);
    }
    let mut scroll = build_rum_where(
        &req.page_filters(&["pageleave"])?,
        &range.from,
        &range.to,
        tenant_id,
    );
    for condition in viewport("ViewportWidth") {
        scroll = scroll.with_where_extra(&condition);
    }
    let (click_rows, scroll_rows) = tokio::try_join!(
        crate::tenant_query(&state.ch, &heatmap_clicks_sql(&clicks), tenant_id)
            .fetch_all::<ClickRow>(),
        crate::tenant_query(&state.ch, &heatmap_scroll_sql(&scroll), tenant_id)
            .fetch_all::<ScrollRow>(),
    )
    .map_err(query_failed("heatmap"))?;
    let (clicks, rage_clicks) = click_points(&click_rows);
    Ok(Json(serde_json::json!({
        "clicks": clicks,
        "scroll": scroll_rows,
        "rage_clicks": rage_clicks,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clauses() -> QueryClauses {
        session_clauses(&[], "2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z", "t1")
    }

    #[test]
    fn previous_window_has_the_same_length() {
        let (from, to) = previous_window("2026-12-08T00:00:00Z", "2026-12-15T00:00:00Z").unwrap();
        assert_eq!(
            (from.as_str(), to.as_str()),
            ("2026-12-01T00:00:00+00:00", "2026-12-08T00:00:00+00:00")
        );
        assert!(previous_window("2026-12-08T00:00:00Z", "2026-12-08T00:00:00Z").is_err());
        assert!(previous_window("yesterday", "2026-12-08T00:00:00Z").is_err());
    }

    #[test]
    fn breakdowns_accept_only_known_dimensions() {
        for dimension in [
            "path",
            "entry_page",
            "exit_page",
            "referrer",
            "referrer_domain",
            "utm_source",
            "utm_medium",
            "utm_campaign",
            "browser",
            "os",
            "device",
            "country",
            "language",
        ] {
            let sql = breakdown_sql(&clauses(), dimension, 10).unwrap();
            assert!(sql.contains("ARRAY JOIN dim_values AS dim_value"), "{sql}");
            assert!(!sql.contains('?'), "{sql}");
        }
        assert!(breakdown_sql(&clauses(), "UserId", 10).is_none());
        assert!(breakdown_sql(&clauses(), "x'); DROP", 10).is_none());
        let path = breakdown_sql(&clauses(), "path", 5000).unwrap();
        assert!(path.contains("count() AS page_views") && path.contains("WHERE dim_value != ''"));
        assert!(path.ends_with("LIMIT 500"));
        let country = breakdown_sql(&clauses(), "country", 10).unwrap();
        assert!(country.contains("sum(pv) AS page_views") && !country.contains("dim_value != ''"));
    }

    #[test]
    fn vitals_use_the_requested_percentile_and_grouping() {
        let sql = vitals_sql(&clauses(), 90, true, 100);
        assert!(sql.contains("quantile(0.9)(VitalValue)"), "{sql}");
        assert!(sql.contains("GROUP BY PagePath, VitalName"), "{sql}");
        let flat = vitals_sql(&clauses(), 99, false, 100);
        assert!(flat.contains("'' AS page_path") && flat.contains("quantile(0.99)"));
    }

    #[test]
    fn page_reads_require_a_page_and_scope_event_types() {
        let req: PageRequest = serde_json::from_value(serde_json::json!({
            "app_name": "web", "page_path": "/cart",
            "time_range": {"from": "2026-12-01T00:00:00Z", "to": "2026-12-02T00:00:00Z"},
        }))
        .unwrap();
        let filters = req.page_filters(&["resource"]).unwrap();
        let rum = build_rum_where(
            &filters,
            "2026-12-01T00:00:00Z",
            "2026-12-02T00:00:00Z",
            "t1",
        );
        let sql = page_backend_sql(&rum, "t1", "2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z");
        assert!(
            sql.contains("PagePath = '/cart'") && sql.contains("EventType IN ('resource')"),
            "{sql}"
        );
        assert!(
            sql.contains("kind IN ('SPAN_KIND_SERVER', 'SERVER')"),
            "{sql}"
        );
        assert!(
            sql.contains("countIf(status IN ('STATUS_CODE_ERROR', 'ERROR')"),
            "{sql}"
        );
        let missing: PageRequest = serde_json::from_value(serde_json::json!({
            "page_path": "",
            "time_range": {"from": "2026-12-01T00:00:00Z", "to": "2026-12-02T00:00:00Z"},
        }))
        .unwrap();
        assert!(missing.page_filters(&["resource"]).is_err());
    }

    #[test]
    fn heatmap_buckets_and_prefers_heatmap_events() {
        let sql = heatmap_clicks_sql(&clauses());
        assert!(sql.contains("round(JSONExtractFloat(Attributes, 'x_pct'), 2) AS x_pct"));
        assert!(sql.contains("floor(JSONExtractFloat(Attributes, 'y_px') / 10) * 10"));
        assert!(sql.contains("JSONHas(Attributes, 'x_pct')"));
        assert!(heatmap_scroll_sql(&clauses()).contains("range(0, 101, 10)"));
        let row = |heatmap, interaction, rage| ClickRow {
            x_pct: 0.5,
            y_px: 120,
            fixed: false,
            heatmap_clicks: heatmap,
            interaction_clicks: interaction,
            rage_clicks: rage,
        };
        let (clicks, rage) = click_points(&[row(2, 1, 0), row(0, 3, 1)]);
        assert_eq!(clicks.iter().map(|c| c.count).collect::<Vec<_>>(), [2]);
        assert_eq!(rage.len(), 1);
        let (clicks, _) = click_points(&[row(0, 1, 0), row(0, 3, 0)]);
        assert_eq!(clicks.iter().map(|c| c.count).collect::<Vec<_>>(), [1, 3]);
    }
}
