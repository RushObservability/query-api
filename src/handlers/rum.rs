mod cohorts;
pub use cohorts::returning_users;

use crate::timestamps::TimestampExt;
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};

use crate::AppState;
use crate::TenantContext;
use crate::ch_writer::{SpoolBatch, WriteError};
use crate::models::ingest::RumReplayChunk;
use crate::models::query::{Filter, FilterOp, TimeRange};
use crate::models::rum::RumRecord;
use crate::models::trace::WideEvent;
use crate::query_builder::{QueryClauses, format_array_value, format_value, sanitize_datetime};

// ── Field resolver ──

pub(crate) fn resolve_rum_field(field: &str) -> String {
    match field {
        "app_name" | "AppName" => "AppName".to_string(),
        "app_version" | "AppVersion" => "AppVersion".to_string(),
        "environment" | "Environment" => "Environment".to_string(),
        "session_id" | "SessionId" => "SessionId".to_string(),
        "user_id" | "UserId" => "UserId".to_string(),
        "page_url" | "PageUrl" => "PageUrl".to_string(),
        "page_path" | "PagePath" => "PagePath".to_string(),
        "view_name" | "ViewName" => "ViewName".to_string(),
        "referrer" | "Referrer" => "Referrer".to_string(),
        "browser_name" | "BrowserName" => "BrowserName".to_string(),
        "browser_version" | "BrowserVersion" => "BrowserVersion".to_string(),
        "os_name" | "OsName" => "OsName".to_string(),
        "os_version" | "OsVersion" => "OsVersion".to_string(),
        "device_type" | "DeviceType" => "DeviceType".to_string(),
        "event_type" | "EventType" => "EventType".to_string(),
        "event_name" | "EventName" => "EventName".to_string(),
        "vital_name" | "VitalName" => "VitalName".to_string(),
        "vital_rating" | "VitalRating" => "VitalRating".to_string(),
        "error_message" | "ErrorMessage" => "ErrorMessage".to_string(),
        "error_type" | "ErrorType" => "ErrorType".to_string(),
        "interaction_type" | "InteractionType" => "InteractionType".to_string(),
        "trace_id" | "TraceId" => "TraceId".to_string(),
        _ => {
            let escaped = crate::query_builder::escape_string_literal(&field);
            format!("'{escaped}'")
        }
    }
}

/// Build PREWHERE-optimized clauses for rum.
/// PREWHERE: tenant_id + TimestampTime (both in PRIMARY KEY) — evaluated at granule level.
/// WHERE: precise nanosecond Timestamp bounds + column filters.
pub(crate) fn build_rum_where(
    filters: &[Filter],
    from: &str,
    to: &str,
    tenant_id: &str,
) -> QueryClauses {
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let from = sanitize_datetime(from);
    let to = sanitize_datetime(to);
    let scope = format!(
        "tenant_id = '{escaped_tenant}' \
         AND TimestampTime >= toDateTime(parseDateTimeBestEffort('{from}')) \
         AND TimestampTime <= toDateTime(parseDateTimeBestEffort('{to}'))"
    );

    let mut conditions = vec![
        // Precise nanosecond filtering on the full-resolution column
        format!("Timestamp >= parseDateTimeBestEffort('{from}')"),
        format!("Timestamp <= parseDateTimeBestEffort('{to}')"),
    ];

    // A LIKE/substring filter on `ErrorMessage` is backed by the `idx_error_message`
    // tokenbf index, which an explicit PREWHERE on tenant/time would defeat. When such
    // a filter is present, fold the scope into WHERE so the skip index stays usable
    // (optimize_move_to_prewhere re-derives the prewhere). Else keep explicit PREWHERE.
    let mut uses_index_predicate = false;
    for filter in filters {
        let condition = rum_filter_condition(filter);
        if matches!(filter.op, FilterOp::Like | FilterOp::NotLike) {
            uses_index_predicate = true;
        }
        conditions.push(condition);
    }

    if uses_index_predicate {
        let mut all = Vec::with_capacity(conditions.len() + 1);
        all.push(scope);
        all.extend(conditions);
        QueryClauses {
            prewhere: String::new(),
            where_clause: all.join(" AND "),
        }
    } else {
        QueryClauses {
            prewhere: scope,
            where_clause: conditions.join(" AND "),
        }
    }
}

pub(crate) fn rum_filter_condition(filter: &Filter) -> String {
    let field = resolve_rum_field(&filter.field);
    match &filter.op {
        FilterOp::Eq => format!("{field} = {}", format_value(&filter.value)),
        FilterOp::Ne => format!("{field} != {}", format_value(&filter.value)),
        FilterOp::Gt => format!("{field} > {}", format_value(&filter.value)),
        FilterOp::Gte => format!("{field} >= {}", format_value(&filter.value)),
        FilterOp::Lt => format!("{field} < {}", format_value(&filter.value)),
        FilterOp::Lte => format!("{field} <= {}", format_value(&filter.value)),
        FilterOp::Like => format!("{field} LIKE {}", format_value(&filter.value)),
        FilterOp::NotLike => format!("{field} NOT LIKE {}", format_value(&filter.value)),
        FilterOp::In => format!("{field} IN {}", format_array_value(&filter.value)),
        FilterOp::NotIn => format!("{field} NOT IN {}", format_array_value(&filter.value)),
    }
}

// ── Request / response types ──

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct RumIngestPayload {
    pub meta: RumIngestMeta,
    #[serde(deserialize_with = "crate::ingest_limits::capped")]
    pub events: Vec<RumIngestEvent>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct RumIngestMeta {
    pub app_name: String,
    #[serde(default)]
    pub app_version: String,
    #[serde(default)]
    pub environment: String,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub page_url: String,
    #[serde(default)]
    pub page_path: String,
    #[serde(default)]
    pub view_name: String,
    #[serde(default)]
    pub referrer: String,
    #[serde(default)]
    pub browser_name: String,
    #[serde(default)]
    pub browser_version: String,
    #[serde(default)]
    pub os_name: String,
    #[serde(default)]
    pub os_version: String,
    #[serde(default)]
    pub device_type: String,
    #[serde(default)]
    pub screen_width: u16,
    #[serde(default)]
    pub screen_height: u16,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct RumIngestEvent {
    pub event_type: String,
    #[serde(default)]
    pub event_name: String,
    #[serde(default)]
    pub timestamp: Option<i64>,
    #[serde(default)]
    pub vital_name: String,
    #[serde(default)]
    pub vital_value: f64,
    #[serde(default)]
    pub vital_rating: String,
    #[serde(default)]
    pub error_message: String,
    #[serde(default)]
    pub error_stack: String,
    #[serde(default)]
    pub error_type: String,
    #[serde(default)]
    pub interaction_target: String,
    #[serde(default)]
    pub interaction_type: String,
    #[serde(default)]
    pub duration_ms: f64,
    #[serde(default)]
    pub trace_id: String,
    #[serde(default)]
    pub span_id: String,
    #[serde(default)]
    pub attributes: String,
}

#[derive(Debug, serde::Deserialize)]
pub struct RumQueryRequest {
    pub time_range: TimeRange,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default = "default_limit")]
    pub limit: u64,
    #[serde(default)]
    pub offset: u64,
}

fn default_limit() -> u64 {
    100
}

#[derive(Debug, serde::Serialize, clickhouse::Row, serde::Deserialize)]
pub struct RumAppRow {
    #[serde(rename = "AppName")]
    pub app_name: String,
    #[serde(rename = "cnt")]
    pub count: u64,
}

#[derive(Debug, serde::Serialize, clickhouse::Row, serde::Deserialize)]
pub struct RumVitalRow {
    #[serde(rename = "VitalName")]
    pub vital_name: String,
    pub p75: f64,
    pub good_pct: f64,
    pub needs_improvement_pct: f64,
    pub poor_pct: f64,
}

#[derive(Debug, serde::Serialize, clickhouse::Row, serde::Deserialize)]
pub struct RumPageRow {
    #[serde(rename = "PagePath")]
    pub page_path: String,
    pub views: u64,
    pub unique_sessions: u64,
    pub avg_load_ms: f64,
    pub error_count: u64,
}

#[derive(Debug, serde::Serialize, clickhouse::Row, serde::Deserialize)]
pub struct RumErrorRow {
    #[serde(rename = "ErrorMessage")]
    pub error_message: String,
    #[serde(rename = "ErrorType")]
    pub error_type: String,
    pub count: u64,
    pub affected_sessions: u64,
    pub last_seen: String,
    pub sample_stack: String,
}

#[derive(Debug, serde::Serialize, clickhouse::Row, serde::Deserialize)]
pub struct RumSessionRow {
    #[serde(rename = "SessionId")]
    pub session_id: String,
    #[serde(rename = "UserId")]
    pub user_id: String,
    pub browser: String,
    pub page_count: u64,
    pub error_count: u64,
    pub duration_s: f64,
    pub first_seen: String,
}

// ── Handlers ──

/// POST /api/v1/rum/ingest — SDK sends batched events
///
/// Takes the raw body so the payload size for usage metering is just
/// `body.len()` — previously the deserialized struct was re-serialized with
/// serde_json::to_string solely to count bytes.
/// Whether RUM is enabled (admin toggle in Settings → General). Defaults ON;
/// only an explicit "false" disables it. Gates both RUM ingest endpoints.
pub(super) async fn rum_enabled(state: &AppState) -> bool {
    if let Some(enabled) = cached_rum_enabled(std::time::Instant::now()) {
        return enabled;
    }
    let enabled = state
        .config_db
        .get_setting("rum_enabled")
        .await
        .ok()
        .flatten()
        .map(|v| v != "false")
        .unwrap_or(true);
    *RUM_ENABLED.lock().unwrap_or_else(|e| e.into_inner()) =
        Some((enabled, std::time::Instant::now()));
    enabled
}

/// Checked on every RUM, replay and frontend-telemetry request. A toggle on
/// this replica applies at once; on other replicas within this TTL.
const RUM_ENABLED_TTL: std::time::Duration = std::time::Duration::from_secs(5);
static RUM_ENABLED: std::sync::Mutex<Option<(bool, std::time::Instant)>> =
    std::sync::Mutex::new(None);

fn cached_rum_enabled(now: std::time::Instant) -> Option<bool> {
    RUM_ENABLED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .filter(|(_, at)| now.saturating_duration_since(*at) < RUM_ENABLED_TTL)
        .map(|(enabled, _)| enabled)
}

pub(crate) fn forget_rum_enabled() {
    *RUM_ENABLED.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

#[cfg(test)]
mod rum_enabled_cache_tests {
    use super::*;

    #[test]
    fn meta_copied_into_every_event_is_bounded() {
        let limits = crate::ingest_limits::IngestLimits::for_test(std::sync::Arc::new(
            crate::self_metrics::SelfMetrics::new(),
        ));
        let payload = |page_url: &str| -> RumIngestPayload {
            serde_json::from_value(serde_json::json!({
                "meta": {"app_name": "web", "page_url": page_url},
                "events": vec![serde_json::json!({"event_type": "view"}); 50],
            }))
            .unwrap()
        };
        // 100 bytes x 50 events exceeds the 4096-byte test limit.
        assert_eq!(
            check_meta_fan_out(&limits, &payload(&"u".repeat(100)))
                .unwrap_err()
                .0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        check_meta_fan_out(&limits, &payload("/home")).unwrap();
    }

    #[test]
    fn rows_and_synthetic_spans_are_built_together() {
        let limits = crate::ingest_limits::IngestLimits::for_test(std::sync::Arc::new(
            crate::self_metrics::SelfMetrics::new(),
        ));
        let payload: RumIngestPayload = serde_json::from_value(serde_json::json!({
            "meta": {"app_name": "web", "page_path": "/home"},
            "events": [
                {"event_type": "view", "trace_id": "t1", "span_id": "s1"},
                {"event_type": "click", "trace_id": "t2"},
            ],
        }))
        .unwrap();
        let rows = build_rum_rows(&limits, "tenant-a", &payload).unwrap();
        assert_eq!((rows.events, rows.app_name.as_str()), (2, "web"));
        assert!(rows.rum.iter().all(|r| r.tenant_id == "tenant-a"));
        assert_eq!(rows.spans.len(), 1);
        assert_eq!(rows.spans[0].span_name, "pageview /home");
    }

    #[test]
    fn rum_enabled_is_cached_briefly_and_forgotten_on_toggle() {
        let now = std::time::Instant::now();
        *RUM_ENABLED.lock().unwrap() = Some((false, now));
        assert_eq!(cached_rum_enabled(now + RUM_ENABLED_TTL / 2), Some(false));
        assert_eq!(cached_rum_enabled(now + RUM_ENABLED_TTL), None);
        forget_rum_enabled();
        assert_eq!(cached_rum_enabled(now), None);
    }
}

pub async fn ingest(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if !rum_enabled(&state).await {
        return Err((StatusCode::FORBIDDEN, "RUM ingestion is disabled".into()));
    }
    state.ingest_limits.check_body("rum", &body)?;
    state.ingest_limits.check_decompressed("rum", body.len())?;
    let wire_bytes = body.len();
    let tenant_id = tenant.tenant_id.clone();
    let rows = state
        .ingest_limits
        .spawn_decode("rum", move |limits| {
            let payload: RumIngestPayload = limits
                .decode_capped("rum", || serde_json::from_slice(&body))?
                .map_err(|_| limits.malformed("rum", "invalid RUM payload"))?;
            build_rum_rows(limits, &tenant_id, &payload)
        })
        .await?;
    write_rum_rows(&state, &tenant.tenant_id, rows, wire_bytes).await
}

/// The meta strings are copied into every event's row, and again into the
/// synthetic span of each event with a trace id.
fn check_meta_fan_out(
    limits: &crate::ingest_limits::IngestLimits,
    payload: &RumIngestPayload,
) -> Result<(), (StatusCode, String)> {
    let m = &payload.meta;
    let meta_bytes: usize = [
        &m.app_name,
        &m.app_version,
        &m.environment,
        &m.session_id,
        &m.user_id,
        &m.page_url,
        &m.page_path,
        &m.view_name,
        &m.referrer,
        &m.browser_name,
        &m.browser_version,
        &m.os_name,
        &m.os_version,
        &m.device_type,
    ]
    .iter()
    .map(|s| s.len())
    .sum();
    let traced = payload
        .events
        .iter()
        .filter(|e| !e.trace_id.is_empty() && !e.span_id.is_empty())
        .count();
    limits.check_fan_out(
        "rum",
        &mut 0,
        meta_bytes,
        payload.events.len().saturating_add(traced),
    )
}

/// Shared durable RUM write path after the route-specific credential and payload checks.
pub(super) async fn ingest_events(
    state: AppState,
    tenant: TenantContext,
    payload: RumIngestPayload,
    wire_bytes: usize,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let rows = build_rum_rows(&state.ingest_limits, &tenant.tenant_id, &payload)?;
    write_rum_rows(&state, &tenant.tenant_id, rows, wire_bytes).await
}

/// A RUM payload's rows and the synthetic spans of its events with a trace id.
struct RumRows {
    rum: Vec<RumRecord>,
    spans: Vec<WideEvent>,
    events: usize,
    app_name: String,
}

/// Limit-check a RUM payload and build its rows. Copying the meta into every
/// row is CPU work, so the SDK route runs this on the blocking pool.
fn build_rum_rows(
    limits: &crate::ingest_limits::IngestLimits,
    tenant_id: &str,
    payload: &RumIngestPayload,
) -> Result<RumRows, (StatusCode, String)> {
    limits.check_entities("rum", payload.events.len())?;
    check_meta_fan_out(limits, payload)?;
    let meta = &payload.meta;
    let now_ns = time::OffsetDateTime::now_utc().unix_nanos().unwrap_or(0);

    // Build all rum rows for the durable writer.
    let rum: Vec<RumRecord> = payload
        .events
        .iter()
        .map(|evt| RumRecord {
            tenant_id: tenant_id.to_string(),
            timestamp: evt.timestamp.unwrap_or(now_ns),
            app_name: meta.app_name.clone(),
            app_version: meta.app_version.clone(),
            environment: meta.environment.clone(),
            session_id: meta.session_id.clone(),
            user_id: meta.user_id.clone(),
            page_url: meta.page_url.clone(),
            page_path: meta.page_path.clone(),
            view_name: meta.view_name.clone(),
            referrer: meta.referrer.clone(),
            browser_name: meta.browser_name.clone(),
            browser_version: meta.browser_version.clone(),
            os_name: meta.os_name.clone(),
            os_version: meta.os_version.clone(),
            device_type: meta.device_type.clone(),
            screen_width: meta.screen_width,
            screen_height: meta.screen_height,
            event_type: evt.event_type.clone(),
            event_name: evt.event_name.clone(),
            vital_name: evt.vital_name.clone(),
            vital_value: evt.vital_value,
            vital_rating: evt.vital_rating.clone(),
            error_message: evt.error_message.clone(),
            error_stack: evt.error_stack.clone(),
            error_type: evt.error_type.clone(),
            interaction_target: evt.interaction_target.clone(),
            interaction_type: evt.interaction_type.clone(),
            duration_ms: evt.duration_ms,
            trace_id: evt.trace_id.clone(),
            span_id: evt.span_id.clone(),
            attributes: evt.attributes.clone(),
        })
        .collect();

    // Synthetic spans for RUM events with trace IDs.
    // This allows clicking "View trace" on pageview events in the RUM dashboard.
    let spans: Vec<WideEvent> = payload
        .events
        .iter()
        .filter(|e| !e.trace_id.is_empty() && !e.span_id.is_empty())
        .map(|evt| {
            let ts = evt.timestamp.unwrap_or(now_ns);
            let duration_ns = (evt.duration_ms * 1_000_000.0) as u64;
            let attrs = serde_json::json!({
                "rum.session_id": meta.session_id,
                "rum.event_type": evt.event_type,
                "browser.name": meta.browser_name,
                "browser.version": meta.browser_version,
                "os.name": meta.os_name,
                "os.version": meta.os_version,
                "device.type": meta.device_type,
                "screen.width": meta.screen_width,
                "screen.height": meta.screen_height,
                "referrer": meta.referrer,
            });
            WideEvent {
                tenant_id: tenant_id.to_string(),
                timestamp: ts,
                trace_id: evt.trace_id.clone(),
                span_id: evt.span_id.clone(),
                parent_span_id: String::new(),
                service_name: meta.app_name.clone(),
                span_name: format!("pageview {}", meta.page_path),
                kind: "CLIENT".to_string(),
                status: "OK".to_string(),
                duration_ns,
                http_method: "GET".to_string(),
                http_path: meta.page_path.clone(),
                http_status_code: 200,
                attributes: attrs.to_string(),
                event_names: vec![],
                event_timestamps: vec![],
                event_attributes: vec![],
                link_trace_ids: vec![],
                link_span_ids: vec![],
                // Synthetic RUM spans have no original OTLP resource.
                resource_attributes: "".into(),
            }
        })
        .collect();

    Ok(RumRows {
        rum,
        spans,
        events: payload.events.len(),
        app_name: meta.app_name.clone(),
    })
}

/// Write built RUM rows, then their synthetic spans, and meter the request.
async fn write_rum_rows(
    state: &AppState,
    tenant_id: &str,
    rows: RumRows,
    wire_bytes: usize,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    crate::handlers::ingest_gate::write_gated(state, tenant_id, SpoolBatch::Rum(rows.rum))
        .await
        .map_err(|e| match e {
            WriteError::Backpressure => (
                StatusCode::TOO_MANY_REQUESTS,
                "ingest backpressure: clickhouse unavailable, spool full".to_string(),
            ),
            WriteError::Fatal(s) => crate::api_error::internal_legacy("rum.write", s),
        })?;

    // Insert synthetic spans into spans for RUM events with trace IDs.
    let synthetic_spans = rows.spans.len();
    if synthetic_spans > 0 {
        tracing::debug!(
            signal = "rum",
            tenant_id = %tenant_id,
            synthetic_spans = synthetic_spans,
            "creating synthetic spans in spans"
        );
        if let Err(e) = crate::handlers::ingest_gate::write_gated(
            state,
            tenant_id,
            SpoolBatch::Spans(rows.spans),
        )
        .await
        {
            tracing::error!(error = %e, signal = "rum", handler = "rum_ingest", "synthetic span write failed");
        } else {
            tracing::debug!(
                signal = "rum",
                synthetic_spans = synthetic_spans,
                "synthetic spans committed"
            );
        }
    }

    // Record usage for per-tenant ingest metering — exact wire bytes received.
    state
        .usage_accumulator
        .record(tenant_id, "rum", rows.events as u64, wire_bytes as u64);

    tracing::info!(
        signal = "rum",
        tenant_id = %tenant_id,
        events = rows.events,
        app = %rows.app_name,
        source = "rum_sdk",
        "ingested RUM events"
    );

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({ "accepted": rows.events })),
    ))
}

/// GET /api/v1/rum/apps — list known apps
pub async fn list_apps(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let sql = format!(
        "SELECT AppName, count() as cnt FROM rum \
         PREWHERE tenant_id = '{escaped_tenant}' \
         AND TimestampTime >= now() - INTERVAL 7 DAY \
         GROUP BY AppName ORDER BY cnt DESC"
    );
    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<RumAppRow>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "list_apps", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(serde_json::json!({ "apps": rows })))
}

/// POST /api/v1/rum/query — raw event query
pub async fn query_events(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let clauses = build_rum_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        tenant_id,
    );

    let sql = format!(
        "SELECT tenant_id, Timestamp, AppName, AppVersion, Environment, SessionId, UserId, \
         PageUrl, PagePath, ViewName, Referrer, BrowserName, BrowserVersion, \
         OsName, OsVersion, DeviceType, ScreenWidth, ScreenHeight, \
         EventType, EventName, VitalName, VitalValue, VitalRating, \
         ErrorMessage, ErrorStack, ErrorType, InteractionTarget, InteractionType, \
         DurationMs, TraceId, SpanId, Attributes \
         FROM rum {} \
         ORDER BY Timestamp DESC LIMIT {} OFFSET {}",
        clauses.to_sql(),
        req.limit.min(1000),
        req.offset.min(100_000),
    );

    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<RumRecord>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "query_events", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    // Serialize the typed rows directly — RumRecord's serde rename attributes already
    // produce the exact field names the previous per-row Value conversion emitted, so
    // the intermediate Vec<serde_json::Value> was pure allocation overhead.
    #[derive(serde::Serialize)]
    struct Resp {
        rows: Vec<RumRecord>,
        total: usize,
    }
    let total = rows.len();
    Ok(Json(Resp { rows, total }))
}

/// POST /api/v1/rum/vitals — web vitals aggregation
pub async fn vitals(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let rows = state
        .rum_rollups
        .fetch_all::<RumVitalRow>(crate::rum_rollup::Kind::Vitals, &req, tenant_id, &state.ch)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "vitals", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(serde_json::json!({ "vitals": rows })))
}

/// POST /api/v1/rum/pages — page performance
pub async fn pages(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let rows = state
        .rum_rollups
        .fetch_all::<RumPageRow>(crate::rum_rollup::Kind::Pages, &req, tenant_id, &state.ch)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "pages", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(serde_json::json!({ "pages": rows })))
}

/// POST /api/v1/rum/errors — error groups
pub async fn errors(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let mut filters = req.filters.clone();
    filters.push(Filter {
        field: "EventType".to_string(),
        op: FilterOp::Eq,
        value: serde_json::Value::String("error".to_string()),
    });
    let clauses = build_rum_where(
        &filters,
        &req.time_range.from,
        &req.time_range.to,
        tenant_id,
    );

    let sql = format!(
        "SELECT \
           ErrorMessage, \
           ErrorType, \
           count() as count, \
           uniqExact(SessionId) as affected_sessions, \
           toString(max(Timestamp)) as last_seen, \
           any(ErrorStack) as sample_stack \
         FROM rum \
         {} \
         GROUP BY ErrorMessage, ErrorType \
         ORDER BY count DESC \
         LIMIT {}",
        clauses.to_sql(),
        req.limit.min(100),
    );

    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<RumErrorRow>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "errors", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(serde_json::json!({ "errors": rows })))
}

/// POST /api/v1/rum/sessions — session list
pub async fn sessions(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let clauses = build_rum_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        tenant_id,
    );

    let sql = format!(
        "SELECT \
           SessionId, \
           any(UserId) as UserId, \
           concat(any(BrowserName), ' ', any(BrowserVersion)) as browser, \
           countIf(EventType = 'pageview') as page_count, \
           countIf(EventType = 'error') as error_count, \
           (max(Timestamp) - min(Timestamp)) / 1e9 as duration_s, \
           toString(min(Timestamp)) as first_seen \
         FROM rum \
         {} \
         GROUP BY SessionId \
         ORDER BY first_seen DESC \
         LIMIT {} OFFSET {}",
        clauses.with_where_extra("SessionId != ''").to_sql(),
        req.limit.min(100),
        req.offset.min(100_000),
    );

    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<RumSessionRow>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "sessions", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(serde_json::json!({ "sessions": rows })))
}

/// GET /api/v1/rum/session/{id} — session timeline
pub async fn session_detail(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let escaped_id = crate::query_builder::escape_string_literal(&id);
    let sql = format!(
        "SELECT tenant_id, Timestamp, AppName, AppVersion, Environment, SessionId, UserId, \
         PageUrl, PagePath, ViewName, Referrer, BrowserName, BrowserVersion, \
         OsName, OsVersion, DeviceType, ScreenWidth, ScreenHeight, \
         EventType, EventName, VitalName, VitalValue, VitalRating, \
         ErrorMessage, ErrorStack, ErrorType, InteractionTarget, InteractionType, \
         DurationMs, TraceId, SpanId, Attributes \
         FROM rum \
         WHERE tenant_id = '{escaped_tenant}' AND SessionId = '{escaped_id}' \
         ORDER BY Timestamp ASC \
         LIMIT 1000"
    );

    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<RumRecord>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", handler = "session_detail", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    // Serialize typed rows directly (see query_events) — same JSON shape, no
    // intermediate serde_json::Value per row.
    #[derive(serde::Serialize)]
    struct Resp {
        events: Vec<RumRecord>,
    }
    Ok(Json(Resp { events: rows }))
}

// ── Session Replay ──

#[derive(Debug, serde::Deserialize)]
pub struct ReplayIngestPayload {
    pub session_id: String,
    pub app_name: String,
    pub chunk_idx: u32,
    /// JSON-serialised array of rrweb `eventWithTime` objects
    pub events: serde_json::Value,
}

// ReplayChunkRow is now crate::models::ingest::RumReplayChunk (imported above)

/// GET /api/v1/rum/replay/available/{app_name} — session IDs that have replay data
pub async fn list_replay_sessions(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(app_name): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let escaped_app = crate::query_builder::escape_string_literal(&app_name);
    let sql = replay_sessions_sql(&escaped_tenant, &escaped_app);
    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<ReplaySessionRow>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;
    let ids: Vec<String> = rows.into_iter().map(|r| r.session_id).collect();
    Ok(Json(serde_json::json!({ "session_ids": ids })))
}

/// Most recently recorded replay sessions of an app, over the replay TTL (7 days).
fn replay_sessions_sql(escaped_tenant: &str, escaped_app: &str) -> String {
    format!(
        "SELECT session_id FROM rum_replay \
         WHERE tenant_id = '{escaped_tenant}' AND app_name = '{escaped_app}' \
           AND chunk_ts >= now() - INTERVAL 7 DAY \
         GROUP BY session_id \
         ORDER BY max(chunk_ts) DESC \
         LIMIT 1000"
    )
}

#[derive(Debug, clickhouse::Row, serde::Deserialize)]
struct ReplaySessionRow {
    pub session_id: String,
}

/// POST /api/v1/rum/replay/ingest — SDK sends batched rrweb events
pub async fn ingest_replay(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if !rum_enabled(&state).await {
        return Err((StatusCode::FORBIDDEN, "RUM ingestion is disabled".into()));
    }
    state.ingest_limits.check_body("rum", &body)?;
    state.ingest_limits.check_decompressed("rum", body.len())?;
    let (payload, events_json) = state
        .ingest_limits
        .spawn_decode("rum", move |limits| {
            let payload: ReplayIngestPayload = serde_json::from_slice(&body)
                .map_err(|_| limits.malformed("rum", "invalid RUM replay payload"))?;
            if payload.session_id.is_empty() {
                return Err((StatusCode::BAD_REQUEST, "session_id required".into()));
            }
            let event_count = payload.events.as_array().map(Vec::len).unwrap_or(1);
            limits.check_entities("rum", event_count)?;

            let events_json = serde_json::to_string(&payload.events)
                .map_err(|_| limits.malformed("rum", "invalid RUM replay events"))?;
            Ok((payload, events_json))
        })
        .await?;

    let chunk_ts = time::OffsetDateTime::now_utc().unix_millis();

    let row = RumReplayChunk {
        tenant_id: tenant.tenant_id.clone(),
        session_id: payload.session_id.clone(),
        app_name: payload.app_name.clone(),
        chunk_idx: payload.chunk_idx,
        chunk_ts,
        events_json,
    };

    crate::handlers::ingest_gate::write_gated(
        &state,
        &tenant.tenant_id,
        SpoolBatch::RumReplay(vec![row]),
    )
    .await
    .map_err(|e| match e {
        WriteError::Backpressure => (
            StatusCode::TOO_MANY_REQUESTS,
            "ingest backpressure: clickhouse unavailable, spool full".to_string(),
        ),
        WriteError::Fatal(s) => crate::api_error::internal_legacy("rum.write", s),
    })?;

    Ok(StatusCode::OK)
}

/// GET /api/v1/rum/replay/{session_id} — fetch all chunks for replay player
pub async fn get_replay(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(session_id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let escaped_sid = crate::query_builder::escape_string_literal(&session_id);

    let sql = format!(
        "SELECT events_json \
         FROM rum_replay \
         WHERE tenant_id = '{escaped_tenant}' AND session_id = '{escaped_sid}' \
         ORDER BY chunk_idx ASC \
         LIMIT 500"
    );

    #[derive(clickhouse::Row, serde::Deserialize)]
    struct ReplayEvents {
        events_json: String,
    }
    let query_failed = |e: clickhouse::error::Error| {
        tracing::error!(error = %e, signal = "rum", handler = "get_replay", "query failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "query failed".to_string(),
        )
    };
    let mut cursor = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch::<ReplayEvents>()
        .map_err(query_failed)?;

    // Concatenate all events across chunks in order, streaming chunk by chunk.
    let mut body = String::from(r#"{"events":["#);
    while let Some(chunk) = cursor.next().await.map_err(query_failed)? {
        if !append_replay_events(&mut body, &chunk.events_json, MAX_REPLAY_BYTES) {
            tracing::warn!(
                signal = "rum",
                handler = "get_replay",
                "replay truncated at the response size cap"
            );
            break;
        }
    }
    body.push_str("]}");

    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    ))
}

/// Largest replay response body; chunks past it are left out.
const MAX_REPLAY_BYTES: usize = 64 * 1024 * 1024;

/// Append one chunk's events (a JSON array) to a response `body` that ends inside
/// the `events` array, copying the raw JSON instead of parsing every event. Chunks
/// that are not JSON arrays are skipped. Returns false, leaving `body` unchanged,
/// when the chunk would grow `body` past `max_bytes`.
fn append_replay_events(body: &mut String, events_json: &str, max_bytes: usize) -> bool {
    if serde_json::from_str::<Vec<serde::de::IgnoredAny>>(events_json).is_err() {
        return true;
    }
    let array = events_json.trim();
    let events = array[1..array.len() - 1].trim();
    if events.is_empty() {
        return true;
    }
    if body.len() + 1 + events.len() > max_bytes {
        return false;
    }
    // No JSON value ends in '[', so this is the array's first element.
    if !body.ends_with('[') {
        body.push(',');
    }
    body.push_str(events);
    true
}

#[cfg(test)]
mod replay_tests {
    use super::*;

    #[test]
    fn replay_body_matches_parsed_events_and_stops_at_the_cap() {
        let chunks = [
            // Stored chunks are serde_json output of a Value, so keys are already in Value order.
            r#"[{"data":{"node":[1,2]},"type":2},{"type":3}]"#,
            r#"{"not":"an array"}"#,
            "not json",
            "[]",
            r#"[{"text":"a,b]["}]"#,
        ];
        let mut body = String::from(r#"{"events":["#);
        for chunk in chunks {
            assert!(append_replay_events(&mut body, chunk, usize::MAX));
        }
        let full = body.len();
        assert!(!append_replay_events(&mut body, "[1]", full + 1));
        assert_eq!(body.len(), full);
        body.push_str("]}");

        // What the handler returned when it parsed every event into a Value.
        let mut parsed = Vec::new();
        for chunk in chunks {
            if let Ok(serde_json::Value::Array(events)) = serde_json::from_str(chunk) {
                parsed.extend(events);
            }
        }
        assert_eq!(body, serde_json::json!({ "events": parsed }).to_string());
    }

    #[test]
    fn replay_session_list_is_bounded() {
        let sql = replay_sessions_sql("t", "web");
        assert!(sql.contains("chunk_ts >= now() - INTERVAL 7 DAY"), "{sql}");
        assert!(sql.trim_end().ends_with("LIMIT 1000"), "{sql}");
    }
}
