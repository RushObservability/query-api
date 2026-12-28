mod analytics;
mod cohorts;
mod config;
mod errors;
mod overview;
mod sessions;
mod sourcemap;
mod stack;
pub use analytics::{
    analytics_batch, analytics_breakdown, analytics_overview, heatmap, page_backend, vitals,
};
pub use cohorts::returning_users;
pub use config::{get_config, put_config};
pub use errors::{
    MAX_SOURCEMAP_BODY_BYTES, delete_sourcemap, error_detail, errors, list_sourcemaps,
    set_error_status, upload_sourcemap,
};
pub use overview::app_overview;
pub use sessions::{session_traces, sessions, summary, trace_session};

use crate::timestamps::TimestampExt;
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
};
use std::borrow::Cow;
use std::sync::LazyLock;

use crate::AppState;
use crate::TenantContext;
use crate::ch_writer::{SpoolBatch, WriteError};
use crate::models::ingest::RumReplayChunk;
use crate::models::query::{Filter, FilterOp, TimeRange};
use crate::models::rum::{RUM_RECORD_COLUMNS, RumRecord};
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
        "anonymous_id" | "AnonymousId" => "AnonymousId".to_string(),
        "utm_source" | "UtmSource" => "UtmSource".to_string(),
        "utm_medium" | "UtmMedium" => "UtmMedium".to_string(),
        "utm_campaign" | "UtmCampaign" => "UtmCampaign".to_string(),
        "utm_term" | "UtmTerm" => "UtmTerm".to_string(),
        "utm_content" | "UtmContent" => "UtmContent".to_string(),
        "timezone" | "Timezone" => "Timezone".to_string(),
        "language" | "Language" => "Language".to_string(),
        "viewport_width" | "ViewportWidth" => "ViewportWidth".to_string(),
        "viewport_height" | "ViewportHeight" => "ViewportHeight".to_string(),
        "sdk_version" | "SdkVersion" => "SdkVersion".to_string(),
        "country" | "Country" => "Country".to_string(),
        "error_fingerprint" | "ErrorFingerprint" => "ErrorFingerprint".to_string(),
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
    // Wire format v2; older SDKs omit them.
    #[serde(default)]
    pub anonymous_id: String,
    #[serde(default)]
    pub utm_source: String,
    #[serde(default)]
    pub utm_medium: String,
    #[serde(default)]
    pub utm_campaign: String,
    #[serde(default)]
    pub utm_term: String,
    #[serde(default)]
    pub utm_content: String,
    #[serde(default)]
    pub timezone: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub viewport_width: u16,
    #[serde(default)]
    pub viewport_height: u16,
    #[serde(default)]
    pub sdk_version: String,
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

/// Body of the app-scoped RUM reads: `{app_name?, time_range, filters?, limit?, offset?}`.
#[derive(Debug, serde::Deserialize)]
pub struct RumAppQuery {
    #[serde(default)]
    pub app_name: String,
    #[serde(flatten)]
    pub query: RumQueryRequest,
}

impl RumAppQuery {
    /// The query with `app_name` folded into its filters.
    pub(crate) fn scoped(self) -> RumQueryRequest {
        let mut query = self.query;
        if !self.app_name.is_empty() {
            query.filters.push(Filter {
                field: "AppName".into(),
                op: FilterOp::Eq,
                value: self.app_name.into(),
            });
        }
        query
    }
}

/// Log a failed RUM read and hide the ClickHouse error from the caller.
pub(crate) fn query_failed(
    handler: &'static str,
) -> impl Fn(clickhouse::error::Error) -> (StatusCode, String) {
    move |e| {
        tracing::error!(error = %e, signal = "rum", handler, "query failed");
        (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
    }
}

/// `SessionId IN (...)` predicate for sessions with replay chunks in the tenant.
pub(crate) fn has_replay_sql(escaped_tenant: &str) -> String {
    format!("SessionId IN (SELECT session_id FROM rum_replay WHERE tenant_id = '{escaped_tenant}')")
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
pub(crate) struct RumAppVitalRow {
    #[serde(rename = "AppName")]
    pub app_name: String,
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

// ── Handlers ──

/// POST /api/v1/rum/ingest — SDK sends batched events
///
/// Takes the raw body so the payload size for usage metering is just
/// `body.len()` — previously the deserialized struct was re-serialized with
/// serde_json::to_string solely to count bytes.
/// Whether RUM is enabled (admin toggle in Settings → General). Defaults ON;
/// only an explicit "false" disables it. Gates both RUM ingest endpoints.
pub(crate) async fn rum_enabled(state: &AppState) -> bool {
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
            "meta": {"app_name": "web", "page_path": "/home", "anonymous_id": "a1"},
            "events": [
                {"event_type": "pageview", "trace_id": "t1", "span_id": "s1"},
                {"event_type": "click", "trace_id": "t2"},
                {"event_type": "resource", "trace_id": "t3", "span_id": "s3",
                 "event_name": "https://api.test/orders/7?x=1",
                 "attributes": "{\"method\":\"post\",\"status\":503,\"url_path\":\"/orders/7\"}"},
                {"event_type": "resource", "trace_id": "t4", "span_id": "s4",
                 "event_name": "https://api.test/cart?id=1", "error_type": "NetworkError"},
                {"event_type": "error", "error_type": "TypeError", "error_message": "x"},
            ],
        }))
        .unwrap();
        let rows = build_rum_rows(&limits, "tenant-a", "DE", &payload).unwrap();
        assert_eq!((rows.events, rows.app_name.as_str()), (5, "web"));
        assert!(rows.rum.iter().all(|r| r.tenant_id == "tenant-a"));
        assert!(
            rows.rum
                .iter()
                .all(|r| r.country == "DE" && r.anonymous_id == "a1")
        );
        assert_eq!(rows.rum[4].error_fingerprint.len(), 16);
        assert!(rows.rum[..4].iter().all(|r| r.error_fingerprint.is_empty()));
        let spans: Vec<_> = rows
            .spans
            .iter()
            .map(|s| (s.span_name.as_str(), s.status.as_str(), s.http_status_code))
            .collect();
        assert_eq!(
            spans,
            [
                ("pageview /home", "OK", 200),
                ("POST /orders/7", "ERROR", 503),
                ("GET /cart", "ERROR", 0),
            ]
        );
        assert_eq!(rows.spans[1].http_method, "POST");
        assert_eq!(rows.spans[1].http_path, "/orders/7");
        assert!(
            rows.spans[0]
                .attributes
                .contains(r#""rum.anonymous_id":"a1""#)
        );
        assert!(
            rows.spans[0]
                .attributes
                .contains(r#""rum.page_path":"/home""#)
        );
    }

    #[test]
    fn resource_spans_succeed_below_400_and_fall_back_to_the_url_path() {
        let event: RumIngestEvent = serde_json::from_value(serde_json::json!({
            "event_type": "resource", "event_name": "/api/items?page=2",
            "attributes": "{\"status\":\"204\",\"method\":\"GET\"}",
        }))
        .unwrap();
        let span = synthetic_span(&event, "/home");
        assert_eq!(
            (span.name.as_str(), span.status, span.status_code),
            ("GET /api/items", "OK", 204)
        );
        assert_eq!(url_path("https://h.test"), "/");
        assert_eq!(url_path("https://h.test/a/b#c"), "/a/b");
    }

    #[test]
    fn country_comes_from_the_first_present_header_and_must_be_a_code() {
        let names = country_headers(None);
        assert_eq!(names[0], "cf-ipcountry");
        assert_eq!(country_headers(Some(" X-Geo , ")), ["x-geo"]);
        let mut headers = HeaderMap::new();
        assert_eq!(request_country(&headers, &names), "");
        headers.insert("x-country-code", "FR".parse().unwrap());
        assert_eq!(request_country(&headers, &names), "FR");
        headers.insert("cf-ipcountry", "T1".parse().unwrap());
        assert_eq!(
            request_country(&headers, &names),
            "",
            "Tor marker is not a country"
        );
        headers.insert("cf-ipcountry", "us".parse().unwrap());
        assert_eq!(request_country(&headers, &names), "");
        headers.insert("cf-ipcountry", "US".parse().unwrap());
        assert_eq!(request_country(&headers, &names), "US");
    }

    #[test]
    fn gzip_bodies_are_inflated_within_the_decompressed_limit() {
        use std::io::Write;
        let limits = crate::ingest_limits::IngestLimits::for_test(std::sync::Arc::new(
            crate::self_metrics::SelfMetrics::new(),
        ));
        let gzip = |data: &[u8]| {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(data).unwrap();
            encoder.finish().unwrap()
        };
        let json = br#"{"meta":{"app_name":"web"},"events":[]}"#;
        assert_eq!(
            inflate(&limits, "gzip", &gzip(json)).unwrap().as_ref(),
            json
        );
        assert_eq!(inflate(&limits, "", json).unwrap().as_ref(), json);
        // 4096-byte test limit: a small gzip body that inflates past it is refused.
        let bomb = gzip(&vec![b' '; 8192]);
        assert!(bomb.len() < 1024);
        assert_eq!(
            inflate(&limits, "gzip", &bomb).unwrap_err().0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            inflate(&limits, "gzip", b"not gzip").unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            inflate(&limits, "", &vec![b' '; 8192]).unwrap_err().0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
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
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if !rum_enabled(&state).await {
        return Err((StatusCode::FORBIDDEN, "RUM ingestion is disabled".into()));
    }
    state.ingest_limits.check_body("rum", &body)?;
    let wire_bytes = body.len();
    let tenant_id = tenant.tenant_id.clone();
    let encoding = content_encoding(&headers);
    let country = request_country(&headers, &COUNTRY_HEADERS);
    let rows = state
        .ingest_limits
        .spawn_decode("rum", move |limits| {
            let raw = inflate(limits, &encoding, &body)?;
            let payload: RumIngestPayload = limits
                .decode_capped("rum", || serde_json::from_slice(&raw))?
                .map_err(|_| limits.malformed("rum", "invalid RUM payload"))?;
            build_rum_rows(limits, &tenant_id, &country, &payload)
        })
        .await?;
    write_rum_rows(&state, &tenant.tenant_id, rows, wire_bytes).await
}

fn content_encoding(headers: &HeaderMap) -> String {
    headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

/// The request body, inflated when `Content-Encoding` is gzip (or deflate or
/// zstd), within the shared decompressed-size limit.
fn inflate<'a>(
    limits: &crate::ingest_limits::IngestLimits,
    encoding: &str,
    body: &'a [u8],
) -> Result<Cow<'a, [u8]>, (StatusCode, String)> {
    if crate::handlers::dd_common::is_compressed_encoding(encoding) {
        return crate::handlers::dd_common::decompress_body_sync(
            limits,
            "rum",
            "invalid compressed RUM payload",
            encoding,
            body,
        )
        .map(Cow::Owned);
    }
    limits.check_decompressed("rum", body.len())?;
    Ok(Cow::Borrowed(body))
}

const DEFAULT_COUNTRY_HEADERS: &str =
    "cf-ipcountry,cloudfront-viewer-country,x-vercel-ip-country,x-country-code";

/// `RUSH_RUM_COUNTRY_HEADERS`: request headers a CDN or proxy sets to the
/// client's country. The client IP is never stored.
static COUNTRY_HEADERS: LazyLock<Vec<String>> =
    LazyLock::new(|| country_headers(std::env::var("RUSH_RUM_COUNTRY_HEADERS").ok().as_deref()));

fn country_headers(raw: Option<&str>) -> Vec<String> {
    raw.filter(|value| !value.trim().is_empty())
        .unwrap_or(DEFAULT_COUNTRY_HEADERS)
        .split(',')
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect()
}

/// The first configured country header that is present, when it is a
/// two-letter uppercase code; otherwise "".
fn request_country(headers: &HeaderMap, names: &[String]) -> String {
    names
        .iter()
        .find_map(|name| headers.get(name.as_str()))
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|code| code.len() == 2 && code.bytes().all(|b| b.is_ascii_uppercase()))
        .unwrap_or_default()
        .to_string()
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
        &m.anonymous_id,
        &m.utm_source,
        &m.utm_medium,
        &m.utm_campaign,
        &m.utm_term,
        &m.utm_content,
        &m.timezone,
        &m.language,
        &m.sdk_version,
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
pub(crate) async fn ingest_events(
    state: AppState,
    tenant: TenantContext,
    payload: RumIngestPayload,
    wire_bytes: usize,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let rows = build_rum_rows(&state.ingest_limits, &tenant.tenant_id, "", &payload)?;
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
    country: &str,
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
            anonymous_id: meta.anonymous_id.clone(),
            utm_source: meta.utm_source.clone(),
            utm_medium: meta.utm_medium.clone(),
            utm_campaign: meta.utm_campaign.clone(),
            utm_term: meta.utm_term.clone(),
            utm_content: meta.utm_content.clone(),
            timezone: meta.timezone.clone(),
            language: meta.language.clone(),
            viewport_width: meta.viewport_width,
            viewport_height: meta.viewport_height,
            sdk_version: meta.sdk_version.clone(),
            country: country.to_string(),
            error_fingerprint: if evt.event_type == "error" {
                stack::error_fingerprint(&evt.error_type, &evt.error_message, &evt.error_stack)
            } else {
                String::new()
            },
        })
        .collect();

    // Synthetic browser CLIENT spans for RUM events with trace IDs (fetch/XHR
    // resource events, and page views from older SDKs), the parent of the
    // backend spans of the same trace.
    let spans: Vec<WideEvent> = payload
        .events
        .iter()
        .filter(|e| !e.trace_id.is_empty() && !e.span_id.is_empty())
        .map(|evt| {
            let ts = evt.timestamp.unwrap_or(now_ns);
            let duration_ns = (evt.duration_ms * 1_000_000.0) as u64;
            let span = synthetic_span(evt, &meta.page_path);
            let attrs = serde_json::json!({
                "rum.session_id": meta.session_id,
                "rum.anonymous_id": meta.anonymous_id,
                "rum.page_path": meta.page_path,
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
                span_name: span.name,
                kind: "CLIENT".to_string(),
                status: span.status.to_string(),
                duration_ns,
                http_method: span.method,
                http_path: span.path,
                http_status_code: span.status_code,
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

struct SyntheticSpan {
    name: String,
    method: String,
    path: String,
    status_code: u16,
    status: &'static str,
}

/// A resource (fetch/XHR) span is `{METHOD} {url_path}` with the request's
/// status, ERROR for status >= 400 or a network error. Other events keep the
/// page-level `{event_type} {page_path}` form (`pageview /home`).
fn synthetic_span(evt: &RumIngestEvent, page_path: &str) -> SyntheticSpan {
    if evt.event_type != "resource" {
        return SyntheticSpan {
            name: format!("{} {page_path}", evt.event_type),
            method: "GET".into(),
            path: page_path.into(),
            status_code: 200,
            status: "OK",
        };
    }
    let attrs: serde_json::Value = serde_json::from_str(&evt.attributes).unwrap_or_default();
    let method = attrs
        .get("method")
        .and_then(serde_json::Value::as_str)
        .filter(|m| !m.is_empty() && m.len() <= 16 && m.bytes().all(|b| b.is_ascii_alphabetic()))
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let path = attrs
        .get("url_path")
        .and_then(serde_json::Value::as_str)
        .map_or_else(|| url_path(&evt.event_name), str::to_string);
    let status_code = attrs
        .get("status")
        .and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
        .and_then(|code| u16::try_from(code).ok())
        .unwrap_or(0);
    SyntheticSpan {
        name: format!("{method} {path}"),
        method,
        path,
        status_code,
        status: if status_code >= 400 || evt.error_type == "NetworkError" {
            "ERROR"
        } else {
            "OK"
        },
    }
}

/// Path of a URL or path, without scheme, host, query or fragment.
fn url_path(url: &str) -> String {
    let path = match url.split_once("://") {
        Some((_, rest)) => rest.find('/').map_or("/", |i| &rest[i..]),
        None => url,
    };
    path.split(['?', '#'])
        .next()
        .unwrap_or_default()
        .to_string()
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
        "SELECT {RUM_RECORD_COLUMNS} FROM rum {} \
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
        "SELECT {RUM_RECORD_COLUMNS} FROM rum \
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

/// GET /api/v1/rum/replay/available/{app_name} — sessions that have replay
/// data: `session_ids` plus `sessions` with time span, size and chunk count.
pub async fn list_replay_sessions(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(app_name): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let escaped_app = crate::query_builder::escape_string_literal(&app_name);
    let days = crate::handlers::retention::rum_replay_retention_days(&state.config_db)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", "replay retention unavailable");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "query failed".to_string(),
            )
        })?;
    let sql = replay_sessions_sql(&escaped_tenant, &escaped_app, days);
    let sessions = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<ReplaySessionRow>()
        .await
        .map_err(query_failed("list_replay_sessions"))?;
    let ids: Vec<&str> = sessions.iter().map(|r| r.session_id.as_str()).collect();
    Ok(Json(
        serde_json::json!({ "session_ids": ids, "sessions": sessions }),
    ))
}

/// Most recently recorded replay sessions of an app, over the replay retention.
fn replay_sessions_sql(escaped_tenant: &str, escaped_app: &str, days: u32) -> String {
    format!(
        "SELECT session_id, toString(min(chunk_ts)) AS start_time, \
         toString(max(chunk_ts)) AS end_time, sum(events_bytes) AS bytes, count() AS chunks \
         FROM rum_replay \
         WHERE tenant_id = '{escaped_tenant}' AND app_name = '{escaped_app}' \
           AND chunk_ts >= now() - INTERVAL {days} DAY \
         GROUP BY session_id \
         ORDER BY max(chunk_ts) DESC \
         LIMIT 1000"
    )
}

#[derive(Debug, clickhouse::Row, serde::Deserialize, serde::Serialize)]
struct ReplaySessionRow {
    session_id: String,
    start: String,
    end: String,
    bytes: u64,
    chunks: u64,
}

/// DELETE /api/v1/rum/replay/{id} — admin only; removes a session's chunks.
pub async fn delete_replay(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = crate::handlers::users::require_admin(&state, &headers).await?;
    let tenant_id = &tenant.tenant_id;
    let scope = format!(
        "WHERE tenant_id = '{}' AND session_id = '{}'",
        crate::query_builder::escape_string_literal(tenant_id),
        crate::query_builder::escape_string_literal(&session_id)
    );
    let chunks = crate::tenant_query(
        &state.ch,
        &format!("SELECT count() FROM rum_replay {scope}"),
        tenant_id,
    )
    .fetch_one::<u64>()
    .await
    .map_err(query_failed("delete_replay"))?;
    if chunks == 0 {
        return Err((StatusCode::NOT_FOUND, "replay not found".into()));
    }
    // Lightweight delete through the write principal; the read user is SELECT-only.
    state
        .admin_ch
        .query(&format!("DELETE FROM rum_replay {scope}"))
        .execute()
        .await
        .map_err(query_failed("delete_replay"))?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("rum_replay.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant_id.clone())
                .resource("rum_replay", &session_id)
                .changes(
                    serde_json::json!({ "session_id": session_id, "chunks": chunks }).to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

/// POST /api/v1/rum/replay/ingest — SDK sends batched rrweb events
pub async fn ingest_replay(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if !rum_enabled(&state).await {
        return Err((StatusCode::FORBIDDEN, "RUM ingestion is disabled".into()));
    }
    state.ingest_limits.check_body("rum", &body)?;
    let encoding = content_encoding(&headers);
    let (payload, events_json) = state
        .ingest_limits
        .spawn_decode("rum", move |limits| {
            let raw = inflate(limits, &encoding, &body)?;
            let payload: ReplayIngestPayload = serde_json::from_slice(&raw)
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
        let sql = replay_sessions_sql("t", "web", 14);
        assert!(sql.contains("chunk_ts >= now() - INTERVAL 14 DAY"), "{sql}");
        assert!(
            sql.contains("sum(events_bytes) AS bytes, count() AS chunks"),
            "{sql}"
        );
        assert!(sql.trim_end().ends_with("LIMIT 1000"), "{sql}");
    }
}
