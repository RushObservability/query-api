//! Error groups (by fingerprint), their issue status, and source maps for
//! read-time symbolication.

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use clickhouse::Row;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::stack::{self, Frame};
use super::{
    RumAppQuery, RumQueryRequest, build_rum_where, has_replay_sql, query_failed, sourcemap,
};
use crate::handlers::users::{require_principal, require_principal_write};
use crate::models::query::{Filter, FilterOp};
use crate::query_builder::{QueryClauses, escape_string_literal};
use crate::timestamps::{TimestampExt, parse_rfc3339};
use crate::{AppState, TenantContext};

type ApiError = (StatusCode, String);

/// Rows from before ingest fingerprinting group by type and message.
const FINGERPRINT: &str = "if(ErrorFingerprint != '', ErrorFingerprint, \
    concat('legacy-', lower(hex(cityHash64(ErrorType, ErrorMessage)))))";
const STATUSES: [&str; 3] = ["active", "resolved", "ignored"];
use sourcemap::MAX_SOURCEMAP_BYTES;
/// Upload body cap: the map is a JSON string inside JSON, so it is escaped.
pub const MAX_SOURCEMAP_BODY_BYTES: usize = 48 * 1024 * 1024;
const MAX_MAPS_PER_STACK: usize = 5;
const MAX_FRAMES: usize = 50;

fn internal(context: &'static str) -> impl Fn(clickhouse::error::Error) -> ApiError {
    move |e| {
        tracing::error!(error = %e, signal = "rum", context, "config store failed");
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    }
}

#[derive(Debug, Row, Deserialize)]
pub(crate) struct IssueRow {
    fingerprint: String,
    status: String,
    updated_ms: i64,
}

/// Stored non-active statuses of an app's issues (every app when empty).
async fn load_issues(state: &AppState, tenant: &str, app: &str) -> Result<Vec<IssueRow>, ApiError> {
    state
        .config_db
        .client
        .query(
            "SELECT fingerprint, status, toUnixTimestamp64Milli(updated_at) AS updated_ms \
             FROM config_rum_issues FINAL \
             WHERE tenant_id = ? AND (? = '' OR app_name = ?) AND status != 'active' \
             ORDER BY updated_at DESC LIMIT 5000",
        )
        .bind(tenant)
        .bind(app)
        .bind(app)
        .fetch_all::<IssueRow>()
        .await
        .map_err(internal("rum_issues"))
}

/// Effective status of the group `fp`: stored ignored stays ignored; stored
/// resolved reopens (active) once an occurrence is newer than the change.
/// Each fingerprint is listed once to keep the query small.
fn status_sql(issues: &[IssueRow]) -> String {
    let quote = |issue: &&IssueRow| format!("'{}'", escape_string_literal(&issue.fingerprint));
    let ignored: Vec<&IssueRow> = issues.iter().filter(|i| i.status == "ignored").collect();
    let resolved: Vec<&IssueRow> = issues.iter().filter(|i| i.status == "resolved").collect();
    let mut branches = Vec::new();
    if !ignored.is_empty() {
        let fps: Vec<String> = ignored.iter().map(quote).collect();
        branches.push(format!("has([{}], fp), 'ignored'", fps.join(",")));
    }
    if !resolved.is_empty() {
        let fps: Vec<String> = resolved.iter().map(quote).collect();
        let updated: Vec<String> = resolved.iter().map(|i| i.updated_ms.to_string()).collect();
        branches.push(format!(
            "(indexOf([{}], fp) AS resolved_idx) > 0 AND toUnixTimestamp64Milli(max(Timestamp)) <= \
             arrayElement(CAST([{}] AS Array(Int64)), resolved_idx), 'resolved'",
            fps.join(","),
            updated.join(",")
        ));
    }
    if branches.is_empty() {
        return "'active'".into();
    }
    format!("multiIf({}, 'active')", branches.join(", "))
}

/// Error groups in `clauses` (which select error events), optionally one
/// fingerprint, keeping those whose status matches unless `status` is `all`.
fn error_groups_sql(
    clauses: &QueryClauses,
    issues: &[IssueRow],
    status: &str,
    fingerprint: Option<&str>,
    limit: u64,
) -> String {
    let where_sql = match fingerprint {
        Some(fp) => clauses
            .with_where_extra(&format!("fp = '{}'", escape_string_literal(fp)))
            .to_sql(),
        None => clauses.to_sql(),
    };
    let having = if status == "all" {
        String::new()
    } else {
        format!("HAVING status = '{status}'")
    };
    format!(
        "WITH {FINGERPRINT} AS fp \
         SELECT fp AS fingerprint, toString(any(ErrorType)) AS error_type, \
         argMax(ErrorMessage, Timestamp) AS message, count() AS count, \
         uniqExact(SessionId) AS sessions, uniqExactIf(UserId, UserId != '') AS users, \
         toString(min(Timestamp)) AS first_seen, toString(max(Timestamp)) AS last_seen, \
         arraySort(groupUniqArray(20)(toString(AppVersion))) AS app_versions, \
         argMax(ErrorStack, Timestamp) AS sample_stack, \
         toString(argMax(AppVersion, Timestamp)) AS sample_version, \
         toString(argMax(AppName, Timestamp)) AS sample_app, {} AS status \
         FROM rum {} GROUP BY fp {having} ORDER BY count DESC LIMIT {}",
        status_sql(issues),
        where_sql,
        limit.min(500),
    )
}

/// Per-group counts in `step`-second buckets for the listed fingerprints.
fn error_buckets_sql(clauses: &QueryClauses, fingerprints: &[&str], step: i64) -> String {
    let list = fingerprints
        .iter()
        .map(|fp| format!("'{}'", escape_string_literal(fp)))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "WITH {FINGERPRINT} AS fp \
         SELECT fp AS fingerprint, \
         toInt64(toUnixTimestamp(toStartOfInterval(Timestamp, INTERVAL {step} SECOND))) AS ts, \
         count() AS count FROM rum {} GROUP BY fingerprint, ts ORDER BY ts",
        clauses
            .with_where_extra(&format!("fp IN ({list})"))
            .to_sql()
    )
}

/// About 30 buckets over the window, at least a minute each.
fn bucket_step(from: &str, to: &str) -> i64 {
    match (parse_rfc3339(from), parse_rfc3339(to)) {
        (Ok(from), Ok(to)) => ((to - from).whole_seconds() / 30).max(60),
        _ => 3600,
    }
}

fn error_clauses(filters: &[Filter], from: &str, to: &str, tenant: &str) -> QueryClauses {
    let mut filters = filters.to_vec();
    filters.push(Filter {
        field: "EventType".into(),
        op: FilterOp::Eq,
        value: "error".into(),
    });
    build_rum_where(&filters, from, to, tenant)
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct ErrorGroupRow {
    fingerprint: String,
    error_type: String,
    message: String,
    count: u64,
    sessions: u64,
    users: u64,
    first_seen: String,
    last_seen: String,
    app_versions: Vec<String>,
    sample_stack: String,
    #[serde(skip_serializing)]
    sample_version: String,
    #[serde(skip_serializing)]
    sample_app: String,
    status: String,
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct BucketRow {
    #[serde(skip_serializing)]
    fingerprint: String,
    ts: i64,
    count: u64,
}

/// A group plus its buckets and the field names of the earlier error list.
#[derive(Serialize)]
struct ErrorGroupOut {
    #[serde(flatten)]
    group: ErrorGroupRow,
    buckets: Vec<BucketRow>,
    #[serde(rename = "ErrorMessage")]
    legacy_message: String,
    #[serde(rename = "ErrorType")]
    legacy_type: String,
    affected_sessions: u64,
}

#[allow(clippy::too_many_arguments)]
async fn fetch_groups(
    state: &AppState,
    tenant: &str,
    app: &str,
    clauses: &QueryClauses,
    status: &str,
    fingerprint: Option<&str>,
    limit: u64,
    step: i64,
) -> Result<Vec<ErrorGroupOut>, ApiError> {
    let issues = load_issues(state, tenant, app).await?;
    let sql = error_groups_sql(clauses, &issues, status, fingerprint, limit);
    let groups = crate::tenant_query(&state.ch, &sql, tenant)
        .fetch_all::<ErrorGroupRow>()
        .await
        .map_err(query_failed("errors"))?;
    let mut buckets: HashMap<String, Vec<BucketRow>> = HashMap::new();
    if !groups.is_empty() {
        let fps: Vec<&str> = groups.iter().map(|g| g.fingerprint.as_str()).collect();
        let sql = error_buckets_sql(clauses, &fps, step);
        for row in crate::tenant_query(&state.ch, &sql, tenant)
            .fetch_all::<BucketRow>()
            .await
            .map_err(query_failed("errors"))?
        {
            buckets
                .entry(row.fingerprint.clone())
                .or_default()
                .push(row);
        }
    }
    Ok(groups
        .into_iter()
        .map(|group| ErrorGroupOut {
            buckets: buckets.remove(&group.fingerprint).unwrap_or_default(),
            legacy_message: group.message.clone(),
            legacy_type: group.error_type.clone(),
            affected_sessions: group.sessions,
            group,
        })
        .collect())
}

fn parse_status(status: Option<&str>) -> Result<&str, ApiError> {
    match status.unwrap_or("active") {
        status @ ("active" | "resolved" | "ignored" | "all") => Ok(status),
        _ => Err((
            StatusCode::BAD_REQUEST,
            "status must be active, resolved, ignored or all".into(),
        )),
    }
}

#[derive(Debug, Deserialize)]
pub struct ErrorsRequest {
    #[serde(flatten)]
    base: RumAppQuery,
    #[serde(default)]
    status: Option<String>,
}

#[derive(Row, Deserialize, Serialize)]
pub(super) struct OverviewError {
    fingerprint: String,
    error_type: String,
    message: String,
    count: u64,
    sessions: u64,
}

/// Keep the issue list's active/reopened logic, without stacks or a second read for chart buckets.
pub(super) async fn overview_errors(
    state: &AppState,
    tenant: &str,
    app: &str,
    query: &RumQueryRequest,
) -> Result<Vec<OverviewError>, ApiError> {
    let issues = load_issues(state, tenant, app).await?;
    let range = &query.time_range;
    let clauses = error_clauses(&query.filters, &range.from, &range.to, tenant);
    let groups = error_groups_sql(&clauses, &issues, "active", None, 10);
    let sql = format!("SELECT fingerprint, error_type, message, count, sessions FROM ({groups})");
    crate::tenant_query(&state.ch, &sql, tenant)
        .fetch_all::<OverviewError>()
        .await
        .map_err(query_failed("overview_errors"))
}

/// POST /api/v1/rum/errors — error groups by fingerprint with status.
pub async fn errors(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<ErrorsRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let status = parse_status(req.status.as_deref())?;
    let app = req.base.app_name.clone();
    let query = req.base.scoped();
    let (from, to) = (&query.time_range.from, &query.time_range.to);
    let clauses = error_clauses(&query.filters, from, to, &tenant.tenant_id);
    let groups = fetch_groups(
        &state,
        &tenant.tenant_id,
        &app,
        &clauses,
        status,
        None,
        query.limit,
        bucket_step(from, to),
    )
    .await?;
    Ok(Json(serde_json::json!({ "errors": groups })))
}

#[derive(Debug, Deserialize)]
pub struct ErrorDetailQuery {
    #[serde(default)]
    app_name: String,
    /// RFC 3339 window; defaults to the last 30 days.
    #[serde(default)]
    from: Option<String>,
    #[serde(default)]
    to: Option<String>,
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct OccurrenceRow {
    session_id: String,
    timestamp: String,
    page_path: String,
    user_id: String,
    trace_id: String,
    has_replay: bool,
}

fn occurrences_sql(clauses: &QueryClauses, tenant: &str, fingerprint: &str) -> String {
    format!(
        "WITH {FINGERPRINT} AS fp \
         SELECT SessionId AS session_id, toString(Timestamp) AS timestamp, PagePath AS page_path, \
         UserId AS user_id, TraceId AS trace_id, {} AS has_replay FROM rum {} \
         ORDER BY Timestamp DESC LIMIT 50",
        has_replay_sql(&escape_string_literal(tenant)),
        clauses
            .with_where_extra(&format!("fp = '{}'", escape_string_literal(fingerprint)))
            .to_sql()
    )
}

/// GET /api/v1/rum/errors/{fingerprint}?app_name= — one group with its latest
/// occurrences and, when a source map matches, the symbolicated stack.
pub async fn error_detail(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(fingerprint): Path<String>,
    Query(params): Query<ErrorDetailQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = &tenant.tenant_id;
    let now = time::OffsetDateTime::now_utc();
    let from = params
        .from
        .unwrap_or_else(|| (now - time::Duration::days(30)).to_rfc3339());
    let to = params.to.unwrap_or_else(|| now.to_rfc3339());
    let mut filters = Vec::new();
    if !params.app_name.is_empty() {
        filters.push(Filter {
            field: "AppName".into(),
            op: FilterOp::Eq,
            value: params.app_name.clone().into(),
        });
    }
    let clauses = error_clauses(&filters, &from, &to, tenant_id);
    let mut groups = fetch_groups(
        &state,
        tenant_id,
        &params.app_name,
        &clauses,
        "all",
        Some(&fingerprint),
        1,
        bucket_step(&from, &to),
    )
    .await?;
    let group = groups
        .pop()
        .ok_or((StatusCode::NOT_FOUND, "error group not found".to_string()))?;
    let occurrences = crate::tenant_query(
        &state.ch,
        &occurrences_sql(&clauses, tenant_id, &fingerprint),
        tenant_id,
    )
    .fetch_all::<OccurrenceRow>()
    .await
    .map_err(query_failed("error_detail"))?;
    let symbolicated = symbolicate_stack(
        &state,
        tenant_id,
        &group.group.sample_app,
        &group.group.sample_version,
        &group.group.sample_stack,
    )
    .await;
    let mut body = serde_json::to_value(&group).unwrap_or_default();
    body["occurrences"] = serde_json::to_value(occurrences).unwrap_or_default();
    body["symbolicated_stack"] = serde_json::to_value(symbolicated).unwrap_or_default();
    Ok(Json(body))
}

/// Frames of `stack` mapped through the app version's source maps, or None
/// when no frame matched a map. Store failures only skip symbolication.
async fn symbolicate_stack(
    state: &AppState,
    tenant: &str,
    app: &str,
    version: &str,
    stack: &str,
) -> Option<Vec<Frame>> {
    let frames: Vec<Frame> = stack::parse_stack(stack)
        .into_iter()
        .take(MAX_FRAMES)
        .collect();
    if frames.is_empty() {
        return None;
    }
    let suffixes = state
        .config_db
        .client
        .query(
            "SELECT file_url_suffix FROM config_rum_sourcemaps FINAL \
             WHERE tenant_id = ? AND app_name = ? AND app_version = ? AND is_deleted = 0",
        )
        .bind(tenant)
        .bind(app)
        .bind(version)
        .fetch_all::<String>()
        .await
        .map_err(|e| tracing::warn!(error = %e, signal = "rum", "source map lookup failed"))
        .ok()?;
    let chosen: Vec<Option<String>> = frames
        .iter()
        .map(|frame| matching_suffix(&frame.file, &suffixes).map(str::to_string))
        .collect();
    let mut raw = HashMap::new();
    for suffix in chosen.iter().flatten() {
        if raw.contains_key(suffix) || raw.len() >= MAX_MAPS_PER_STACK {
            continue;
        }
        let map = state
            .config_db
            .client
            .query(
                "SELECT map FROM config_rum_sourcemaps FINAL WHERE tenant_id = ? AND app_name = ? \
                 AND app_version = ? AND file_url_suffix = ? AND is_deleted = 0 LIMIT 1",
            )
            .bind(tenant)
            .bind(app)
            .bind(version)
            .bind(suffix)
            .fetch_optional::<String>()
            .await
            .map_err(|e| tracing::warn!(error = %e, signal = "rum", "source map read failed"))
            .ok()?;
        if let Some(map) = map {
            raw.insert(suffix.clone(), map);
        }
    }
    if raw.is_empty() {
        return None;
    }
    // Parsing maps of up to 20 MB is CPU work.
    tokio::task::spawn_blocking(move || {
        let maps: HashMap<String, sourcemap::SourceMap> = raw
            .into_iter()
            .filter_map(|(suffix, json)| Some((suffix, sourcemap::parse(&json)?)))
            .collect();
        let mut matched = false;
        let out = frames
            .iter()
            .zip(&chosen)
            .map(|(frame, suffix)| {
                let mapped = suffix
                    .as_ref()
                    .and_then(|s| maps.get(s))
                    .and_then(|map| sourcemap::symbolicate(map, frame));
                matched |= mapped.is_some();
                mapped.unwrap_or_else(|| frame.clone())
            })
            .collect();
        matched.then_some(out)
    })
    .await
    .ok()
    .flatten()
}

/// The longest uploaded suffix the frame's URL (without query or fragment) ends with.
fn matching_suffix<'a>(file: &str, suffixes: &'a [String]) -> Option<&'a str> {
    let file = file.split(['?', '#']).next().unwrap_or_default();
    suffixes
        .iter()
        .filter(|suffix| !suffix.is_empty() && file.ends_with(suffix.as_str()))
        .max_by_key(|suffix| suffix.len())
        .map(String::as_str)
}

#[derive(Debug, Deserialize)]
pub struct ErrorStatusRequest {
    app_name: String,
    status: String,
}

/// POST /api/v1/rum/errors/{fingerprint}/status — resolve, ignore or reopen.
pub async fn set_error_status(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(fingerprint): Path<String>,
    Json(req): Json<ErrorStatusRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let caller = require_principal_write(&state, &headers).await?;
    if !STATUSES.contains(&req.status.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            "status must be active, resolved or ignored".into(),
        ));
    }
    if req.app_name.is_empty() || req.app_name.len() > 256 || fingerprint.len() > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid app_name or fingerprint".into(),
        ));
    }
    let before = state
        .config_db
        .client
        .query(
            "SELECT status FROM config_rum_issues FINAL \
             WHERE tenant_id = ? AND app_name = ? AND fingerprint = ? LIMIT 1",
        )
        .bind(&tenant.tenant_id)
        .bind(&req.app_name)
        .bind(&fingerprint)
        .fetch_optional::<String>()
        .await
        .map_err(internal("rum_issues"))?
        .unwrap_or_else(|| "active".into());
    state
        .config_db
        .client
        .query(
            "INSERT INTO config_rum_issues \
             (tenant_id, app_name, fingerprint, status, updated_at, updated_by, version) \
             SELECT ?, ?, ?, ?, now64(3), ?, ?",
        )
        .bind(&tenant.tenant_id)
        .bind(&req.app_name)
        .bind(&fingerprint)
        .bind(&req.status)
        .bind(&caller.1)
        .bind(crate::clickhouse_config::ConfigDb::next_version())
        .execute()
        .await
        .map_err(internal("rum_issues"))?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("rum_error.status_change", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("rum_error", &fingerprint)
                .changes(
                    serde_json::json!({
                        "app_name": req.app_name,
                        "fingerprint": fingerprint,
                        "before": before,
                        "after": req.status,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(Json(serde_json::json!({
        "fingerprint": fingerprint,
        "app_name": req.app_name,
        "status": req.status,
    })))
}

#[derive(Debug, Deserialize)]
pub struct SourcemapUpload {
    app_name: String,
    #[serde(default)]
    app_version: String,
    file_url_suffix: String,
    map: String,
}

#[derive(Debug, Row, Serialize)]
struct SourcemapRow {
    tenant_id: String,
    app_name: String,
    app_version: String,
    file_url_suffix: String,
    map: String,
    bytes: u64,
    uploaded_at: String,
    uploaded_by: String,
    version: u64,
    is_deleted: u8,
}

fn check_sourcemap_key(app: &str, version: &str, suffix: &str) -> Result<(), ApiError> {
    if app.is_empty()
        || app.len() > 256
        || version.len() > 256
        || suffix.is_empty()
        || suffix.len() > 1024
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "app_name and file_url_suffix are required (app_name and app_version up to 256 bytes, file_url_suffix up to 1024)".into(),
        ));
    }
    Ok(())
}

/// POST /api/v1/rum/sourcemaps — store a source map for an app version and
/// bundle URL suffix. Write keys and write users.
pub async fn upload_sourcemap(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Json(req): Json<SourcemapUpload>,
) -> Result<impl IntoResponse, ApiError> {
    let caller = require_principal_write(&state, &headers).await?;
    check_sourcemap_key(&req.app_name, &req.app_version, &req.file_url_suffix)?;
    if req.map.len() > MAX_SOURCEMAP_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "source map exceeds 20 MiB".into(),
        ));
    }
    let (map, valid) = tokio::task::spawn_blocking(move || {
        let valid = sourcemap::parse(&req.map).is_some();
        (req.map, valid)
    })
    .await
    .map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    })?;
    if !valid {
        return Err((
            StatusCode::BAD_REQUEST,
            "map must be a standard version 3 source map (index maps are not supported)".into(),
        ));
    }
    let row = SourcemapRow {
        tenant_id: tenant.tenant_id.clone(),
        app_name: req.app_name,
        app_version: req.app_version,
        file_url_suffix: req.file_url_suffix,
        bytes: map.len() as u64,
        map,
        uploaded_at: time::OffsetDateTime::now_utc().utc_seconds(),
        uploaded_by: caller.1.clone(),
        version: crate::clickhouse_config::ConfigDb::next_version(),
        is_deleted: 0,
    };
    write_sourcemap(&state, &row).await?;
    // AUDIT: never the map contents.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("rum_sourcemap.upload", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("rum_sourcemap", sourcemap_id(&row))
                .changes(
                    serde_json::json!({
                        "app_name": row.app_name,
                        "app_version": row.app_version,
                        "file_url_suffix": row.file_url_suffix,
                        "bytes": row.bytes,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(Json(serde_json::json!({
        "app_name": row.app_name,
        "app_version": row.app_version,
        "file_url_suffix": row.file_url_suffix,
        "uploaded_at": row.uploaded_at,
        "bytes": row.bytes,
    })))
}

fn sourcemap_id(row: &SourcemapRow) -> String {
    format!(
        "{}@{}:{}",
        row.app_name, row.app_version, row.file_url_suffix
    )
}

async fn write_sourcemap(state: &AppState, row: &SourcemapRow) -> Result<(), ApiError> {
    let mut insert = state
        .config_db
        .client
        .insert::<SourcemapRow>("config_rum_sourcemaps")
        .await
        .map_err(internal("rum_sourcemaps"))?;
    insert
        .write(row)
        .await
        .map_err(internal("rum_sourcemaps"))?;
    insert.end().await.map_err(internal("rum_sourcemaps"))
}

#[derive(Debug, Deserialize)]
pub struct SourcemapQuery {
    app_name: String,
    #[serde(default)]
    app_version: String,
    #[serde(default)]
    file_url_suffix: String,
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct SourcemapListRow {
    app_version: String,
    file_url_suffix: String,
    uploaded_at: String,
    bytes: u64,
}

/// GET /api/v1/rum/sourcemaps?app_name= — uploaded maps, newest first.
pub async fn list_sourcemaps(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Query(params): Query<SourcemapQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_principal(&state, &headers).await?;
    let rows = state
        .config_db
        .client
        .query(
            "SELECT app_version, file_url_suffix, uploaded_at, bytes \
             FROM config_rum_sourcemaps FINAL \
             WHERE tenant_id = ? AND app_name = ? AND is_deleted = 0 \
             ORDER BY uploaded_at DESC LIMIT 1000",
        )
        .bind(&tenant.tenant_id)
        .bind(&params.app_name)
        .fetch_all::<SourcemapListRow>()
        .await
        .map_err(internal("rum_sourcemaps"))?;
    Ok(Json(serde_json::json!({ "sourcemaps": rows })))
}

/// DELETE /api/v1/rum/sourcemaps?app_name=&app_version=&file_url_suffix=
pub async fn delete_sourcemap(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Query(params): Query<SourcemapQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let caller = require_principal_write(&state, &headers).await?;
    check_sourcemap_key(
        &params.app_name,
        &params.app_version,
        &params.file_url_suffix,
    )?;
    let exists = state
        .config_db
        .client
        .query(
            "SELECT count() FROM config_rum_sourcemaps FINAL WHERE tenant_id = ? AND app_name = ? \
             AND app_version = ? AND file_url_suffix = ? AND is_deleted = 0",
        )
        .bind(&tenant.tenant_id)
        .bind(&params.app_name)
        .bind(&params.app_version)
        .bind(&params.file_url_suffix)
        .fetch_one::<u64>()
        .await
        .map_err(internal("rum_sourcemaps"))?;
    if exists == 0 {
        return Err((StatusCode::NOT_FOUND, "source map not found".into()));
    }
    let row = SourcemapRow {
        tenant_id: tenant.tenant_id.clone(),
        app_name: params.app_name,
        app_version: params.app_version,
        file_url_suffix: params.file_url_suffix,
        map: String::new(),
        bytes: 0,
        uploaded_at: time::OffsetDateTime::now_utc().utc_seconds(),
        uploaded_by: caller.1.clone(),
        version: crate::clickhouse_config::ConfigDb::next_version(),
        is_deleted: 1,
    };
    write_sourcemap(&state, &row).await?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("rum_sourcemap.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("rum_sourcemap", sourcemap_id(&row))
                .changes(
                    serde_json::json!({
                        "app_name": row.app_name,
                        "app_version": row.app_version,
                        "file_url_suffix": row.file_url_suffix,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clauses() -> QueryClauses {
        error_clauses(&[], "2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z", "t1")
    }

    fn issue(fp: &str, status: &str, updated_ms: i64) -> IssueRow {
        IssueRow {
            fingerprint: fp.into(),
            status: status.into(),
            updated_ms,
        }
    }

    #[test]
    fn groups_use_the_fingerprint_with_a_legacy_fallback() {
        let sql = error_groups_sql(&clauses(), &[], "active", None, 1000);
        assert!(
            sql.starts_with("WITH if(ErrorFingerprint != '', ErrorFingerprint, concat('legacy-'")
        );
        assert!(sql.contains("EventType = 'error'"), "{sql}");
        assert!(sql.contains("'active' AS status"), "{sql}");
        assert!(sql.contains("GROUP BY fp HAVING status = 'active' ORDER BY count DESC LIMIT 500"));
        assert!(!sql.contains('?'), "{sql}");
        let all = error_groups_sql(&clauses(), &[], "all", Some("ab'c"), 1);
        assert!(all.contains("fp = 'ab''c'"), "{all}");
        assert!(!all.contains("HAVING"), "{all}");
    }

    #[test]
    fn stored_statuses_apply_and_resolved_groups_reopen() {
        let issues = [
            issue("f1", "resolved", 1_700_000_000_000),
            issue("f'2", "ignored", 5),
            issue("f3", "resolved", 7),
        ];
        let sql = status_sql(&issues);
        assert!(
            sql.starts_with("multiIf(has(['f''2'], fp), 'ignored', "),
            "{sql}"
        );
        assert!(
            sql.contains("(indexOf(['f1','f3'], fp) AS resolved_idx) > 0"),
            "{sql}"
        );
        assert!(
            sql.contains("arrayElement(CAST([1700000000000,7] AS Array(Int64)), resolved_idx), 'resolved', 'active')"),
            "{sql}"
        );
        assert!(!status_sql(&[issue("a", "ignored", 1)]).contains("indexOf"));
        assert_eq!(status_sql(&[]), "'active'");
        assert!(parse_status(Some("bogus")).is_err());
        assert_eq!(parse_status(None).unwrap(), "active");
    }

    #[test]
    fn buckets_and_occurrences_are_scoped_to_listed_groups() {
        let sql = error_buckets_sql(&clauses(), &["a", "b'"], 3600);
        assert!(sql.contains("fp IN ('a','b''')"), "{sql}");
        assert!(sql.contains("INTERVAL 3600 SECOND"));
        assert_eq!(
            bucket_step("2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z"),
            2880
        );
        assert_eq!(
            bucket_step("2026-12-01T00:00:00Z", "2026-12-01T00:10:00Z"),
            60
        );
        assert_eq!(bucket_step("bad", "2026-12-01T00:10:00Z"), 3600);
        let occurrences = occurrences_sql(&clauses(), "t1", "fp1");
        assert!(occurrences.contains("fp = 'fp1'") && occurrences.ends_with("LIMIT 50"));
        assert!(occurrences.contains("rum_replay WHERE tenant_id = 't1'"));
    }

    #[test]
    fn frames_match_the_longest_suffix() {
        let suffixes = vec![
            "app.js".to_string(),
            "/assets/app.js".to_string(),
            String::new(),
        ];
        assert_eq!(
            matching_suffix("https://x.test/assets/app.js?v=3", &suffixes),
            Some("/assets/app.js")
        );
        assert_eq!(matching_suffix("https://x.test/other.js", &suffixes), None);
    }

    #[test]
    fn source_map_keys_are_bounded() {
        assert!(check_sourcemap_key("web", "1.2.3", "/assets/app.js").is_ok());
        assert!(check_sourcemap_key("", "1", "/a.js").is_err());
        assert!(check_sourcemap_key("web", "1", "").is_err());
        assert!(check_sourcemap_key("web", &"v".repeat(257), "/a.js").is_err());
    }
}
