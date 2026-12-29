//! Session-level RUM reads: the summary bar, the session list (from the
//! `rum_sessions_mv` rollup), and the links between sessions and traces.

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use clickhouse::Row;
use serde::{Deserialize, Serialize};

use super::{RumAppQuery, RumQueryRequest, build_rum_where, has_replay_sql, query_failed};
use crate::models::query::{Filter, FilterOp};
use crate::query_builder::{QueryClauses, escape_string_literal, sanitize_datetime};
use crate::{AppState, TenantContext};

/// One row per session over raw events: visitor (anonymous id, else the
/// session), user ids, page views, errors, clicks, load times and duration.
pub(crate) const PER_SESSION: &str = "SELECT SessionId, \
    if(max(AnonymousId) != '', max(AnonymousId), SessionId) AS visitor, \
    groupUniqArrayIf(UserId, UserId != '') AS uids, \
    countIf(EventType = 'pageview') AS pv, \
    countIf(EventType = 'error') AS errs, \
    countIf(EventType = 'interaction' AND InteractionType = 'click') AS clicks, \
    sumIf(DurationMs, EventType = 'pageview' AND DurationMs > 0) AS load_ms, \
    countIf(EventType = 'pageview' AND DurationMs > 0) AS loads, \
    toFloat64(dateDiff('millisecond', min(Timestamp), max(Timestamp))) AS duration_ms";

/// A bounce: one page view, under 10 s, no clicks.
pub(crate) const BOUNCED: &str = "pv = 1 AND duration_ms < 10000 AND clicks = 0";

/// Raw RUM clauses for a session-level read: the request window and filters,
/// sessions only.
pub(crate) fn session_clauses(
    filters: &[Filter],
    from: &str,
    to: &str,
    tenant: &str,
) -> QueryClauses {
    let mut filters = filters.to_vec();
    filters.push(Filter {
        field: "SessionId".into(),
        op: FilterOp::Ne,
        value: "".into(),
    });
    build_rum_where(&filters, from, to, tenant)
}

/// Totals over the sessions with events in the window.
pub(crate) fn session_stats_sql(clauses: &QueryClauses) -> String {
    format!(
        "SELECT count() AS sessions, uniqExactArray(uids) AS users, uniqExact(visitor) AS visitors, \
         sum(pv) AS page_views, sum(errs) AS errors, countIf(errs > 0) AS error_sessions, \
         if(sum(loads) = 0, 0, sum(load_ms) / sum(loads)) AS avg_load_ms, \
         if(count() = 0, 0, countIf({BOUNCED}) / count()) AS bounce_rate, \
         if(count() = 0, 0, avg(duration_ms)) AS avg_session_duration_ms \
         FROM ({PER_SESSION} FROM rum {} GROUP BY SessionId)",
        clauses.to_sql()
    )
}

#[derive(Debug, Default, Row, Deserialize, Serialize)]
pub(crate) struct SessionStats {
    pub sessions: u64,
    pub users: u64,
    pub visitors: u64,
    pub page_views: u64,
    pub errors: u64,
    pub error_sessions: u64,
    pub avg_load_ms: f64,
    pub bounce_rate: f64,
    pub avg_session_duration_ms: f64,
}

pub(crate) async fn fetch_session_stats(
    ch: &clickhouse::Client,
    tenant: &str,
    filters: &[Filter],
    from: &str,
    to: &str,
) -> Result<SessionStats, (StatusCode, String)> {
    let sql = session_stats_sql(&session_clauses(filters, from, to, tenant));
    crate::tenant_query(ch, &sql, tenant)
        .fetch_one::<SessionStats>()
        .await
        .map_err(query_failed("session_stats"))
}

/// POST /api/v1/rum/summary — exact totals for the summary bar.
pub async fn summary(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumAppQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    fetch_summary(&state.ch, &tenant.tenant_id, &req.scoped())
        .await
        .map(Json)
}

pub(super) async fn fetch_summary(
    ch: &clickhouse::Client,
    tenant: &str,
    req: &RumQueryRequest,
) -> Result<serde_json::Value, (StatusCode, String)> {
    let s = fetch_session_stats(
        ch,
        tenant,
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
    )
    .await?;
    let error_rate = if s.sessions == 0 {
        0.0
    } else {
        s.error_sessions as f64 / s.sessions as f64
    };
    Ok(serde_json::json!({
        "sessions": s.sessions,
        "users": s.users,
        "visitors": s.visitors,
        "page_views": s.page_views,
        "errors": s.errors,
        "error_sessions": s.error_sessions,
        "error_rate": error_rate,
        "avg_load_ms": s.avg_load_ms,
        "bounce_rate": s.bounce_rate,
    }))
}

#[derive(Debug, Deserialize)]
pub struct SessionsRequest {
    #[serde(flatten)]
    base: RumAppQuery,
    #[serde(default)]
    sort: Option<String>,
    #[serde(default)]
    has_replay: Option<bool>,
    #[serde(default)]
    has_error: Option<bool>,
    #[serde(default)]
    has_frustration: Option<bool>,
}

/// Rows decode by position, so the aliases only need to be unique.
const SESSION_COLUMNS: &str = "SessionId AS session_id, \
    max(max_user_id) AS user_id, max(max_anonymous_id) AS anonymous_id, \
    toString(min(first_seen)) AS start_time, toString(max(last_seen)) AS end_time, \
    toUInt64(greatest(0, dateDiff('millisecond', min(first_seen), max(last_seen)))) AS duration_ms, \
    argMinIfMerge(entry_page_state) AS entry_page, argMaxIfMerge(exit_page_state) AS exit_page, \
    sum(pageview_events) AS page_views, sum(error_events) AS error_count, \
    sum(frustration_events) AS frustration_count, \
    sum(console_error_events) AS console_error_count, sum(click_events) AS click_count, \
    max(max_browser) AS browser, max(max_os) AS os, max(max_device) AS device, \
    max(max_country) AS country, max(max_environment) AS environment";

/// Both session lists use the same rollup bounds and raw event filters.
fn session_scope(tenant: &str, app: &str, query: &RumQueryRequest) -> (String, Vec<String>) {
    let escaped_tenant = escape_string_literal(tenant);
    let from = sanitize_datetime(&query.time_range.from);
    let to = sanitize_datetime(&query.time_range.to);
    let mut conditions = vec![
        format!("tenant_id = '{escaped_tenant}'"),
        // A session that started the day before the window still counts.
        format!("event_day >= toDate(parseDateTimeBestEffort('{from}')) - 1"),
        format!("event_day <= toDate(parseDateTimeBestEffort('{to}'))"),
    ];
    if !app.is_empty() {
        conditions.push(format!("AppName = '{}'", escape_string_literal(app)));
    }
    if !query.filters.is_empty() {
        let raw = build_rum_where(
            &query.filters,
            &query.time_range.from,
            &query.time_range.to,
            tenant,
        );
        conditions.push(format!(
            "SessionId IN (SELECT SessionId FROM rum {})",
            raw.to_sql()
        ));
    }
    let having = vec![
        format!("max(last_seen) >= parseDateTimeBestEffort('{from}')"),
        format!("min(first_seen) <= parseDateTimeBestEffort('{to}')"),
    ];
    (conditions.join(" AND "), having)
}

fn sessions_sql(table: &str, tenant: &str, req: &SessionsRequest, count: bool) -> String {
    let query = &req.base.query;
    let (conditions, mut having) = session_scope(tenant, &req.base.app_name, query);
    for (flag, condition) in [
        (req.has_replay, "has_replay"),
        (req.has_error, "error_count > 0"),
        (req.has_frustration, "frustration_count > 0"),
    ] {
        match flag {
            Some(true) => having.push(condition.to_string()),
            Some(false) => having.push(format!("NOT ({condition})")),
            None => {}
        }
    }
    let base = format!(
        "SELECT {SESSION_COLUMNS}, {} AS has_replay, \
         click_count + 5 * frustration_count + 10 * error_count + page_views AS activity_score \
         FROM {table} WHERE {conditions} GROUP BY SessionId HAVING {}",
        has_replay_sql(&escape_string_literal(tenant)),
        having.join(" AND "),
    );
    if count {
        return format!("SELECT count() FROM ({base})");
    }
    let order = match req.sort.as_deref().unwrap_or("recent") {
        "errors" => "error_count DESC, start_time DESC",
        "frustration" => "frustration_count DESC, start_time DESC",
        "duration" => "duration_ms DESC",
        // Documented: clicks + 5 x frustration + 10 x errors + page views.
        "activity" => "activity_score DESC, start_time DESC",
        _ => "start_time DESC",
    };
    format!(
        "{base} ORDER BY {order} LIMIT {} OFFSET {}",
        query.limit.min(500),
        query.offset.min(100_000)
    )
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct SessionRow {
    session_id: String,
    user_id: String,
    anonymous_id: String,
    start: String,
    end: String,
    duration_ms: u64,
    entry_page: String,
    exit_page: String,
    page_views: u64,
    error_count: u64,
    frustration_count: u64,
    console_error_count: u64,
    click_count: u64,
    browser: String,
    os: String,
    device: String,
    country: String,
    environment: String,
    has_replay: bool,
    activity_score: u64,
}

/// A session row plus the fields of the earlier session list.
#[derive(Serialize)]
struct SessionOut {
    #[serde(flatten)]
    row: SessionRow,
    #[serde(rename = "SessionId")]
    legacy_session_id: String,
    #[serde(rename = "UserId")]
    legacy_user_id: String,
    page_count: u64,
    duration_s: f64,
    first_seen: String,
}

/// The rollup's backing table, resolved once per process. The read user may
/// read `.inner_id.*` tables but not the view itself.
static SESSIONS_TABLE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();

async fn sessions_table(state: &AppState) -> Result<&'static str, (StatusCode, String)> {
    SESSIONS_TABLE
        .get_or_try_init(|| async {
            let inner = crate::migrations::mv_inner_table(&state.admin_ch, "rum_sessions_mv")
                .await
                .ok_or_else(|| {
                    tracing::error!(signal = "rum", "rum_sessions_mv backing table not found");
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "session rollup unavailable".to_string(),
                    )
                })?;
            crate::migrations::quote_table_identifier(&inner).map_err(|e| {
                tracing::error!(error = %e, signal = "rum", "invalid rollup table name");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "session rollup unavailable".to_string(),
                )
            })
        })
        .await
        .map(String::as_str)
}

#[derive(Row, Deserialize, Serialize)]
pub(super) struct RecentSession {
    #[serde(rename = "SessionId")]
    session_id: String,
    #[serde(rename = "UserId")]
    user_id: String,
    browser: String,
    page_count: u64,
    error_count: u64,
    duration_s: f64,
}

/// The app overview needs neither a pagination count nor a replay lookup.
pub(super) async fn recent_sessions(
    state: &AppState,
    tenant: &str,
    app: &str,
    query: &RumQueryRequest,
) -> Result<Vec<RecentSession>, (StatusCode, String)> {
    let table = sessions_table(state).await?;
    let (conditions, having) = session_scope(tenant, app, query);
    let sql = format!(
        "SELECT SessionId, max(max_user_id) AS UserId, max(max_browser) AS browser,
         sum(pageview_events) AS page_count, sum(error_events) AS error_count,
         greatest(0, dateDiff('millisecond', min(first_seen), max(last_seen))) / 1000 AS duration_s
         FROM {table} WHERE {conditions} GROUP BY SessionId HAVING {}
         ORDER BY min(first_seen) DESC LIMIT 20",
        having.join(" AND "),
    );
    crate::tenant_query(&state.ch, &sql, tenant)
        .fetch_all::<RecentSession>()
        .await
        .map_err(query_failed("recent_sessions"))
}

/// POST /api/v1/rum/sessions — filterable, sortable session list.
pub async fn sessions(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<SessionsRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let table = sessions_table(&state).await?;
    let tenant_id = &tenant.tenant_id;
    let page_sql = sessions_sql(table, tenant_id, &req, false);
    let count_sql = sessions_sql(table, tenant_id, &req, true);
    let (rows, total) = tokio::try_join!(
        crate::tenant_query(&state.ch, &page_sql, tenant_id).fetch_all::<SessionRow>(),
        crate::tenant_query(&state.ch, &count_sql, tenant_id).fetch_one::<u64>(),
    )
    .map_err(query_failed("sessions"))?;
    let sessions: Vec<SessionOut> = rows
        .into_iter()
        .map(|row| SessionOut {
            legacy_session_id: row.session_id.clone(),
            legacy_user_id: row.user_id.clone(),
            page_count: row.page_views,
            duration_s: row.duration_ms as f64 / 1000.0,
            first_seen: row.start.clone(),
            row,
        })
        .collect();
    Ok(Json(
        serde_json::json!({ "sessions": sessions, "total": total }),
    ))
}

/// Backend traces of a session's fetch/XHR events. Name, status and service
/// come from the trace root: the synthetic browser span when there is one.
fn session_traces_sql(tenant: &str, session_id: &str) -> String {
    let session = format!(
        "FROM rum WHERE tenant_id = '{}' AND SessionId = '{}'",
        escape_string_literal(tenant),
        escape_string_literal(session_id)
    );
    let root = "tuple(parent_span_id != '', timestamp)";
    format!(
        "SELECT r.trace_id AS trace_id, toString(r.first_ts) AS ts, s.name AS name, \
         s.status AS status, s.http_status AS http_status, s.duration_ms AS duration_ms, \
         s.service AS service \
         FROM (SELECT TraceId AS trace_id, min(Timestamp) AS first_ts {session} \
               AND EventType = 'resource' AND TraceId != '' \
               GROUP BY TraceId ORDER BY first_ts LIMIT 500) AS r \
         LEFT JOIN (SELECT trace_id, toString(argMin(span_name, {root})) AS name, \
               toString(argMin(status, {root})) AS status, \
               argMin(http_status_code, {root}) AS http_status, \
               argMin(duration_ns, {root}) / 1e6 AS duration_ms, \
               toString(argMin(service_name, {root})) AS service \
               FROM spans WHERE tenant_id = '{}' \
               AND trace_id IN (SELECT TraceId {session} AND EventType = 'resource' AND TraceId != '') \
               AND timestamp >= (SELECT min(Timestamp) {session}) - INTERVAL 10 MINUTE \
               AND timestamp <= (SELECT max(Timestamp) {session}) + INTERVAL 10 MINUTE \
               GROUP BY trace_id) AS s ON s.trace_id = r.trace_id \
         ORDER BY r.first_ts",
        escape_string_literal(tenant),
    )
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct SessionTraceRow {
    trace_id: String,
    timestamp: String,
    name: String,
    status: String,
    http_status: u16,
    duration_ms: f64,
    service: String,
}

/// GET /api/v1/rum/session/{id}/traces — backend traces behind a session.
pub async fn session_traces(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let sql = session_traces_sql(&tenant.tenant_id, &id);
    let traces = crate::tenant_query(&state.ch, &sql, &tenant.tenant_id)
        .fetch_all::<SessionTraceRow>()
        .await
        .map_err(query_failed("session_traces"))?;
    Ok(Json(serde_json::json!({ "traces": traces })))
}

#[derive(Debug, Row, Deserialize, Serialize)]
struct TraceSessionRow {
    session_id: String,
    app_name: String,
    timestamp: String,
}

/// The RUM session of a trace: from the synthetic browser span's
/// `rum.session_id`, else from the RUM event that carried the trace id.
fn trace_session_sql(tenant: &str, trace_id: &str) -> [String; 2] {
    let tenant = escape_string_literal(tenant);
    let trace = escape_string_literal(trace_id);
    let window =
        format!("FROM spans_by_trace WHERE tenant_id = '{tenant}' AND trace_id = '{trace}'");
    [
        format!(
            "SELECT JSONExtractString(attributes, 'rum.session_id') AS session_id, \
             toString(service_name) AS app_name, toString(timestamp) AS ts \
             FROM spans WHERE tenant_id = '{tenant}' AND trace_id = '{trace}' AND kind = 'CLIENT' \
             AND timestamp >= (SELECT min(timestamp) {window}) - INTERVAL 1 MINUTE \
             AND timestamp <= (SELECT max(timestamp) {window}) + INTERVAL 1 MINUTE \
             AND session_id != '' ORDER BY timestamp LIMIT 1"
        ),
        format!(
            "SELECT SessionId AS session_id, toString(AppName) AS app_name, \
             toString(Timestamp) AS ts FROM rum \
             WHERE tenant_id = '{tenant}' AND TraceId = '{trace}' AND SessionId != '' \
             ORDER BY Timestamp LIMIT 1"
        ),
    ]
}

/// GET /api/v1/rum/trace/{trace_id}/session — the RUM session behind a trace.
pub async fn trace_session(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(trace_id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let mut found = None;
    for sql in trace_session_sql(tenant_id, &trace_id) {
        found = crate::tenant_query(&state.ch, &sql, tenant_id)
            .fetch_optional::<TraceSessionRow>()
            .await
            .map_err(query_failed("trace_session"))?;
        if found.is_some() {
            break;
        }
    }
    let row = found.ok_or((
        StatusCode::NOT_FOUND,
        "no RUM session for trace".to_string(),
    ))?;
    let replay_sql = format!(
        "SELECT count() FROM rum_replay WHERE tenant_id = '{}' AND session_id = '{}'",
        escape_string_literal(tenant_id),
        escape_string_literal(&row.session_id)
    );
    let chunks = crate::tenant_query(&state.ch, &replay_sql, tenant_id)
        .fetch_one::<u64>()
        .await
        .map_err(query_failed("trace_session"))?;
    Ok(Json(serde_json::json!({
        "session_id": row.session_id,
        "app_name": row.app_name,
        "timestamp": row.timestamp,
        "has_replay": chunks > 0,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(body: serde_json::Value) -> SessionsRequest {
        serde_json::from_value(body).unwrap()
    }

    #[test]
    fn session_list_reads_the_rollup_with_raw_filters_and_flags() {
        let req = request(serde_json::json!({
            "app_name": "sh'op",
            "time_range": {"from": "2026-12-01T00:00:00Z", "to": "2026-12-02T00:00:00Z"},
            "filters": [{"field": "browser_name", "op": "=", "value": "Firefox"}],
            "sort": "frustration", "has_error": true, "has_replay": false,
            "limit": 5000, "offset": 20,
        }));
        let sql = sessions_sql("`.inner_id.x`", "t1", &req, false);
        assert!(
            sql.contains("FROM `.inner_id.x` WHERE tenant_id = 't1'"),
            "{sql}"
        );
        assert!(sql.contains("AppName = 'sh''op'"), "{sql}");
        assert!(sql.contains("SessionId IN (SELECT SessionId FROM rum PREWHERE tenant_id = 't1'"));
        assert!(sql.contains("BrowserName = 'Firefox'"), "{sql}");
        assert!(sql.contains("HAVING max(last_seen) >= "), "{sql}");
        assert!(
            sql.contains("AND NOT (has_replay) AND error_count > 0 ORDER"),
            "{sql}"
        );
        assert!(
            sql.contains("ORDER BY frustration_count DESC, start_time DESC LIMIT 500 OFFSET 20")
        );
        assert!(!sql.contains('?'), "bind placeholder in {sql}");
        let count = sessions_sql("`.inner_id.x`", "t1", &req, true);
        assert!(count.starts_with("SELECT count() FROM (SELECT "));
        assert!(!count.contains("ORDER BY"));
    }

    #[test]
    fn unfiltered_session_list_has_no_raw_subquery() {
        let req = request(serde_json::json!({
            "time_range": {"from": "2026-12-01T00:00:00Z", "to": "2026-12-02T00:00:00Z"},
        }));
        let sql = sessions_sql("t", "t1", &req, false);
        assert!(!sql.contains("FROM rum "), "{sql}");
        assert!(!sql.contains("AppName"), "{sql}");
        assert!(
            sql.ends_with("ORDER BY start_time DESC LIMIT 100 OFFSET 0"),
            "{sql}"
        );
    }

    #[test]
    fn stats_count_sessions_bounces_and_visitors() {
        let clauses = session_clauses(&[], "2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z", "t1");
        let sql = session_stats_sql(&clauses);
        assert!(sql.contains("countIf(pv = 1 AND duration_ms < 10000 AND clicks = 0)"));
        assert!(sql.contains("if(max(AnonymousId) != '', max(AnonymousId), SessionId) AS visitor"));
        assert!(sql.contains("SessionId != ''"), "{sql}");
        assert!(!sql.contains('?'));
    }

    #[test]
    fn link_queries_escape_ids() {
        let sql = session_traces_sql("t1", "s'1");
        assert!(sql.contains("SessionId = 's''1'"));
        assert!(sql.contains("argMin(span_name, tuple(parent_span_id != '', timestamp))"));
        let [spans, rum] = trace_session_sql("t1", "abc'?");
        assert!(spans.contains("trace_id = 'abc''\\x3F'"), "{spans}");
        assert!(spans.contains("kind = 'CLIENT'"));
        assert!(
            !spans.contains("AS timestamp"),
            "alias must not shadow the column"
        );
        assert!(rum.contains("TraceId = 'abc''\\x3F'"));
    }
}
