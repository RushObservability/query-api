mod explanation;
pub use explanation::explain;

use crate::handlers::users::{require_auth, require_write};
use crate::models::query::TimeRange;
use crate::models::trace::SlimEvent;
use crate::pagination::{self, CursorPosition};
use crate::query_builder::escape_string_literal;
use crate::timestamps::TimestampExt;
use crate::{AppState, TenantContext};
use axum::{
    Json,
    extract::{Extension, Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct FunnelStep {
    pub label: String,
    pub service_name: Option<String>,
    pub http_path_prefix: Option<String>,
    pub min_status_code: Option<u16>,
    pub max_status_code: Option<u16>,
}

#[derive(Debug, Deserialize)]
pub struct FunnelRequest {
    pub name: String,
    pub steps: Vec<FunnelStep>,
}

impl FunnelRequest {
    fn validated_steps_json(&self) -> Result<String, (StatusCode, String)> {
        if self.name.trim().is_empty() {
            return Err((StatusCode::BAD_REQUEST, "name required".to_string()));
        }
        if self.name.len() > 255 {
            return Err((
                StatusCode::BAD_REQUEST,
                "name must not exceed 255 characters".to_string(),
            ));
        }
        if self.steps.len() < 2 {
            return Err((
                StatusCode::BAD_REQUEST,
                "funnel requires at least 2 steps".to_string(),
            ));
        }
        if self.steps.len() > 10 {
            return Err((
                StatusCode::BAD_REQUEST,
                "funnel supports at most 10 steps".to_string(),
            ));
        }
        if self.steps.iter().any(|step| {
            matches!((step.min_status_code, step.max_status_code), (Some(min), Some(max)) if min > max)
        }) {
            return Err((
                StatusCode::BAD_REQUEST,
                "minimum status cannot exceed maximum status".to_string(),
            ));
        }
        serde_json::to_string(&self.steps).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
    }
}

#[derive(Clone, Copy)]
pub enum TraceGroup {
    Reached,
    Dropped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunnelTraceQuery {
    #[serde(flatten)]
    range: TimeRange,
    scope: String,
}

#[derive(Debug, Deserialize)]
pub struct FunnelTraceRequest {
    query: FunnelTraceQuery,
    // One-based step the trace reached or first missed.
    step: usize,
    cursor: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct FunnelResponse {
    pub id: String,
    pub name: String,
    pub steps: Vec<FunnelStep>,
    pub created_at: String,
}

#[derive(Debug, Serialize)]
pub struct FunnelResultStep {
    pub label: String,
    pub count: u64,
    pub pct_of_first: f64,
    pub pct_of_prev: f64,
    pub drop_off: u64,
}

#[derive(Debug, Serialize)]
pub struct FunnelResult {
    pub funnel_id: String,
    pub ordered: bool,
    pub step_query: FunnelTraceQuery,
    pub drop_off_query: FunnelTraceQuery,
    pub steps: Vec<FunnelResultStep>,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct FunnelCounts {
    counts: Vec<u64>,
}

fn step_condition(step: &FunnelStep) -> String {
    let mut conditions = Vec::new();
    if let Some(service) = &step.service_name {
        let service = escape_string_literal(service);
        conditions.push(format!("service_name = '{service}'"));
    }
    if let Some(prefix) = &step.http_path_prefix {
        let prefix = escape_string_literal(prefix);
        conditions.push(format!("startsWith(http_path, '{prefix}')"));
    }
    if let Some(min) = step.min_status_code {
        conditions.push(format!("http_status_code >= {min}"));
    }
    if let Some(max) = step.max_status_code {
        conditions.push(format!("http_status_code <= {max}"));
    }
    if conditions.is_empty() {
        return "1".to_owned();
    }
    conditions.join(" AND ")
}

// Each trace advances at most once per step. Keep the earliest reachable time and
// every reachable (time, span ID) pair so tied retries don't depend on row order.
// At equal start times only a direct parent link proves which span came first.
fn progress_sql(
    steps: &[FunnelStep],
    tenant_id: &str,
    from: i64,
    to: i64,
    include_entry: bool,
) -> String {
    progress_sql_scoped(steps, tenant_id, from, to, include_entry, None)
}

pub(super) fn progress_sql_scoped(
    steps: &[FunnelStep],
    tenant_id: &str,
    from: i64,
    to: i64,
    include_entry: bool,
    scope: Option<(usize, &str, &str)>,
) -> String {
    let output = if include_entry {
        Output::Entry
    } else {
        Output::Depth
    };
    ordered_query(steps, tenant_id, from, to, output, scope)
}

#[derive(PartialEq)]
enum Output {
    Depth,
    Entry,
    Transition,
}

fn ordered_query(
    steps: &[FunnelStep],
    tenant_id: &str,
    from: i64,
    to: i64,
    output: Output,
    scope: Option<(usize, &str, &str)>,
) -> String {
    let tenant = escape_string_literal(tenant_id);
    let scope_filter = scope
        .map(|(_, _, filter)| format!("AND ({filter})"))
        .unwrap_or_default();
    let mut predicates = Vec::new();
    let mut candidates = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        let mut condition = step_condition(step);
        if let Some((source, filter, _)) = scope
            && source == i
        {
            condition.push_str(&format!(" AND ({filter})"));
        }
        // A status describes the response, which can follow work inside this span.
        let event = if step.min_status_code.is_some() || step.max_status_code.is_some() {
            predicates.push(format!(
                "({condition} AND duration_ns <= toUInt64({to} - started)) AS step_{i}"
            ));
            "closed"
        } else {
            predicates.push(format!("({condition}) AS step_{i}"));
            "opened"
        };
        candidates.push(format!("groupArrayIf({event}, step_{i})"));
    }
    let any_step = (0..steps.len())
        .map(|i| format!("step_{i}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    // A transition needs the earliest reachable source span and the first
    // eligible next event. Use the very same fold, including ties and retries.
    let transition = output == Output::Transition;
    let target = transition.then(|| candidates.pop().expect("validated transition"));
    let first = &candidates[0];
    let progress = if candidates.len() == 1 {
        format!("advance(toUInt64(0), {first})")
    } else {
        let rest = candidates[1..].join(", ");
        format!(
            "arrayFold(
               (prev, events) -> if(empty(prev.3), prev,
                   advance(prev.1, eligible(prev, events))),
               [{rest}], advance(toUInt64(0), {first})
           )"
        )
    };
    let (extra_id, source, projection) = if let Some(target) = target {
        (
            ", span_id",
            ", arrayMin(e -> (e.1, e.4), valid).2",
            format!(
                "progress.1 AS reached, progress.2 AS source_ns, progress.4 AS source_id,
                     arrayMin(e -> e.1, eligible(progress, {target})) AS target_ns"
            ),
        )
    } else {
        (
            "",
            "",
            if steps.len() == 1 {
                "1 AS reached"
            } else {
                "progress.1 AS reached"
            }
            .to_owned(),
        )
    };
    let predicates = predicates.join(",\n             ");
    // Only the trace list needs the earliest matching entry span and its metadata.
    let entry = if output == Output::Entry {
        ", minIf((started, span_id, service_name, span_name, http_method, http_path,
                    http_status_code, duration_ns, status), step_0) AS entry"
    } else {
        ""
    };
    format!(
        "WITH
             toUnixTimestamp64Nano(timestamp) AS started,
             (started, span_id, parent_span_id{extra_id}) AS opened,
             (started + duration_ns, '', ''{extra_id}) AS closed,
             {predicates},
             (prev, events) -> arrayFilter(e ->
                 e.1 > prev.2 OR
                 (e.1 = prev.2 AND notEmpty(e.3) AND e.2 != e.3 AND has(prev.3, (e.1, e.3))),
                 events) AS eligible,
             (depth, valid) -> (
                 depth + toUInt64(notEmpty(valid)),
                 arrayMin(e -> e.1, valid),
                 arrayMap(e -> (e.1, e.2), valid){source}
             ) AS advance,
             {progress} AS progress
           SELECT trace_id, {projection}{entry}
           FROM spans
           PREWHERE tenant_id = '{tenant}'
             AND timestamp >= fromUnixTimestamp64Nano({from}, 'UTC')
             AND timestamp <= fromUnixTimestamp64Nano({to}, 'UTC')
           WHERE notEmpty(trace_id) AND trace_id != '00000000000000000000000000000000'
             {scope_filter}
             AND ({any_step})
           GROUP BY trace_id"
    )
}

fn validate_run_range(
    req: &TimeRange,
    max_seconds: u64,
) -> Result<(i64, i64), (StatusCode, String)> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            "from and to must be an ordered time range within the query workload limit".to_string(),
        )
    };
    let range = crate::query_governor::ValidatedTimeRange::parse(&req.from, &req.to, max_seconds)
        .map_err(|_| invalid())?;
    Ok((
        range.from.unix_nanos().ok_or_else(invalid)?,
        range.to.unix_nanos().ok_or_else(invalid)?,
    ))
}

pub async fn list_funnels(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if !crate::request_auth::is_guest_read() {
        require_auth(&state, &headers).await?;
    }
    let rows = state
        .config_db
        .list_funnels(&tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?;
    let funnels: Vec<FunnelResponse> = rows
        .into_iter()
        .filter_map(|(id, name, steps_json, created_at)| {
            let steps: Vec<FunnelStep> = serde_json::from_str(&steps_json).ok()?;
            Some(FunnelResponse {
                id,
                name,
                steps,
                created_at,
            })
        })
        .collect();
    Ok(Json(serde_json::json!({ "funnels": funnels })))
}

pub async fn create_funnel(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Json(req): Json<FunnelRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let steps_json = req.validated_steps_json()?;
    let id = uuid::Uuid::new_v4().to_string();
    state
        .config_db
        .create_funnel(&id, &req.name, &steps_json, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("funnel.create", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("funnel", id.clone())
                .outcome("success")
                .changes(
                    serde_json::json!({ "name": req.name, "steps": req.steps.len() }).to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({ "id": id, "ok": true })),
    ))
}

pub async fn update_funnel(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<FunnelRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let steps_json = req.validated_steps_json()?;
    let created_at = state
        .config_db
        .update_funnel(&id, &tenant.tenant_id, &req.name, &steps_json)
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "funnel not found".to_string()))?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("funnel.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("funnel", id.clone())
                .outcome("success")
                .changes(
                    serde_json::json!({ "name": req.name, "steps": req.steps.len() }).to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(Json(FunnelResponse {
        id,
        name: req.name,
        steps: req.steps,
        created_at,
    }))
}

pub async fn delete_funnel(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let deleted = state
        .config_db
        .delete_funnel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?;
    if !deleted {
        return Err((StatusCode::NOT_FOUND, "funnel not found".to_string()));
    }
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("funnel.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("funnel", id.clone())
                .outcome("success")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(Json(serde_json::json!({ "ok": true })))
}

struct FunnelRun {
    steps: Vec<FunnelStep>,
    from: i64,
    to: i64,
    scope: String,
}

async fn load_run(
    state: &AppState,
    headers: &HeaderMap,
    tenant_id: &str,
    id: &str,
    range: &TimeRange,
) -> Result<FunnelRun, (StatusCode, String)> {
    require_write(state, headers).await?;
    let max_range = crate::query_governor::active_budget()
        .map_or(30 * 86400, |budget| budget.max_time_range_secs);
    let (from, to) = validate_run_range(range, max_range)?;
    let row = state
        .config_db
        .get_funnel(id, tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "funnel not found".to_string()))?;

    let steps: Vec<FunnelStep> = serde_json::from_str(&row.2)
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?;

    if !(2..=10).contains(&steps.len()) {
        return Err(crate::api_error::internal_legacy(
            "funnels",
            "invalid stored step count",
        ));
    }
    let scope = pagination::query_scope(tenant_id, "funnel", id, range, &[], Some(&row.2));
    Ok(FunnelRun {
        steps,
        from,
        to,
        scope,
    })
}

pub async fn run_funnel(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<TimeRange>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let run = load_run(&state, &headers, &tenant.tenant_id, &id, &req).await?;
    let progress = progress_sql(&run.steps, &tenant.tenant_id, run.from, run.to, false);
    let counts = (1..=run.steps.len())
        .map(|i| format!("countIf(reached >= {i})"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT [{counts}] AS counts FROM ({progress})");
    let row = crate::tenant_query(&state.ch, &sql, &tenant.tenant_id)
        .fetch_one::<FunnelCounts>()
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?;
    let query = FunnelTraceQuery {
        range: req,
        scope: run.scope,
    };
    Ok(Json(FunnelResult {
        funnel_id: id,
        ordered: true,
        step_query: query.clone(),
        drop_off_query: query,
        steps: result_steps(&run.steps, &row.counts),
    }))
}

pub async fn funnel_traces(
    Extension(group): Extension<TraceGroup>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<FunnelTraceRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let run = load_run(&state, &headers, tenant_id, &id, &req.query.range).await?;
    if run.scope != req.query.scope {
        return Err((
            StatusCode::CONFLICT,
            "Funnel changed. Refresh the report and try again.".into(),
        ));
    }
    if !(1..=run.steps.len()).contains(&req.step) {
        return Err((StatusCode::BAD_REQUEST, "invalid funnel step".into()));
    }
    // Only fold through the selected step. Traces that continued past it still count.
    let (depth, scope) = match group {
        TraceGroup::Reached => (req.step, format!("{}:reached:{}", run.scope, req.step)),
        TraceGroup::Dropped if req.step > 1 => {
            (req.step - 1, format!("{}:{}", run.scope, req.step))
        }
        TraceGroup::Dropped => {
            return Err((StatusCode::BAD_REQUEST, "invalid drop-off step".into()));
        }
    };
    let limit = req.limit.unwrap_or(50).clamp(1, 100);
    let mut before = String::new();
    if let Some(token) = req.cursor {
        let invalid = (StatusCode::BAD_REQUEST, "invalid funnel cursor".to_string());
        let pos = pagination::decode(&state.config_db, &token, "funnel", &scope)
            .map_err(|_| invalid.clone())?;
        let [trace_id] = pos.tie.as_slice() else {
            return Err(invalid);
        };
        before = format!(
            "AND (entry.1, trace_id) < ({}, '{}')",
            pos.timestamp_ns,
            escape_string_literal(trace_id)
        );
    }

    // Later steps cannot affect membership. Page *after* folding each whole trace.
    let progress = progress_sql(&run.steps[..req.step], tenant_id, run.from, run.to, true);
    let sql = format!(
        "SELECT entry.1 AS timestamp, entry.3 AS service_name, entry.4 AS span_name,
                entry.5 AS http_method, entry.6 AS http_path, entry.7 AS http_status_code,
                entry.8 AS duration_ns, entry.9 AS status, trace_id, entry.2 AS span_id
         FROM ({progress})
         WHERE reached = {depth} {before}
         ORDER BY entry.1 DESC, trace_id DESC LIMIT {}",
        limit + 1
    );
    let mut rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<SlimEvent>()
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels", e))?;
    let next_cursor = (rows.len() > limit).then(|| {
        let row = &rows[limit - 1];
        pagination::encode(
            &state.config_db,
            "funnel",
            &scope,
            CursorPosition {
                timestamp_ns: row.timestamp,
                tie: vec![row.trace_id.clone()],
            },
        )
    });
    rows.truncate(limit);
    Ok(Json(
        serde_json::json!({ "rows": rows, "next_cursor": next_cursor }),
    ))
}

fn result_steps(steps: &[FunnelStep], step_counts: &[u64]) -> Vec<FunnelResultStep> {
    let first = *step_counts.first().unwrap_or(&0) as f64;
    let mut result_steps: Vec<FunnelResultStep> = Vec::new();
    let mut prev = 0u64;

    for (i, (step, &count)) in steps.iter().zip(step_counts.iter()).enumerate() {
        let pct_of_first = if first > 0.0 {
            (count as f64 / first) * 100.0
        } else {
            0.0
        };
        let pct_of_prev = if i == 0 {
            100.0
        } else if prev > 0 {
            (count as f64 / prev as f64) * 100.0
        } else {
            0.0
        };
        let drop_off = if i == 0 {
            0
        } else {
            prev.saturating_sub(count)
        };
        result_steps.push(FunnelResultStep {
            label: step.label.clone(),
            count,
            pct_of_first,
            pct_of_prev,
            drop_off,
        });
        prev = count;
    }

    result_steps
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_range_is_capped_by_the_workload_limit() {
        let run = |from: &str, to: &str| TimeRange {
            from: from.into(),
            to: to.into(),
        };
        let week = 7 * 86400;
        assert!(
            validate_run_range(&run("1970-01-01T00:00:00Z", "2100-01-01T00:00:00Z"), week).is_err()
        );
        assert!(
            validate_run_range(&run("2026-01-01T01:00:00Z", "2026-01-01T00:00:00Z"), week).is_err()
        );
        assert!(validate_run_range(&run("yesterday", "2026-01-01T00:00:00Z"), week).is_err());
        assert!(
            validate_run_range(
                &run("2026-01-01T00:00:00.000Z", "2026-01-01T01:00:00.000Z"),
                week
            )
            .is_ok()
        );
    }

    #[test]
    fn funnel_mutations_write_audit_events() {
        let source = include_str!("funnels.rs");
        let handler = |name: &str| {
            source
                .split(&format!("pub async fn {name}("))
                .nth(1)
                .unwrap()
                .split("pub async fn ")
                .next()
                .unwrap()
                .to_string()
        };
        let create = handler("create_funnel");
        assert!(create.contains("AuditEvent::new(\"funnel.create\", \"user\")"));
        let update = handler("update_funnel");
        assert!(update.contains("AuditEvent::new(\"funnel.update\", \"user\")"));
        assert!(update.find("funnel not found").unwrap() < update.find("funnel.update").unwrap());
        let delete = handler("delete_funnel");
        assert!(delete.contains("AuditEvent::new(\"funnel.delete\", \"user\")"));
        // Only a delete that removed a funnel is audited as a success.
        assert!(delete.find("funnel not found").unwrap() < delete.find("funnel.delete").unwrap());
    }

    #[test]
    fn step_filters_escape_literals_and_preserve_literal_path_prefixes() {
        let step = FunnelStep {
            label: "checkout".into(),
            service_name: Some("svc'?".into()),
            http_path_prefix: Some("/a_b%?'".into()),
            min_status_code: None,
            max_status_code: None,
        };
        let sql = progress_sql(&[step.clone(), step], "t?'", 1, 2, true);
        assert!(
            !sql.contains('?'),
            "raw ? would be a bind placeholder: {sql}"
        );
        assert!(sql.contains("tenant_id = 't\\x3F'''"));
        assert!(sql.contains("service_name = 'svc''\\x3F'"));
        assert!(sql.contains("startsWith(http_path, '/a_b%\\x3F''')"));
    }
}
