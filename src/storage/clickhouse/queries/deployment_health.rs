//! Deployment markers are the identity of a rollout. A shared URL contains
//! only opaque identifiers. Resolve the caller's tenant on every read.
mod comparison;
mod evidence;
mod gitops;
#[cfg(test)]
mod tests;

use crate::{
    AppState, TenantContext,
    handlers::users::{require_auth, require_write},
    timestamps::TimestampExt,
};
use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use comparison::{Report, WINDOW};
pub(crate) use gitops::controller_marker;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

type Failure = (StatusCode, String);
fn error(e: impl std::fmt::Display) -> Failure {
    tracing::warn!(error=%e, "deployment assessment unavailable");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "Deployment assessment unavailable".into(),
    )
}
fn missing() -> Failure {
    (
        StatusCode::NOT_FOUND,
        "Deployment assessment not found".into(),
    )
}

#[derive(clickhouse::Row, Deserialize, Serialize)]
struct Release {
    id: String,
    service_name: String,
    version: String,
    environment: String,
    commit_sha: String,
    deployed_ms: i64,
}

#[derive(clickhouse::Row, Deserialize, Serialize)]
struct Entry {
    id: String,
    created_ms: i64,
    outcome: String,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    run: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Save {
    original_id: Option<String>,
}

#[derive(Serialize)]
pub struct Assessment {
    release: Release,
    report: Report,
    history: Vec<Entry>,
}

const RELEASE: &str = "SELECT id,service_name,version,environment,commit_sha,
    toUnixTimestamp64Milli(parseDateTime64BestEffort(deployed_at, 3, 'UTC')) AS deployed_ms
    FROM config_deploy_markers WHERE tenant_id = ?";

async fn release(state: &AppState, tenant: &str, id: &str) -> Result<Release, Failure> {
    state
        .config_db
        .client
        .query(&format!("{RELEASE} AND id = ? LIMIT 1"))
        .bind(tenant)
        .bind(id)
        .fetch_optional::<Release>()
        .await
        .map_err(error)?
        .ok_or_else(missing)
}

async fn saved(state: &AppState, tenant: &str, id: &str, run: &str) -> Result<Report, Failure> {
    let sql = "SELECT report FROM config_deploy_assessments
               WHERE tenant_id = ? AND deploy_id = ? AND id = ? LIMIT 1";
    let json = state
        .config_db
        .client
        .query(sql)
        .bind(tenant)
        .bind(id)
        .bind(run)
        .fetch_optional::<String>()
        .await
        .map_err(error)?
        .ok_or_else(missing)?;
    serde_json::from_str(&json).map_err(error)
}

async fn evaluate(
    state: &AppState,
    tenant: &str,
    marker: &Release,
    original: Option<&Report>,
) -> Result<Report, Failure> {
    let now = OffsetDateTime::now_utc().unix_millis();
    let db = &state.config_db.client;
    let previous = db
        .query(&format!(
            "{RELEASE} AND service_name = ? AND environment = ?
        AND deployed_ms < ? ORDER BY deployed_ms DESC LIMIT 2"
        ))
        .bind(tenant)
        .bind(&marker.service_name)
        .bind(&marker.environment)
        .bind(marker.deployed_ms)
        .fetch_all::<Release>()
        .await
        .map_err(error)?;
    let order = if original.is_some() { "DESC" } else { "ASC" };
    let next = db
        .query(&format!(
            "{RELEASE} AND service_name = ? AND environment = ?
        AND id != ? AND deployed_ms >= ? AND deployed_ms <= ? ORDER BY deployed_ms {order} LIMIT 2"
        ))
        .bind(tenant)
        .bind(&marker.service_name)
        .bind(&marker.environment)
        .bind(&marker.id)
        .bind(marker.deployed_ms)
        .bind(now)
        .fetch_all::<Release>()
        .await
        .map_err(error)?;
    let ambiguous = |rows: &[Release]| matches!(rows, [first,second] if first.deployed_ms == second.deployed_ms);
    let ambiguous_mapping = if original.is_some() {
        ambiguous(&next)
    } else {
        ambiguous(&previous)
    };
    let next = next.first();
    let (version, start, end) = match original {
        None => (
            &marker.version,
            marker.deployed_ms,
            (marker.deployed_ms + WINDOW)
                .min(now)
                .min(next.map_or(now, |m| m.deployed_ms)),
        ),
        Some(old) => {
            let current = next.unwrap_or(marker);
            (
                &current.version,
                (now - old.recheck_window())
                    .max(current.deployed_ms)
                    .max(old.to_ms),
                now,
            )
        }
    };
    let mut report = Report::empty(version, start, end, now);
    report.original_id = original.and_then(|o| o.id.clone());
    if marker.environment.trim().is_empty()
        || version.trim().is_empty()
        || marker.version.trim().is_empty()
    {
        return Ok(report.insufficient(
            "A deploy marker needs an environment and a version that matches service.version.",
        ));
    }
    if ambiguous_mapping || next.is_some_and(|m| m.deployed_ms == marker.deployed_ms) {
        return Ok(report.insufficient(
            "Multiple deploys have the same timestamp. The serving revision is ambiguous.",
        ));
    }
    if end <= start || marker.deployed_ms < WINDOW {
        return Ok(report.insufficient("Waiting for traffic after this deployment."));
    }
    let range = end - start + if original.is_none() { WINDOW } else { 0 };
    if crate::query_governor::active_budget()
        .is_some_and(|b| range as u64 > b.max_time_range_secs * 1000)
    {
        return Ok(report.insufficient("The comparison exceeds this tenant's query window."));
    }
    let data = match evidence::samples(state, tenant, marker, &mut report).await {
        Ok(data) => data,
        Err(e) => {
            tracing::warn!(error=%e,"deployment telemetry query failed");
            return Ok(report.insufficient(
                "The telemetry query did not complete. Retry before judging this release.",
            ));
        }
    };
    if data.is_empty() {
        return Ok(report.insufficient("No mapped server spans. Check the service, environment, version, http.route and cloud.region."));
    }
    let prior = previous.first().map_or("", |r| r.version.as_str());
    report = comparison::assess(report, &data, prior, original);
    if report
        .routes
        .iter()
        .any(|r| r.candidate.total.requests != 0)
    {
        match evidence::transitions(state, tenant, marker, &report).await {
            Ok(rows) => report.transitions = rows,
            Err(e) => {
                tracing::warn!(error=%e,"deployment funnel query failed");
                return Ok(report.insufficient(
                    "The funnel query did not complete. The assessment is incomplete.",
                ));
            }
        }
    }
    Ok(report)
}

pub async fn get(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(selection): Query<Selection>,
) -> Result<Json<Assessment>, Failure> {
    require_auth(&state, &headers).await?;
    let tenant = &tenant.tenant_id;
    let release = release(&state, tenant, &id).await?;
    let sql = "SELECT id, created_ms, outcome FROM config_deploy_assessments
               WHERE tenant_id = ? AND deploy_id = ?
               ORDER BY created_ms DESC, id DESC LIMIT 50";
    let history = state
        .config_db
        .client
        .query(sql)
        .bind(tenant)
        .bind(&id)
        .fetch_all::<Entry>()
        .await
        .map_err(error)?;
    let report = match selection
        .run
        .as_ref()
        .or_else(|| history.first().map(|h| &h.id))
    {
        Some(run) => saved(&state, tenant, &id, run).await?,
        None => evaluate(&state, tenant, &release, None).await?,
    };
    Ok(Json(Assessment {
        release,
        report,
        history,
    }))
}

pub async fn save(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<Save>,
) -> Result<Json<Report>, Failure> {
    let caller = require_write(&state, &headers).await?;
    let tenant = &tenant.tenant_id;
    let marker = release(&state, tenant, &id).await?;
    let original = if let Some(run) = request.original_id {
        let original = saved(&state, tenant, &id, &run).await?;
        if original.original_id.is_some() {
            return Err((
                StatusCode::BAD_REQUEST,
                "Use the original assessment as the baseline".into(),
            ));
        }
        Some(original)
    } else {
        None
    };
    let mut report = evaluate(&state, tenant, &marker, original.as_ref()).await?;
    let run = uuid::Uuid::new_v4().to_string();
    report.id = Some(run.clone());
    let json = serde_json::to_string(&report).map_err(error)?;
    let sql = "INSERT INTO config_deploy_assessments
               (tenant_id, deploy_id, id, created_ms, outcome, report) VALUES (?,?,?,?,?,?)";
    state
        .config_db
        .client
        .query(sql)
        .bind(tenant)
        .bind(&id)
        .bind(&run)
        .bind(report.checked_ms)
        .bind(&report.outcome)
        .bind(json)
        .execute()
        .await
        .map_err(error)?;
    let changes = serde_json::json!({
        "deploy_id": id,
        "original_id": report.original_id,
        "outcome": report.outcome,
    });
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("deploy.assess", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.clone())
                .resource("deploy_assessment", &run)
                .outcome("success")
                .changes(changes.to_string())
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(Json(report))
}
