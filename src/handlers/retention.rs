use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};

use crate::AppState;
use crate::clickhouse_config::GlobalRetention;
use crate::config::TenantRetentionRules;
use crate::handlers::users::require_admin;

#[derive(serde::Serialize)]
pub struct GlobalRetentionResponse {
    pub default_days: i32,
    /// Per-signal caps (0 = inherit default_days).
    pub logs_days: i32,
    pub metrics_days: i32,
    pub apm_days: i32,
    /// Resolved caps actually applied (per-signal value if set, else default).
    pub effective_logs: i32,
    pub effective_metrics: i32,
    pub effective_apm: i32,
    /// Session replay chunks; separate from the APM retention.
    pub rum_replay_retention_days: u32,
}

impl GlobalRetentionResponse {
    fn new(g: GlobalRetention, rum_replay_retention_days: u32) -> Self {
        GlobalRetentionResponse {
            default_days: g.default_days,
            logs_days: g.logs_days,
            metrics_days: g.metrics_days,
            apm_days: g.apm_days,
            effective_logs: g.effective_logs(),
            effective_metrics: g.effective_metrics(),
            effective_apm: g.effective_apm(),
            rum_replay_retention_days,
        }
    }
}

const RUM_REPLAY_RETENTION_KEY: &str = "rum_replay_retention_days";
const DEFAULT_RUM_REPLAY_RETENTION_DAYS: u32 = 7;
const MAX_RETENTION_DAYS: u32 = 3650;

/// `rum_replay_retention_days` from the settings store (default 7).
pub(crate) async fn rum_replay_retention_days(
    config_db: &crate::clickhouse_config::ConfigDb,
) -> anyhow::Result<u32> {
    Ok(config_db
        .get_setting(RUM_REPLAY_RETENTION_KEY)
        .await?
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|days| (1..=MAX_RETENTION_DAYS).contains(days))
        .unwrap_or(DEFAULT_RUM_REPLAY_RETENTION_DAYS))
}

#[derive(serde::Deserialize)]
pub struct SetGlobalRetentionRequest {
    pub default_days: i32,
    /// 0 (or null) = inherit default_days.
    #[serde(default)]
    pub logs_days: i32,
    #[serde(default)]
    pub metrics_days: i32,
    #[serde(default)]
    pub apm_days: i32,
    /// Omitted = unchanged.
    #[serde(default)]
    pub rum_replay_retention_days: Option<u32>,
}

/// GET /api/v1/retention/global
pub async fn get_global_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    let internal = |_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    };
    let g = state
        .config_db
        .get_global_retention()
        .await
        .map_err(internal)?
        // Sane default if the store hasn't been seeded yet.
        .unwrap_or(GlobalRetention {
            default_days: 365,
            logs_days: 0,
            metrics_days: 0,
            apm_days: 0,
        });
    let replay_days = rum_replay_retention_days(&state.config_db)
        .await
        .map_err(internal)?;
    Ok(Json(GlobalRetentionResponse::new(g, replay_days)))
}

/// PUT /api/v1/retention/global
pub async fn set_global_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<SetGlobalRetentionRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    if req.default_days < 1 {
        return Err((
            StatusCode::BAD_REQUEST,
            "default_days must be >= 1".to_string(),
        ));
    }
    for (label, v) in [
        ("logs_days", req.logs_days),
        ("metrics_days", req.metrics_days),
        ("apm_days", req.apm_days),
    ] {
        if v < 0 {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("{label} must be >= 0 (0 = inherit default)"),
            ));
        }
    }
    if req
        .rum_replay_retention_days
        .is_some_and(|days| !(1..=MAX_RETENTION_DAYS).contains(&days))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("rum_replay_retention_days must be between 1 and {MAX_RETENTION_DAYS}"),
        ));
    }
    let replay_before = match req.rum_replay_retention_days {
        Some(_) => Some(
            rum_replay_retention_days(&state.config_db)
                .await
                .map_err(|_| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "internal error".to_string(),
                    )
                })?,
        ),
        None => None,
    };
    if let Some(days) = req.rum_replay_retention_days {
        state
            .config_db
            .set_setting(RUM_REPLAY_RETENTION_KEY, &days.to_string())
            .await
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal error".to_string(),
                )
            })?;
    }
    state
        .config_db
        .set_global_retention(
            req.default_days,
            req.logs_days,
            req.metrics_days,
            req.apm_days,
        )
        .await
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?;

    // AUDIT: global retention update.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("retention.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("retention", "global")
                .changes(
                    serde_json::json!({
                        "scope": "global",
                        "default_days": req.default_days,
                        "logs_days": req.logs_days,
                        "metrics_days": req.metrics_days,
                        "apm_days": req.apm_days,
                        "rum_replay_retention_days": {
                            "before": replay_before,
                            "after": req.rum_replay_retention_days,
                        },
                    })
                    .to_string(),
                )
                .description("global retention updated")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    get_global_retention(State(state), headers).await
}

#[derive(serde::Deserialize)]
pub struct SetRetentionRequest {
    pub metrics_days: Option<i32>,
    pub traces_days: Option<i32>,
    pub logs_days: Option<i32>,
}

#[derive(Default, serde::Serialize)]
pub struct TenantRetentionResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run: Option<crate::retention_enforcer::LastRun>,
    pub metrics_days: Option<i32>,
    pub traces_days: Option<i32>,
    pub logs_days: Option<i32>,
}

impl TenantRetentionResponse {
    pub(super) fn set(&mut self, signal: &str, days: i32) {
        match signal {
            "metrics" => self.metrics_days = Some(days),
            "traces" => self.traces_days = Some(days),
            "logs" => self.logs_days = Some(days),
            _ => {}
        }
    }
}

#[derive(serde::Serialize)]
struct RetentionRulesResponse {
    #[serde(flatten)]
    policy: TenantRetentionRules,
    limits: std::collections::BTreeMap<&'static str, i32>,
    enabled: bool,
    dry_run: bool,
}

async fn retention_tenant_name(state: &AppState, id: &str) -> Result<String, (StatusCode, String)> {
    use crate::handlers::tenants::reject_audit_tenant;
    reject_audit_tenant(id)?;
    let db = &state.config_db;
    let internal = |e| crate::api_error::internal_legacy("loading tenant retention rules", e);
    let (_, name, ..) = db
        .get_tenant(id)
        .await
        .map_err(internal)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;
    reject_audit_tenant(&name)?;
    Ok(name)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataQuery {
    signal: String,
    field: Option<String>,
    key: Option<String>,
    #[serde(default)]
    prefix: String,
}

pub async fn tenant_retention_metadata(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<MetadataQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let name = retention_tenant_name(&state, &id).await?;
    if !matches!(query.signal.as_str(), "logs" | "traces") {
        return Err((StatusCode::BAD_REQUEST, "Select logs or traces".into()));
    }
    if query.prefix.len() > 256
        || query.prefix.contains(char::is_control)
        || (!query.prefix.is_empty() && query.field.as_deref() != Some("service_name"))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Invalid service name prefix".into(),
        ));
    }
    if let Some(field) = &query.field
        && (query.key.is_some()
            || !crate::config::retention_search_field(&query.signal, field)
            || field == "body")
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Unsupported suggestion field".into(),
        ));
    }
    if let Some(key) = query.key.as_ref().or(query.field.as_ref()) {
        crate::config::validate_retention_key(key)
            .map_err(|e| (StatusCode::BAD_REQUEST, e.into()))?;
        let lower = key.to_ascii_lowercase();
        if [
            "password",
            "secret",
            "token",
            "authorization",
            "cookie",
            "api_key",
            "apikey",
            "api-key",
        ]
        .iter()
        .any(|s| lower.contains(s))
        {
            return Ok(Json(Vec::new()));
        }
    }
    let items = crate::retention_enforcer::retention_metadata(
        &state.ch,
        &id,
        &name,
        &query.signal,
        query.key.as_deref(),
        query.field.as_deref(),
        &query.prefix,
    )
    .await
    .map_err(|e| crate::api_error::internal_legacy("reading retention metadata", e))?;
    state.audit.log(
        crate::audit::AuditEvent::new("tenant.retention_metadata_read", "user")
            .actor(caller.0, caller.1)
            .tenant(id.clone())
            .resource("retention_rules", &id)
            .changes(serde_json::json!({"signal":query.signal,"values":query.key.is_some() || query.field.is_some(),"count":items.len()}).to_string())
            .context(crate::audit::actor_context_from_headers(&headers))
    ).await;
    Ok(Json(items))
}

async fn retention_rules(
    state: &AppState,
    id: &str,
) -> Result<RetentionRulesResponse, (StatusCode, String)> {
    retention_tenant_name(state, id).await?;
    let db = &state.config_db;
    let internal = |e| crate::api_error::internal_legacy("loading tenant retention rules", e);
    let global = db
        .get_global_retention()
        .await
        .map_err(internal)?
        .unwrap_or(GlobalRetention {
            default_days: 365,
            logs_days: state.config.effective_logs_ttl_days() as i32,
            metrics_days: state.config.effective_metrics_ttl_days() as i32,
            apm_days: state.config.effective_traces_ttl_days() as i32,
        });
    let mut limits = std::collections::BTreeMap::from([
        ("logs", global.effective_logs()),
        ("metrics", global.effective_metrics()),
        ("traces", global.effective_apm()),
    ]);
    for (signal, days) in db.get_tenant_retention(id).await.map_err(internal)? {
        if let Some(limit) = limits.get_mut(signal.as_str()) {
            *limit = (*limit).min(days);
        }
    }
    let policy = db.tenant_retention_rules(id).await.map_err(internal)?;
    Ok(RetentionRulesResponse {
        policy,
        limits,
        enabled: state.config.retention.enforcer.enabled,
        dry_run: state.config.retention.enforcer.dry_run,
    })
}

pub async fn get_tenant_retention_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    retention_rules(&state, &id).await.map(Json)
}

async fn save_rules(
    state: &AppState,
    id: &str,
    current: &RetentionRulesResponse,
    policy: &TenantRetentionRules,
) -> Result<(), (StatusCode, String)> {
    policy
        .validate()
        .map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;
    // Existing mixed policies keep their original behavior until an admin selects a mode.
    for keep in &policy.keep_only {
        if policy.rules.iter().any(|rule| rule.signal == keep.signal) {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("Choose either Keep or Drop for {}", keep.signal),
            ));
        }
    }
    let check = async |label: &str, signal: &str, days: i32, op: &str, value: &str| {
        let limit = current.limits[signal];
        if days > limit {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("{label} exceeds the {limit}-day retention limit"),
            ));
        }
        if op == "regex" {
            state.config_db.check_retention_regex(value).await.map_err(|_| (
                StatusCode::BAD_REQUEST, format!("{label} could not be validated by ClickHouse. Check the RE2 expression.")
            ))?;
        }
        Ok(())
    };
    for (i, rule) in policy.rules.iter().enumerate() {
        let label = format!("Drop rule {}", i + 1);
        check(
            &label,
            &rule.signal,
            rule.retain_days,
            &rule.op,
            &rule.value,
        )
        .await?;
        for term in &rule.and {
            check(
                &label,
                &rule.signal,
                rule.retain_days,
                &term.op,
                &term.value,
            )
            .await?;
        }
    }
    for keep in &policy.keep_only {
        for condition in &keep.matches {
            check(
                "Keep rule",
                &keep.signal,
                keep.delete_others_after_days,
                &condition.op,
                &condition.value,
            )
            .await?;
            for term in &condition.and {
                check(
                    "Keep rule",
                    &keep.signal,
                    keep.delete_others_after_days,
                    &term.op,
                    &term.value,
                )
                .await?;
            }
        }
    }
    state
        .config_db
        .save_tenant_retention_rules(id, policy)
        .await
        .map_err(|e| crate::api_error::internal_legacy("saving tenant retention rules", e))
}

// Filter values may include URLs with sensitive parameters.
fn audit_summary(policy: &TenantRetentionRules) -> serde_json::Value {
    let rules = policy
        .rules
        .iter()
        .map(|r| {
            serde_json::json!({
                "signal": r.signal, "field": r.field, "op": r.op, "days": r.retain_days, "additional_filters": r.and.len(),
            })
        })
        .collect::<Vec<_>>();
    let keep = policy.keep_only.iter().map(|k| serde_json::json!({
        "signal": k.signal, "delete_others_after_days": k.delete_others_after_days,
        "matches": k.matches.iter().map(|m| serde_json::json!({"field":m.field, "op":m.op, "additional_filters": m.and.len()})).collect::<Vec<_>>(),
    })).collect::<Vec<_>>();
    serde_json::json!({"rules": rules, "keep_only": keep})
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetRetentionRules {
    rules: Vec<crate::config::TenantRetentionRule>,
    keep_only: Option<Vec<crate::config::KeepOnly>>,
}

pub async fn set_tenant_retention_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<SetRetentionRules>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let mut current = retention_rules(&state, &id).await?;
    let missing_keep_list = request.keep_only.is_none() && !current.policy.keep_only.is_empty();
    let policy = TenantRetentionRules {
        rules: request.rules,
        keep_only: request.keep_only.unwrap_or_default(),
    };
    let result = if missing_keep_list {
        Err((
            StatusCode::CONFLICT,
            "This tenant has Keep rules. Reload the retention editor before saving.".to_string(),
        ))
    } else {
        save_rules(&state, &id, &current, &policy).await
    };
    let before = audit_summary(&current.policy);
    let after = result.is_ok().then(|| audit_summary(&policy));
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("retention.update", "user")
                .actor(caller.0, caller.1)
                .tenant(id.clone())
                .resource("retention_rules", &id)
                .outcome(if result.is_ok() { "success" } else { "failure" })
                .changes(serde_json::json!({ "before": before, "after": after }).to_string())
                .description("tenant retention rules")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    result?;
    current.policy = policy;
    Ok(Json(current))
}

/// GET /api/v1/tenants/{id}/retention
pub async fn get_tenant_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    crate::handlers::tenants::reject_audit_tenant(&id)?;
    // Verify tenant exists
    state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    let overrides = state
        .config_db
        .get_tenant_retention(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;

    let mut resp = TenantRetentionResponse::default();
    match crate::retention_enforcer::latest_runs(&state.admin_ch, Some(&id)).await {
        Ok(mut runs) => resp.last_run = runs.remove(&id),
        Err(error) => tracing::warn!(%error, "retention run history unavailable"),
    }
    for (signal, days) in overrides {
        resp.set(&signal, days);
    }

    Ok(Json(resp))
}

/// PUT /api/v1/tenants/{id}/retention
pub async fn set_tenant_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<SetRetentionRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    crate::handlers::tenants::reject_audit_tenant(&id)?;
    // Verify tenant exists
    state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    // Validate: days must be positive if provided
    for (label, val) in [
        ("metrics_days", req.metrics_days),
        ("traces_days", req.traces_days),
        ("logs_days", req.logs_days),
    ] {
        if let Some(d) = val {
            if d < 1 {
                return Err((StatusCode::BAD_REQUEST, format!("{label} must be >= 1")));
            }
        }
    }

    // Clamp against the global caps — a tenant cannot exceed the global maximum
    // for a signal (the table TTL would already have dropped the data anyway).
    let global = state
        .config_db
        .get_global_retention()
        .await
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?
        .unwrap_or(GlobalRetention {
            default_days: 365,
            logs_days: 0,
            metrics_days: 0,
            apm_days: 0,
        });
    for (label, val, max) in [
        ("metrics_days", req.metrics_days, global.effective_metrics()),
        ("traces_days", req.traces_days, global.effective_apm()),
        ("logs_days", req.logs_days, global.effective_logs()),
    ] {
        if let Some(d) = val {
            if d > max {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("{label} ({d}d) exceeds the global maximum of {max}d"),
                ));
            }
        }
    }

    // Upsert provided values, delete omitted ones (null = fall back to global)
    let signals = [
        ("metrics", req.metrics_days),
        ("traces", req.traces_days),
        ("logs", req.logs_days),
    ];

    for (signal, maybe_days) in signals {
        match maybe_days {
            Some(days) => {
                state
                    .config_db
                    .set_tenant_retention(&id, signal, days)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = %e, "internal error");
                        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
                    })?;

                state
                    .audit
                    .log(
                        crate::audit::AuditEvent::new("retention.update", "user")
                            .actor(caller.0.clone(), caller.1.clone())
                            .tenant(id.clone())
                            .resource("retention", &id)
                            .changes(
                                serde_json::json!({ "signal": signal, "days": days }).to_string(),
                            )
                            .description("tenant retention updated")
                            .context(crate::audit::actor_context_from_headers(&headers)),
                    )
                    .await;
            }
            None => {
                let deleted = state
                    .config_db
                    .delete_tenant_retention(&id, signal)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = %e, "internal error");
                        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
                    })?;
                if deleted {
                    state
                        .audit
                        .log(
                            crate::audit::AuditEvent::new("retention.update", "user")
                                .actor(caller.0.clone(), caller.1.clone())
                                .tenant(id.clone())
                                .resource("retention", &id)
                                .changes(
                                    serde_json::json!({ "signal": signal, "days": null })
                                        .to_string(),
                                )
                                .description("tenant retention override removed")
                                .context(crate::audit::actor_context_from_headers(&headers)),
                        )
                        .await;
                }
            }
        }
    }

    // Return current state (auth already verified above)
    get_tenant_retention(State(state), headers, Path(id)).await
}

/// DELETE /api/v1/tenants/{id}/retention/{signal}
pub async fn delete_tenant_retention(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, signal)): Path<(String, String)>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    crate::handlers::tenants::reject_audit_tenant(&id)?;
    // Validate signal name
    if !["metrics", "traces", "logs"].contains(&signal.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid signal: {signal}. Must be one of: metrics, traces, logs"),
        ));
    }

    // Verify tenant exists
    state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    let deleted = state
        .config_db
        .delete_tenant_retention(&id, &signal)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;

    if !deleted {
        return Err((
            StatusCode::NOT_FOUND,
            "no retention override found for this signal".to_string(),
        ));
    }

    // AUDIT: per-tenant retention override removed (revert to global).
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("retention.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("retention", &id)
                .changes(serde_json::json!({ "signal": signal, "days": null }).to_string())
                .description("tenant retention override removed")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(StatusCode::NO_CONTENT)
}
