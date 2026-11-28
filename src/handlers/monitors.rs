use crate::timestamps::TimestampExt;
use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};

use crate::AppState;
use crate::TenantContext;
use crate::handlers::users::{require_principal, require_principal_write};
use crate::models::monitor::*;
use crate::{monitor_engine, monitor_forecast};

#[derive(Debug, serde::Deserialize)]
pub struct EventsQuery {
    #[serde(default = "default_events_limit")]
    pub limit: i64,
}

fn default_events_limit() -> i64 {
    50
}

/// GET /api/v1/monitors — list monitors (tenant-scoped)
pub async fn list_monitors(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let monitors = state
        .config_db
        .list_monitors(&tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;
    let responses: Vec<MonitorResponse> = monitors.into_iter().map(MonitorResponse::from).collect();
    Ok(Json(serde_json::json!({ "monitors": responses })))
}

/// POST /api/v1/monitors — create monitor
pub async fn create_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<CreateMonitorRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    // Validate monitor type
    let valid_types = ["metric", "log", "apm", "composite", "forecast"];
    if !valid_types.contains(&req.monitor_type.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid monitor type: {}", req.monitor_type),
        ));
    }

    // Validate comparator
    if !is_valid_comparator(&req.comparator) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid comparator: {}", req.comparator),
        ));
    }

    // Validate no_data_action
    let valid_nda = ["show", "notify", "resolve"];
    if !valid_nda.contains(&req.no_data_action.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid no_data_action: {}", req.no_data_action),
        ));
    }

    // Validate priority range
    if let Some(p) = req.priority {
        if !(1..=5).contains(&p) {
            return Err((
                StatusCode::BAD_REQUEST,
                "priority must be between 1 and 5".to_string(),
            ));
        }
    }

    let mut group_by = parse_group_by(&req.group_by)?;
    normalize_apm_groups(&req.monitor_type, &req.query_config, &mut group_by);

    // Validate query_config and every field that can influence query construction.
    validate_query_config(&req.monitor_type, &req.query_config, &group_by)?;
    validate_forecast_conditions(
        &req.monitor_type,
        &req.comparator,
        req.critical,
        [req.warning, req.warning_recovery, req.critical_recovery],
    )?;

    validate_threshold_order(
        &req.monitor_type,
        &req.comparator,
        req.critical,
        req.warning,
    )?;
    validate_schedule(
        &req.monitor_type,
        req.eval_window_secs,
        req.eval_interval_secs,
    )?;

    let id = uuid::Uuid::new_v4().to_string();
    let query_config = serde_json::to_string(&req.query_config)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let group_by =
        serde_json::to_string(&group_by).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let notification_channels = serde_json::to_string(&req.notification_channels)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let tags =
        serde_json::to_string(&req.tags).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let composite_monitor_ids = serde_json::to_string(&req.composite_monitor_ids)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    state
        .config_db
        .create_monitor(
            &id,
            &tenant.tenant_id,
            &req.name,
            &req.monitor_type,
            &query_config,
            req.critical,
            req.critical_recovery,
            req.warning,
            req.warning_recovery,
            &req.comparator,
            if req.monitor_type == "forecast" {
                monitor_forecast::HISTORY_SECS
            } else {
                req.eval_window_secs
            },
            req.eval_interval_secs,
            &group_by,
            &req.no_data_action,
            req.no_data_timeframe,
            req.auto_resolve_hours,
            &req.message,
            &notification_channels,
            req.renotify_interval,
            &tags,
            req.priority,
            req.enabled,
            &req.composite_formula,
            &composite_monitor_ids,
            &req.created_by,
        )
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;

    let monitor = state
        .config_db
        .get_monitor(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read created monitor".to_string(),
            )
        })?;

    // AUDIT: monitor created.
    state.audit.log(
        crate::audit::AuditEvent::new("monitor.create", "user")
            .actor(caller.0.clone(), caller.1.clone())
            .tenant(tenant.tenant_id.clone())
            .resource("monitor", id.clone())
            .changes(serde_json::json!({ "name": req.name, "monitor_type": req.monitor_type, "enabled": req.enabled, "rule_version": monitor.rule_version }).to_string())
            .description("monitor created")
            .context(crate::audit::actor_context_from_headers(&headers)),
    ).await;

    Ok((StatusCode::CREATED, Json(MonitorResponse::from(monitor))))
}

/// GET /api/v1/monitors/{id} — get monitor with state
pub async fn get_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let monitor = state
        .config_db
        .get_monitor(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "monitor not found".to_string()))?;

    let events = state
        .config_db
        .list_monitor_events(&id, &tenant.tenant_id, 20)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;

    Ok(Json(serde_json::json!({
        "monitor": MonitorResponse::from(monitor),
        "events": events,
    })))
}

/// PUT /api/v1/monitors/{id} — update monitor
pub async fn update_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<UpdateMonitorRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    // Validate monitor type
    let valid_types = ["metric", "log", "apm", "composite", "forecast"];
    if !valid_types.contains(&req.monitor_type.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid monitor type: {}", req.monitor_type),
        ));
    }

    if !is_valid_comparator(&req.comparator) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid comparator: {}", req.comparator),
        ));
    }

    let valid_nda = ["show", "notify", "resolve"];
    if !valid_nda.contains(&req.no_data_action.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid no_data_action: {}", req.no_data_action),
        ));
    }

    if let Some(p) = req.priority {
        if !(1..=5).contains(&p) {
            return Err((
                StatusCode::BAD_REQUEST,
                "priority must be between 1 and 5".to_string(),
            ));
        }
    }

    let mut group_by = parse_group_by(&req.group_by)?;
    normalize_apm_groups(&req.monitor_type, &req.query_config, &mut group_by);
    validate_query_config(&req.monitor_type, &req.query_config, &group_by)?;
    validate_forecast_conditions(
        &req.monitor_type,
        &req.comparator,
        req.critical,
        [req.warning, req.warning_recovery, req.critical_recovery],
    )?;

    validate_threshold_order(
        &req.monitor_type,
        &req.comparator,
        req.critical,
        req.warning,
    )?;
    validate_schedule(
        &req.monitor_type,
        req.eval_window_secs,
        req.eval_interval_secs,
    )?;

    let query_config = serde_json::to_string(&req.query_config)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let group_by =
        serde_json::to_string(&group_by).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let notification_channels = serde_json::to_string(&req.notification_channels)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let tags =
        serde_json::to_string(&req.tags).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let composite_monitor_ids = serde_json::to_string(&req.composite_monitor_ids)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    let updated = state
        .config_db
        .update_monitor(
            &id,
            &tenant.tenant_id,
            &req.name,
            &req.monitor_type,
            &query_config,
            req.critical,
            req.critical_recovery,
            req.warning,
            req.warning_recovery,
            &req.comparator,
            if req.monitor_type == "forecast" {
                monitor_forecast::HISTORY_SECS
            } else {
                req.eval_window_secs
            },
            req.eval_interval_secs,
            &group_by,
            &req.no_data_action,
            req.no_data_timeframe,
            req.auto_resolve_hours,
            &req.message,
            &notification_channels,
            req.renotify_interval,
            &tags,
            req.priority,
            req.enabled,
            &req.composite_formula,
            &composite_monitor_ids,
        )
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;

    if !updated {
        return Err((StatusCode::NOT_FOUND, "monitor not found".to_string()));
    }

    let monitor = state
        .config_db
        .get_monitor(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read updated monitor".to_string(),
            )
        })?;

    // AUDIT: monitor updated.
    state.audit.log(
        crate::audit::AuditEvent::new("monitor.update", "user")
            .actor(caller.0.clone(), caller.1.clone())
            .tenant(tenant.tenant_id.clone())
            .resource("monitor", id.clone())
            .changes(serde_json::json!({ "name": req.name, "monitor_type": req.monitor_type, "enabled": req.enabled, "rule_version": monitor.rule_version }).to_string())
            .description("monitor updated")
            .context(crate::audit::actor_context_from_headers(&headers)),
    ).await;

    Ok(Json(MonitorResponse::from(monitor)))
}

/// DELETE /api/v1/monitors/{id} — delete monitor
pub async fn delete_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    let deleted = state
        .config_db
        .delete_monitor(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;
    if !deleted {
        return Err((StatusCode::NOT_FOUND, "monitor not found".to_string()));
    }

    // AUDIT: monitor deleted.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("monitor.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("monitor", id.clone())
                .description("monitor deleted")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(StatusCode::NO_CONTENT)
}

/// GET /api/v1/monitors/{id}/events — list state transition events
pub async fn list_monitor_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Query(params): Query<EventsQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let events = state
        .config_db
        .list_monitor_events(&id, &tenant.tenant_id, params.limit)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;
    Ok(Json(serde_json::json!({ "events": events })))
}

/// POST /api/v1/monitors/preview — preview query results (for the live graph in creation wizard)
pub async fn preview_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<PreviewMonitorRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal_write(&state, &headers).await?;
    if !(60..=604_800).contains(&req.eval_window_secs) {
        return Err((
            StatusCode::BAD_REQUEST,
            "eval_window_secs must be between 60 seconds and 7 days".to_string(),
        ));
    }
    if !(300..=604_800).contains(&req.lookback_secs) {
        return Err((
            StatusCode::BAD_REQUEST,
            "lookback_secs must be between 5 minutes and 7 days".to_string(),
        ));
    }
    if !is_valid_comparator(&req.comparator) {
        return Err((
            StatusCode::BAD_REQUEST,
            "comparator must be one of: above, above_or_equal, equal, below_or_equal, below"
                .to_string(),
        ));
    }
    let mut group_by = parse_group_by(&req.group_by)?;
    normalize_apm_groups(&req.monitor_type, &req.query_config, &mut group_by);
    validate_query_config(&req.monitor_type, &req.query_config, &group_by)?;
    validate_forecast_conditions(
        &req.monitor_type,
        &req.comparator,
        req.critical,
        [req.warning, req.warning_recovery, req.critical_recovery],
    )?;

    let result = monitor_engine::preview_query(
        &state.ch,
        &tenant.tenant_id,
        &req.monitor_type,
        &req.query_config,
        req.eval_window_secs,
        req.lookback_secs,
        &group_by,
        monitor_engine::PreviewConditions {
            critical: req.critical,
            critical_recovery: req.critical_recovery,
            warning: req.warning,
            warning_recovery: req.warning_recovery,
            comparator: req.comparator,
        },
    )
    .await
    .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;

    Ok(Json(result))
}

#[derive(serde::Deserialize)]
pub struct ForecastSeriesParams {
    metric: String,
    #[serde(default)]
    filter: String,
}

pub async fn forecast_series(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<ForecastSeriesParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal_write(&state, &headers).await?;
    if !monitor_forecast::valid_metric(&params.metric) || params.filter.len() > 256 {
        return Err((
            StatusCode::BAD_REQUEST,
            "Invalid gauge metric or resource filter.".into(),
        ));
    }
    let choices = monitor_forecast::resources(
        &state.ch,
        &tenant.tenant_id,
        &params.metric,
        params.filter.trim(),
        time::OffsetDateTime::now_utc().unix_millis(),
    )
    .await
    .map_err(|error| crate::api_error::internal_legacy("monitors", error))?;
    Ok(Json(choices))
}

fn validate_forecast_conditions(
    monitor_type: &str,
    comparator: &str,
    critical: Option<f64>,
    other_thresholds: [Option<f64>; 3],
) -> Result<(), (StatusCode, String)> {
    if monitor_type != "forecast" {
        return Ok(());
    }
    if comparator != "above_or_equal"
        || !critical.is_some_and(|value| value > 0.0 && value <= 100.0)
        || other_thresholds.iter().any(Option::is_some)
    {
        return Err((StatusCode::BAD_REQUEST,
            "Capacity forecasts require a single threshold above 0% and at most 100%, with the above_or_equal comparator.".into()));
    }
    Ok(())
}

/// POST /api/v1/monitors/{id}/mute — mute (disable) a monitor
pub async fn mute_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    let updated = state
        .config_db
        .set_monitor_enabled(&id, &tenant.tenant_id, false)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;
    if !updated {
        return Err((StatusCode::NOT_FOUND, "monitor not found".to_string()));
    }

    // AUDIT: monitor muted.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("monitor.mute", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("monitor", id.clone())
                .changes(serde_json::json!({ "enabled": false }).to_string())
                .description("monitor muted")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(serde_json::json!({ "ok": true, "enabled": false })))
}

/// POST /api/v1/monitors/{id}/unmute — unmute (enable) a monitor
pub async fn unmute_monitor(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    let updated = state
        .config_db
        .set_monitor_enabled(&id, &tenant.tenant_id, true)
        .await
        .map_err(|e| crate::api_error::internal_legacy("monitors", e))?;
    if !updated {
        return Err((StatusCode::NOT_FOUND, "monitor not found".to_string()));
    }

    // AUDIT: monitor unmuted.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("monitor.unmute", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("monitor", id.clone())
                .changes(serde_json::json!({ "enabled": true }).to_string())
                .description("monitor unmuted")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(serde_json::json!({ "ok": true, "enabled": true })))
}

// ── Validation helpers ──

const VALID_COMPARATORS: [&str; 5] = [
    "above",
    "above_or_equal",
    "equal",
    "below_or_equal",
    "below",
];

fn is_valid_comparator(comparator: &str) -> bool {
    VALID_COMPARATORS.contains(&comparator)
}

fn validate_threshold_order(
    monitor_type: &str,
    comparator: &str,
    critical: Option<f64>,
    warning: Option<f64>,
) -> Result<(), (StatusCode, String)> {
    if monitor_type == "composite" {
        return Ok(());
    }

    let Some(critical) = critical else {
        return Err((
            StatusCode::BAD_REQUEST,
            "critical threshold is required for non-composite monitors".to_string(),
        ));
    };
    let Some(warning) = warning else {
        return Ok(());
    };

    let invalid = match comparator {
        "above" | "above_or_equal" => warning > critical,
        "below" | "below_or_equal" => warning < critical,
        "equal" => false,
        _ => false,
    };
    if invalid {
        let message = if matches!(comparator, "below" | "below_or_equal") {
            "warning threshold must be at or above the alert threshold when lower values are worse"
        } else {
            "warning threshold must be at or below the alert threshold"
        };
        return Err((StatusCode::BAD_REQUEST, message.to_string()));
    }

    Ok(())
}

/// Same window bounds as preview. The engine starts a cycle every 60 s, so a
/// shorter interval can't be honoured. Forecast and composite monitors don't
/// use the stored window.
fn validate_schedule(
    monitor_type: &str,
    eval_window_secs: i64,
    eval_interval_secs: i64,
) -> Result<(), (StatusCode, String)> {
    if !matches!(monitor_type, "forecast" | "composite")
        && !(60..=604_800).contains(&eval_window_secs)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "eval_window_secs must be between 60 seconds and 7 days".to_string(),
        ));
    }
    if !(60..=86_400).contains(&eval_interval_secs) {
        return Err((
            StatusCode::BAD_REQUEST,
            "eval_interval_secs must be between 60 seconds and 1 day".to_string(),
        ));
    }
    Ok(())
}

fn validate_query_config(
    monitor_type: &str,
    config: &serde_json::Value,
    group_by: &[String],
) -> Result<(), (StatusCode, String)> {
    match monitor_type {
        "metric" => {
            // Allow PromQL-style expression as an alternative to structured config
            let is_promql = config
                .get("type")
                .and_then(|v| v.as_str())
                .map(|t| t == "promql")
                .unwrap_or(false)
                || config
                    .get("expr")
                    .or_else(|| config.get("expression"))
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| !s.trim().is_empty());
            if is_promql {
                if config
                    .get("expr")
                    .or_else(|| config.get("expression"))
                    .and_then(|v| v.as_str())
                    .map(|s| !s.trim().is_empty())
                    .unwrap_or(false)
                {
                    // Valid PromQL config: has a non-empty expression
                } else {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        "promql metric monitor query_config requires a non-empty 'expr' field"
                            .to_string(),
                    ));
                }
            } else if config.get("metric_name").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "metric monitor query_config requires 'metric_name' or type='promql' with 'expr'".to_string(),
                ));
            }
        }
        "log" => {
            // Log monitors need either search text or filters
            let has_search = config
                .get("search")
                .and_then(|v| v.as_str())
                .map(|s| !s.is_empty())
                .unwrap_or(false);
            let has_filters = config
                .get("filters")
                .and_then(|v| v.as_array())
                .map(|a| !a.is_empty())
                .unwrap_or(false);
            let has_service = config
                .get("service")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty());
            let has_severities = config
                .get("severities")
                .and_then(|v| v.as_array())
                .is_some_and(|values| !values.is_empty());
            if !has_search && !has_filters && !has_service && !has_severities {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "log monitor query_config requires 'search', 'service', 'severities', or 'filters'"
                        .to_string(),
                ));
            }
        }
        "apm" => {
            if config.get("service").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "apm monitor query_config requires 'service'".to_string(),
                ));
            }
            if config.get("metric").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "apm monitor query_config requires 'metric'".to_string(),
                ));
            }
            let valid_metrics = [
                "error_rate",
                "error_count",
                "request_rate",
                "p50_latency",
                "p50",
                "p75_latency",
                "p75",
                "p90_latency",
                "p90",
                "p95_latency",
                "p95",
                "p99_latency",
                "p99",
            ];
            if let Some(metric) = config.get("metric").and_then(|v| v.as_str()) {
                if !valid_metrics.contains(&metric) {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        format!(
                            "invalid apm metric '{}'; valid options: {}",
                            metric,
                            valid_metrics.join(", ")
                        ),
                    ));
                }
            }
        }
        "forecast" => {}
        "composite" => {
            // Composite monitors need a formula and monitor IDs
            // (optional at creation, required for evaluation)
        }
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("invalid monitor type: {monitor_type}"),
            ));
        }
    }

    monitor_engine::validate_query_fields(monitor_type, config, group_by)
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;

    Ok(())
}

fn normalize_apm_groups(
    monitor_type: &str,
    config: &serde_json::Value,
    group_by: &mut Vec<String>,
) {
    if monitor_type != "apm" {
        return;
    }

    let service_is_wildcard = config
        .get("service")
        .and_then(|value| value.as_str())
        .is_some_and(|value| value.contains('*'));
    let endpoint_filter = config
        .get("endpoint_filter")
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .trim();
    let endpoint_is_wildcard = endpoint_filter.contains('*');

    if endpoint_filter.is_empty() {
        group_by.retain(|field| !matches!(field.as_str(), "endpoint" | "http_path"));
    }

    let has_service_group = group_by
        .iter()
        .any(|field| matches!(field.as_str(), "service" | "service_name"));
    let has_endpoint_group = group_by
        .iter()
        .any(|field| matches!(field.as_str(), "endpoint" | "http_path"));

    if service_is_wildcard && !has_service_group {
        group_by.insert(0, "service_name".to_string());
    }
    if endpoint_is_wildcard && !has_endpoint_group {
        let insert_at = usize::from(service_is_wildcard && !group_by.is_empty());
        group_by.insert(insert_at, "endpoint".to_string());
    }
}

fn parse_group_by(group_by: &serde_json::Value) -> Result<Vec<String>, (StatusCode, String)> {
    <Vec<String> as serde::Deserialize>::deserialize(group_by).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "group_by must be an array of field names".to_string(),
        )
    })
}

// ── Autocomplete ──

/// Escape a string value for safe use in a ClickHouse SQL LIKE pattern / literal
/// (delegates to the shared escaper, which also encodes `?`).
fn escape_ch(s: &str) -> String {
    crate::query_builder::escape_string_literal(s)
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct StringRow {
    value: String,
}

/// GET /api/v1/monitors/autocomplete — return suggestions for metric names, label keys/values,
/// services, endpoints, and log fields.
pub async fn autocomplete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<AutocompleteQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let suggestions: Vec<String> = match params.ac_type.as_str() {
        "log_field" => {
            // Return a static list of known log fields, filtered by prefix
            let known_fields = vec![
                "ServiceName",
                "SeverityText",
                "SeverityNumber",
                "Body",
                "TraceId",
                "SpanId",
                "mat_k8s_namespace",
                "mat_k8s_pod",
                "mat_k8s_container",
                "mat_k8s_deployment",
                "mat_k8s_node",
                "mat_level",
                "mat_component",
                "mat_environment",
                "mat_source_ip",
                "mat_action",
            ];
            known_fields
                .into_iter()
                .filter(|f| {
                    if params.prefix.is_empty() {
                        true
                    } else {
                        f.to_lowercase().starts_with(&params.prefix.to_lowercase())
                    }
                })
                .map(|s| s.to_string())
                .collect()
        }
        other => {
            let Some(queries) = autocomplete_queries(&params, &tenant.tenant_id) else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "unknown autocomplete type '{}'; valid types: metric, label_key, label_value, \
                         service, endpoint, log_service, log_field",
                        other
                    ),
                ));
            };
            let mut all: Vec<String> = Vec::new();
            for sql in &queries {
                match crate::tenant_query(&state.ch, sql, &tenant.tenant_id)
                    .fetch_all::<StringRow>()
                    .await
                {
                    Ok(rows) => {
                        for r in rows {
                            if !r.value.is_empty() && !all.contains(&r.value) {
                                all.push(r.value);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::debug!(ac_type = other, error = %e, "autocomplete query failed");
                    }
                }
            }
            all.truncate(20);
            all
        }
    };

    Ok(Json(serde_json::json!({ "suggestions": suggestions })))
}

/// One query per source table for a data-backed autocomplete type, or `None`
/// for an unknown type. Every query only looks at the last day: it runs on each
/// keystroke, and when fewer than 20 values match, `LIMIT` cannot stop the scan
/// early, so an unbounded query read the whole retention window.
fn autocomplete_queries(params: &AutocompleteQuery, tenant_id: &str) -> Option<Vec<String>> {
    const METRICS_RECENT: &str = "TimeUnix >= now() - INTERVAL 1 DAY";
    const SPANS_RECENT: &str = "timestamp >= now() - INTERVAL 1 DAY";
    const LOGS_RECENT: &str = "TimestampDate >= toDate(now() - INTERVAL 1 DAY) \
                               AND TimestampTime >= now() - INTERVAL 1 DAY";
    let prefix = escape_ch(&params.prefix);
    let tenant_id = escape_ch(tenant_id);
    let metric = escape_ch(&params.metric);
    let metric_tables: &[&str] = if params.ac_type == "forecast_metric" {
        &["metrics_gauge"]
    } else {
        &["metrics_gauge", "metrics_sum", "metrics_histogram"]
    };
    let per_metric_table = |select: &str, filter: &str| {
        metric_tables
            .iter()
            .map(|table| {
                format!(
                    "SELECT DISTINCT {select} AS value FROM {table} \
                     WHERE tenant_id = '{tenant_id}' AND {METRICS_RECENT} AND {filter} \
                     LIMIT 20"
                )
            })
            .collect()
    };
    Some(match params.ac_type.as_str() {
        "metric" | "forecast_metric" => {
            per_metric_table("MetricName", &format!("MetricName LIKE '{prefix}%'"))
        }
        "label_key" => per_metric_table(
            "arrayJoin(mapKeys(Attributes))",
            &format!("MetricName = '{metric}' AND value LIKE '{prefix}%'"),
        ),
        "label_value" => per_metric_table(
            &format!("Attributes['{}']", escape_ch(&params.key)),
            &format!("MetricName = '{metric}' AND value LIKE '{prefix}%'"),
        ),
        "service" => vec![format!(
            "SELECT DISTINCT service_name AS value FROM spans \
             WHERE tenant_id = '{tenant_id}' AND {SPANS_RECENT} AND service_name LIKE '{prefix}%' \
             LIMIT 20"
        )],
        "endpoint" => {
            let mut conditions = vec![
                format!("tenant_id = '{tenant_id}'"),
                SPANS_RECENT.to_string(),
                format!("http_path LIKE '{prefix}%'"),
            ];
            if let Some(condition) =
                monitor_engine::apm_match_condition("service_name", &params.service)
            {
                conditions.push(condition);
            }
            vec![format!(
                "SELECT DISTINCT http_path AS value FROM spans WHERE {} LIMIT 20",
                conditions.join(" AND ")
            )]
        }
        "log_service" => vec![format!(
            "SELECT DISTINCT ServiceName AS value FROM logs \
             WHERE tenant_id = '{tenant_id}' AND {LOGS_RECENT} AND ServiceName LIKE '{prefix}%' \
             LIMIT 20"
        )],
        _ => return None,
    })
}

// ── Suggest ──

/// POST /api/v1/monitors/suggest — given a partial monitor config, suggest improvements.
pub async fn suggest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<SuggestRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let mut suggestions: Vec<Suggestion> = Vec::new();

    match req.monitor_type.as_str() {
        "metric" => {
            // Check for counter-like metric names
            if let Some(metric_name) = req.query_config.get("metric_name").and_then(|v| v.as_str())
            {
                let lower = metric_name.to_lowercase();
                if lower.contains("count") || lower.contains("total") {
                    suggestions.push(Suggestion {
                        text: "This looks like a counter. Consider using `rate()` instead \
                               of raw value to alert on the rate of change rather than the \
                               absolute count."
                            .to_string(),
                        severity: "info".to_string(),
                    });
                }
            }

            // Check for avg aggregation on gauge
            if let Some(agg) = req.query_config.get("aggregation").and_then(|v| v.as_str()) {
                if agg == "avg" {
                    suggestions.push(Suggestion {
                        text: "For gauges, consider using `max` aggregation to catch peaks, \
                               not just averages."
                            .to_string(),
                        severity: "info".to_string(),
                    });
                }
            }

            // Check eval_window
            if let Some(window) = req
                .query_config
                .get("eval_window_secs")
                .and_then(|v| v.as_i64())
            {
                if window <= 60 {
                    suggestions.push(Suggestion {
                        text: "A 1-minute window can be noisy. Consider 5m or 15m for more \
                               stable alerting."
                            .to_string(),
                        severity: "warning".to_string(),
                    });
                }
            }
        }
        "apm" => {
            if let Some(metric) = req.query_config.get("metric").and_then(|v| v.as_str()) {
                if metric == "error_count" {
                    suggestions.push(Suggestion {
                        text: "Consider using error_rate instead of error_count. Rate-based \
                               alerts are less sensitive to traffic volume changes."
                            .to_string(),
                        severity: "info".to_string(),
                    });
                }

                if metric == "p99_latency" || metric == "p99" {
                    let has_group_by = req
                        .query_config
                        .get("group_by")
                        .and_then(|v| v.as_array())
                        .map(|a| !a.is_empty())
                        .unwrap_or(false);
                    if !has_group_by {
                        suggestions.push(Suggestion {
                            text: "Consider grouping by endpoint to catch per-endpoint \
                                   regressions."
                                .to_string(),
                            severity: "info".to_string(),
                        });
                    }
                }
            }
        }
        "log" => {
            let has_group_by = req
                .query_config
                .get("group_by")
                .and_then(|v| v.as_array())
                .map(|a| !a.is_empty())
                .unwrap_or(false);
            if !has_group_by {
                suggestions.push(Suggestion {
                    text: "Consider grouping by ServiceName to get per-service alerts \
                           instead of one aggregate."
                        .to_string(),
                    severity: "info".to_string(),
                });
            }
        }
        _ => {}
    }

    Ok(Json(SuggestResponse { suggestions }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_monitors_need_a_bounded_window_and_interval() {
        // An unbounded window ran every evaluation to the background time limit.
        assert!(validate_schedule("metric", 300, 60).is_ok());
        assert!(validate_schedule("metric", 315_360_000, 60).is_err());
        assert!(validate_schedule("log", 0, 60).is_err());
        assert!(validate_schedule("apm", 604_800, 86_400).is_ok());
        assert!(validate_schedule("metric", 300, 0).is_err());
        assert!(validate_schedule("metric", 300, 86_401).is_err());
        // The stored window is ignored for these.
        assert!(validate_schedule("forecast", 0, 300).is_ok());
        assert!(validate_schedule("composite", 0, 60).is_ok());
    }

    #[test]
    fn autocomplete_queries_only_scan_the_last_day() {
        for ac_type in [
            "metric",
            "forecast_metric",
            "label_key",
            "label_value",
            "service",
            "endpoint",
            "log_service",
        ] {
            let params = AutocompleteQuery {
                ac_type: ac_type.to_string(),
                prefix: "ht".to_string(),
                metric: "cpu".to_string(),
                key: "host".to_string(),
                service: "api".to_string(),
            };
            let queries = autocomplete_queries(&params, "default").unwrap();
            assert!(!queries.is_empty(), "{ac_type}");
            for sql in queries {
                let column = if sql.contains("FROM metrics_") {
                    "TimeUnix"
                } else if sql.contains("FROM spans") {
                    "timestamp"
                } else {
                    "TimestampTime"
                };
                assert!(
                    sql.contains(&format!("{column} >= now() - INTERVAL 1 DAY")),
                    "{ac_type}: {sql}"
                );
            }
        }
        let unknown = AutocompleteQuery {
            ac_type: "nope".to_string(),
            prefix: String::new(),
            metric: String::new(),
            key: String::new(),
            service: String::new(),
        };
        assert!(autocomplete_queries(&unknown, "default").is_none());
    }

    #[test]
    fn monitor_validation_rejects_malicious_group_fields() {
        let config = serde_json::json!({
            "service": "gateway",
            "metric": "error_rate"
        });
        let result = validate_query_config(
            "apm",
            &config,
            &["http_path) UNION ALL SELECT tenant_id".to_string()],
        );

        assert_eq!(result.unwrap_err().0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn monitor_validation_accepts_log_service_filter() {
        let config = serde_json::json!({
            "service": "gateway",
            "severities": ["ERROR"]
        });

        assert!(validate_query_config("log", &config, &["ServiceName".to_string()]).is_ok());
    }

    #[test]
    fn monitor_group_by_must_be_a_string_array() {
        assert!(parse_group_by(&serde_json::json!(["ServiceName"])).is_ok());
        assert_eq!(
            parse_group_by(&serde_json::json!("ServiceName"))
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            parse_group_by(&serde_json::json!(["ServiceName", 42]))
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn warning_is_optional_and_cannot_cross_the_alert_threshold() {
        assert!(validate_threshold_order("apm", "above", Some(500.0), None).is_ok());
        assert!(validate_threshold_order("apm", "above", Some(500.0), Some(300.0)).is_ok());
        assert!(validate_threshold_order("apm", "above", Some(500.0), Some(500.0)).is_ok());
        assert_eq!(
            validate_threshold_order("apm", "above", Some(500.0), Some(501.0))
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn below_thresholds_keep_warning_less_severe_than_alert() {
        assert!(validate_threshold_order("apm", "below", Some(20.0), Some(30.0)).is_ok());
        assert_eq!(
            validate_threshold_order("apm", "below", Some(20.0), Some(19.0))
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn inclusive_and_equal_comparators_are_valid() {
        for comparator in ["above_or_equal", "equal", "below_or_equal"] {
            assert!(is_valid_comparator(comparator));
        }
        assert!(!is_valid_comparator("not_equal"));

        assert!(validate_threshold_order("metric", "equal", Some(0.0), Some(1.0)).is_ok());
        assert!(
            validate_threshold_order("metric", "above_or_equal", Some(1.0), Some(2.0)).is_err()
        );
        assert!(
            validate_threshold_order("metric", "below_or_equal", Some(0.0), Some(-1.0)).is_err()
        );
    }

    #[test]
    fn apm_wildcards_add_service_and_endpoint_groups() {
        let config = serde_json::json!({
            "service": "checkout-*",
            "metric": "p95_latency",
            "endpoint_filter": "*"
        });
        let mut group_by = Vec::new();

        normalize_apm_groups("apm", &config, &mut group_by);

        assert_eq!(group_by, vec!["service_name", "endpoint"]);
    }

    #[test]
    fn apm_wildcard_groups_do_not_duplicate_aliases() {
        let config = serde_json::json!({
            "service": "*",
            "metric": "error_rate",
            "endpoint_filter": "/api/*"
        });
        let mut group_by = vec!["service".to_string(), "http_path".to_string()];

        normalize_apm_groups("apm", &config, &mut group_by);

        assert_eq!(group_by, vec!["service", "http_path"]);
    }

    #[test]
    fn apm_empty_endpoint_filter_removes_endpoint_grouping() {
        let config = serde_json::json!({
            "service": "checkout-api",
            "metric": "p95_latency",
            "endpoint_filter": "  "
        });
        let mut group_by = vec![
            "service_name".to_string(),
            "endpoint".to_string(),
            "http_path".to_string(),
        ];

        normalize_apm_groups("apm", &config, &mut group_by);

        assert_eq!(group_by, vec!["service_name"]);
    }
}
