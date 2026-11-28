use crate::timestamps::TimestampExt;
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};

use crate::AppState;
use crate::TenantContext;
use crate::handlers::users::{require_auth, require_write};
use crate::models::alert::*;

async fn normalize_alert_route(
    state: &AppState,
    tenant_id: &str,
    mut req: CreateAlertRouteRequest,
) -> Result<CreateAlertRouteRequest, (StatusCode, String)> {
    req.name = req.name.trim().to_string();
    if req.name.is_empty() || req.name.len() > 255 {
        return Err((
            StatusCode::BAD_REQUEST,
            "route name must be between 1 and 255 characters".to_string(),
        ));
    }

    req.priorities.sort_unstable();
    req.priorities.dedup();
    if req
        .priorities
        .iter()
        .any(|priority| !(1..=5).contains(priority))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "route priorities must be between P1 and P5".to_string(),
        ));
    }

    if req.tag_matchers.len() > 32 {
        return Err((
            StatusCode::BAD_REQUEST,
            "a route can have at most 32 tag matchers".to_string(),
        ));
    }
    let mut tag_matchers = std::collections::BTreeMap::new();
    for (key, value) in req.tag_matchers {
        let key = key.trim().to_string();
        let value = value.trim().to_string();
        if key.is_empty() || value.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "route tag keys and values must not be empty".to_string(),
            ));
        }
        if key.len() > 128 || value.len() > 255 {
            return Err((
                StatusCode::BAD_REQUEST,
                "route tag keys must be at most 128 characters and values at most 255".to_string(),
            ));
        }
        tag_matchers.insert(key, value);
    }
    req.tag_matchers = tag_matchers;

    let mut channel_ids = Vec::new();
    for channel_id in req.channel_ids {
        let channel_id = channel_id.trim().to_string();
        if channel_id.is_empty() || channel_ids.contains(&channel_id) {
            continue;
        }
        if state
            .config_db
            .get_channel(&channel_id, tenant_id)
            .await
            .map_err(|e| crate::api_error::internal_legacy("alert_routes", e))?
            .is_none()
        {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("notification channel does not exist: {channel_id}"),
            ));
        }
        channel_ids.push(channel_id);
    }
    if channel_ids.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "select at least one notification channel".to_string(),
        ));
    }
    req.channel_ids = channel_ids;
    Ok(req)
}

pub async fn list_alert_routes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_write(&state, &headers).await?;
    let routes = state
        .config_db
        .list_alert_routes(&tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alert_routes", e))?;
    Ok(Json(serde_json::json!({ "routes": routes })))
}

pub async fn create_alert_route(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<CreateAlertRouteRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let req = normalize_alert_route(&state, &tenant.tenant_id, req).await?;
    let now = time::OffsetDateTime::now_utc().clickhouse_seconds();
    let route = AlertRoute {
        id: uuid::Uuid::new_v4().to_string(),
        tenant_id: tenant.tenant_id.clone(),
        name: req.name,
        enabled: req.enabled,
        priorities: req.priorities,
        tag_matchers: req.tag_matchers,
        channel_ids: req.channel_ids,
        created_at: now.clone(),
        updated_at: now,
    };
    state
        .config_db
        .create_alert_route(&route)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alert_routes", e))?;

    state
        .audit
        .log(
            crate::audit::AuditEvent::new("alert_route.create", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id)
                .resource("alert_route", &route.id)
                .changes(
                    serde_json::json!({
                        "name": route.name,
                        "enabled": route.enabled,
                        "priorities": route.priorities,
                        "tag_matchers": route.tag_matchers,
                        "channel_ids": route.channel_ids,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok((StatusCode::CREATED, Json(route)))
}

pub async fn update_alert_route(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<UpdateAlertRouteRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let existing = state
        .config_db
        .get_alert_route(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alert_routes", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "alert route not found".to_string()))?;
    let req = normalize_alert_route(&state, &tenant.tenant_id, req).await?;
    let route = AlertRoute {
        id: id.clone(),
        tenant_id: tenant.tenant_id.clone(),
        name: req.name,
        enabled: req.enabled,
        priorities: req.priorities,
        tag_matchers: req.tag_matchers,
        channel_ids: req.channel_ids,
        created_at: existing.created_at,
        updated_at: time::OffsetDateTime::now_utc().clickhouse_seconds(),
    };
    state
        .config_db
        .update_alert_route(&route)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alert_routes", e))?;

    state
        .audit
        .log(
            crate::audit::AuditEvent::new("alert_route.update", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id)
                .resource("alert_route", &id)
                .changes(
                    serde_json::json!({
                        "name": route.name,
                        "enabled": route.enabled,
                        "priorities": route.priorities,
                        "tag_matchers": route.tag_matchers,
                        "channel_ids": route.channel_ids,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(route))
}

pub async fn delete_alert_route(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let deleted = state
        .config_db
        .delete_alert_route(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alert_routes", e))?;
    if !deleted {
        return Err((StatusCode::NOT_FOUND, "alert route not found".to_string()));
    }
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("alert_route.delete", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id)
                .resource("alert_route", &id)
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn list_channels(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_write(&state, &headers).await?;
    let channels = state
        .config_db
        .list_channels(&tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?;
    let responses: Vec<NotificationChannelResponse> = channels
        .into_iter()
        .map(NotificationChannelResponse::from)
        .collect();
    Ok(Json(serde_json::json!({ "channels": responses })))
}

/// Channel secrets are refused without `RUSH_CONFIG_ENCRYPTION_KEY`. Tell the
/// administrator what to configure instead of returning a 500.
fn channel_write_error(error: anyhow::Error) -> axum::response::Response {
    if error.is::<crate::clickhouse_config::ConfigEncryptionKeyMissing>() {
        crate::api_error::ApiError::public(
            StatusCode::CONFLICT,
            "config_encryption_key_missing",
            "channel secrets need RUSH_CONFIG_ENCRYPTION_KEY to be configured",
        )
        .into_response()
    } else {
        crate::api_error::internal_legacy("alerts", error).into_response()
    }
}

pub async fn create_channel(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<CreateChannelRequest>,
) -> axum::response::Result<impl IntoResponse> {
    let caller = require_write(&state, &headers).await?;
    if req.name.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "name must not be empty".to_string(),
        )
            .into());
    }
    if req.name.len() > 255 {
        return Err((
            StatusCode::BAD_REQUEST,
            "name must not exceed 255 characters".to_string(),
        )
            .into());
    }
    let valid_types = [
        "webhook",
        "slack",
        "slack_app",
        "email",
        "pagerduty",
        "rootly",
        "discord",
        "alertmanager",
    ];
    if !valid_types.contains(&req.channel_type.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid channel_type: {}", req.channel_type),
        )
            .into());
    }

    // Validate type-specific config
    validate_channel_config(&req.channel_type, &req.config).await?;

    let id = uuid::Uuid::new_v4().to_string();
    let config =
        serde_json::to_string(&req.config).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    state
        .config_db
        .create_channel(
            &id,
            &tenant.tenant_id,
            &req.name,
            &req.channel_type,
            &config,
        )
        .await
        .map_err(channel_write_error)?;

    let channel = state
        .config_db
        .get_channel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read created channel".to_string(),
            )
        })?;

    state
        .audit
        .log(
            crate::audit::AuditEvent::new("notification_channel.create", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id.clone())
                .resource("notification_channel", id)
                .changes(
                    serde_json::json!({ "name": req.name, "channel_type": req.channel_type })
                        .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok((
        StatusCode::CREATED,
        Json(NotificationChannelResponse::from(channel)),
    ))
}

pub async fn update_channel(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<UpdateChannelRequest>,
) -> axum::response::Result<impl IntoResponse> {
    let caller = require_write(&state, &headers).await?;
    let existing = state
        .config_db
        .get_channel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "channel not found".to_string()))?;
    let existing_config = serde_json::from_str(&existing.config).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "stored channel config is invalid".to_string(),
        )
    })?;
    let (config_value, change) = merge_channel_config(existing_config, req.config);
    validate_channel_config(&existing.channel_type, &config_value).await?;
    let config = serde_json::to_string(&config_value)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    let updated = state
        .config_db
        .update_channel(&id, &tenant.tenant_id, &req.name, &config, req.enabled)
        .await
        .map_err(channel_write_error)?;
    if !updated {
        return Err((StatusCode::NOT_FOUND, "channel not found".to_string()).into());
    }

    let channel = state
        .config_db
        .get_channel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read updated channel".to_string(),
            )
        })?;

    state
        .audit
        .log(
            crate::audit::AuditEvent::new("notification_channel.update", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id.clone())
                .resource("notification_channel", id)
                .changes(
                    serde_json::json!({
                        "name": req.name,
                        "enabled": req.enabled,
                        "destination_changed": change.destination_changed,
                        "credentials_changed": change.credentials_changed,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(NotificationChannelResponse::from(channel)))
}

pub async fn delete_channel(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    let deleted = state
        .config_db
        .delete_channel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?;
    if !deleted {
        return Err((StatusCode::NOT_FOUND, "channel not found".to_string()));
    }
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("notification_channel.delete", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id.clone())
                .resource("notification_channel", id)
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

/// Manual test and notify sends allowed per tenant per minute. Plenty for the
/// UI, but a write user cannot turn a channel into a request flood.
const MANUAL_SENDS_PER_MINUTE: u32 = 30;

fn consume_manual_send(tenant_id: &str) -> Result<(), (StatusCode, String)> {
    static WINDOWS: std::sync::LazyLock<dashmap::DashMap<String, crate::llm_gateway::QuotaWindow>> =
        std::sync::LazyLock::new(dashmap::DashMap::new);
    if crate::llm_gateway::consume_quota(
        &WINDOWS,
        tenant_id.to_string(),
        MANUAL_SENDS_PER_MINUTE,
        100_000,
    ) {
        Ok(())
    } else {
        Err((
            StatusCode::TOO_MANY_REQUESTS,
            "too many manual notifications for this tenant; try again in a minute".to_string(),
        ))
    }
}

pub async fn test_channel(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    consume_manual_send(&tenant.tenant_id)?;
    let channel = state
        .config_db
        .get_channel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "channel not found".to_string()))?;

    let test_message = format!(
        "Test notification from Rush Observability for channel '{}'. If you receive this, the channel is configured correctly.",
        channel.name,
    );

    let smtp_config = crate::alert_engine::SmtpConfig::from_env();
    let smtp_transport = if smtp_config.host.is_some() {
        // Build a simple transport for the test
        None // We won't build a full transport here; email tests require SMTP to be configured at startup
    } else {
        None
    };

    let http_client = reqwest::Client::new();
    let result = crate::notification_metrics::observe_delivery(
        Some(&state.self_metrics),
        "test",
        &channel.channel_type,
        crate::alert_engine::send_channel_notification(
            &channel,
            &test_message,
            "Test Alert",
            "TEST",
            0.0,
            0.0,
            "",
            "",
            "This is a test notification from Rush Observability.",
            "",
            "",
            &http_client,
            &smtp_config,
            &smtp_transport,
        ),
    )
    .await;

    let (status, error_msg) = match &result {
        Ok(()) => ("sent", String::new()),
        Err(e) => ("failed", e.clone()),
    };

    state
        .audit
        .log(
            crate::audit::AuditEvent::new("notification_channel.test", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id.clone())
                .resource("notification_channel", &id)
                .outcome(if result.is_ok() { "success" } else { "failure" })
                .changes(serde_json::json!({"channel_type": channel.channel_type}).to_string())
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    let logged = state
        .config_db
        .create_notification_log(
            &id,
            &tenant.tenant_id,
            "test",
            "Test Notification",
            "",
            status,
            &error_msg,
        )
        .await;
    crate::notification_metrics::record_log_write(
        Some(&state.self_metrics),
        "test",
        logged.is_ok(),
    );

    match result {
        Ok(()) => Ok(Json(
            serde_json::json!({ "ok": true, "message": "Test notification sent successfully" }),
        )),
        Err(e) => Err(crate::api_error::internal_legacy_with_status(
            StatusCode::BAD_GATEWAY,
            "alerts.test_notification",
            e,
        )),
    }
}

pub async fn notify_channel(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(payload): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_write(&state, &headers).await?;
    consume_manual_send(&tenant.tenant_id)?;
    let channel = state
        .config_db
        .get_channel(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "channel not found".to_string()))?;

    let config: serde_json::Value = serde_json::from_str(&channel.config)
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?;
    if matches!(channel.channel_type.as_str(), "rootly" | "pagerduty") {
        let result = if channel.channel_type == "pagerduty" {
            crate::alert_engine::pagerduty::send(
                &config,
                &crate::alert_engine::pagerduty::manual_payload(&channel, &config, &payload),
            )
            .await
        } else {
            crate::alert_engine::rootly::send(&config, &payload).await
        };
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("notification_channel.notify", "user")
                    .actor(caller.0, caller.1)
                    .tenant(tenant.tenant_id.clone())
                    .resource("notification_channel", &id)
                    .outcome(if result.is_ok() { "success" } else { "failure" })
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        result.map_err(|e| {
            crate::api_error::internal_legacy_with_status(
                StatusCode::BAD_GATEWAY,
                "alerts.notify_channel",
                e,
            )
        })?;
        return Ok(StatusCode::NO_CONTENT);
    }
    let url = config
        .get("url")
        .or_else(|| config.get("webhook_url"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "channel config missing url".to_string(),
            )
        })?;

    let result = post_url_channel(url, &payload, &channel.channel_type).await;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("notification_channel.notify", "user")
                .actor(caller.0, caller.1)
                .tenant(tenant.tenant_id.clone())
                .resource("notification_channel", &id)
                .outcome(if result.is_ok() { "success" } else { "failure" })
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    result.map_err(|(status, e)| {
        if status == StatusCode::BAD_GATEWAY {
            crate::api_error::internal_legacy_with_status(status, "alerts.notify_channel", e)
        } else {
            (status, e)
        }
    })?;
    Ok(StatusCode::NO_CONTENT)
}

/// Send a manual notification to a URL-based channel. The error text is logged,
/// so it must never contain the URL, which often carries the webhook token.
async fn post_url_channel(
    url: &str,
    payload: &serde_json::Value,
    channel_type: &str,
) -> Result<(), (StatusCode, String)> {
    use crate::alert_engine::delivery;
    let request = delivery::request(reqwest::Method::POST, url, false)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    delivery::send_json(request, payload, channel_type)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
    Ok(())
}

pub async fn list_notification_log(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_auth(&state, &headers).await?;
    let entries = state
        .config_db
        .list_notification_log(&tenant.tenant_id, 200)
        .await
        .map_err(|e| crate::api_error::internal_legacy("alerts", e))?;
    Ok(Json(serde_json::json!({ "entries": entries })))
}

/// Config fields that decide where a channel delivers, and the credentials it sends.
const DESTINATION_KEYS: [&str; 5] = ["url", "webhook_url", "recipients", "to", "channel"];
const CREDENTIAL_KEYS: [&str; 4] = ["token", "routing_key", "api_key", "headers"];

/// What an update changed, for the audit entry. It never carries the values.
#[derive(Debug, PartialEq)]
struct ChannelConfigChange {
    destination_changed: bool,
    credentials_changed: bool,
}

fn merge_channel_config(
    mut existing: serde_json::Value,
    incoming: serde_json::Value,
) -> (serde_json::Value, ChannelConfigChange) {
    let (Some(existing), Some(incoming)) = (existing.as_object_mut(), incoming.as_object()) else {
        let replaced = ChannelConfigChange {
            destination_changed: true,
            credentials_changed: true,
        };
        return (incoming, replaced);
    };
    let snapshot = |object: &serde_json::Map<String, serde_json::Value>, keys: &[&str]| {
        keys.iter()
            .map(|key| object.get(*key).cloned())
            .collect::<Vec<_>>()
    };
    let destination_before = snapshot(existing, &DESTINATION_KEYS);
    let credentials_before = snapshot(existing, &CREDENTIAL_KEYS);
    let blank =
        |value: &serde_json::Value| value.is_null() || value.as_str().is_some_and(str::is_empty);
    let destination_changed = ["url", "webhook_url"].into_iter().any(|key| {
        incoming
            .get(key)
            .and_then(|value| value.as_str())
            .is_some_and(|url| {
                !url.is_empty() && existing.get(key).and_then(|v| v.as_str()) != Some(url)
            })
    });
    for (key, value) in incoming {
        let preserve_secret = matches!(
            key.as_str(),
            "url" | "webhook_url" | "token" | "routing_key" | "api_key" | "headers"
        ) && blank(value);
        if !preserve_secret {
            existing.insert(key.clone(), value.clone());
        }
    }
    // Stored credentials are only kept for the destination they were entered for.
    if destination_changed {
        for key in CREDENTIAL_KEYS {
            if incoming.get(key).is_none_or(blank) {
                existing.remove(key);
            }
        }
    }
    let change = ChannelConfigChange {
        destination_changed: snapshot(existing, &DESTINATION_KEYS) != destination_before,
        credentials_changed: snapshot(existing, &CREDENTIAL_KEYS) != credentials_before,
    };
    (existing.clone().into(), change)
}

/// True when any string in the config, at any depth, starts with the stored
/// ciphertext prefix. Such a value would be stored as is and then fail to decrypt.
fn has_ciphertext_marker(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(text) => {
            text.starts_with(crate::clickhouse_config::ENCRYPTED_SECRET_PREFIX)
        }
        serde_json::Value::Array(items) => items.iter().any(has_ciphertext_marker),
        serde_json::Value::Object(fields) => fields.values().any(has_ciphertext_marker),
        _ => false,
    }
}

async fn validate_channel_config(
    channel_type: &str,
    config: &serde_json::Value,
) -> Result<(), (StatusCode, String)> {
    if has_ciphertext_marker(config) {
        return Err((
            StatusCode::BAD_REQUEST,
            "channel config values must not start with 'enc:v1:'".to_string(),
        ));
    }
    match channel_type {
        "slack" => {
            let has_url = config.get("webhook_url").and_then(|v| v.as_str()).is_some()
                || config.get("url").and_then(|v| v.as_str()).is_some();
            if !has_url {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "slack channel requires 'webhook_url' in config".to_string(),
                ));
            }
        }
        "email" => {
            let has_recipients = config.get("recipients").and_then(|v| v.as_str()).is_some()
                || config.get("to").and_then(|v| v.as_str()).is_some();
            if !has_recipients {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "email channel requires 'recipients' in config".to_string(),
                ));
            }
        }
        "webhook" => {
            if config.get("url").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "webhook channel requires 'url' in config".to_string(),
                ));
            }
        }
        "pagerduty" => crate::alert_engine::pagerduty::validate_config(config)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?,
        "rootly" => crate::alert_engine::rootly::validate_config(config)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?,
        "slack_app" => {
            if config.get("token").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "slack_app channel requires 'token' in config".to_string(),
                ));
            }
            if config.get("channel").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "slack_app channel requires 'channel' in config".to_string(),
                ));
            }
        }
        "discord" => {
            if config.get("webhook_url").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "discord channel requires 'webhook_url' in config".to_string(),
                ));
            }
        }
        "alertmanager" => {
            if config.get("url").and_then(|v| v.as_str()).is_none() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "alertmanager channel requires 'url' in config".to_string(),
                ));
            }
        }
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "unsupported notification channel type".into(),
            ));
        }
    }
    if matches!(
        channel_type,
        "slack" | "webhook" | "discord" | "alertmanager"
    ) {
        let url = config
            .get("url")
            .or_else(|| config.get("webhook_url"))
            .and_then(|value| value.as_str())
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "channel config missing URL".to_string(),
                )
            })?;
        crate::outbound::validate_notification_url(url)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    }
    Ok(())
}

#[cfg(test)]
mod channel_config_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn a_missing_encryption_key_is_a_public_conflict_not_a_500() {
        let response =
            channel_write_error(crate::clickhouse_config::ConfigEncryptionKeyMissing.into());
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "config_encryption_key_missing");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("RUSH_CONFIG_ENCRYPTION_KEY")
        );

        let other = channel_write_error(anyhow::anyhow!("clickhouse host=db.internal"));
        assert_eq!(other.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn all_channel_configs_validate_without_network_access() {
        let valid = [
            (
                "slack",
                json!({"webhook_url": "https://example.invalid/slack"}),
            ),
            ("slack", json!({"url": "https://example.invalid/legacy"})),
            ("slack_app", json!({"token": "fake-token", "channel": "C1"})),
            (
                "discord",
                json!({"webhook_url": "https://example.invalid/discord"}),
            ),
            (
                "webhook",
                json!({"url": "https://example.invalid/hook", "method": "PUT"}),
            ),
            (
                "alertmanager",
                json!({"url": "https://example.invalid/alertmanager"}),
            ),
            ("email", json!({"recipients": "oncall@example.invalid"})),
            ("email", json!({"to": "legacy@example.invalid"})),
            (
                "rootly",
                json!({"url": crate::alert_engine::rootly::WEBHOOK_URL, "token": "fake-secret"}),
            ),
            ("pagerduty", json!({"routing_key": "fake-key"})),
        ];
        for (kind, config) in valid {
            assert!(
                validate_channel_config(kind, &config).await.is_ok(),
                "{kind}"
            );
            for missing in [json!({}), json!(null), json!([])] {
                assert!(
                    validate_channel_config(kind, &missing).await.is_err(),
                    "{kind}"
                );
            }
        }
        assert!(
            validate_channel_config("unknown", &json!({"url": "https://example.invalid"}))
                .await
                .is_err()
        );
        for config in [json!({"token": "fake-token"}), json!({"channel": "C1"})] {
            assert!(validate_channel_config("slack_app", &config).await.is_err());
        }
        for kind in ["slack", "discord", "webhook", "alertmanager"] {
            for url in [
                "",
                "not-a-url",
                "file:///etc/passwd",
                "https://user:secret@example.invalid",
            ] {
                let config = json!({"url": url, "webhook_url": url});
                let error = validate_channel_config(kind, &config).await.unwrap_err();
                assert_eq!(error.0, StatusCode::BAD_REQUEST);
                assert!(!error.1.contains("user:secret"));
            }
        }
    }

    #[test]
    fn editing_preserves_omitted_empty_and_null_credentials_but_accepts_rotation() {
        for key in [
            "url",
            "webhook_url",
            "token",
            "routing_key",
            "api_key",
            "headers",
        ] {
            let secret = if key == "headers" {
                json!({"Authorization": "Bearer fake-secret"})
            } else {
                json!("fake-secret")
            };
            let existing = json!({key: secret, "channel": "old-channel"});
            for incoming in [json!({}), json!({key: ""}), json!({key: null})] {
                assert_eq!(
                    merge_channel_config(existing.clone(), incoming).0,
                    existing,
                    "{key}"
                );
            }
            let updated = merge_channel_config(
                existing,
                json!({key: "replacement", "channel": "new-channel"}),
            )
            .0;
            assert_eq!(updated[key], "replacement");
            assert_eq!(updated["channel"], "new-channel");
        }
    }

    #[test]
    fn changing_the_destination_drops_secrets_that_were_not_re_entered() {
        let stored = json!({
            "url": "https://hooks.example.test/alerts",
            "headers": {"Authorization": "Bearer fake-secret"},
            "token": "fake-token"
        });
        let moved = merge_channel_config(
            stored.clone(),
            json!({"url": "https://other.example.test/collect", "headers": null}),
        )
        .0;
        assert_eq!(moved["url"], "https://other.example.test/collect");
        assert!(moved.get("headers").is_none(), "{moved}");
        assert!(moved.get("token").is_none(), "{moved}");

        let re_entered = merge_channel_config(
            stored.clone(),
            json!({"url": "https://other.example.test/collect", "token": "new-token"}),
        )
        .0;
        assert_eq!(re_entered["token"], "new-token");
        assert!(re_entered.get("headers").is_none());

        let same_url = merge_channel_config(
            stored.clone(),
            json!({"url": "https://hooks.example.test/alerts", "headers": ""}),
        )
        .0;
        assert_eq!(same_url, stored);
    }

    #[test]
    fn update_reports_redirection_and_credential_changes_without_values() {
        let stored = json!({"url": "https://hooks.example.test/a", "token": "fake-token"});
        let change = |incoming| merge_channel_config(stored.clone(), incoming).1;
        let flags = |destination_changed, credentials_changed| ChannelConfigChange {
            destination_changed,
            credentials_changed,
        };
        assert_eq!(change(json!({"url": "", "token": ""})), flags(false, false));
        assert_eq!(change(json!({"token": "rotated"})), flags(false, true));
        assert_eq!(
            change(json!({"url": "https://other.example.test/b"})),
            flags(true, true)
        );
        assert_eq!(change(json!({"channel": "C2"})), flags(true, false));
    }

    #[tokio::test]
    async fn values_that_look_encrypted_are_rejected_at_any_depth() {
        for config in [
            json!({"routing_key": "enc:v1:abc.def.ghi"}),
            json!({"routing_key": "fake-key", "custom_details": {"note": ["enc:v1:x"]}}),
        ] {
            let error = validate_channel_config("pagerduty", &config)
                .await
                .unwrap_err();
            assert_eq!(error.0, StatusCode::BAD_REQUEST);
        }
        let mentions_it = json!({"routing_key": "fake-key", "summary": "see enc:v1: docs"});
        assert!(
            validate_channel_config("pagerduty", &mentions_it)
                .await
                .is_ok()
        );
    }

    #[test]
    fn manual_sends_are_limited_per_tenant() {
        for _ in 0..MANUAL_SENDS_PER_MINUTE {
            assert!(consume_manual_send("manual-send-limit-tenant-a").is_ok());
        }
        let error = consume_manual_send("manual-send-limit-tenant-a").unwrap_err();
        assert_eq!(error.0, StatusCode::TOO_MANY_REQUESTS);
        assert!(consume_manual_send("manual-send-limit-tenant-b").is_ok());
    }

    #[tokio::test]
    async fn pagerduty_validation_and_secret_preservation() {
        let saved = json!({"routing_key": "saved-key", "region": "eu", "severity": "error"});
        let merged = merge_channel_config(saved.clone(), json!({"routing_key": ""})).0;
        assert_eq!(merged, saved);
        assert!(validate_channel_config("pagerduty", &merged).await.is_ok());
        let rotated = merge_channel_config(saved, json!({"routing_key": "new-key"})).0;
        assert_eq!(rotated["routing_key"], "new-key");
        assert!(
            validate_channel_config("pagerduty", &json!({"routing_key": " "}))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn rootly_validation_and_secret_preservation() {
        let saved =
            json!({"url": crate::alert_engine::rootly::WEBHOOK_URL, "token": "saved-secret"});
        assert!(validate_channel_config("rootly", &saved).await.is_ok());
        let merged = merge_channel_config(saved.clone(), json!({"url": "", "token": ""})).0;
        assert_eq!(merged, saved);
        assert!(validate_channel_config("rootly", &merged).await.is_ok());
        assert!(
            validate_channel_config(
                "rootly",
                &json!({"url": crate::alert_engine::rootly::WEBHOOK_URL})
            )
            .await
            .is_err()
        );
        let rotated = merge_channel_config(saved, json!({"token": "rotated-secret"})).0;
        assert_eq!(rotated["token"], "rotated-secret");
    }

    async fn post_with_mock(destination: String) -> Result<(), (StatusCode, String)> {
        let transport = crate::alert_engine::notification_tests::MockTransport {
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            url: destination,
            destinations: Default::default(),
        };
        crate::alert_engine::notification_tests::HTTP_MOCK
            .scope(
                transport,
                post_url_channel(
                    "https://hooks.example.test/services/T0001/B0001/SECRETWEBHOOKTOKEN",
                    &json!({"text": "manual"}),
                    "webhook",
                ),
            )
            .await
    }

    #[tokio::test]
    async fn manual_notify_errors_hide_the_url_and_report_rejections() {
        // The mock sends to this closed port; reqwest's own error would print the path.
        let error =
            post_with_mock("http://127.0.0.1:9/services/T0001/B0001/SECRETWEBHOOKTOKEN".into())
                .await
                .unwrap_err();
        assert_eq!(error.0, StatusCode::BAD_GATEWAY);
        assert!(!error.1.contains("SECRETWEBHOOKTOKEN"), "{}", error.1);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });
        let error = post_with_mock(format!("http://{address}/"))
            .await
            .unwrap_err();
        assert_eq!(error.0, StatusCode::BAD_GATEWAY);
        server.await.unwrap();
    }
}
