//! Per-app RUM SDK remote config, stored in the settings store.

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};

use crate::handlers::users::require_admin;
use crate::{AppState, TenantContext};

type ApiError = (StatusCode, String);

/// Fields the SDK overrides locally; `null` leaves the SDK's own value.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConfig {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    sample_rate: Option<f64>,
    #[serde(default)]
    replay_enabled: Option<bool>,
    #[serde(default)]
    replay_sample_rate: Option<f64>,
    #[serde(default)]
    replay_mode: Option<String>,
    #[serde(default)]
    replay_privacy: Option<String>,
}

impl RemoteConfig {
    fn validate(&self) -> Result<(), &'static str> {
        let rate = |r: Option<f64>| r.is_none_or(|r| r.is_finite() && (0.0..=1.0).contains(&r));
        if !rate(self.sample_rate) || !rate(self.replay_sample_rate) {
            return Err("sample rates must be between 0 and 1");
        }
        if !self
            .replay_mode
            .as_deref()
            .is_none_or(|mode| matches!(mode, "always" | "on-error"))
        {
            return Err("replay_mode must be always or on-error");
        }
        if !self
            .replay_privacy
            .as_deref()
            .is_none_or(|privacy| matches!(privacy, "mask" | "mask-user-input" | "allow"))
        {
            return Err("replay_privacy must be mask, mask-user-input or allow");
        }
        Ok(())
    }
}

fn setting_key(tenant: &str, app: &str) -> Result<String, ApiError> {
    if app.is_empty() || app.len() > 256 {
        return Err((StatusCode::BAD_REQUEST, "invalid app name".into()));
    }
    Ok(format!("rum_config:{tenant}:{app}"))
}

async fn load(state: &AppState, key: &str) -> Result<RemoteConfig, ApiError> {
    let stored = state.config_db.get_setting(key).await.map_err(|e| {
        tracing::error!(error = %e, signal = "rum", "remote config read failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    })?;
    Ok(stored
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default())
}

/// GET /api/v1/rum/config/{app_name} — read by the SDK under the ingest-route
/// rules (RUM key, ingest key, or anonymous on open tenants) and by signed-in
/// users. The response is public config, readable from any page origin.
pub async fn get_config(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Path(app_name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let mut config = load(&state, &setting_key(&tenant.tenant_id, &app_name)?).await?;
    if !super::rum_enabled(&state).await {
        config.enabled = Some(false);
    }
    Ok(([(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*")], Json(config)))
}

/// PUT /api/v1/rum/config/{app_name} — admin only.
pub async fn put_config(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Path(app_name): Path<String>,
    Json(config): Json<RemoteConfig>,
) -> Result<impl IntoResponse, ApiError> {
    let caller = require_admin(&state, &headers).await?;
    config
        .validate()
        .map_err(|message| (StatusCode::BAD_REQUEST, message.to_string()))?;
    let key = setting_key(&tenant.tenant_id, &app_name)?;
    let before = load(&state, &key).await?;
    let json = serde_json::to_string(&config).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    })?;
    state
        .config_db
        .set_setting(&key, &json)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "rum", "remote config write failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("rum_config.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("rum_config", &app_name)
                .changes(
                    serde_json::json!({ "app_name": app_name, "before": before, "after": config })
                        .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    Ok(Json(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unset_fields_are_null_and_values_are_validated() {
        assert_eq!(
            serde_json::to_value(RemoteConfig::default()).unwrap(),
            serde_json::json!({
                "enabled": null, "sample_rate": null, "replay_enabled": null,
                "replay_sample_rate": null, "replay_mode": null, "replay_privacy": null,
            })
        );
        let parse = |v: serde_json::Value| serde_json::from_value::<RemoteConfig>(v);
        let ok = parse(serde_json::json!({
            "sample_rate": 0.5, "replay_mode": "on-error", "replay_privacy": "mask-user-input",
        }))
        .unwrap();
        assert!(ok.validate().is_ok());
        assert!(
            parse(serde_json::json!({"sampleRate": 1})).is_err(),
            "unknown field"
        );
        for bad in [
            serde_json::json!({"sample_rate": 1.5}),
            serde_json::json!({"replay_sample_rate": -0.1}),
            serde_json::json!({"replay_mode": "sometimes"}),
            serde_json::json!({"replay_privacy": "none"}),
        ] {
            assert!(parse(bad.clone()).unwrap().validate().is_err(), "{bad}");
        }
        assert_eq!(setting_key("t1", "web").unwrap(), "rum_config:t1:web");
        assert!(setting_key("t1", "").is_err());
    }
}
