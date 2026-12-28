use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use super::retention::TenantRetentionResponse;

use crate::AppState;
use crate::handlers::users::{require_admin, require_auth};

/// The reserved audit tenant is not managed through the tenant API, so every
/// `/tenants/{id}` route answers for it as for a tenant that does not exist.
pub(crate) fn reject_audit_tenant(id: &str) -> Result<(), (StatusCode, String)> {
    if id.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT) {
        return Err((StatusCode::NOT_FOUND, "tenant not found".to_string()));
    }
    Ok(())
}

/// Per-signal on/off flags. Each field defaults to `true` (enabled) when
/// omitted, so a tenant with no explicit config ingests every signal.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy)]
pub struct SignalFlags {
    #[serde(default = "default_true")]
    pub logs: bool,
    #[serde(default = "default_true")]
    pub apm: bool,
    #[serde(default = "default_true")]
    pub metrics: bool,
    #[serde(default = "default_true")]
    pub rum: bool,
    #[serde(default = "default_true")]
    pub profiles: bool,
}

fn default_true() -> bool {
    true
}

impl Default for SignalFlags {
    fn default() -> Self {
        SignalFlags {
            logs: true,
            apm: true,
            metrics: true,
            rum: true,
            profiles: true,
        }
    }
}

impl SignalFlags {
    fn from_disabled(disabled: &[String]) -> Self {
        let enabled = |key: &str| !disabled.iter().any(|s| s == key);
        Self {
            logs: enabled("logs"),
            apm: enabled("apm"),
            metrics: enabled("metrics"),
            rum: enabled("rum"),
            profiles: enabled("profiles"),
        }
    }
}

/// Resolve the effective signal flags for a tenant id (defaulting each to true).
async fn resolve_signal_flags(
    state: &AppState,
    tenant_id: &str,
) -> Result<SignalFlags, (StatusCode, String)> {
    let stored = state
        .config_db
        .get_tenant_signals(tenant_id)
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "tenant signal policy unavailable".into(),
            )
        })?;
    let mut flags = SignalFlags::default();
    for (signal, enabled) in stored {
        match signal.as_str() {
            "logs" => flags.logs = enabled,
            "apm" => flags.apm = enabled,
            "metrics" => flags.metrics = enabled,
            "rum" => flags.rum = enabled,
            "profiles" => flags.profiles = enabled,
            _ => {}
        }
    }
    Ok(flags)
}

#[derive(serde::Deserialize)]
pub struct CreateTenantRequest {
    pub name: String,
    #[serde(default = "default_true")]
    pub auth_required: bool,
    #[serde(default = "default_true")]
    pub ingest_auth_required: bool,
    /// Optional per-signal enable flags; each defaults to enabled when omitted.
    #[serde(default)]
    pub signals: Option<SignalFlags>,
}

#[derive(serde::Deserialize)]
pub struct ToggleTenantRequest {
    pub enabled: bool,
}

#[derive(serde::Deserialize)]
pub struct SetAuthRequiredRequest {
    pub auth_required: bool,
}

#[derive(serde::Deserialize)]
pub struct SetIngestAuthRequiredRequest {
    pub ingest_auth_required: bool,
}

#[derive(serde::Serialize)]
pub struct TenantResponse {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub auth_required: bool,
    pub ingest_auth_required: bool,
    pub created_at: String,
    /// Per-signal ingest enable flags (each defaults true when no row exists).
    pub signals: SignalFlags,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention: Option<TenantRetentionResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dropped: Option<DroppedCounts>,
}

impl TenantResponse {
    /// Build a response, resolving the tenant's signal flags from config.
    async fn build(
        state: &AppState,
        row: (String, String, bool, bool, String),
    ) -> Result<TenantResponse, (StatusCode, String)> {
        let policy = state
            .config_db
            .ingest_policy(&row.0)
            .await
            .ok()
            .flatten()
            .ok_or_else(|| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "tenant ingest policy unavailable".into(),
                )
            })?;
        Ok(TenantResponse {
            id: row.0,
            name: row.1,
            enabled: row.2,
            auth_required: row.3,
            ingest_auth_required: policy.ingest_auth_required,
            created_at: row.4,
            signals: SignalFlags::from_disabled(&policy.disabled_signals),
            retention: None,
            dropped: None,
        })
    }
}

#[derive(serde::Deserialize)]
pub struct ListTenants {
    #[serde(default)]
    pub include_details: bool,
}

/// GET /api/v1/tenants?include_details=true adds admin-only retention and drop counts.
pub async fn list_tenants(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<ListTenants>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = if params.include_details {
        require_admin(&state, &headers).await?
    } else {
        require_auth(&state, &headers).await?
    };
    let accessible = if caller.4 == "admin" {
        None
    } else {
        let ids = state
            .config_db
            .user_tenant_ids(&caller.0)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "could not resolve tenant access");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal error".to_string(),
                )
            })?;
        Some(ids.into_iter().collect::<HashSet<_>>())
    };
    let rows = state
        .config_db
        .list_tenants_with_policies()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "tenant policies unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "tenant policies unavailable".to_string(),
            )
        })?;
    let mut tenants = Vec::with_capacity(rows.len());
    for row in rows {
        if row.id.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
            || row.name.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
            || accessible
                .as_ref()
                .is_some_and(|ids| !row.enabled || !ids.contains(&row.id))
        {
            continue;
        }
        tenants.push(TenantResponse {
            id: row.id,
            name: row.name,
            enabled: row.enabled,
            auth_required: row.auth_required,
            ingest_auth_required: row.ingest_auth_required,
            created_at: row.created_at,
            signals: SignalFlags::from_disabled(&row.disabled_signals),
            retention: None,
            dropped: None,
        });
    }
    if params.include_details {
        let mut retention = HashMap::<String, TenantRetentionResponse>::new();
        let overrides = state
            .config_db
            .list_all_tenant_retention()
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "could not load retention overrides");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal error".to_string(),
                )
            })?;
        for (id, signal, days) in overrides {
            retention.entry(id).or_default().set(&signal, days);
        }
        let mut dropped = directory_dropped_counts(&state, &tenants).await;
        for tenant in &mut tenants {
            tenant.retention = Some(retention.remove(&tenant.id).unwrap_or_default());
            tenant.dropped = Some(dropped.remove(&tenant.id).unwrap_or_default());
        }
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("tenant.inventory_read", "user")
                    .actor(caller.0, caller.1)
                    .tenant(caller.3)
                    .resource("tenant_directory", "all")
                    .changes(serde_json::json!({ "tenant_count": tenants.len() }).to_string())
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
    }
    Ok(Json(serde_json::json!({ "tenants": tenants })))
}

/// New tenant names are keyed into telemetry, caches and URLs, so they are
/// limited to a safe charset. Existing tenants are not checked.
fn valid_tenant_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[cfg(test)]
mod name_tests {
    use super::valid_tenant_name;

    #[test]
    fn tenant_names_are_limited_to_a_safe_charset() {
        for ok in ["acme", "Acme-prod_2", &"a".repeat(64)] {
            assert!(valid_tenant_name(ok), "{ok}");
        }
        for bad in ["", "x|y", "a b", "a/b", "a.b", "acmé", &"a".repeat(65)] {
            assert!(!valid_tenant_name(bad), "{bad}");
        }
    }

    // tests/tenant_name_reuse.rs covers the ClickHouse lookup (ignored without
    // a disposable ClickHouse); this pins that create checks it.
    #[test]
    fn create_tenant_rejects_names_of_deleted_tenants() {
        let create = include_str!("tenants.rs")
            .split_once("pub async fn create_tenant(\n")
            .unwrap()
            .1
            .split("let id = Uuid::new_v4()")
            .next()
            .unwrap();
        assert!(create.contains("valid_tenant_name(&name)"));
        assert!(create.contains(".tenant_name_ever_used(&name)"));
    }
}

pub async fn create_tenant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateTenantRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let name = req.name.trim().to_string();
    if !valid_tenant_name(&name) {
        return Err((
            StatusCode::BAD_REQUEST,
            "name must be 1-64 characters: letters, digits, '_' or '-'".to_string(),
        ));
    }
    // `_audit` is reserved for the tamper-evident audit log — refuse to let an
    // admin create a normal tenant under that name/id (case-insensitive).
    if name.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT) {
        return Err((
            StatusCode::BAD_REQUEST,
            "tenant name '_audit' is reserved".to_string(),
        ));
    }

    // Tenant names must be unique: telemetry rows and the X-Rush-Tenant header
    // are keyed by NAME, so duplicate names would silently merge/split data.
    // Preflight for a friendly response. ConfigDb reserves the name atomically.
    let existing = state.config_db.list_tenants().await.map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    })?;
    if existing
        .iter()
        .any(|(_, n, ..)| n.eq_ignore_ascii_case(&name))
    {
        return Err((
            StatusCode::CONFLICT,
            format!("a tenant named \"{name}\" already exists"),
        ));
    }
    // Telemetry, dashboards and monitors of a deleted tenant stay keyed by its
    // name, so a new tenant must never take that name over. Tenants also
    // resolve by id, so a name must not match any tenant id either.
    if state
        .config_db
        .tenant_name_ever_used(&name)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?
    {
        return Err((
            StatusCode::CONFLICT,
            format!(
                "the name \"{name}\" was used by a deleted tenant or as a tenant id and cannot be reused"
            ),
        ));
    }

    let id = Uuid::new_v4().to_string();

    if let Err(error) = state
        .config_db
        .create_tenant(&id, &name, req.auth_required, req.ingest_auth_required)
        .await
    {
        let conflict = error.is::<crate::clickhouse_config::TenantNameConflict>();
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("tenant.create", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(id.clone())
                    .resource("tenant", &id)
                    .outcome("failure")
                    .changes(serde_json::json!({"name": name, "conflict": conflict}).to_string())
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        if conflict {
            return Err((
                StatusCode::CONFLICT,
                "tenant name is already reserved".into(),
            ));
        }
        tracing::error!(%error, "tenant creation failed");
        return Err((StatusCode::INTERNAL_SERVER_ERROR, "internal error".into()));
    }

    // Persist any explicitly-disabled signals. Default is enabled, so we only
    // need to write the ones turned off (writing enabled rows is harmless too).
    if let Some(flags) = req.signals {
        for (signal, enabled) in [
            ("logs", flags.logs),
            ("apm", flags.apm),
            ("metrics", flags.metrics),
            ("rum", flags.rum),
            ("profiles", flags.profiles),
        ] {
            if !enabled {
                state
                    .config_db
                    .set_tenant_signal(&id, signal, false)
                    .await
                    .map_err(|_| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "internal error".to_string(),
                        )
                    })?;
            }
        }
    }

    let tenant = state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "tenant created but not found".to_string(),
            )
        })?;

    // AUDIT: tenant creation. Target tenant is the affected resource.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("tenant.create", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("tenant", id.clone())
                .changes(
                    serde_json::json!({
                        "name": name,
                        "auth_required": req.auth_required,
                        "ingest_auth_required": req.ingest_auth_required,
                    })
                    .to_string(),
                )
                .description("tenant created")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok((
        StatusCode::CREATED,
        Json(TenantResponse::build(&state, tenant).await?),
    ))
}

pub async fn toggle_tenant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<ToggleTenantRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    reject_audit_tenant(&id)?;
    let updated = state
        .config_db
        .set_tenant_enabled(&id, req.enabled)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;

    if !updated {
        return Err((StatusCode::NOT_FOUND, "tenant not found".to_string()));
    }

    let tenant = state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    // AUDIT: tenant enable/disable.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("tenant.toggle", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("tenant", id.clone())
                .changes(serde_json::json!({ "enabled": req.enabled }).to_string())
                .description("tenant enabled state changed")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(TenantResponse::build(&state, tenant).await?))
}

pub async fn delete_tenant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    reject_audit_tenant(&id)?;
    if id == "default" {
        return Err((
            StatusCode::BAD_REQUEST,
            "cannot delete the default tenant".to_string(),
        ));
    }

    let internal = |e: anyhow::Error| {
        tracing::error!(error = %e, "internal error");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    };
    let (_, name, ..) = state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(internal)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    // Keys are stored by tenant name, so they must be revoked before the
    // tenant goes: otherwise they attach to a later tenant with the same name.
    // Revoke first so a failure leaves the tenant in place to retry.
    for key_id in state
        .config_db
        .tenant_api_key_ids(&id, &name)
        .await
        .map_err(internal)?
    {
        if !state
            .config_db
            .delete_api_key(&key_id)
            .await
            .map_err(internal)?
        {
            continue;
        }
        state.ingest_key_limiter.remove(&key_id);
        // AUDIT: API key revoked because its tenant is being deleted.
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("apikey.revoke", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(id.clone())
                    .resource("api_key", key_id.clone())
                    .changes(serde_json::json!({ "reason": "tenant.delete" }).to_string())
                    .description("api key revoked with its tenant")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
    }

    let deleted = state.config_db.delete_tenant(&id).await.map_err(internal)?;

    if !deleted {
        return Err((StatusCode::NOT_FOUND, "tenant not found".to_string()));
    }

    // AUDIT: tenant deletion.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("tenant.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("tenant", id.clone())
                .changes(serde_json::json!({ "name": name }).to_string())
                .description("tenant deleted")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(StatusCode::NO_CONTENT)
}

pub async fn set_auth_required(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<SetAuthRequiredRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    reject_audit_tenant(&id)?;
    let updated = state
        .config_db
        .set_tenant_auth_required(&id, req.auth_required)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;

    if !updated {
        return Err((StatusCode::NOT_FOUND, "tenant not found".to_string()));
    }

    let tenant = state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    // AUDIT: tenant auth-required setting change.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("tenant.auth_required_change", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("tenant", id.clone())
                .changes(serde_json::json!({ "auth_required": req.auth_required }).to_string())
                .description("tenant auth_required changed")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(TenantResponse::build(&state, tenant).await?))
}

pub async fn set_ingest_auth_required(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<SetIngestAuthRequiredRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    reject_audit_tenant(&id)?;
    let before = state
        .config_db
        .tenant_ingest_auth_required_checked(&id)
        .await
        .map_err(|error| {
            tracing::error!(%error, "failed to read tenant ingest auth policy");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;
    let updated = state
        .config_db
        .set_tenant_ingest_auth_required(&id, req.ingest_auth_required)
        .await
        .map_err(|error| {
            tracing::error!(%error, "failed to update tenant ingest auth policy");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;
    if !updated {
        return Err((StatusCode::NOT_FOUND, "tenant not found".to_string()));
    }
    let tenant = state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|error| {
            tracing::error!(%error, "failed to load updated tenant");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    state
        .audit
        .log(
            crate::audit::AuditEvent::new("tenant.ingest_auth_required_change", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("tenant", id.clone())
                .changes(
                    serde_json::json!({
                        "before": before,
                        "after": req.ingest_auth_required,
                    })
                    .to_string(),
                )
                .description("tenant ingest authentication requirement changed")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(TenantResponse::build(&state, tenant).await?))
}

// ── Per-tenant ingest signal enable/disable ────────────────────────────────

/// Dropped-event counts per signal (blocked ingest volume).
#[derive(serde::Serialize, Default)]
pub struct DroppedCounts {
    pub logs: u64,
    pub apm: u64,
    pub metrics: u64,
    pub rum: u64,
    pub profiles: u64,
}

#[derive(serde::Serialize)]
pub struct TenantSignalsResponse {
    pub signals: SignalFlags,
    /// Events dropped per signal over the last 24h because the signal is
    /// disabled for this tenant.
    pub dropped: DroppedCounts,
}

/// PUT body for signal flags — any omitted field is left unchanged.
#[derive(serde::Deserialize)]
pub struct SetSignalsRequest {
    pub logs: Option<bool>,
    pub apm: Option<bool>,
    pub metrics: Option<bool>,
    pub rum: Option<bool>,
    pub profiles: Option<bool>,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct DroppedRow {
    tenant_id: String,
    signal: String,
    events: u64,
}

impl DroppedCounts {
    fn record(&mut self, row: DroppedRow) {
        match row.signal.as_str() {
            "logs_dropped" => self.logs = row.events,
            "apm_dropped" => self.apm = row.events,
            "metrics_dropped" => self.metrics = row.events,
            "rum_dropped" => self.rum = row.events,
            "profiles_dropped" => self.profiles = row.events,
            _ => {}
        }
    }
}

const DROPPED_SQL: &str = "SELECT tenant_id, signal, sum(events_count) AS events
    FROM observability.tenant_usage
    WHERE tenant_id IN ?
      AND signal IN ('logs_dropped','apm_dropped','metrics_dropped','rum_dropped','profiles_dropped')
      AND bucket >= now() - INTERVAL 24 HOUR
    GROUP BY tenant_id, signal";

/// Only the admin directory may aggregate usage across the visible tenants.
async fn directory_dropped_counts(
    state: &AppState,
    tenants: &[TenantResponse],
) -> HashMap<String, DroppedCounts> {
    let ids: Vec<_> = tenants.iter().map(|t| t.id.as_str()).collect();
    let mut counts = HashMap::<String, DroppedCounts>::new();
    if ids.is_empty() {
        return counts;
    }
    match state
        .admin_ch
        .query(DROPPED_SQL)
        .bind(&ids)
        .fetch_all::<DroppedRow>()
        .await
    {
        Ok(rows) => {
            for row in rows {
                counts.entry(row.tenant_id.clone()).or_default().record(row);
            }
        }
        Err(error) => tracing::warn!(%error, "tenant drop counts unavailable"),
    }
    counts
}

/// Dropped-event counts are best effort. Keep single reads under the tenant row policy.
async fn dropped_counts(state: &AppState, tenant_id: &str) -> DroppedCounts {
    let mut out = DroppedCounts::default();
    match crate::tenant_query(&state.ch, DROPPED_SQL, tenant_id)
        .bind([tenant_id])
        .fetch_all::<DroppedRow>()
        .await
    {
        Ok(rows) => {
            for row in rows {
                out.record(row);
            }
        }
        Err(error) => tracing::warn!(%error, %tenant_id, "tenant drop counts unavailable"),
    }
    out
}

/// GET /api/v1/tenants/{id}/signals
pub async fn get_tenant_signals(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    reject_audit_tenant(&id)?;
    // Verify tenant exists.
    state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    let signals = resolve_signal_flags(&state, &id).await?;
    let dropped = dropped_counts(&state, &id).await;
    Ok(Json(TenantSignalsResponse { signals, dropped }))
}

/// PUT /api/v1/tenants/{id}/signals
pub async fn set_tenant_signals(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<SetSignalsRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    reject_audit_tenant(&id)?;
    // Verify tenant exists.
    state
        .config_db
        .get_tenant(&id)
        .await
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "tenant not found".to_string()))?;

    for (signal, maybe_enabled) in [
        ("logs", req.logs),
        ("apm", req.apm),
        ("metrics", req.metrics),
        ("rum", req.rum),
        ("profiles", req.profiles),
    ] {
        if let Some(enabled) = maybe_enabled {
            state
                .config_db
                .set_tenant_signal(&id, signal, enabled)
                .await
                .map_err(|_| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "internal error".to_string(),
                    )
                })?;
        }
    }

    // AUDIT: per-tenant signal enable/disable change.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("tenant.signals_change", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(id.clone())
                .resource("tenant", id.clone())
                .changes(
                    serde_json::json!({
                        "logs": req.logs, "apm": req.apm, "metrics": req.metrics, "rum": req.rum, "profiles": req.profiles
                    })
                    .to_string(),
                )
                .description("tenant signal flags changed")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    let signals = resolve_signal_flags(&state, &id).await?;
    let dropped = dropped_counts(&state, &id).await;
    Ok(Json(TenantSignalsResponse { signals, dropped }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn tenant_routes_answer_for_the_audit_tenant_as_missing() {
        let status = super::reject_audit_tenant("_AUDIT").unwrap_err().0;
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
        assert!(super::reject_audit_tenant("default").is_ok());
        let tenants = include_str!("tenants.rs");
        let retention = include_str!("retention.rs");
        for (source, handler) in [
            (tenants, "toggle_tenant"),
            (tenants, "delete_tenant"),
            (tenants, "set_auth_required"),
            (tenants, "set_ingest_auth_required"),
            (tenants, "get_tenant_signals"),
            (tenants, "set_tenant_signals"),
            (retention, "get_tenant_retention"),
            (retention, "set_tenant_retention"),
            (retention, "delete_tenant_retention"),
        ] {
            let body = source
                .split_once(&format!("pub async fn {handler}("))
                .expect(handler)
                .1;
            let check = body.find("reject_audit_tenant(&id)?").expect(handler);
            assert!(check < body.find(".config_db").unwrap(), "{handler}");
        }
    }

    // The ClickHouse side is covered by tests/tenant_delete_revokes_keys.rs
    // (ignored without a disposable ClickHouse); this pins the handler wiring.
    #[test]
    fn delete_tenant_revokes_and_evicts_its_api_keys_first() {
        let handler = include_str!("tenants.rs")
            .split_once("pub async fn delete_tenant")
            .expect("delete handler must exist")
            .1
            .split("pub async fn set_auth_required")
            .next()
            .unwrap();
        let revoke = handler
            .find(".tenant_api_key_ids(&id, &name)")
            .expect("delete must list the tenant's keys");
        let delete = handler
            .find(".delete_tenant(&id)")
            .expect("delete must remove the tenant");
        assert!(
            revoke < delete,
            "keys must be revoked before the tenant row"
        );
        for wiring in [
            ".delete_api_key(&key_id)",
            "ingest_key_limiter.remove(&key_id)",
            "AuditEvent::new(\"apikey.revoke\"",
        ] {
            assert!(handler.contains(wiring), "missing {wiring}");
        }
    }
}
