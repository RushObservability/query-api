use crate::timestamps::TimestampExt;
use axum::{
    Json,
    extract::{Extension, Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use hmac::{Hmac, Mac};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::clickhouse_config::{
    MAX_MIN_PASSWORD_CHARS, MAX_PASSWORD_BYTES, MIN_PASSWORD_CHARS, PASSWORD_POLICY_SETTING,
    PasswordPolicy,
};
use crate::handlers::users::{require_admin, require_auth};
use crate::query_governor::{QUERY_LIMITS_SETTING_KEY, QueryGovernorConfig};
use crate::{AppState, TenantContext};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Serialize)]
pub struct ApiKeyListEntry {
    pub id: String,
    pub name: String,
    pub prefix: String,
    pub tenant_id: String,
    pub key_type: String,
    /// `viewer` or `write` for query keys; empty for ingest keys.
    pub role: String,
    /// Query keys only: may use the SRE agent and natural-language parsing.
    pub agent: bool,
    pub signals: Vec<String>,
    pub rate_limit_per_minute: u64,
    pub source_cidrs: Vec<String>,
    /// RUM keys only: browser origins allowed to use the key (empty = any).
    pub allowed_origins: Vec<String>,
    pub created_at: String,
}

#[derive(Debug, Serialize)]
pub struct ApiKeyCreated {
    pub id: String,
    pub name: String,
    pub key: String,
    pub prefix: String,
    pub tenant_id: String,
    pub key_type: String,
    pub role: String,
    pub agent: bool,
    pub signals: Vec<String>,
    pub rate_limit_per_minute: u64,
    pub source_cidrs: Vec<String>,
    pub allowed_origins: Vec<String>,
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateApiKeyRequest {
    pub name: String,
    #[serde(default = "default_api_key_type")]
    pub key_type: String,
    /// Query keys only: `viewer` (default) or `write`.
    #[serde(default)]
    pub role: Option<String>,
    /// Query keys only: allow SRE-agent investigations and LLM-backed
    /// natural-language query parsing. Off by default.
    #[serde(default)]
    pub agent: bool,
    #[serde(default)]
    pub signals: Vec<String>,
    #[serde(default)]
    pub rate_limit_per_minute: u64,
    #[serde(default)]
    pub source_cidrs: Vec<String>,
    /// RUM keys only: exact browser origins (`https://shop.example.com`).
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

/// Browser-safe RUM keys default to the highest ingest rate.
const DEFAULT_RUM_RATE_LIMIT_PER_MINUTE: u64 = 1_000_000;
const MAX_ALLOWED_ORIGINS: usize = 50;

/// Canonical `scheme://host[:port]` origins (default ports dropped), sorted.
fn normalize_allowed_origins(origins: &[String]) -> Result<Vec<String>, String> {
    if origins.len() > MAX_ALLOWED_ORIGINS {
        return Err(format!("at most {MAX_ALLOWED_ORIGINS} allowed_origins"));
    }
    let mut normalized = origins
        .iter()
        .map(|raw| {
            crate::cors::parse_web_origin(raw.trim())
                .map(|url| url.origin().ascii_serialization())
                .ok_or_else(|| format!("invalid origin '{}': use scheme://host[:port]", raw.trim()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    normalized.sort();
    normalized.dedup();
    Ok(normalized)
}

fn default_api_key_type() -> String {
    "query".to_string()
}

/// Validate the requested role for a new key. Query keys default to `viewer`;
/// ingest and RUM keys carry no role.
fn api_key_role(key_type: &str, requested: Option<&str>) -> Result<String, String> {
    let requested = requested.map(|role| role.trim().to_ascii_lowercase());
    if key_type != "query" {
        return match requested.as_deref() {
            None | Some("") => Ok(String::new()),
            Some(_) => Err("role applies only to query keys".to_string()),
        };
    }
    let role = requested
        .filter(|role| !role.is_empty())
        .unwrap_or_else(|| "viewer".into());
    if crate::clickhouse_config::API_KEY_ROLES.contains(&role.as_str()) {
        Ok(role)
    } else {
        Err("role must be 'viewer' or 'write'".to_string())
    }
}

fn generate_api_key(key_type: &str) -> String {
    let mut rng = rand::rng();
    let chars: Vec<char> = "abcdefghijklmnopqrstuvwxyz0123456789".chars().collect();
    let random: String = (0..64)
        .map(|_| chars[rng.random_range(0..chars.len())])
        .collect();
    let kind = match key_type {
        "ingest" => "ing",
        "rum" => "rum",
        _ => "qry",
    };
    format!("rush_{kind}_{random}")
}

/// Hash an API key using HMAC-SHA256 keyed with RUSH_API_KEY_SECRET.
/// Produces a consistent hash for lookups while preventing offline
/// dictionary attacks against a stolen database.
///
/// Production startup rejects a missing or weak secret. Explicit development
/// environments retain the warning below so local use remains possible.
pub fn hash_api_key(key: &str) -> String {
    let secret = std::env::var("RUSH_API_KEY_SECRET").unwrap_or_default();
    if !crate::api_key_auth::api_key_secret_is_strong(Some(&secret)) {
        // An empty or short key makes HMAC equivalent to a plain hash, enabling
        // offline dictionary attacks against a stolen api_keys table. Warn ONCE —
        // this runs on every API-key hash (every ingest request), so a per-call
        // warning would flood the logs.
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            tracing::warn!(
                "RUSH_API_KEY_SECRET is not set or shorter than 32 bytes; \
                 API key hashing is insecure — set a strong random secret in production"
            );
        });
    }
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(key.as_bytes());
    format!("{:x}", mac.finalize().into_bytes())
}

pub async fn list_api_keys(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    let rows = state.config_db.list_api_keys().await.map_err(|e| {
        tracing::error!(error = %e, "internal error");
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    })?;
    let keys: Vec<ApiKeyListEntry> = rows
        .into_iter()
        .map(|row| ApiKeyListEntry {
            id: row.id,
            name: row.name,
            prefix: row.prefix,
            tenant_id: row.tenant_id,
            // Keys created before roles existed act as viewers.
            role: if matches!(row.key_type.as_str(), "ingest" | "rum") {
                String::new()
            } else if crate::clickhouse_config::API_KEY_ROLES.contains(&row.role.as_str()) {
                row.role
            } else {
                "viewer".to_string()
            },
            agent: !matches!(row.key_type.as_str(), "ingest" | "rum") && row.agent,
            key_type: row.key_type,
            signals: row.signals,
            rate_limit_per_minute: row.rate_limit_per_minute,
            source_cidrs: row.source_cidrs,
            allowed_origins: row.allowed_origins,
            created_at: row.created_at,
        })
        .collect();
    Ok(Json(serde_json::json!({ "keys": keys })))
}

pub async fn create_api_key(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Json(req): Json<CreateApiKeyRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let name = req.name.trim();
    if name.is_empty() || name.len() > 100 {
        return Err((
            StatusCode::BAD_REQUEST,
            "name must be 1-100 characters".to_string(),
        ));
    }
    let key_type = req.key_type.trim().to_ascii_lowercase();
    if !matches!(key_type.as_str(), "query" | "ingest" | "rum") {
        return Err((
            StatusCode::BAD_REQUEST,
            "key_type must be 'query', 'ingest' or 'rum'".to_string(),
        ));
    }
    let role = api_key_role(&key_type, req.role.as_deref())
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
    if req.agent && key_type != "query" {
        return Err((
            StatusCode::BAD_REQUEST,
            "agent access applies only to query keys".to_string(),
        ));
    }
    let agent = req.agent;
    let signals = match key_type.as_str() {
        "ingest" => crate::api_key_auth::normalize_signals(&req.signals)
            .map_err(|message| (StatusCode::BAD_REQUEST, message))?,
        // Browser-safe and write-only: RUM ingest, replay and config routes.
        "rum" => {
            if req.signals.iter().any(|signal| signal.trim() != "rum") {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "RUM keys carry only the rum signal".to_string(),
                ));
            }
            vec!["rum".to_string()]
        }
        _ => {
            if !req.signals.is_empty()
                || req.rate_limit_per_minute != 0
                || !req.source_cidrs.is_empty()
            {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "signal, rate, and source restrictions apply only to ingest keys".to_string(),
                ));
            }
            Vec::new()
        }
    };
    let rate_limit_per_minute = match (key_type.as_str(), req.rate_limit_per_minute) {
        ("query", _) => 0,
        ("rum", 0) => DEFAULT_RUM_RATE_LIMIT_PER_MINUTE,
        (_, rate) if (1..=1_000_000).contains(&rate) => rate,
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "ingest rate_limit_per_minute must be between 1 and 1000000".to_string(),
            ));
        }
    };
    let source_cidrs = crate::api_key_auth::normalize_source_cidrs(&req.source_cidrs)
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
    if key_type != "rum" && !req.allowed_origins.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "allowed_origins applies only to rum keys".to_string(),
        ));
    }
    let allowed_origins = normalize_allowed_origins(&req.allowed_origins)
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
    let id = uuid::Uuid::new_v4().to_string();
    let key = generate_api_key(&key_type);
    let key_hash = hash_api_key(&key);
    let prefix = key[..12].to_string();

    state
        .config_db
        .create_api_key(
            &id,
            name,
            &key_hash,
            &prefix,
            &tenant.tenant_id,
            &key_type,
            &role,
            agent,
            &signals,
            rate_limit_per_minute,
            &source_cidrs,
            &allowed_origins,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;

    tracing::info!(
        event = "api_key_created",
        key_id = %id,
        key_name = %name,
        admin = %caller.1,
        "API key created"
    );

    // AUDIT: API key created. NEVER log the key value or its hash — only the
    // name, the public prefix, and the tenant.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("apikey.create", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("api_key", id.clone())
                .changes(
                    serde_json::json!({
                        "name": name,
                        "prefix": prefix,
                        "tenant": tenant.tenant_id,
                        "key_type": key_type,
                        "role": role,
                        "agent": agent,
                        "signals": signals,
                        "rate_limit_per_minute": rate_limit_per_minute,
                        "source_restricted": !source_cidrs.is_empty(),
                        "allowed_origins": allowed_origins,
                    })
                    .to_string(),
                )
                .description("api key created")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    // Return the full key ONLY on creation
    Ok(Json(ApiKeyCreated {
        id,
        name: name.to_string(),
        key,
        prefix,
        tenant_id: tenant.tenant_id,
        key_type,
        role,
        agent,
        signals,
        rate_limit_per_minute,
        source_cidrs,
        allowed_origins,
        created_at: time::OffsetDateTime::now_utc().utc_seconds(),
    }))
}

/// GET /api/v1/features — public, no auth required.
/// Returns which optional integrations are enabled so the UI can hide/show nav items.
pub async fn get_features(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    // A single snapshot keeps startup independent of the number of flags.
    // Only these public hints are returned, never the raw settings or tenant policy.
    let settings = state
        .config_db
        .get_settings(&[
            "argocd_enabled",
            "fluxcd_enabled",
            "kubernetes_enabled",
            "cloudwatch_enabled",
            "sre_agent_enabled",
            "sre_agent_tenant_access",
            "export_max_rows",
            EXPLORE_DEFAULT,
            GUEST_ACCESS,
            "deploy_markers_enabled",
            "rum_enabled",
        ])
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "could not load feature settings");
            Default::default()
        });
    let setting = |key: &str| settings.get(key).map(String::as_str);
    let env_enabled = |key: &str| matches!(std::env::var(key).as_deref(), Ok("true" | "1"));
    let argocd_enabled =
        std::env::var("ARGOCD_NAMESPACE").is_ok() || setting("argocd_enabled") == Some("true");
    let fluxcd_enabled =
        std::env::var("FLUXCD_NAMESPACE").is_ok() || setting("fluxcd_enabled") == Some("true");
    let kubernetes_enabled =
        env_enabled("KUBERNETES_ENABLED") || setting("kubernetes_enabled") == Some("true");
    let kubernetes_logging_enabled = crate::edition::kubernetes_logging_available();
    let cloudwatch_enabled =
        env_enabled("CLOUDWATCH_ENABLED") || setting("cloudwatch_enabled") == Some("true");

    // This route remains public because it is only a UI hint. The authenticated
    // SRE proxy independently enforces the same policy using the server-trusted
    // caller tenant, so spoofing this header cannot grant access.
    let feature_tenant = headers
        .get("x-rush-tenant")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("default");
    let (mode, allowed) =
        parse_sre_agent_tenant_policy(setting("sre_agent_tenant_access").unwrap_or("{}"));
    let sre_agent_enabled = matches!(
        evaluate_sre_agent_access(
            setting("sre_agent_enabled") == Some("true"),
            &mode,
            &allowed,
            feature_tenant
        ),
        SreAgentAccessDecision::Allowed
    );
    let export_max_rows = super::export::export_max_rows(setting("export_max_rows"));
    let deploy_markers_enabled = setting("deploy_markers_enabled") != Some("false");
    let rum_enabled = setting("rum_enabled") != Some("false");

    if let Some(tenant) = crate::request_auth::guest_tenant() {
        let rum_enabled = rum_enabled
            && state
                .config_db
                .tenant_signal_enabled(&tenant, "rum")
                .await
                .unwrap_or(false);
        return Json(serde_json::json!({
            "explore_default": explore_view(setting(EXPLORE_DEFAULT)).unwrap_or("apm"),
            "deploy_markers": deploy_markers_enabled,
            "max_time_range_secs": state.query_governor.config().interactive.max_time_range_secs,
            "rum": rum_enabled,
        }));
    }

    Json(serde_json::json!({
        "guest_access": GuestAccess::from_setting(setting(GUEST_ACCESS)).is_ok_and(|access| access.enabled),
        "argocd": argocd_enabled,
        "fluxcd": fluxcd_enabled,
        "kubernetes": kubernetes_enabled,
        "kubernetes_logging": kubernetes_logging_enabled,
        "cloudwatch": cloudwatch_enabled,
        "sre_agent": sre_agent_enabled,
        "export_max_rows": export_max_rows,
        "explore_default": explore_view(setting(EXPLORE_DEFAULT)).unwrap_or("apm"),
        "deploy_markers": deploy_markers_enabled,
        "rum": rum_enabled,
    }))
}

/// GET /api/v1/settings/config — admin-only, redacted runtime configuration.
///
/// This is intentionally an allowlist rather than a dump of the process
/// environment. Secret values never cross the API boundary; the UI only gets
/// a configured/not-configured state for them.
pub async fn get_runtime_config(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("settings.config_view", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("settings", "runtime-config")
                .outcome("success")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    let license = crate::license::evaluate();
    let managed_integrations_available = crate::edition::managed_integrations_available();
    let manager_enabled = managed_integrations_available && state.collectors.enabled();
    let descriptors = if managed_integrations_available {
        crate::integrations::descriptors()
    } else {
        Vec::new()
    };
    let mut target_counts = std::collections::HashMap::new();
    for descriptor in &descriptors {
        let count = state
            .config_db
            .list_integration_target_secrets(&caller.3, descriptor.id)
            .await
            .map(|targets| targets.into_iter().filter(|target| target.enabled).count())
            .unwrap_or(0);
        target_counts.insert(descriptor.id, count);
    }

    let integrations = descriptors
        .into_iter()
        .map(|descriptor| {
            let licensed = descriptor.compiled && license.has_entitlement(descriptor.entitlement);
            serde_json::json!({
                "id": descriptor.id,
                "name": descriptor.name,
                "entitlement": descriptor.entitlement,
                "compiled": descriptor.compiled,
                "licensed": licensed,
                "loaded": licensed,
                "manager_enabled": manager_enabled,
                "configured_targets": target_counts.get(descriptor.id).copied().unwrap_or(0),
            })
        })
        .collect::<Vec<_>>();

    let session_default = |secs: i64| Some(secs.to_string());
    let mut runtime = vec![
        config_entry("RUSH_LISTEN_ADDR", Some("127.0.0.1"), false, false),
        config_entry("RUSH_PORT", Some("8080"), false, false),
        config_entry(
            "CLICKHOUSE_URL",
            Some(crate::clickhouse_client::DEFAULT_URL),
            false,
            true,
        ),
        config_entry("CLICKHOUSE_CA_FILE", None, false, true),
        config_entry("CLICKHOUSE_DATABASE", Some("observability"), false, false),
        config_entry("RUSH_CONFIG", Some("./rush.toml"), false, false),
        config_entry("RUSH_ALLOWED_ORIGINS", Some("same-origin"), false, false),
        config_entry("SRE_AGENT_URL", None, false, true),
        config_entry("RUSH_QUERY_API_METRICS_TOKEN", None, true, false),
        config_entry("RUSH_SPOOL_DIR", Some("./data/spool"), false, false),
        config_entry("RUSH_BUFFER_BACKEND", Some("disk"), false, false),
        config_entry(
            "RUSH_SESSION_IDLE_TIMEOUT_SECS",
            session_default(crate::clickhouse_config::DEFAULT_SESSION_IDLE_TIMEOUT_SECS).as_deref(),
            false,
            false,
        ),
        config_entry(
            "RUSH_SESSION_ABSOLUTE_TIMEOUT_SECS",
            session_default(crate::clickhouse_config::DEFAULT_SESSION_ABSOLUTE_TIMEOUT_SECS)
                .as_deref(),
            false,
            false,
        ),
        config_entry(
            "RUSH_SESSION_RENEWAL_INTERVAL_SECS",
            session_default(crate::clickhouse_config::DEFAULT_SESSION_RENEWAL_INTERVAL_SECS)
                .as_deref(),
            false,
            false,
        ),
        config_entry("RUSH_LOG_FORMAT", Some("pretty"), false, false),
    ];
    runtime.extend([
        config_entry("RUSH_LICENSE_KEY", None, true, false),
        config_entry("RUSH_API_KEY_SECRET", None, true, false),
        config_entry("RUSH_SSO_TRANSACTION_SECRET", None, true, false),
        config_entry("RUSH_AUDIT_HMAC_SECRET", None, true, false),
        config_entry(
            "RUSH_AUDIT_SPOOL_DIR",
            Some("./data/audit-spool"),
            false,
            false,
        ),
        config_entry(
            "RUSH_AUDIT_SPOOL_MAX_BYTES",
            Some("268435456"),
            false,
            false,
        ),
        config_entry(
            "RUSH_AUDIT_SPOOL_RESERVE_BYTES",
            Some("16777216"),
            false,
            false,
        ),
        config_entry("SRE_AGENT_INTERNAL_TOKEN", None, true, false),
        config_entry("RUSH_SMTP_PASS", None, true, false),
        config_entry("RUSH_BUFFER_S3_SECRET_KEY", None, true, false),
    ]);
    if managed_integrations_available {
        runtime.extend([
            config_entry(
                "RUSH_COLLECTOR_OTLP_ENDPOINT",
                Some("http://localhost:8080"),
                false,
                true,
            ),
            config_entry(
                "RUSH_COLLECTOR_MANAGER_ENABLED",
                Some("false"),
                false,
                false,
            ),
            config_entry("RUSH_POSTGRES_COLLECTOR_BIN", None, false, false),
            config_entry("RUSH_POSTGRES_COLLECTOR_CONFIG", None, false, false),
            config_entry("RUSH_MYSQL_COLLECTOR_BIN", None, false, false),
            config_entry("RUSH_MYSQL_COLLECTOR_CONFIG", None, false, false),
            config_entry("RUSH_COLLECTOR_TENANT", Some("default"), false, false),
            config_entry(
                "RUSH_INTEGRATION_ENCRYPTION_KEY_ID",
                Some("primary"),
                false,
                false,
            ),
            config_entry("RUSH_INTEGRATION_ENCRYPTION_KEY", None, true, false),
            config_entry(
                "RUSH_INTEGRATION_ENCRYPTION_PREVIOUS_KEYS",
                None,
                true,
                false,
            ),
            config_entry("RUSH_COLLECTOR_API_KEY", None, true, false),
        ]);
    }

    Ok(Json(serde_json::json!({
        "tenant": caller.3,
        "runtime": runtime,
        "license": license,
        "integrations": integrations,
    })))
}

fn config_entry(
    key: &str,
    default: Option<&str>,
    sensitive: bool,
    endpoint: bool,
) -> serde_json::Value {
    let raw = std::env::var(key)
        .ok()
        .filter(|value| !value.trim().is_empty());
    let configured = raw.is_some();
    let value = if sensitive {
        None
    } else {
        raw.as_deref()
            .map(|value| {
                if endpoint {
                    safe_endpoint(value)
                } else {
                    value.to_string()
                }
            })
            .or_else(|| default.map(str::to_string))
    };
    serde_json::json!({
        "key": key,
        "value": value,
        "configured": configured,
        "sensitive": sensitive,
        "source": if configured { "environment" } else { "default" },
    })
}

fn safe_endpoint(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(parsed) => {
            let host = parsed.host_str().unwrap_or("configured");
            match parsed.port() {
                Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
                None => format!("{}://{host}", parsed.scheme()),
            }
        }
        Err(_) => "configured".into(),
    }
}

/// GET /api/v1/settings/rum — admin only. Returns { enabled }.
pub async fn get_rum_setting(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    let enabled = state
        .config_db
        .get_setting("rum_enabled")
        .await
        .ok()
        .flatten()
        .map(|v| v != "false")
        .unwrap_or(true);
    Ok(Json(serde_json::json!({ "enabled": enabled })))
}

/// PUT /api/v1/settings/rum — admin only. Body: { enabled: bool }.
/// Toggles Real User Monitoring: when off, the RUM UI is hidden and RUM
/// ingest endpoints reject data.
pub async fn set_rum_setting(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let enabled = body
        .get("enabled")
        .and_then(|v| v.as_bool())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "invalid 'enabled' (expected a boolean)".to_string(),
            )
        })?;
    state
        .config_db
        .set_setting("rum_enabled", if enabled { "true" } else { "false" })
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "failed to save rum_enabled");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save setting".to_string(),
            )
        })?;
    super::rum::forget_rum_enabled();

    // AUDIT: RUM setting change.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("settings.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("setting", "rum_enabled")
                .changes(serde_json::json!({ "key": "rum_enabled", "value": enabled }).to_string())
                .description("rum setting updated")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(serde_json::json!({ "enabled": enabled })))
}

/// GET /api/v1/settings/cloudwatch — admin only. Returns { enabled, default_tenant }.
/// `enabled` reflects the env override OR the stored `cloudwatch_enabled` setting.
/// `default_tenant` is purely a UI hint (the tenant shown in setup instructions);
/// it does NOT gate ingest.
pub async fn get_cloudwatch_setting(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    let enabled = std::env::var("CLOUDWATCH_ENABLED")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false)
        || state
            .config_db
            .get_setting("cloudwatch_enabled")
            .await
            .ok()
            .flatten()
            .map(|v| v == "true")
            .unwrap_or(false);
    let default_tenant = state
        .config_db
        .get_setting("cloudwatch_default_tenant")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    Ok(Json(
        serde_json::json!({ "enabled": enabled, "default_tenant": default_tenant }),
    ))
}

/// PUT /api/v1/settings/cloudwatch — admin only. Body: { enabled: bool, default_tenant?: string }.
/// Toggles CloudWatch Logs ingest (Kinesis Data Firehose). `default_tenant` is an
/// optional UI hint for the setup instructions and does NOT gate ingest.
pub async fn set_cloudwatch_setting(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let enabled = body
        .get("enabled")
        .and_then(|v| v.as_bool())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "invalid 'enabled' (expected a boolean)".to_string(),
            )
        })?;

    // Validate the optional UI hint before mutating either setting. It is not
    // a credential, but it is still a persisted setting and must be audited
    // independently when it changes.
    let requested_default_tenant = body
        .get("default_tenant")
        .map(|value| {
            let dt = value.as_str().ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "invalid 'default_tenant' (expected a string)".to_string(),
                )
            })?;
            let dt = dt.trim();
            if dt.len() > 128 {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "default_tenant too long".to_string(),
                ));
            }
            Ok(dt.to_string())
        })
        .transpose()?;
    let previous_default_tenant = state
        .config_db
        .get_setting("cloudwatch_default_tenant")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();

    state
        .config_db
        .set_setting("cloudwatch_enabled", if enabled { "true" } else { "false" })
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "failed to save cloudwatch_enabled");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save setting".to_string(),
            )
        })?;
    super::cloudwatch::forget_cloudwatch_enabled();

    // AUDIT: CloudWatch integration toggle.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("integration.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("integration", "cloudwatch")
                .changes(
                    serde_json::json!({ "key": "cloudwatch_enabled", "enabled": enabled })
                        .to_string(),
                )
                .description("cloudwatch integration toggled")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;
    // Optional default_tenant (UI hint only). Present → persist (empty clears it).
    if let Some(dt) = requested_default_tenant {
        state
            .config_db
            .set_setting("cloudwatch_default_tenant", &dt)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "failed to save cloudwatch_default_tenant");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save setting".to_string(),
                )
            })?;

        state
            .audit
            .log(
                crate::audit::AuditEvent::new("settings.update", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("setting", "cloudwatch_default_tenant")
                    .changes(
                        serde_json::json!({
                            "key": "cloudwatch_default_tenant",
                            "before": previous_default_tenant,
                            "after": dt,
                        })
                        .to_string(),
                    )
                    .description("cloudwatch default tenant updated")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
    }
    let default_tenant = state
        .config_db
        .get_setting("cloudwatch_default_tenant")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    Ok(Json(
        serde_json::json!({ "enabled": enabled, "default_tenant": default_tenant }),
    ))
}

/// GET /api/v1/settings/deploy-markers — admin only. Returns { enabled }.
pub async fn get_deploy_markers_setting(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    let enabled = state
        .config_db
        .get_setting("deploy_markers_enabled")
        .await
        .ok()
        .flatten()
        .map(|v| v != "false")
        .unwrap_or(true);
    Ok(Json(serde_json::json!({ "enabled": enabled })))
}

/// PUT /api/v1/settings/deploy-markers — admin only. Body: { enabled: bool }.
/// Toggles whether deploy markers are drawn on service charts.
pub async fn set_deploy_markers_setting(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let enabled = body
        .get("enabled")
        .and_then(|v| v.as_bool())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "invalid 'enabled' (expected a boolean)".to_string(),
            )
        })?;
    state
        .config_db
        .set_setting(
            "deploy_markers_enabled",
            if enabled { "true" } else { "false" },
        )
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "failed to save deploy_markers_enabled");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save setting".to_string(),
            )
        })?;

    // AUDIT: deploy-markers setting change.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("settings.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("setting", "deploy_markers_enabled")
                .changes(
                    serde_json::json!({ "key": "deploy_markers_enabled", "value": enabled })
                        .to_string(),
                )
                .description("deploy markers setting updated")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(serde_json::json!({ "enabled": enabled })))
}

const GUEST_ACCESS: &str = "guest_access";

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum GuestTenantMode {
    All,
    Selected,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GuestAccess {
    #[serde(rename = "guest_access")]
    pub enabled: bool,
    tenant_mode: GuestTenantMode,
    allowed_tenants: Vec<String>,
}

impl GuestAccess {
    fn from_setting(value: Option<&str>) -> serde_json::Result<Self> {
        match value {
            // The original boolean setting only granted the default tenant.
            None | Some("true" | "false") => Ok(Self {
                enabled: value == Some("true"),
                tenant_mode: GuestTenantMode::Selected,
                allowed_tenants: vec!["default".to_string()],
            }),
            Some(raw) => serde_json::from_str(raw),
        }
    }

    pub async fn load(state: &AppState) -> Result<Self, (StatusCode, String)> {
        let value = state
            .config_db
            .get_setting(GUEST_ACCESS)
            .await
            .map_err(|error| crate::api_error::internal_legacy("guest_access.read", error))?;
        Self::from_setting(value.as_deref())
            .map_err(|error| crate::api_error::internal_legacy("guest_access.parse", error))
    }

    pub fn allows(&self, tenant: &str) -> bool {
        self.enabled
            && !tenant.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
            && (self.tenant_mode == GuestTenantMode::All
                || self.allowed_tenants.iter().any(|name| name == tenant))
    }
}

#[test]
fn guest_policy_preserves_legacy_scope_and_rejects_bad_data() {
    assert!(!GuestAccess::from_setting(None).unwrap().allows("default"));
    assert!(
        !GuestAccess::from_setting(Some("false"))
            .unwrap()
            .allows("default")
    );
    let legacy = GuestAccess::from_setting(Some("true")).unwrap();
    assert!(legacy.allows("default"));
    assert!(!legacy.allows("other"));
    assert!(
        GuestAccess::from_setting(Some(r#"{"guest_access":true,"tenant_mode":"all"}"#)).is_err()
    );
}

pub async fn get_guest_access(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<GuestAccess>, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    GuestAccess::load(&state).await.map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestAccessUpdate {
    enabled: bool,
    tenant_mode: Option<GuestTenantMode>,
    allowed_tenants: Option<Vec<String>>,
}

pub async fn set_guest_access(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<GuestAccessUpdate>,
) -> Result<Json<GuestAccess>, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let before = GuestAccess::load(&state).await?;
    let event = crate::audit::AuditEvent::new("settings.update", "user")
        .actor(caller.0, caller.1)
        .tenant(caller.3)
        .resource("setting", GUEST_ACCESS)
        .context(crate::audit::actor_context_from_headers(&headers));
    let mut after = GuestAccess {
        enabled: body.enabled,
        tenant_mode: before.tenant_mode,
        allowed_tenants: before.allowed_tenants.clone(),
    };
    // A toggle-only request keeps the saved scope, including from an older client.
    let valid = match (body.tenant_mode, body.allowed_tenants) {
        (None, None) => true,
        (Some(GuestTenantMode::All), Some(names)) if names.is_empty() => {
            after.tenant_mode = GuestTenantMode::All;
            after.allowed_tenants.clear();
            true
        }
        (Some(GuestTenantMode::Selected), Some(mut names)) if !names.is_empty() => {
            names.sort();
            names.dedup();
            let tenants = state.config_db.list_tenants().await.map_err(|error| {
                crate::api_error::internal_legacy("guest_access.tenants", error)
            })?;
            after.tenant_mode = GuestTenantMode::Selected;
            after.allowed_tenants = names;
            after.allowed_tenants.iter().all(|name| {
                tenants.iter().any(|(id, tenant, enabled, _, _)| {
                    *enabled
                        && tenant == name
                        && !id.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
                        && !tenant.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
                })
            })
        }
        _ => false,
    };
    if !valid {
        state
            .audit
            .log(
                event.outcome("failure").changes(
                    serde_json::json!({
                        "key": GUEST_ACCESS, "reason": "invalid_tenant_selection"
                    })
                    .to_string(),
                ),
            )
            .await;
        return Err((
            StatusCode::BAD_REQUEST,
            "Choose all tenants or select at least one enabled tenant.".into(),
        ));
    }
    let event = event.changes(
        serde_json::json!({
            "key": GUEST_ACCESS, "before": before, "after": after
        })
        .to_string(),
    );
    // Persist the switch and scope in one version so a partial save cannot broaden access.
    let value = serde_json::to_string(&after)
        .map_err(|error| crate::api_error::internal_legacy("guest_access.encode", error))?;
    if let Err(error) = state.config_db.set_setting(GUEST_ACCESS, &value).await {
        state.audit.log(event.outcome("failure")).await;
        return Err(crate::api_error::internal_legacy(
            "guest_access.write",
            error,
        ));
    }
    state.audit.log(event.outcome("success")).await;
    Ok(Json(after))
}

const EXPLORE_DEFAULT: &str = "explore_default";

// Only a known signal may appear in the public features response or audit log.
fn explore_view(value: Option<&str>) -> Option<&str> {
    value.filter(|view| matches!(*view, "apm" | "logs" | "rum"))
}

/// PUT /api/v1/settings/explore-default — installation-wide, independent of the admin's tenant.
pub async fn set_explore_default(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let event = crate::audit::AuditEvent::new("settings.update", "user")
        .actor(caller.0, caller.1)
        .tenant(caller.3)
        .resource("setting", EXPLORE_DEFAULT)
        .context(crate::audit::actor_context_from_headers(&headers));
    let Some(view) = explore_view(body.get("value").and_then(|value| value.as_str())) else {
        state
            .audit
            .log(
                event
                    .outcome("failure")
                    .description("invalid Explore default"),
            )
            .await;
        return Err((StatusCode::BAD_REQUEST, "Expected apm, logs or rum".into()));
    };
    let settings = state
        .config_db
        .get_settings(&[EXPLORE_DEFAULT, "rum_enabled"])
        .await
        .map_err(|error| crate::api_error::internal_legacy("explore_default.read", error))?;
    if view == "rum" && settings.get("rum_enabled").is_some_and(|s| s == "false") {
        state
            .audit
            .log(event.outcome("failure").description("RUM is disabled"))
            .await;
        return Err((
            StatusCode::BAD_REQUEST,
            "Enable RUM before making it the default".into(),
        ));
    }
    let before = explore_view(settings.get(EXPLORE_DEFAULT).map(String::as_str)).unwrap_or("apm");
    let event = event.changes(
        serde_json::json!({
            "key": EXPLORE_DEFAULT, "before": before, "after": view,
        })
        .to_string(),
    );
    if let Err(error) = state.config_db.set_setting(EXPLORE_DEFAULT, view).await {
        state
            .audit
            .log(
                event
                    .outcome("failure")
                    .description("failed to save Explore default"),
            )
            .await;
        return Err(crate::api_error::internal_legacy(
            "explore_default.write",
            error,
        ));
    }
    state
        .audit
        .log(
            event
                .outcome("success")
                .description("global Explore default updated"),
        )
        .await;
    Ok(Json(serde_json::json!({ "explore_default": view })))
}

/// PUT /api/v1/settings/export-max-rows — admin only.
/// Sets the maximum number of rows a user may export from Explore.
pub async fn set_export_max_rows(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (axum::http::StatusCode, String)> {
    let caller = crate::handlers::users::require_admin(&state, &headers).await?;

    let value = body.get("value").and_then(|v| v.as_u64()).ok_or_else(|| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            "missing or invalid 'value' (expected a positive integer)".to_string(),
        )
    })?;
    let value = value.clamp(1, crate::handlers::export::EXPORT_MAX_ROWS_CEILING);

    state
        .config_db
        .set_setting("export_max_rows", &value.to_string())
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "failed to set export_max_rows");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save setting".to_string(),
            )
        })?;

    // AUDIT: export-max-rows setting change.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("settings.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("setting", "export_max_rows")
                .changes(
                    serde_json::json!({ "key": "export_max_rows", "value": value }).to_string(),
                )
                .description("export max rows setting updated")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(serde_json::json!({ "export_max_rows": value })))
}

/// GET /api/v1/settings/query-limits — admin only.
/// Returns the effective live workload policy and factory defaults so the UI
/// can offer a safe reset without duplicating defaults in TypeScript.
pub async fn get_query_limits(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    Ok(Json(serde_json::json!({
        "limits": state.query_governor.config(),
        "defaults": QueryGovernorConfig::default(),
    })))
}

/// PUT /api/v1/settings/query-limits — admin only.
/// Persists and activates the complete policy atomically for new work. Queries
/// that already hold permits finish against the previous admission pool.
pub async fn set_query_limits(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(config): Json<QueryGovernorConfig>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    config
        .validate()
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;

    let before = state.query_governor.config();
    let encoded = serde_json::to_string(&config).map_err(|error| {
        tracing::error!(%error, "failed to encode query workload limits");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to save setting".to_string(),
        )
    })?;
    state
        .config_db
        .set_setting(QUERY_LIMITS_SETTING_KEY, &encoded)
        .await
        .map_err(|error| {
            tracing::error!(%error, "failed to persist query workload limits");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save setting".to_string(),
            )
        })?;
    state
        .query_governor
        .reconfigure(config.clone())
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;

    // AUDIT: query limit mutation. These are operational limits only; no
    // credentials or secrets are present in either snapshot.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("settings.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("setting", QUERY_LIMITS_SETTING_KEY)
                .outcome("success")
                .changes(
                    serde_json::json!({
                        "key": QUERY_LIMITS_SETTING_KEY,
                        "before": before,
                        "after": config,
                    })
                    .to_string(),
                )
                .description("query workload limits updated")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(
        serde_json::json!({ "limits": state.query_governor.config() }),
    ))
}

fn password_policy_response(policy: PasswordPolicy) -> serde_json::Value {
    serde_json::json!({
        "policy": policy,
        "min_length_floor": MIN_PASSWORD_CHARS,
        "min_length_ceiling": MAX_MIN_PASSWORD_CHARS,
        "max_bytes": MAX_PASSWORD_BYTES,
    })
}

pub async fn get_password_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_auth(&state, &headers).await?;
    let policy = state
        .config_db
        .password_policy()
        .await
        .map_err(|error| crate::api_error::internal_legacy("password_policy.read", error))?;
    Ok(Json(password_policy_response(policy)))
}

pub async fn set_password_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(policy): Json<PasswordPolicy>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let event = crate::audit::AuditEvent::new("settings.update", "user")
        .actor(caller.0, caller.1)
        .tenant(caller.3)
        .resource("setting", PASSWORD_POLICY_SETTING)
        .context(crate::audit::actor_context_from_headers(&headers));
    if let Err(message) = policy.check_bounds() {
        state
            .audit
            .log(
                event
                    .outcome("failure")
                    .changes(serde_json::json!({"reason": "invalid_min_length"}).to_string()),
            )
            .await;
        return Err((StatusCode::BAD_REQUEST, message));
    }
    let before = state
        .config_db
        .password_policy()
        .await
        .map_err(|error| crate::api_error::internal_legacy("password_policy.read", error))?;
    let value = serde_json::to_string(&policy)
        .map_err(|error| crate::api_error::internal_legacy("password_policy.encode", error))?;
    state
        .config_db
        .set_setting(PASSWORD_POLICY_SETTING, &value)
        .await
        .map_err(|error| crate::api_error::internal_legacy("password_policy.write", error))?;
    state.audit.log(event.outcome("success")
        .changes(serde_json::json!({"key": PASSWORD_POLICY_SETTING, "before": before, "after": policy}).to_string())
        .description("global password policy updated")).await;
    Ok(Json(password_policy_response(policy)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateSessionPolicy {
    pub idle_timeout_seconds: i64,
}

fn session_policy_response(policy: crate::clickhouse_config::SessionPolicy) -> serde_json::Value {
    serde_json::json!({
        "idle_timeout_seconds": policy.idle_timeout_secs,
        "absolute_timeout_seconds": policy.absolute_timeout_secs,
        "min_idle_timeout_seconds": 60,
        "default_idle_timeout_seconds": crate::clickhouse_config::DEFAULT_SESSION_IDLE_TIMEOUT_SECS,
    })
}

pub async fn get_session_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers).await?;
    let policy = state
        .config_db
        .effective_session_policy()
        .await
        .map_err(|error| crate::api_error::internal_legacy("session_policy.read", error))?;
    Ok(Json(session_policy_response(policy)))
}

pub async fn set_session_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(config): Json<UpdateSessionPolicy>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let key = crate::clickhouse_config::SESSION_IDLE_TIMEOUT_SETTING;
    let policy = match state
        .config_db
        .validate_session_idle_timeout(config.idle_timeout_seconds)
    {
        Ok(policy) => policy,
        Err(_) => {
            state
                .audit
                .log(
                    crate::audit::AuditEvent::new("settings.update", "user")
                        .actor(caller.0.clone(), caller.1.clone())
                        .tenant(caller.3.clone())
                        .resource("setting", key)
                        .outcome("failure")
                        .changes(
                            serde_json::json!({ "reason": "invalid_idle_timeout" }).to_string(),
                        )
                        .context(crate::audit::actor_context_from_headers(&headers)),
                )
                .await;
            return Err((StatusCode::BAD_REQUEST,
                "Idle timeout must be at least 60 seconds and no longer than the absolute session lifetime.".to_string()));
        }
    };
    let before = state
        .config_db
        .effective_session_policy()
        .await
        .map_err(|error| crate::api_error::internal_legacy("session_policy.read", error))?;
    state
        .config_db
        .set_session_idle_timeout(config.idle_timeout_seconds)
        .await
        .map_err(|error| crate::api_error::internal_legacy("session_policy.write", error))?;
    state.audit.log(
        crate::audit::AuditEvent::new("settings.update", "user")
            .actor(caller.0, caller.1).tenant(caller.3)
            .resource("setting", key).outcome("success")
            .changes(serde_json::json!({
                "key": key, "before": before.idle_timeout_secs, "after": policy.idle_timeout_secs,
            }).to_string())
            .description("global idle session timeout updated")
            .context(crate::audit::actor_context_from_headers(&headers)),
    ).await;
    Ok(Json(session_policy_response(policy)))
}

#[cfg(test)]
mod api_key_role_tests {
    use super::{api_key_role, generate_api_key, normalize_allowed_origins};

    #[test]
    fn query_keys_default_to_viewer_and_accept_only_known_roles() {
        assert_eq!(api_key_role("query", None).unwrap(), "viewer");
        assert_eq!(api_key_role("query", Some("")).unwrap(), "viewer");
        assert_eq!(api_key_role("query", Some(" Write ")).unwrap(), "write");
        for role in ["admin", "owner", "agent", "viewer,write"] {
            assert!(api_key_role("query", Some(role)).is_err(), "{role}");
        }
    }

    #[test]
    fn ingest_keys_carry_no_role() {
        assert_eq!(api_key_role("ingest", None).unwrap(), "");
        assert!(api_key_role("ingest", Some("write")).is_err());
    }

    #[test]
    fn rum_keys_carry_no_role_and_canonical_origins() {
        assert_eq!(api_key_role("rum", None).unwrap(), "");
        assert!(api_key_role("rum", Some("viewer")).is_err());
        assert!(generate_api_key("rum").starts_with("rush_rum_"));
        assert_eq!(
            normalize_allowed_origins(&[
                "https://Shop.example.com:443".into(),
                " http://localhost:5173 ".into(),
                "https://shop.example.com".into(),
            ])
            .unwrap(),
            ["http://localhost:5173", "https://shop.example.com"]
        );
        for bad in [
            "*",
            "https://*.example.com",
            "https://x.test/path",
            "null",
            "ftp://x.test",
        ] {
            assert!(normalize_allowed_origins(&[bad.into()]).is_err(), "{bad}");
        }
    }
}

#[cfg(test)]
mod session_policy_tests {
    use super::UpdateSessionPolicy;

    #[test]
    fn session_policy_accepts_only_an_integer_timeout_and_known_fields() {
        assert_eq!(
            serde_json::from_str::<UpdateSessionPolicy>(r#"{"idle_timeout_seconds":7200}"#)
                .unwrap()
                .idle_timeout_seconds,
            7200
        );
        for payload in [
            r#"{}"#,
            r#"{"idle_timeout_seconds":1.5}"#,
            r#"{"idle_timeout_seconds":"7200"}"#,
            r#"{"idle_timeout_seconds":7200,"tenant":"other"}"#,
        ] {
            assert!(serde_json::from_str::<UpdateSessionPolicy>(payload).is_err());
        }
    }

    #[test]
    fn session_policy_writes_require_admin_and_emit_an_audit_event() {
        let source = include_str!("settings.rs");
        let setter = source
            .split("pub async fn set_session_policy(")
            .nth(1)
            .unwrap()
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        assert!(setter.contains("require_admin(&state, &headers).await?"));
        assert!(setter.contains(".set_session_idle_timeout("));
        assert!(setter.contains("AuditEvent::new(\"settings.update\", \"user\")"));
        assert!(setter.contains(".outcome(\"success\")"));
        assert!(setter.contains(".outcome(\"failure\")"));
    }
}

/// Defaults + clamps for the SRE agent's per-investigation cost budget. Must
/// stay in sync with sre-agent's LoopBudget (which re-clamps defensively).
const SRE_AGENT_DEFAULT_MAX_TOOL_STEPS: u64 = 40;
const SRE_AGENT_DEFAULT_MAX_LLM_CALLS: u64 = 55;
const SRE_AGENT_TENANT_MODE_ALL: &str = "all";
const SRE_AGENT_TENANT_MODE_SELECTED: &str = "selected";
/// Common OpenAI models offered as a combo-box suggestion list in the UI. The field is
/// free-text, so any model name (including non-OpenAI-compatible providers) still works.
const SRE_AGENT_MODEL_SUGGESTIONS: &[&str] = &[
    "gpt-5",
    "gpt-5-mini",
    "gpt-4.1",
    "gpt-4.1-mini",
    "gpt-4o",
    "gpt-4o-mini",
    "o4-mini",
];
/// Reasoning-effort levels for thinking models (OpenAI gpt-5 / o-series).
const SRE_AGENT_REASONING_LEVELS: &[&str] = &["minimal", "low", "medium", "high"];

/// True for models that accept `reasoning_effort` (gpt-5 / o-series). Mirrors the agent's
/// `is_reasoning_model` so the UI can decide whether to show the reasoning control.
fn is_reasoning_model(model: &str) -> bool {
    let m = model.trim().to_ascii_lowercase();
    m.starts_with("gpt-5") || m.starts_with("o1") || m.starts_with("o3") || m.starts_with("o4")
}

/// One admin-allowed model: its id and the reasoning ("thinking") levels a user
/// may pick for it. `reasoning` is empty for non-reasoning models.
#[derive(Debug, Clone, Serialize)]
struct AllowedModel {
    id: String,
    reasoning: Vec<String>,
}

/// Parse the `sre_agent_allowed_models` JSON setting into a validated list.
/// Tolerant: bad JSON / missing setting → empty list. Reasoning levels are
/// filtered against SRE_AGENT_REASONING_LEVELS and dropped for non-reasoning ids.
fn parse_allowed_models(raw: &str) -> Vec<AllowedModel> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Vec::new();
    }
    let arr: Vec<serde_json::Value> = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };
    arr.into_iter()
        .filter_map(|item| {
            let id = item.get("id").and_then(|v| v.as_str()).unwrap_or("").trim();
            if id.is_empty() {
                return None;
            }
            let reasoning = if is_reasoning_model(id) {
                item.get("reasoning")
                    .and_then(|v| v.as_array())
                    .map(|levels| {
                        levels
                            .iter()
                            .filter_map(|l| l.as_str())
                            .map(|s| s.trim())
                            .filter(|s| SRE_AGENT_REASONING_LEVELS.contains(s))
                            .map(|s| s.to_string())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            Some(AllowedModel {
                id: id.to_string(),
                reasoning,
            })
        })
        .collect()
}

/// Resolve the default model from the stored `sre_agent_model` default + the
/// allowed list: the default if it's allowed, else the allowed list's first
/// entry, else the stored default verbatim (which may be empty → agent env).
fn resolve_default_model(default: &str, allowed: &[AllowedModel]) -> String {
    let default = default.trim();
    if !default.is_empty() && allowed.iter().any(|m| m.id == default) {
        return default.to_string();
    }
    if let Some(first) = allowed.first() {
        return first.id.clone();
    }
    default.to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SreAgentAccessDecision {
    Allowed,
    Disabled,
    TenantDenied,
}

fn parse_allowed_tenants(raw: &str) -> Vec<String> {
    let mut tenants = serde_json::from_str::<Vec<String>>(raw).unwrap_or_default();
    tenants = tenants
        .into_iter()
        .map(|tenant| tenant.trim().to_string())
        .filter(|tenant| !tenant.is_empty())
        .collect();
    tenants.sort();
    tenants.dedup();
    tenants
}

fn parse_sre_agent_tenant_policy(raw: &str) -> (String, Vec<String>) {
    let value = serde_json::from_str::<serde_json::Value>(raw).unwrap_or_default();
    let mode = value
        .get("mode")
        .and_then(|mode| mode.as_str())
        .filter(|mode| *mode == SRE_AGENT_TENANT_MODE_SELECTED)
        .unwrap_or(SRE_AGENT_TENANT_MODE_ALL)
        .to_string();
    let allowed = value
        .get("allowed_tenants")
        .map(|allowed| parse_allowed_tenants(&allowed.to_string()))
        .unwrap_or_default();
    (mode, allowed)
}

fn evaluate_sre_agent_access(
    enabled: bool,
    tenant_mode: &str,
    allowed_tenants: &[String],
    tenant: &str,
) -> SreAgentAccessDecision {
    if !enabled {
        return SreAgentAccessDecision::Disabled;
    }
    if tenant_mode != SRE_AGENT_TENANT_MODE_SELECTED {
        return SreAgentAccessDecision::Allowed;
    }
    if allowed_tenants.iter().any(|allowed| allowed == tenant) {
        SreAgentAccessDecision::Allowed
    } else {
        SreAgentAccessDecision::TenantDenied
    }
}

/// Resolve the effective runtime policy. Any settings read failure fails closed.
pub async fn sre_agent_access_decision(state: &AppState, tenant: &str) -> SreAgentAccessDecision {
    let enabled = match state.config_db.get_setting("sre_agent_enabled").await {
        Ok(value) => value.map(|value| value == "true").unwrap_or(false),
        Err(error) => {
            tracing::error!(%error, "failed to read sre_agent_enabled");
            return SreAgentAccessDecision::Disabled;
        }
    };
    let (tenant_mode, allowed_tenants) =
        match state.config_db.get_setting("sre_agent_tenant_access").await {
            Ok(value) => parse_sre_agent_tenant_policy(value.as_deref().unwrap_or("{}")),
            Err(error) => {
                tracing::error!(%error, "failed to read sre_agent_tenant_access");
                return SreAgentAccessDecision::Disabled;
            }
        };
    evaluate_sre_agent_access(enabled, &tenant_mode, &allowed_tenants, tenant)
}

/// GET /api/v1/settings/sre-agent — admin only.
/// Current investigation budget (defaults when unset).
pub async fn get_sre_agent_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let read = |key: &'static str, default: u64| {
        let db = state.config_db.clone();
        async move {
            db.get_setting(key)
                .await
                .ok()
                .flatten()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(default)
        }
    };
    let max_tool_steps = read("sre_agent_max_tool_steps", SRE_AGENT_DEFAULT_MAX_TOOL_STEPS).await;
    let max_llm_calls = read("sre_agent_max_llm_calls", SRE_AGENT_DEFAULT_MAX_LLM_CALLS).await;
    // Same key /api/v1/features exposes as `sre_agent` — this is the UI switch.
    let enabled = state
        .config_db
        .get_setting("sre_agent_enabled")
        .await
        .ok()
        .flatten()
        .map(|v| v == "true")
        .unwrap_or(false);
    // Operator-chosen model (empty = use the agent's built-in default).
    let model = state
        .config_db
        .get_setting(&crate::llm_providers::default_model_setting_key(&caller.3))
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let reasoning_effort = state
        .config_db
        .get_setting("sre_agent_reasoning_effort")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    // Admin-defined policy: which models users may pick + per-model thinking levels.
    let allowed_raw = state
        .config_db
        .get_setting("sre_agent_allowed_models")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let allowed_models = parse_allowed_models(&allowed_raw);
    let (tenant_mode, allowed_tenants) = state
        .config_db
        .get_setting("sre_agent_tenant_access")
        .await
        .ok()
        .flatten()
        .map(|raw| parse_sre_agent_tenant_policy(&raw))
        .unwrap_or_else(|| (SRE_AGENT_TENANT_MODE_ALL.to_string(), Vec::new()));
    Ok(Json(serde_json::json!({
        "enabled": enabled,
        "tenant_mode": tenant_mode,
        "allowed_tenants": allowed_tenants,
        "model": model,
        "allowed_models": allowed_models,
        "model_suggestions": SRE_AGENT_MODEL_SUGGESTIONS,
        "reasoning_effort": reasoning_effort,
        "reasoning_levels": SRE_AGENT_REASONING_LEVELS,
        "model_is_reasoning": is_reasoning_model(&model),
        "max_tool_steps": max_tool_steps,
        "max_llm_calls": max_llm_calls,
        "defaults": {
            "max_tool_steps": SRE_AGENT_DEFAULT_MAX_TOOL_STEPS,
            "max_llm_calls": SRE_AGENT_DEFAULT_MAX_LLM_CALLS,
        },
    })))
}

/// PUT /api/v1/settings/sre-agent — admin only.
/// Sets the SRE agent's per-investigation budget: max tool-executing rounds
/// and max total LLM calls (cost control). Values are clamped server-side;
/// the agent clamps again on read.
pub async fn set_sre_agent_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;

    // Helper to emit a settings.update audit event for an sre-agent setting.
    // No secrets are involved here, but we still log only key + value.
    let audit_setting = |key: &'static str, value: serde_json::Value| {
        let state = state.clone();
        let caller = caller.clone();
        let ctx = crate::audit::actor_context_from_headers(&headers);
        async move {
            state
                .audit
                .log(
                    crate::audit::AuditEvent::new("settings.update", "user")
                        .actor(caller.0.clone(), caller.1.clone())
                        .tenant(caller.3.clone())
                        .resource("setting", key)
                        .changes(serde_json::json!({ "key": key, "value": value }).to_string())
                        .description("sre-agent setting updated")
                        .context(ctx),
                )
                .await;
        }
    };

    // Optional `model` (free text; empty clears it → agent falls back to its built-in default).
    // Saved first so it persists even on a toggle-only update.
    if let Some(model_val) = body.get("model") {
        let model = model_val.as_str().unwrap_or("").trim();
        if model.len() > 100 {
            return Err((StatusCode::BAD_REQUEST, "model name too long".to_string()));
        }
        if !model.is_empty() {
            let configured_models = state
                .config_db
                .list_llm_models(&caller.3, false)
                .await
                .map_err(|error| {
                    tracing::error!(%error, "failed to validate SRE agent default model");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "failed to validate model".to_string(),
                    )
                })?;
            if !configured_models.is_empty()
                && !configured_models
                    .iter()
                    .any(|configured| configured.id == model && configured.enabled)
            {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "default model must be an enabled model for this tenant".to_string(),
                ));
            }
        }
        state
            .config_db
            .set_setting(
                &crate::llm_providers::default_model_setting_key(&caller.3),
                model,
            )
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "failed to save sre_agent_model");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save setting".to_string(),
                )
            })?;
        audit_setting("sre_agent_model", serde_json::json!(model)).await;
    }

    // Optional `reasoning_effort` (minimal/low/medium/high, or empty to clear).
    if let Some(re_val) = body.get("reasoning_effort") {
        let re = re_val.as_str().unwrap_or("").trim();
        if !re.is_empty() && !SRE_AGENT_REASONING_LEVELS.contains(&re) {
            return Err((
                StatusCode::BAD_REQUEST,
                "invalid 'reasoning_effort' (expected minimal|low|medium|high)".to_string(),
            ));
        }
        state
            .config_db
            .set_setting("sre_agent_reasoning_effort", re)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "failed to save sre_agent_reasoning_effort");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save setting".to_string(),
                )
            })?;
        audit_setting("sre_agent_reasoning_effort", serde_json::json!(re)).await;
    }

    // Optional `allowed_models` policy: which models users may pick + per-model
    // thinking levels. Each item is {id: string, reasoning: string[]}. Validate
    // server-side (non-empty id ≤100 chars; levels ∈ reasoning_levels; reasoning
    // dropped for non-reasoning ids) before re-serializing to the JSON setting.
    if let Some(am_val) = body.get("allowed_models") {
        let arr = am_val.as_array().ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "invalid 'allowed_models' (expected an array)".to_string(),
            )
        })?;
        let mut normalized: Vec<serde_json::Value> = Vec::with_capacity(arr.len());
        for item in arr {
            let id = item.get("id").and_then(|v| v.as_str()).unwrap_or("").trim();
            if id.is_empty() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "allowed_models: each model needs a non-empty 'id'".to_string(),
                ));
            }
            if id.len() > 100 {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "allowed_models: model id too long".to_string(),
                ));
            }
            let reasoning: Vec<String> = if is_reasoning_model(id) {
                let mut levels = Vec::new();
                if let Some(arr) = item.get("reasoning").and_then(|v| v.as_array()) {
                    for l in arr {
                        let lvl = l.as_str().unwrap_or("").trim();
                        if lvl.is_empty() {
                            continue;
                        }
                        if !SRE_AGENT_REASONING_LEVELS.contains(&lvl) {
                            return Err((StatusCode::BAD_REQUEST,
                                "allowed_models: invalid reasoning level (expected minimal|low|medium|high)".to_string()));
                        }
                        if !levels.iter().any(|x: &String| x == lvl) {
                            levels.push(lvl.to_string());
                        }
                    }
                }
                levels
            } else {
                Vec::new()
            };
            normalized.push(serde_json::json!({ "id": id, "reasoning": reasoning }));
        }
        let serialized = serde_json::to_string(&normalized).unwrap_or_else(|_| "[]".to_string());
        state
            .config_db
            .set_setting("sre_agent_allowed_models", &serialized)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "failed to save sre_agent_allowed_models");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save setting".to_string(),
                )
            })?;
        let model_ids: Vec<&str> = normalized
            .iter()
            .filter_map(|m| m.get("id").and_then(|v| v.as_str()))
            .collect();
        audit_setting("sre_agent_allowed_models", serde_json::json!(model_ids)).await;
    }

    // Optional tenant access policy. Both fields are required together so an
    // interrupted/partial client request cannot silently broaden access.
    let tenant_mode_value = body.get("tenant_mode");
    let allowed_tenants_value = body.get("allowed_tenants");
    if tenant_mode_value.is_some() || allowed_tenants_value.is_some() {
        let previous_policy = state
            .config_db
            .get_setting("sre_agent_tenant_access")
            .await
            .map_err(|error| {
                tracing::error!(%error, "failed to read existing sre-agent tenant policy");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save tenant policy".to_string(),
                )
            })?
            .map(|raw| parse_sre_agent_tenant_policy(&raw))
            .unwrap_or_else(|| (SRE_AGENT_TENANT_MODE_ALL.to_string(), Vec::new()));
        let tenant_mode = tenant_mode_value
            .and_then(|value| value.as_str())
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "invalid 'tenant_mode' (expected all|selected)".to_string(),
                )
            })?;
        if tenant_mode != SRE_AGENT_TENANT_MODE_ALL && tenant_mode != SRE_AGENT_TENANT_MODE_SELECTED
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "invalid 'tenant_mode' (expected all|selected)".to_string(),
            ));
        }
        let allowed_values = allowed_tenants_value
            .and_then(|value| value.as_array())
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "invalid 'allowed_tenants' (expected an array)".to_string(),
                )
            })?;
        if allowed_values.len() > 500 {
            return Err((
                StatusCode::BAD_REQUEST,
                "allowed_tenants exceeds the 500 tenant limit".to_string(),
            ));
        }
        let mut allowed_tenants = Vec::with_capacity(allowed_values.len());
        for value in allowed_values {
            let tenant = value.as_str().unwrap_or("").trim();
            if tenant.is_empty() || tenant.len() > 128 {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "allowed_tenants contains an invalid tenant name".to_string(),
                ));
            }
            if !allowed_tenants
                .iter()
                .any(|existing: &String| existing == tenant)
            {
                allowed_tenants.push(tenant.to_string());
            }
        }
        let known_tenants = state.config_db.list_tenants().await.map_err(|error| {
            tracing::error!(%error, "failed to validate sre-agent tenant policy");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to validate tenant policy".to_string(),
            )
        })?;
        let unknown: Vec<&String> = allowed_tenants
            .iter()
            .filter(|tenant| {
                !known_tenants
                    .iter()
                    .any(|(_, name, _, _, _)| name == tenant.as_str())
            })
            .collect();
        if !unknown.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "allowed_tenants contains an unknown tenant".to_string(),
            ));
        }
        allowed_tenants.sort();
        let serialized = serde_json::to_string(&serde_json::json!({
            "mode": tenant_mode,
            "allowed_tenants": allowed_tenants,
        }))
        .map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save tenant policy".to_string(),
            )
        })?;
        state
            .config_db
            .set_setting("sre_agent_tenant_access", &serialized)
            .await
            .map_err(|error| {
                tracing::error!(%error, "failed to save sre_agent_tenant_access");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save tenant policy".to_string(),
                )
            })?;
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("settings.update", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("setting", "sre_agent_tenant_access")
                    .changes(
                        serde_json::json!({
                            "key": "sre_agent_tenant_access",
                            "before": {
                                "tenant_mode": previous_policy.0,
                                "allowed_tenants": previous_policy.1,
                            },
                            "after": {
                                "tenant_mode": tenant_mode,
                                "allowed_tenants": allowed_tenants,
                            },
                        })
                        .to_string(),
                    )
                    .description("sre-agent tenant access policy updated")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
    }

    // model/reasoning/policy-only update (no toggle, no budget) — done.
    if (body.get("model").is_some()
        || body.get("reasoning_effort").is_some()
        || body.get("allowed_models").is_some()
        || body.get("tenant_mode").is_some()
        || body.get("allowed_tenants").is_some())
        && body.get("enabled").is_none()
        && body.get("max_tool_steps").is_none()
        && body.get("max_llm_calls").is_none()
    {
        if let (Some(tenant_mode), Some(allowed_tenants)) =
            (body.get("tenant_mode"), body.get("allowed_tenants"))
        {
            return Ok(Json(serde_json::json!({
                "ok": true,
                "tenant_mode": tenant_mode,
                "allowed_tenants": allowed_tenants,
            })));
        }
        return Ok(Json(serde_json::json!({ "ok": true })));
    }

    // Optional `enabled` toggle: strictly a JSON bool when present.
    if let Some(enabled_val) = body.get("enabled") {
        let enabled = enabled_val.as_bool().ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "invalid 'enabled' (expected a boolean)".to_string(),
            )
        })?;
        state
            .config_db
            .set_setting("sre_agent_enabled", if enabled { "true" } else { "false" })
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "failed to save sre_agent_enabled");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save setting".to_string(),
                )
            })?;
        audit_setting("sre_agent_enabled", serde_json::json!(enabled)).await;
        // Toggle-only update: budget fields are optional in this case.
        if body.get("max_tool_steps").is_none() && body.get("max_llm_calls").is_none() {
            return Ok(Json(serde_json::json!({ "enabled": enabled })));
        }
    }

    let steps = body
        .get("max_tool_steps")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "missing or invalid 'max_tool_steps' (expected a positive integer)".to_string(),
            )
        })?;
    let calls = body
        .get("max_llm_calls")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "missing or invalid 'max_llm_calls' (expected a positive integer)".to_string(),
            )
        })?;

    let steps = steps.clamp(4, 200);
    // LLM calls must exceed tool steps (retries/critique/summary need slack).
    let calls = calls.clamp(steps + 2, 300);

    for (key, value) in [
        ("sre_agent_max_tool_steps", steps),
        ("sre_agent_max_llm_calls", calls),
    ] {
        state
            .config_db
            .set_setting(key, &value.to_string())
            .await
            .map_err(|e| {
                tracing::error!(error = %e, key, "failed to save sre-agent setting");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to save setting".to_string(),
                )
            })?;
    }

    // AUDIT: sre-agent budget update.
    state.audit.log(
        crate::audit::AuditEvent::new("settings.update", "user")
            .actor(caller.0.clone(), caller.1.clone())
            .tenant(caller.3.clone())
            .resource("setting", "sre_agent_budget")
            .changes(serde_json::json!({ "key": "sre_agent_budget", "max_tool_steps": steps, "max_llm_calls": calls }).to_string())
            .description("sre-agent budget updated")
            .context(crate::audit::actor_context_from_headers(&headers)),
    ).await;

    Ok(Json(
        serde_json::json!({ "max_tool_steps": steps, "max_llm_calls": calls }),
    ))
}

/// GET /api/v1/sre-agent/options — any authenticated user (NOT admin-only).
/// Surfaces the admin-defined model/thinking policy to the investigation page so
/// a user can pick a model + thinking level from the allowed menu without admin
/// rights. Returns `{ models: [{id, reasoning}], default_model }`.
pub async fn get_sre_agent_options(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_auth(&state, &headers).await?;
    match sre_agent_access_decision(&state, &caller.3).await {
        SreAgentAccessDecision::Allowed => {}
        SreAgentAccessDecision::Disabled => {
            return Err((StatusCode::FORBIDDEN, "SRE agent is disabled".to_string()));
        }
        SreAgentAccessDecision::TenantDenied => {
            return Err((
                StatusCode::FORBIDDEN,
                "SRE agent is not enabled for this tenant".to_string(),
            ));
        }
    }
    let configured_models = state
        .config_db
        .list_llm_models(&caller.3, true)
        .await
        .map_err(|error| {
            tracing::error!(%error, "failed to read configured LLM models");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read LLM models".to_string(),
            )
        })?;
    if !configured_models.is_empty() {
        let providers = state
            .config_db
            .list_llm_providers(&caller.3)
            .await
            .map_err(|error| {
                tracing::error!(%error, "failed to read configured LLM providers");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to read LLM providers".to_string(),
                )
            })?;
        let models = configured_models
            .into_iter()
            .filter_map(|model| {
                let provider = providers
                    .iter()
                    .find(|provider| provider.id == model.provider_id && provider.enabled)?;
                if !crate::llm_providers::sre_agent_model_compatible(
                    &provider.kind,
                    &model.model_id,
                ) {
                    return None;
                }
                Some(serde_json::json!({
                    "id": model.id,
                    "name": model.name,
                    "model_id": model.model_id,
                    "provider": provider.name,
                    "provider_kind": provider.kind,
                    "reasoning": model.reasoning,
                }))
            })
            .collect::<Vec<_>>();
        let configured_default = state
            .config_db
            .get_setting(&crate::llm_providers::default_model_setting_key(&caller.3))
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let default_model = if models.iter().any(|model| {
            model.get("id").and_then(serde_json::Value::as_str) == Some(configured_default.as_str())
        }) {
            configured_default
        } else {
            models
                .first()
                .and_then(|model| model.get("id"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        return Ok(Json(serde_json::json!({
            "models": models,
            "default_model": default_model,
        })));
    }

    let allowed_raw = state
        .config_db
        .get_setting("sre_agent_allowed_models")
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let allowed_models = parse_allowed_models(&allowed_raw);
    let legacy_models = allowed_models
        .iter()
        .map(|model| {
            serde_json::json!({
                "id": model.id,
                "name": model.id,
                "model_id": model.id,
                "provider": "Legacy configuration",
                "provider_kind": "openai_compatible",
                "reasoning": model.reasoning,
            })
        })
        .collect::<Vec<_>>();
    let default = state
        .config_db
        .get_setting(&crate::llm_providers::default_model_setting_key(&caller.3))
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let default_model = resolve_default_model(&default, &allowed_models);
    Ok(Json(serde_json::json!({
        "models": legacy_models,
        "default_model": default_model,
    })))
}

/// GET /api/v1/settings/sre-agent/models — admin. Pulls the live model list from the
/// LLM provider (OpenAI-compatible `/v1/models`) using the configured key, filtered to
/// chat-capable models. Falls back to the static suggestion list when no key is set or
/// the provider call fails.
pub async fn list_sre_agent_models(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    let fallback = || {
        Json(serde_json::json!({ "models": SRE_AGENT_MODEL_SUGGESTIONS, "source": "suggestions" }))
    };
    if !state.llm_gateway.is_configured() {
        return Ok(fallback());
    }
    let mut models = match state
        .llm_gateway
        .list_models(&crate::llm_gateway::LlmCaller::new(caller.0, caller.3))
        .await
    {
        Ok(models) => models
            .into_iter()
            .filter(|id| is_chat_model(id))
            .collect::<Vec<_>>(),
        Err(_) => return Ok(fallback()),
    };
    models.sort();
    models.dedup();
    if models.is_empty() {
        return Ok(fallback());
    }
    Ok(Json(
        serde_json::json!({ "models": models, "source": "provider" }),
    ))
}

/// Filter `/v1/models` ids down to chat-completions-capable models.
fn is_chat_model(id: &str) -> bool {
    let m = id.to_ascii_lowercase();
    let chatty = m.starts_with("gpt-")
        || m.starts_with("chatgpt")
        || m.starts_with("o1")
        || m.starts_with("o3")
        || m.starts_with("o4");
    let excluded = [
        "embedding",
        "audio",
        "realtime",
        "transcribe",
        "tts",
        "whisper",
        "image",
        "moderation",
        "instruct",
        "search",
    ]
    .iter()
    .any(|x| m.contains(x));
    chatty && !excluded
}

#[cfg(test)]
mod sre_agent_access_tests {
    use super::{
        SreAgentAccessDecision, evaluate_sre_agent_access, parse_allowed_tenants,
        parse_sre_agent_tenant_policy,
    };

    #[test]
    fn disabled_agent_denies_every_tenant() {
        assert_eq!(
            evaluate_sre_agent_access(false, "all", &[], "default"),
            SreAgentAccessDecision::Disabled
        );
    }

    #[test]
    fn all_mode_preserves_existing_behavior() {
        assert_eq!(
            evaluate_sre_agent_access(true, "all", &[], "any-tenant"),
            SreAgentAccessDecision::Allowed
        );
    }

    #[test]
    fn selected_mode_only_allows_exact_tenant_names() {
        let allowed = vec!["default".to_string(), "production".to_string()];
        assert_eq!(
            evaluate_sre_agent_access(true, "selected", &allowed, "production"),
            SreAgentAccessDecision::Allowed
        );
        assert_eq!(
            evaluate_sre_agent_access(true, "selected", &allowed, "staging"),
            SreAgentAccessDecision::TenantDenied
        );
    }

    #[test]
    fn tenant_parser_trims_and_deduplicates() {
        assert_eq!(
            parse_allowed_tenants(r#"[" production ","default","production",""]"#),
            vec!["default".to_string(), "production".to_string()]
        );
    }

    #[test]
    fn missing_or_invalid_policy_defaults_to_all_tenants() {
        assert_eq!(
            parse_sre_agent_tenant_policy("{}"),
            ("all".to_string(), Vec::new())
        );
        assert_eq!(
            parse_sre_agent_tenant_policy(r#"{"mode":"bogus","allowed_tenants":["a"]}"#),
            ("all".to_string(), vec!["a".to_string()])
        );
    }
}

pub async fn delete_api_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;
    // For the audit record only; a failed lookup does not block revocation.
    let record = state
        .config_db
        .list_api_keys()
        .await
        .ok()
        .and_then(|keys| keys.into_iter().find(|key| key.id == id));
    let deleted = state.config_db.delete_api_key(&id).await.map_err(|e| {
        tracing::error!(error = %e, "internal error");
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    })?;
    if !deleted {
        return Err((StatusCode::NOT_FOUND, "not found".to_string()));
    }
    state.ingest_key_limiter.remove(&id);
    tracing::info!(
        event = "api_key_deleted",
        key_id = %id,
        admin = %caller.1,
        "API key deleted"
    );

    // AUDIT: API key revoked/deleted.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("apikey.revoke", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("api_key", id.clone())
                .changes(
                    serde_json::json!({
                        "key_type": record.as_ref().map(|key| key.key_type.as_str()),
                        "allowed_origins": record.as_ref().map(|key| &key.allowed_origins),
                    })
                    .to_string(),
                )
                .description("api key revoked")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(StatusCode::NO_CONTENT)
}
