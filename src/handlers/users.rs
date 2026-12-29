use axum::{
    Json,
    extract::{ConnectInfo, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use std::net::SocketAddr;

use crate::AppState;
use crate::clickhouse_config::PasswordPolicyError;
use crate::handlers::auth::extract_session_cookie;

#[derive(serde::Deserialize)]
pub struct CreateUserRequest {
    pub username: String,
    #[serde(default)]
    pub password: String,
    pub display_name: Option<String>,
    pub auth_provider: Option<String>,
    pub sso_provider_id: Option<String>,
    pub group_ids: Option<Vec<String>>,
}

#[derive(serde::Deserialize)]
pub struct ChangePasswordRequest {
    pub current_password: Option<String>,
    pub password: String,
}

#[derive(serde::Deserialize)]
pub struct ToggleUserRequest {
    pub enabled: bool,
}

#[derive(serde::Serialize)]
pub struct UserResponse {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub tenant_id: String,
    pub enabled: bool,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_ids: Option<Vec<String>>,
}

/// Extract the calling user from the session cookie.
/// Returns (user_id, username, display_name, tenant_id, role) or 401.
pub(crate) async fn require_auth(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    // An API key picked this request's tenant; a session cookie sent with it
    // must not lend the user's role to that tenant.
    if crate::request_auth::api_key_grant().is_some() {
        return Err((
            StatusCode::FORBIDDEN,
            "API key cannot use this route".into(),
        ));
    }
    let token = extract_session_cookie(headers)
        .ok_or_else(|| (StatusCode::UNAUTHORIZED, "not authenticated".to_string()))?;
    crate::request_auth::resolve_session_user(state, &token)
        .await
        .ok_or_else(|| {
            (
                StatusCode::UNAUTHORIZED,
                "session expired or invalid".to_string(),
            )
        })
}

/// Require that the caller is an admin.
pub(crate) async fn require_admin(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    let caller = require_auth(state, headers).await?;
    if !role_allows_admin(&caller.4) {
        return Err((StatusCode::FORBIDDEN, "admin role required".to_string()));
    }
    Ok(caller)
}

/// Require that the caller has write access (admin or write role).
pub(crate) async fn require_write(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    let caller = require_auth(state, headers).await?;
    if !role_allows_write(&caller.4) {
        return Err((StatusCode::FORBIDDEN, "write role required".to_string()));
    }
    Ok(caller)
}

/// Resolve the caller as a browser-session user or a query API key, for routes
/// that service accounts (such as the MCP server) may use. Returns the same
/// `(id, name, display_name, tenant_id, role)` shape as [`require_auth`].
///
/// A key acts as `apikey:<key id>` with the key's name and its role (`viewer`
/// or `write`, never `admin`). Use this only on routes deliberately opened to
/// keys; account, session and admin routes keep [`require_auth`] and
/// [`require_admin`], which reject keys.
pub(crate) async fn require_principal(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    if let Some(tenant) = crate::request_auth::guest_tenant() {
        // No account id or session. Guests cannot own personal resources.
        return Ok((
            String::new(),
            "guest".into(),
            "Guest".into(),
            tenant,
            "viewer".into(),
        ));
    }
    if let Some(principal) = crate::request_auth::notebook_principal() {
        return Ok(principal);
    }
    if let Some(grant) = crate::request_auth::api_key_grant() {
        return api_key_principal(&grant).ok_or_else(|| {
            (
                StatusCode::FORBIDDEN,
                "API key cannot use this route".into(),
            )
        });
    }
    require_auth(state, headers).await
}

/// [`require_principal`] plus the write role (admin or write users, write keys).
pub(crate) async fn require_principal_write(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    let caller = require_principal(state, headers).await?;
    if !role_allows_write(&caller.4) {
        return Err((StatusCode::FORBIDDEN, "write role required".to_string()));
    }
    Ok(caller)
}

/// [`require_principal`] for SRE-agent and natural-language parsing routes.
/// Session users pass as usual (the routes apply their own policy); an API key
/// must also carry the `agent` grant, since these routes spend LLM budget and
/// can read across every telemetry signal.
pub(crate) async fn require_agent_principal(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    if let Some(grant) = crate::request_auth::api_key_grant() {
        return agent_key_principal(&grant);
    }
    require_auth(state, headers).await
}

/// [`require_agent_principal`] plus the write role (admin or write users,
/// write keys with agent access).
pub(crate) async fn require_agent_principal_write(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, String, String, String), (StatusCode, String)> {
    let caller = require_agent_principal(state, headers).await?;
    if !role_allows_write(&caller.4) {
        return Err((StatusCode::FORBIDDEN, "write role required".to_string()));
    }
    Ok(caller)
}

type Principal = (String, String, String, String, String);

fn agent_key_principal(
    grant: &crate::clickhouse_config::ApiKeyGrant,
) -> Result<Principal, (StatusCode, String)> {
    if !grant.allows_agent() {
        return Err((
            StatusCode::FORBIDDEN,
            "API key does not have agent access".into(),
        ));
    }
    api_key_principal(grant).ok_or_else(|| {
        (
            StatusCode::FORBIDDEN,
            "API key cannot use this route".into(),
        )
    })
}

/// Whether the resolved caller is an API key rather than a session user.
pub(crate) fn is_api_key_principal(caller_id: &str) -> bool {
    caller_id.starts_with(crate::audit::API_KEY_ACTOR_PREFIX)
}

pub(crate) fn api_key_principal(
    grant: &crate::clickhouse_config::ApiKeyGrant,
) -> Option<(String, String, String, String, String)> {
    let role = grant.query_role()?;
    let name = if grant.name.is_empty() {
        "API key".to_string()
    } else {
        grant.name.clone()
    };
    Some((
        format!("{}{}", crate::audit::API_KEY_ACTOR_PREFIX, grant.id),
        name.clone(),
        name,
        grant.tenant_id.clone(),
        role.to_string(),
    ))
}

fn role_allows_admin(role: &str) -> bool {
    role == "admin"
}

pub(crate) fn role_allows_write(role: &str) -> bool {
    matches!(role, "admin" | "write")
}

fn user_response(row: (String, String, String, String, bool, String)) -> UserResponse {
    UserResponse {
        id: row.0,
        username: row.1,
        display_name: row.2,
        tenant_id: row.3,
        enabled: row.4,
        created_at: row.5,
        group_ids: None,
    }
}

#[derive(serde::Deserialize)]
pub struct ListUsers {
    #[serde(default)]
    pub include_groups: bool,
}

/// GET /api/v1/users?include_groups=true
pub async fn list_users(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<ListUsers>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;

    let rows = state.config_db.list_users().await.map_err(|e| {
        tracing::error!(error = %e, "internal error");
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    })?;

    let mut users: Vec<UserResponse> = rows.into_iter().map(user_response).collect();
    if params.include_groups {
        let mut memberships = state.config_db.list_user_memberships().await.map_err(|e| {
            tracing::error!(error = %e, "could not load user memberships");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;
        for user in &mut users {
            user.group_ids = Some(memberships.remove(&user.id).unwrap_or_default());
        }
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.group_membership_read", "user")
                    .actor(caller.0, caller.1)
                    .tenant(caller.3)
                    .resource("user_directory", "all")
                    .changes(serde_json::json!({ "user_count": users.len() }).to_string())
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
    }

    Ok(Json(serde_json::json!({ "users": users })))
}

/// POST /api/v1/users
pub async fn create_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateUserRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;

    let username = req.username.trim().to_string();
    if username.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "username must not be empty".to_string(),
        ));
    }
    if username.len() > crate::clickhouse_config::MAX_USERNAME_BYTES {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "username must not exceed {} bytes",
                crate::clickhouse_config::MAX_USERNAME_BYTES
            ),
        ));
    }
    let auth_provider = req.auth_provider.as_deref().unwrap_or("local").trim();
    if !matches!(auth_provider, "local" | "oidc" | "saml") {
        return Err((
            StatusCode::BAD_REQUEST,
            "auth_provider must be 'local', 'oidc', or 'saml'".to_string(),
        ));
    }
    let password = req.password.clone();
    let reject_password = async |error: PasswordPolicyError| {
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.create", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", "password-policy-rejection")
                    .outcome("failure")
                    .changes(
                        serde_json::json!({
                            "username": username,
                            "reason": "password_policy",
                            "policy_code": error.code(),
                        })
                        .to_string(),
                    )
                    .description("user creation rejected by password policy")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        (StatusCode::BAD_REQUEST, error.to_string())
    };
    if auth_provider == "local"
        && let Err(error) = crate::clickhouse_config::validate_password_policy(&password)
    {
        return Err(reject_password(error).await);
    }
    if auth_provider != "local" && !password.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "password must be omitted for an SSO-managed user".to_string(),
        ));
    }

    let display_name = req.display_name.as_deref().unwrap_or("").to_string();
    if display_name.len() > 255 {
        return Err((
            StatusCode::BAD_REQUEST,
            "display_name must not exceed 255 characters".to_string(),
        ));
    }

    let mut group_ids = req.group_ids.unwrap_or_else(|| {
        if auth_provider == "local" {
            vec!["viewers".to_string()]
        } else {
            Vec::new()
        }
    });
    group_ids.sort();
    group_ids.dedup();
    if auth_provider != "local" && group_ids.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "at least one group is required for an SSO-managed user".to_string(),
        ));
    }
    for group_id in &group_ids {
        if state
            .config_db
            .get_group(group_id)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
            })?
            .is_none()
        {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("group '{group_id}' does not exist"),
            ));
        }
    }

    let sso_provider_id = req.sso_provider_id.as_deref().unwrap_or("").trim();
    let create_result = if auth_provider == "local" {
        if !sso_provider_id.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "sso_provider_id is only valid for an SSO-managed user".to_string(),
            ));
        }
        state
            .config_db
            .create_user(&username, &password, &display_name)
            .await
    } else {
        if sso_provider_id.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "sso_provider_id is required for an SSO-managed user".to_string(),
            ));
        }
        let provider = state
            .config_db
            .get_sso_provider(sso_provider_id)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
            })?
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "sso_provider_id does not identify an existing provider".to_string(),
                )
            })?;
        if provider.2 != auth_provider {
            return Err((
                StatusCode::BAD_REQUEST,
                "auth_provider does not match the SSO provider protocol".to_string(),
            ));
        }
        state
            .config_db
            .create_preprovisioned_sso_user(
                &username,
                &display_name,
                sso_provider_id,
                auth_provider,
                "default",
            )
            .await
    };

    let id = match create_result {
        Ok(id) => id,
        Err(error) if error.is::<PasswordPolicyError>() => {
            let policy = error
                .downcast::<PasswordPolicyError>()
                .expect("checked above");
            return Err(reject_password(policy).await);
        }
        Err(error)
            if error
                .downcast_ref::<crate::clickhouse_config::UsernameAlreadyExists>()
                .is_some() =>
        {
            state
                .audit
                .log(
                    crate::audit::AuditEvent::new("user.create", "user")
                        .actor(caller.0.clone(), caller.1.clone())
                        .tenant(caller.3.clone())
                        .resource("user", "canonical-username-conflict")
                        .outcome("failure")
                        .changes(
                            serde_json::json!({
                                "username": username,
                                "reason": "canonical_username_conflict",
                            })
                            .to_string(),
                        )
                        .description("user creation rejected because username is already in use")
                        .context(crate::audit::actor_context_from_headers(&headers)),
                )
                .await;
            return Err((
                StatusCode::CONFLICT,
                "username is already in use".to_string(),
            ));
        }
        Err(e) => {
            tracing::error!(error = %e, "internal error");
            return Err((StatusCode::INTERNAL_SERVER_ERROR, "internal error".into()));
        }
    };

    // SSO users must have an explicit group before deny-mode authentication.
    // Local users retain the built-in viewers default unless groups were sent.
    if let Err(error) = state.config_db.set_user_groups(&id, &group_ids).await {
        tracing::error!(user_id = %id, %error, "failed to assign user groups");
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.create", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", id.clone())
                    .outcome("failure")
                    .changes(
                        serde_json::json!({
                            "username": username,
                            "auth_provider": auth_provider,
                            "reason": "group_assignment_failed",
                            "user_row_created": true,
                        })
                        .to_string(),
                    )
                    .description("user created but group assignment failed")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        return Err((StatusCode::INTERNAL_SERVER_ERROR, "internal error".into()));
    }

    let row = state
        .config_db
        .get_user(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "user created but not found".to_string(),
            )
        })?;

    tracing::info!(
        event = "user_created",
        new_user = %username,
        admin = %caller.1,
        "user created"
    );

    // AUDIT: user creation. Never log the password — only username/display_name/id.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("user.create", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("user", id.clone())
                .changes(
                    serde_json::json!({
                        "username": username,
                        "display_name": display_name,
                        "auth_provider": auth_provider,
                        "sso_provider_id": if sso_provider_id.is_empty() { None } else { Some(sso_provider_id) },
                        "group_ids": group_ids,
                    })
                    .to_string(),
                )
                .description("user created")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok((StatusCode::CREATED, Json(user_response(row))))
}

/// DELETE /api/v1/users/{id}
pub async fn delete_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;

    // Refuse to delete the user named "admin"
    let username = state
        .config_db
        .get_username(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "user not found".to_string()))?;

    if username == "admin" {
        return Err((
            StatusCode::BAD_REQUEST,
            "cannot delete the admin user".to_string(),
        ));
    }

    if crate::handlers::auth::is_break_glass_username(&username) {
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.delete", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", id.clone())
                    .outcome("failure")
                    .changes(serde_json::json!({ "reason": "break_glass_protected" }).to_string())
                    .description("delete rejected for protected break-glass account")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        return Err((
            StatusCode::FORBIDDEN,
            "the break-glass account cannot be deleted".to_string(),
        ));
    }

    let deleted = state.config_db.delete_user(&id).await.map_err(|e| {
        tracing::error!(error = %e, "internal error");
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    })?;

    if !deleted {
        return Err((StatusCode::NOT_FOUND, "user not found".to_string()));
    }

    tracing::info!(
        event = "user_deleted",
        deleted_user = %username,
        admin = %caller.1,
        "user deleted"
    );

    // AUDIT: user deletion.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("user.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("user", id.clone())
                .changes(serde_json::json!({ "username": username }).to_string())
                .description("user deleted")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(StatusCode::NO_CONTENT)
}

/// PUT /api/v1/users/{id}/password
pub async fn change_password(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<ChangePasswordRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_auth(&state, &headers).await?;

    if req
        .current_password
        .as_deref()
        .is_some_and(|password| password.len() > crate::clickhouse_config::MAX_PASSWORD_BYTES)
    {
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.password_change", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", id.clone())
                    .outcome("failure")
                    .changes(serde_json::json!({ "reason": "credential_bounds" }).to_string())
                    .description("password change rejected before credential processing")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "current_password must not exceed {} bytes",
                crate::clickhouse_config::MAX_PASSWORD_BYTES
            ),
        ));
    }

    // Admin can change any user's password; non-admin can only change their own.
    if caller.4 != "admin" && caller.0 != id {
        return Err((
            StatusCode::FORBIDDEN,
            "you can only change your own password".to_string(),
        ));
    }

    let reject_password = async |error: PasswordPolicyError| {
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.password_change", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", id.clone())
                    .outcome("failure")
                    .changes(
                        serde_json::json!({
                            "reason": "password_policy",
                            "policy_code": error.code(),
                        })
                        .to_string(),
                    )
                    .description("password change rejected by password policy")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        (StatusCode::BAD_REQUEST, error.to_string())
    };
    if let Err(error) = crate::clickhouse_config::validate_password_policy(&req.password) {
        return Err(reject_password(error).await);
    }

    let (target_username, auth_provider) = state
        .config_db
        .get_user_identity_provider(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "user not found".to_string()))?;

    if auth_provider != "local" {
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.password_change", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", id.clone())
                    .outcome("failure")
                    .changes(
                        serde_json::json!({
                            "reason": "sso_managed_identity",
                            "auth_provider": auth_provider,
                        })
                        .to_string(),
                    )
                    .description("password change rejected for SSO-managed user")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        return Err((
            StatusCode::CONFLICT,
            "this user is managed by SSO; change credentials at the identity provider".to_string(),
        ));
    }

    // The break-glass account is deliberately outside SSO administration. It
    // can rotate its own password after step-up verification, but another
    // administrator cannot reset it.
    if crate::handlers::auth::is_break_glass_username(&target_username) && caller.0 != id {
        state
            .audit
            .log(
                crate::audit::AuditEvent::new("user.password_change", "user")
                    .actor(caller.0.clone(), caller.1.clone())
                    .tenant(caller.3.clone())
                    .resource("user", id.clone())
                    .outcome("failure")
                    .changes(serde_json::json!({ "reason": "break_glass_protected" }).to_string())
                    .description("password reset rejected for protected break-glass account")
                    .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;
        return Err((
            StatusCode::FORBIDDEN,
            "the break-glass account can only change its own password".to_string(),
        ));
    }

    // Self-service changes always require step-up verification, including for
    // administrators. Admin resets remain available for other local accounts.
    if caller.0 == id || caller.4 != "admin" {
        let current = req.current_password.as_deref().unwrap_or("");
        if current.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "current_password is required".to_string(),
            ));
        }
        match crate::handlers::auth::step_up_attempt_allowed(&state, peer.ip(), &headers, &caller.1)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                state
                    .audit
                    .log(
                        crate::audit::AuditEvent::new("user.password_change", "user")
                            .actor(caller.0.clone(), caller.1.clone())
                            .tenant(caller.3.clone())
                            .resource("user", id.clone())
                            .outcome("failure")
                            .changes(serde_json::json!({ "reason": "rate_limited" }).to_string())
                            .description("password change rejected by the password rate limit")
                            .context(crate::audit::actor_context_from_headers(&headers)),
                    )
                    .await;
                return Err((
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many password attempts, try again later".to_string(),
                ));
            }
            Err(error) => {
                tracing::error!(%error, "password rate limit unavailable");
                state
                    .audit
                    .log(
                        crate::audit::AuditEvent::new("user.password_change", "user")
                            .actor(caller.0.clone(), caller.1.clone())
                            .tenant(caller.3.clone())
                            .resource("user", id.clone())
                            .outcome("failure")
                            .changes(
                                serde_json::json!({ "reason": "rate_limit_store_unavailable" })
                                    .to_string(),
                            )
                            .description("password change unavailable before step-up")
                            .context(crate::audit::actor_context_from_headers(&headers)),
                    )
                    .await;
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "authentication temporarily unavailable".to_string(),
                ));
            }
        }
        match state.config_db.authenticate(&caller.1, current).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                if let Err(error) = crate::handlers::auth::record_step_up_failure(
                    &state,
                    peer.ip(),
                    &headers,
                    &caller.1,
                )
                .await
                {
                    tracing::error!(%error, "failed to record step-up password failure");
                }
                state
                    .audit
                    .log(
                        crate::audit::AuditEvent::new("user.password_change", "user")
                            .actor(caller.0.clone(), caller.1.clone())
                            .tenant(caller.3.clone())
                            .resource("user", id.clone())
                            .outcome("failure")
                            .changes(serde_json::json!({ "reason": "step_up_failed" }).to_string())
                            .description(
                                "password change rejected after failed step-up authentication",
                            )
                            .context(crate::audit::actor_context_from_headers(&headers)),
                    )
                    .await;
                return Err((
                    StatusCode::FORBIDDEN,
                    "current password is incorrect".to_string(),
                ));
            }
            Err(error) => {
                tracing::error!(%error, "password verification failed");
                state
                    .audit
                    .log(
                        crate::audit::AuditEvent::new("user.password_change", "user")
                            .actor(caller.0.clone(), caller.1.clone())
                            .tenant(caller.3.clone())
                            .resource("user", id.clone())
                            .outcome("failure")
                            .changes(
                                serde_json::json!({ "reason": "identity_store_unavailable" })
                                    .to_string(),
                            )
                            .description(
                                "password change unavailable during step-up authentication",
                            )
                            .context(crate::audit::actor_context_from_headers(&headers)),
                    )
                    .await;
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "authentication temporarily unavailable".to_string(),
                ));
            }
        }
    }

    let outcome = match state.config_db.change_password(&id, &req.password).await {
        Ok(outcome) => outcome,
        Err(error) if error.is::<PasswordPolicyError>() => {
            let policy = error
                .downcast::<PasswordPolicyError>()
                .expect("checked above");
            return Err(reject_password(policy).await);
        }
        Err(error) => {
            tracing::error!(%error, "password change failed");
            state
                .audit
                .log(
                    crate::audit::AuditEvent::new("user.password_change", "user")
                        .actor(caller.0.clone(), caller.1.clone())
                        .tenant(caller.3.clone())
                        .resource("user", id.clone())
                        .outcome("failure")
                        .changes(
                            serde_json::json!({ "reason": "password_store_unavailable" })
                                .to_string(),
                        )
                        .description("password change failed before session version advanced")
                        .context(crate::audit::actor_context_from_headers(&headers)),
                )
                .await;
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "password change temporarily unavailable".to_string(),
            ));
        }
    };

    match outcome {
        crate::clickhouse_config::PasswordChangeOutcome::Updated => {}
        crate::clickhouse_config::PasswordChangeOutcome::UserNotFound => {
            return Err((StatusCode::NOT_FOUND, "user not found".to_string()));
        }
        crate::clickhouse_config::PasswordChangeOutcome::SsoManaged { auth_provider } => {
            state
                .audit
                .log(
                    crate::audit::AuditEvent::new("user.password_change", "user")
                        .actor(caller.0.clone(), caller.1.clone())
                        .tenant(caller.3.clone())
                        .resource("user", id.clone())
                        .outcome("failure")
                        .changes(
                            serde_json::json!({
                                "reason": "sso_managed_identity",
                                "auth_provider": auth_provider,
                            })
                            .to_string(),
                        )
                        .description("password change rejected for SSO-managed user")
                        .context(crate::audit::actor_context_from_headers(&headers)),
                )
                .await;
            return Err((
                StatusCode::CONFLICT,
                "this user is managed by SSO; change credentials at the identity provider"
                    .to_string(),
            ));
        }
    }

    // AUDIT: password change. NEVER log the password value.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("user.password_change", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("user", id.clone())
                .changes(
                    serde_json::json!({
                        "sessions_revoked": true,
                        "revocation_method": "user_version",
                    })
                    .to_string(),
                )
                .description(if caller.4 == "admin" && caller.0 != id {
                    "password reset by admin"
                } else {
                    "password changed"
                })
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(serde_json::json!({ "ok": true })))
}

/// With RUSH_SSO_ONLY the break-glass account is the way in when SSO breaks,
/// so, as with password resets, other administrators cannot disable or
/// regroup it.
pub(crate) fn break_glass_change_refused(
    target_username: &str,
    caller_id: &str,
    target_id: &str,
) -> bool {
    caller_id != target_id && crate::handlers::auth::is_break_glass_username(target_username)
}

/// PUT /api/v1/users/{id}/toggle
pub async fn toggle_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<ToggleUserRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_admin(&state, &headers).await?;

    if !req.enabled {
        let username = state
            .config_db
            .get_username(&id)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
            })?
            .ok_or_else(|| (StatusCode::NOT_FOUND, "user not found".to_string()))?;
        if break_glass_change_refused(&username, &caller.0, &id) {
            state
                .audit
                .log(
                    crate::audit::AuditEvent::new("user.update", "user")
                        .actor(caller.0.clone(), caller.1.clone())
                        .tenant(caller.3.clone())
                        .resource("user", id.clone())
                        .outcome("failure")
                        .changes(
                            serde_json::json!({ "reason": "break_glass_protected" }).to_string(),
                        )
                        .description("disable rejected for protected break-glass account")
                        .context(crate::audit::actor_context_from_headers(&headers)),
                )
                .await;
            return Err((
                StatusCode::FORBIDDEN,
                "another administrator cannot disable the break-glass account".to_string(),
            ));
        }
    }

    let updated = state
        .config_db
        .set_user_enabled(&id, req.enabled)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?;

    if !updated {
        return Err((StatusCode::NOT_FOUND, "user not found".to_string()));
    }

    let row = state
        .config_db
        .get_user(&id)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "internal error");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "user not found".to_string()))?;

    // AUDIT: user enable/disable.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("user.update", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(caller.3.clone())
                .resource("user", id.clone())
                .changes(serde_json::json!({ "enabled": req.enabled }).to_string())
                .description("user enabled state changed")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(Json(user_response(row)))
}

#[cfg(test)]
mod tests {
    use super::CreateUserRequest;

    #[test]
    fn sso_user_can_be_preprovisioned_without_a_password() {
        let request: CreateUserRequest = serde_json::from_value(serde_json::json!({
            "username": "alice@example.com",
            "auth_provider": "oidc",
            "sso_provider_id": "provider-a",
            "group_ids": ["operators"]
        }))
        .unwrap();

        assert!(request.password.is_empty());
        assert_eq!(request.auth_provider.as_deref(), Some("oidc"));
        assert_eq!(request.sso_provider_id.as_deref(), Some("provider-a"));
        assert_eq!(request.group_ids.unwrap(), vec!["operators"]);
    }
}

#[cfg(test)]
mod break_glass_tests {
    use super::break_glass_change_refused;

    #[test]
    fn only_the_break_glass_account_itself_may_change_it() {
        // RUSH_BREAK_GLASS_USERNAME defaults to "admin".
        assert!(break_glass_change_refused(
            " Admin ",
            "other-admin",
            "bg-id"
        ));
        assert!(!break_glass_change_refused("admin", "bg-id", "bg-id"));
        assert!(!break_glass_change_refused(
            "alice",
            "other-admin",
            "alice-id"
        ));
    }

    #[test]
    fn delete_disable_and_regroup_check_the_break_glass_guard_before_mutating() {
        let users = include_str!("users.rs");
        let groups = include_str!("groups.rs");
        for (source, start, mutation) in [
            (
                users,
                "pub async fn delete_user(",
                "state.config_db.delete_user(",
            ),
            (users, "pub async fn toggle_user(", ".set_user_enabled("),
            (groups, "pub async fn set_user_groups(", ".set_user_groups("),
        ] {
            let body = source.split_once(start).expect("handler exists").1;
            let before_mutation = &body[..body.find(mutation).expect("mutation exists")];
            assert!(
                before_mutation.contains("is_break_glass_username(")
                    || before_mutation.contains("break_glass_change_refused("),
                "{start} mutates before the break-glass guard"
            );
            assert!(before_mutation.contains("\"break_glass_protected\""));
        }
    }
}

#[cfg(test)]
mod authorization_tests {
    use super::{role_allows_admin, role_allows_write};

    #[test]
    fn session_role_matrix_is_fail_closed() {
        assert!(role_allows_admin("admin"));
        assert!(!role_allows_admin("write"));
        assert!(!role_allows_admin("viewer"));
        assert!(role_allows_write("admin"));
        assert!(role_allows_write("write"));
        assert!(!role_allows_write("viewer"));
        assert!(!role_allows_write("Admin"));
        assert!(!role_allows_write(""));
        assert!(!role_allows_write("unknown"));
    }

    fn grant(key_type: &str, role: &str) -> crate::clickhouse_config::ApiKeyGrant {
        crate::clickhouse_config::ApiKeyGrant {
            id: "k1".into(),
            name: "MCP server".into(),
            tenant_id: "prod".into(),
            key_type: key_type.into(),
            role: role.into(),
            agent: false,
            signals: Vec::new(),
            rate_limit_per_minute: 0,
            source_cidrs: Vec::new(),
            allowed_origins: Vec::new(),
        }
    }

    #[test]
    fn session_helpers_refuse_requests_that_carry_an_api_key() {
        let users = include_str!("users.rs");
        let body = users
            .split_once("pub(crate) async fn require_auth(")
            .unwrap()
            .1;
        let body = &body[..body.find("pub(crate) async fn require_admin(").unwrap()];
        let refuse = body
            .find("api_key_grant().is_some()")
            .expect("require_auth must refuse a request that carries an API key");
        assert!(refuse < body.find("extract_session_cookie(headers)").unwrap());
        // groups.rs uses these helpers rather than a copy without the check.
        assert!(!include_str!("groups.rs").contains("fn require_auth("));
    }

    #[test]
    fn agent_routes_require_an_explicit_grant_on_a_query_key() {
        let denied = super::agent_key_principal(&grant("query", "write")).unwrap_err();
        assert_eq!(denied.0, axum::http::StatusCode::FORBIDDEN);

        let mut granted = grant("query", "viewer");
        granted.agent = true;
        let principal = super::agent_key_principal(&granted).unwrap();
        assert_eq!(principal.0, "apikey:k1");
        assert_eq!(principal.4, "viewer");
        assert!(super::is_api_key_principal(&principal.0));
        assert!(!super::is_api_key_principal("user-1"));

        // An ingest key never qualifies, even if the flag were set.
        let mut ingest = grant("ingest", "");
        ingest.agent = true;
        assert!(super::agent_key_principal(&ingest).is_err());
    }

    #[test]
    fn api_keys_act_as_prefixed_principals_with_their_role_and_never_admin() {
        let viewer = super::api_key_principal(&grant("query", "viewer")).unwrap();
        assert_eq!(viewer.0, "apikey:k1");
        assert_eq!(viewer.1, "MCP server");
        assert_eq!(viewer.3, "prod");
        assert_eq!(viewer.4, "viewer");
        assert!(!role_allows_write(&viewer.4));

        let writer = super::api_key_principal(&grant("query", "write")).unwrap();
        assert!(role_allows_write(&writer.4));
        assert!(!role_allows_admin(&writer.4));

        // A tampered or legacy role value falls back to viewer, never admin.
        for role in ["", "admin", "legacy"] {
            assert_eq!(
                super::api_key_principal(&grant("query", role)).unwrap().4,
                "viewer"
            );
            assert_eq!(
                super::api_key_principal(&grant("legacy", role)).unwrap().4,
                "viewer"
            );
        }
        // Ingest keys never become principals.
        assert!(super::api_key_principal(&grant("ingest", "write")).is_none());
    }

    #[tokio::test]
    async fn principal_resolution_prefers_the_request_api_key() {
        crate::request_auth::scope(async {
            crate::request_auth::set_api_key_grant(grant("query", "write"));
            let grant = crate::request_auth::api_key_grant().unwrap();
            assert_eq!(super::api_key_principal(&grant).unwrap().0, "apikey:k1");
        })
        .await;
    }
}
