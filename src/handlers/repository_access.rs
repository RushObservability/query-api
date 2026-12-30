use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};

use crate::{AppState, TenantContext};

#[derive(serde::Deserialize)]
pub struct RepositoryAccessAudit {
    tenant_id: String,
    service_name: String,
    repository: String,
    action: String,
    #[serde(default)]
    path: String,
    #[serde(default = "success")]
    outcome: String,
}

fn success() -> String {
    "success".to_string()
}

/// The audit action for an SRE agent repository access. `compare` is a
/// commit comparison between two deploys.
fn audit_action(action: &str) -> Option<&'static str> {
    match action {
        "list" => Some("repository.list"),
        "search" => Some("repository.search"),
        "read" => Some("repository.read"),
        "compare" => Some("repository.compare"),
        _ => None,
    }
}

fn require_scoped_tenant(
    event: &RepositoryAccessAudit,
    tenant: &TenantContext,
) -> Result<(), (StatusCode, String)> {
    if event.tenant_id != tenant.tenant_id {
        return Err((
            StatusCode::FORBIDDEN,
            "repository audit tenant does not match request scope".to_string(),
        ));
    }
    Ok(())
}

pub async fn audit_repository_access(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    Json(event): Json<RepositoryAccessAudit>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if !crate::internal_auth::sre_agent_token_matches(&headers) {
        return Err((
            StatusCode::UNAUTHORIZED,
            "invalid internal credential".to_string(),
        ));
    }
    require_scoped_tenant(&event, &tenant)?;
    let Some(action) = audit_action(&event.action) else {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid repository action".to_string(),
        ));
    };
    if event.tenant_id.is_empty()
        || event.tenant_id.len() > 128
        || event.service_name.is_empty()
        || event.service_name.len() > 256
        || event.repository.is_empty()
        || event.repository.len() > 256
        || event.path.len() > 1024
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid repository audit event".to_string(),
        ));
    }
    let outcome = if event.outcome == "failure" {
        "failure"
    } else {
        "success"
    };

    state
        .audit
        .log_required(
            crate::audit::AuditEvent::new(action, "system")
                .actor_name("sre-agent")
                .tenant(tenant.tenant_id)
                .resource("repository", &event.repository)
                .outcome(outcome)
                .metadata(
                    serde_json::json!({
                        "service_name": event.service_name,
                        "path": event.path
                    })
                    .to_string(),
                )
                .description("SRE agent accessed a read-only repository snapshot")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await
        .map_err(|error| {
            tracing::error!(%error, "repository access audit could not be persisted");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "repository access audit unavailable".to_string(),
            )
        })?;

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::{RepositoryAccessAudit, audit_action, require_scoped_tenant};
    use crate::TenantContext;
    use axum::http::StatusCode;

    #[test]
    fn action_names_are_stable() {
        assert_eq!(audit_action("list"), Some("repository.list"));
        assert_eq!(audit_action("search"), Some("repository.search"));
        assert_eq!(audit_action("read"), Some("repository.read"));
        assert_eq!(audit_action("compare"), Some("repository.compare"));
        assert_eq!(audit_action("write"), None);
        assert_eq!(audit_action(""), None);
    }

    #[test]
    fn repository_audit_tenant_must_match_delegated_scope() {
        let event: RepositoryAccessAudit = serde_json::from_value(serde_json::json!({
            "tenant_id": "other-tenant", "service_name": "api", "repository": "repo", "action": "read"
        })).unwrap();
        let tenant = TenantContext {
            tenant_id: "authorized-tenant".to_string(),
        };
        assert_eq!(
            require_scoped_tenant(&event, &tenant).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
        let tenant = TenantContext {
            tenant_id: "other-tenant".to_string(),
        };
        assert!(require_scoped_tenant(&event, &tenant).is_ok());
    }
}
