//! Request-scoped session authorization reuse.
//!
//! Tenant middleware validates a browser session before dispatching the
//! handler. Protected handlers historically repeated that same ClickHouse
//! session/user/role lookup, and dashboard handlers sometimes performed it a
//! third time. This module shares only within one request task. No result
//! survives the response, so logout, user-version changes, role changes, and
//! revocation are checked again on the next request by every API replica.

use std::cell::RefCell;
use std::future::Future;
use std::time::Instant;

use crate::AppState;
use crate::api_key_cache::PendingGrant;
use crate::clickhouse_config::{ApiKeyGrant, IngestPolicy, SessionUser};

#[derive(Default)]
struct RequestSessionCache {
    notebook_principal: Option<SessionUser>,
    /// HMAC-derived storage key; never the raw bearer token.
    entry: Option<(String, Option<SessionUser>)>,
    /// Query API key that tenant middleware resolved for this request, if any.
    api_key: Option<ApiKeyGrant>,
    pending_grant: Option<PendingGrant>,
    ingest_policy: Option<IngestPolicy>,
}

pub fn set_pending_grant(grant: PendingGrant) {
    let _ = REQUEST_SESSION_CACHE.try_with(|cache| cache.borrow_mut().pending_grant = Some(grant));
}

pub fn take_pending_grant() -> Option<PendingGrant> {
    REQUEST_SESSION_CACHE
        .try_with(|cache| cache.borrow_mut().pending_grant.take())
        .ok()
        .flatten()
}

pub fn set_ingest_policy(policy: IngestPolicy) {
    let _ = REQUEST_SESSION_CACHE.try_with(|cache| cache.borrow_mut().ingest_policy = Some(policy));
}

pub fn ingest_policy(tenant: &str) -> Option<IngestPolicy> {
    REQUEST_SESSION_CACHE
        .try_with(|cache| {
            cache
                .borrow()
                .ingest_policy
                .as_ref()
                .filter(|p| p.matches(tenant))
                .cloned()
        })
        .ok()
        .flatten()
}

/// Set only after a signed notebook delegation is revalidated for this request.
pub fn set_notebook_principal(principal: SessionUser) {
    let _ = REQUEST_SESSION_CACHE
        .try_with(|cache| cache.borrow_mut().notebook_principal = Some(principal));
}

pub fn notebook_principal() -> Option<SessionUser> {
    REQUEST_SESSION_CACHE
        .try_with(|cache| cache.borrow().notebook_principal.clone())
        .ok()
        .flatten()
}

tokio::task_local! {
    static REQUEST_SESSION_CACHE: RefCell<RequestSessionCache>;
    static GUEST_READ: String;
}

/// Only the tenant middleware can authorize an anonymous read of a matched route.
pub async fn with_guest_read<F: Future>(tenant: String, future: F) -> F::Output {
    GUEST_READ.scope(tenant, future).await
}

pub(crate) fn guest_tenant() -> Option<String> {
    GUEST_READ.try_with(Clone::clone).ok()
}

pub(crate) fn is_guest_read() -> bool {
    GUEST_READ.try_with(|_| ()).is_ok()
}

/// Run one HTTP request with an empty authorization reuse scope.
pub async fn scope<F: Future>(future: F) -> F::Output {
    REQUEST_SESSION_CACHE
        .scope(RefCell::new(RequestSessionCache::default()), future)
        .await
}

async fn cached_session<F, Fut>(key: String, load: F) -> (Option<SessionUser>, bool)
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Option<SessionUser>>,
{
    if let Ok(Some(user)) = REQUEST_SESSION_CACHE.try_with(|cache| {
        let cache = cache.borrow();
        cache
            .entry
            .as_ref()
            .filter(|(cached_key, _)| cached_key == &key)
            .map(|(_, user)| user.clone())
    }) {
        return (user, true);
    }

    let user = load().await;
    let _ = REQUEST_SESSION_CACHE.try_with(|cache| {
        cache.borrow_mut().entry = Some((key, user.clone()));
    });
    (user, false)
}

/// Record the query API key that authenticated this request. Tenant middleware
/// calls this after resolution; it is visible only inside the current request.
pub fn set_api_key_grant(grant: ApiKeyGrant) {
    let _ = REQUEST_SESSION_CACHE.try_with(|cache| cache.borrow_mut().api_key = Some(grant));
}

/// The query API key that authenticated this request. Outside a request scope
/// (unit tests, background work) this is always `None`.
pub fn api_key_grant() -> Option<ApiKeyGrant> {
    REQUEST_SESSION_CACHE
        .try_with(|cache| cache.borrow().api_key.clone())
        .ok()
        .flatten()
}

/// Resolve the authenticated user once per HTTP request. A missing task-local
/// scope (for direct unit calls or background work) safely falls back to the
/// database and retains the previous behavior.
pub async fn resolve_session_user(state: &AppState, token: &str) -> Option<SessionUser> {
    let key = state.config_db.session_request_key(token);
    let started = Instant::now();
    let (user, cache_hit) = cached_session(key, || {
        state
            .config_db
            .get_session_user_observed(token, &state.self_metrics)
    })
    .await;
    state
        .self_metrics
        .record_auth_cache("session", if cache_hit { "hit" } else { "miss" });
    if !cache_hit {
        state.self_metrics.record_auth_lookup(
            "session",
            started.elapsed().as_secs_f64() * 1_000.0,
            u64::from(user.is_some()),
            if user.is_some() { "ok" } else { "not_found" },
        );
    }
    user
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn user() -> SessionUser {
        (
            "user-1".into(),
            "admin".into(),
            "Admin".into(),
            "default".into(),
            "admin".into(),
        )
    }

    #[tokio::test]
    async fn three_authorization_consumers_execute_one_backend_lookup_per_request() {
        let baseline_calls = Arc::new(AtomicUsize::new(0));
        for _ in 0..3 {
            let calls = baseline_calls.clone();
            let _ = cached_session("same-session".into(), move || async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Some(user())
            })
            .await;
        }
        assert_eq!(baseline_calls.load(Ordering::SeqCst), 3);

        let optimized_calls = Arc::new(AtomicUsize::new(0));
        scope(async {
            for _ in 0..3 {
                let calls = optimized_calls.clone();
                let (resolved, _) = cached_session("same-session".into(), move || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Some(user())
                })
                .await;
                assert_eq!(resolved, Some(user()));
            }
        })
        .await;
        assert_eq!(optimized_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_new_request_always_revalidates_the_session() {
        let calls = Arc::new(AtomicUsize::new(0));
        let first_calls = calls.clone();
        let first = scope(async move {
            cached_session("same-session".into(), move || async move {
                first_calls.fetch_add(1, Ordering::SeqCst);
                Some(user())
            })
            .await
            .0
        })
        .await;
        assert_eq!(first, Some(user()));

        // Simulate logout, password-version invalidation, role disablement, or
        // replica-visible revocation between requests.
        let second_calls = calls.clone();
        let second = scope(async move {
            cached_session("same-session".into(), move || async move {
                second_calls.fetch_add(1, Ordering::SeqCst);
                None
            })
            .await
            .0
        })
        .await;
        assert!(second.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    fn grant() -> ApiKeyGrant {
        ApiKeyGrant {
            id: "key-1".into(),
            name: "CI".into(),
            tenant_id: "default".into(),
            key_type: "query".into(),
            role: "viewer".into(),
            agent: false,
            signals: Vec::new(),
            rate_limit_per_minute: 0,
            source_cidrs: Vec::new(),
            allowed_origins: Vec::new(),
        }
    }

    #[tokio::test]
    async fn ingest_policy_is_bound_to_the_request_and_both_tenant_identifiers() {
        scope(async {
            set_ingest_policy(IngestPolicy {
                id: "tenant1".into(),
                name: "team".into(),
                enabled: true,
                auth_required: true,
                ingest_auth_required: false,
                disabled_signals: vec!["logs".into()],
            });
            assert!(!ingest_policy("team").unwrap().allows("logs"));
            assert!(ingest_policy("tenant1").unwrap().allows("metrics"));
            assert!(ingest_policy("other").is_none());
        })
        .await;
        scope(async { assert!(ingest_policy("team").is_none()) }).await;
    }

    #[tokio::test]
    async fn api_key_grants_live_only_inside_their_request() {
        assert!(api_key_grant().is_none());
        set_api_key_grant(grant());
        assert!(api_key_grant().is_none(), "no scope, nothing stored");
        scope(async {
            assert!(api_key_grant().is_none());
            set_api_key_grant(grant());
            assert_eq!(api_key_grant(), Some(grant()));
        })
        .await;
        scope(async { assert!(api_key_grant().is_none()) }).await;
    }

    #[tokio::test]
    async fn invalid_sessions_are_reused_only_inside_the_current_request() {
        let calls = Arc::new(AtomicUsize::new(0));
        scope(async {
            for _ in 0..2 {
                let calls = calls.clone();
                let (resolved, _) = cached_session("invalid-session".into(), move || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    None
                })
                .await;
                assert!(resolved.is_none());
            }
        })
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
