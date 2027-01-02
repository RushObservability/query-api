// Use jemalloc as the global allocator: lower, flatter RSS than glibc malloc
// under tokio's multi-thread allocation churn (see Cargo.toml note). Declared per
// binary crate root — the anomaly-engine binary has its own identical decl.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use anyhow::Context;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::IntoResponse;
use axum::{Router, routing::any, routing::delete, routing::get, routing::post, routing::put};
use axum::{
    extract::ConnectInfo, extract::DefaultBodyLimit, extract::Request, middleware::Next,
    response::Response,
};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tower_http::compression::CompressionLayer;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

use rush_api::AppState;
use rush_api::RequestIdentity;
use rush_api::TenantContext;
use rush_api::alert_engine;
use rush_api::anomaly_engine;
use rush_api::buffer_topology;
use rush_api::ch_writer::ChWriter;
use rush_api::config::RushConfig;
use rush_api::cors::{CorsPolicy, parse_web_origin, same_web_origin};
use rush_api::handlers;
use rush_api::monitor_engine;
use rush_api::query_governor::{
    AdmissionError, QUERY_LIMITS_SETTING_KEY, QueryGovernor, QueryGovernorConfig, TimeRangeError,
    ValidatedTimeRange, WorkloadClass,
};
use rush_api::retention_enforcer;
use rush_api::siem_engine;
use rush_api::slo_engine;
use rush_api::spool::{IngestBuffer, Spool};
use rush_api::stats_engine;
use rush_api::usage_accumulator::UsageAccumulator;
use rush_api::usage_tracker;

/// Return the request target that is safe to include in logs and traces.
/// Query strings commonly contain OAuth codes, search text, and other secrets.
fn request_log_path(uri: &Uri) -> &str {
    uri.path()
}

/// Result of resolving request credentials to a tenant.
///
/// `authenticated` is deliberately kept separate from the tenant name: open
/// tenants may still be selected without credentials, while locked tenants must
/// reject that same resolution before the request reaches a handler.
#[derive(Clone, Debug, PartialEq, Eq)]
struct TenantResolution {
    tenant_id: String,
    authenticated: bool,
    credential: CredentialKind,
    api_key: Option<rush_api::clickhouse_config::ApiKeyGrant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CredentialKind {
    Anonymous,
    Session,
    QueryKey,
    IngestKey,
    /// Browser-safe, write-only RUM key (`key_type: "rum"`).
    RumKey,
    InternalSre,
    /// A `rush_`-format key that matched no live key (unknown, deleted, or
    /// for another deployment). Rejected with 401 instead of falling through
    /// to session or anonymous access. Carries only the public 12-char prefix.
    RejectedKey {
        prefix: String,
    },
    /// The key store could not be reached while checking a `rush_` key.
    KeyCheckUnavailable,
    TenantDenied,
    TenantCheckUnavailable,
}

/// Rush API keys look like `rush_qry_…` / `rush_ing_…`. Only these are rejected
/// outright when unknown; other bearer tokens keep the historical fallthrough.
fn looks_like_rush_api_key(key: &str) -> bool {
    key.starts_with("rush_")
}

/// The same 12-character public prefix stored with each key.
fn api_key_public_prefix(key: &str) -> String {
    key.chars().take(12).collect()
}

enum KeyLookup {
    Found(Box<TenantResolution>),
    NotFound,
    Unavailable,
}

impl TenantResolution {
    fn anonymous(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            authenticated: false,
            credential: CredentialKind::Anonymous,
            api_key: None,
        }
    }

    fn session(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            authenticated: true,
            credential: CredentialKind::Session,
            api_key: None,
        }
    }

    fn rejected_key(key: &str) -> Self {
        Self {
            tenant_id: "default".to_string(),
            authenticated: false,
            credential: CredentialKind::RejectedKey {
                prefix: api_key_public_prefix(key),
            },
            api_key: None,
        }
    }

    fn key_check_unavailable() -> Self {
        Self {
            tenant_id: "default".to_string(),
            authenticated: false,
            credential: CredentialKind::KeyCheckUnavailable,
            api_key: None,
        }
    }

    fn tenant_denied(tenant_id: impl Into<String>, unavailable: bool) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            authenticated: false,
            credential: if unavailable {
                CredentialKind::TenantCheckUnavailable
            } else {
                CredentialKind::TenantDenied
            },
            api_key: None,
        }
    }

    fn api_key(grant: rush_api::clickhouse_config::ApiKeyGrant) -> Self {
        let credential = match grant.key_type.as_str() {
            "ingest" => CredentialKind::IngestKey,
            "rum" => CredentialKind::RumKey,
            // Existing pre-QAPI-SEC-04 keys are deliberately query-only. They
            // must be replaced before collectors can ingest again.
            _ => CredentialKind::QueryKey,
        };
        Self {
            tenant_id: grant.tenant_id.clone(),
            authenticated: true,
            credential,
            api_key: Some(grant),
        }
    }
}

/// Middleware that adds security response headers to every response.
async fn security_headers_middleware(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("strict-origin-when-cross-origin"),
    );
    headers.insert(
        header::HeaderName::from_static("permissions-policy"),
        HeaderValue::from_static("geolocation=(), microphone=(), camera=()"),
    );
    headers.insert(
        header::HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
             img-src 'self' data:; font-src 'self'; connect-src 'self'; \
             object-src 'none'; frame-ancestors 'none'; base-uri 'self'",
        ),
    );
    // Keep session, user, audit and query JSON out of the browser's disk cache
    // after logout. Handlers that choose their own policy (exports, SSE) keep it.
    headers
        .entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    resp
}

fn is_state_changing_method(method: &Method) -> bool {
    matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    )
}

fn trust_forwarded_origin_headers(
    production: bool,
    trust_proxy_headers: bool,
    peer_ip: Option<IpAddr>,
    trusted_proxy_cidrs: &[String],
) -> bool {
    !production
        && trust_proxy_headers
        && peer_ip.is_some_and(|ip| {
            !trusted_proxy_cidrs.is_empty()
                && rush_api::api_key_auth::source_allowed(ip, trusted_proxy_cidrs)
        })
}

/// Validate the browser origin for requests authenticated by an ambient
/// browser credential. Production compares only with the canonical public
/// origin. Local development may use an explicit allowlist, or reconstruct a
/// target origin from the direct Host header. Forwarded host/protocol headers
/// are considered only when the direct peer belongs to a configured trusted
/// proxy network.
fn request_origin_allowed(req: &Request, state: &AppState) -> bool {
    let production = rush_api::api_key_auth::production_mode();
    let configured_base_url = std::env::var("RUSH_BASE_URL").ok();
    let canonical_base_url = configured_base_url
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let peer_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|connect| connect.0.ip());
    let trust_forwarded = trust_forwarded_origin_headers(
        production,
        rush_api::api_key_auth::env_flag("RUSH_TRUST_PROXY_HEADERS"),
        peer_ip,
        &state.trusted_proxy_cidrs,
    );

    request_origin_allowed_with_policy(
        req.headers(),
        production,
        canonical_base_url,
        Some(state.cors_policy.as_ref()),
        trust_forwarded,
    )
}

fn request_origin_allowed_with_policy(
    headers: &HeaderMap,
    production: bool,
    canonical_base_url: Option<&str>,
    configured_allowlist: Option<&CorsPolicy>,
    trust_forwarded: bool,
) -> bool {
    let Some(origin) = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    if origin == "null" || origin.is_empty() {
        return false;
    }
    let Some(origin_url) = parse_web_origin(origin) else {
        return false;
    };

    if let Some(raw_base_url) = canonical_base_url {
        let Some(base_url) = parse_web_origin(raw_base_url) else {
            return false;
        };
        if same_web_origin(&origin_url, &base_url) {
            return true;
        }
        if production {
            return false;
        }
    } else if production {
        // Startup validation already rejects this configuration; retain a
        // fail-closed request-time guard in case this helper is reused.
        return false;
    }

    if let Some(policy) = configured_allowlist {
        if !policy.is_empty() {
            return policy.allows(&origin_url);
        }
    }

    let host_header = if trust_forwarded {
        headers
            .get("x-forwarded-host")
            .or_else(|| headers.get(header::HOST))
    } else {
        headers.get(header::HOST)
    };
    let host = host_header
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.contains(','));
    let scheme = if trust_forwarded {
        headers
            .get("x-forwarded-proto")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.contains(',') && matches!(*value, "http" | "https"))
            .unwrap_or("http")
    } else {
        "http"
    };
    let Some(host) = host else { return false };
    let Some(request_url) = parse_web_origin(&format!("{scheme}://{host}")) else {
        return false;
    };

    same_web_origin(&origin_url, &request_url)
}

fn requires_csrf_origin(
    method: &Method,
    path: &str,
    credential: Option<&CredentialKind>,
    session_cookie: bool,
) -> bool {
    if matches!(
        path,
        "/api/v1/kubernetes/gateway/authorize" | "/api/v1/kubernetes/gateway/ready"
    ) {
        // Token introspection is a read even though the gateway uses POST.
        return false;
    }
    if !is_state_changing_method(method) {
        return false;
    }
    // Handlers authenticate by the session cookie whatever credential tenant
    // resolution picked (a key header or a denied tenant path can mask it), so
    // any cookie-bearing mutation gets the Origin check.
    if session_cookie || credential.is_some_and(|kind| *kind == CredentialKind::Session) {
        return true;
    }

    // These mutations establish or use ambient browser credentials before a
    // normal Rush session exists. They therefore need the same Origin policy
    // even though tenant resolution classifies them as anonymous.
    method == Method::POST
        && matches!(
            path,
            "/api/v1/auth/login"
                | "/api/v1/sso/setup-token/exchange"
                | "/api/v1/sso/setup-session/complete"
                | "/api/v1/sso/providers"
        )
}

/// Fix the audited client IP before any layer writes a row. Only
/// `listen::canonical_peer_middleware` runs before this layer.
async fn audit_client_ip_middleware(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let peer = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|connect| connect.0.ip());
    rush_api::audit::pin_client_ip(req.headers_mut(), peer, &state.trusted_proxy_cidrs);
    next.run(req).await
}

// Only the configured public UI origin can supply a sign-in destination.
// Never derive it from Host, proxy headers, or the requested redirect.
fn login_origin_rejection(public_url: Option<&str>) -> Response {
    let origin = public_url
        .and_then(|raw| parse_web_origin(raw.trim()))
        .map(|url| url.origin().ascii_serialization());
    (
        StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({
            "error": {
                "code": "login_origin_mismatch",
                "message": "Open Rush at its configured public address to sign in.",
                "request_id": rush_api::api_error::current_request_id(),
                "public_origin": origin,
            }
        })),
    )
        .into_response()
}

/// SameSite=Lax protects normal cross-site form traffic, while this Origin
/// check covers same-site subdomain attacks and login/setup-session mutations
/// that establish or consume ambient browser credentials.
async fn csrf_protection_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let resolution = req.extensions().get::<TenantResolution>().cloned();
    let path = req.uri().path().to_string();
    if requires_csrf_origin(
        req.method(),
        &path,
        resolution.as_ref().map(|value| &value.credential),
        handlers::auth::extract_session_cookie(req.headers()).is_some(),
    ) && !request_origin_allowed(&req, &state)
    {
        tracing::warn!(
            method = %req.method(),
            path = %path,
            "browser mutation rejected by origin policy"
        );
        state
            .audit
            .log(
                rush_api::audit::AuditEvent::new("security.csrf_rejection", "anonymous")
                    .actor_name("browser request")
                    .tenant(
                        resolution
                            .as_ref()
                            .map(|value| value.tenant_id.as_str())
                            .unwrap_or("default"),
                    )
                    .resource("http_route", path.clone())
                    .outcome("failure")
                    .changes(
                        serde_json::json!({
                            "method": req.method().as_str(),
                            "reason": "origin_not_allowed",
                        })
                        .to_string(),
                    )
                    .description("browser mutation rejected by CSRF origin policy")
                    .context(rush_api::audit::actor_context_from_headers(req.headers())),
            )
            .await;
        if path == "/api/v1/auth/login" {
            return login_origin_rejection(std::env::var("RUSH_BASE_URL").ok().as_deref());
        }
        return (
            axum::http::StatusCode::FORBIDDEN,
            "request origin is not allowed",
        )
            .into_response();
    }
    next.run(req).await
}

/// Middleware that records API RED self-metrics (`rush_http_*`) for every request.
///
/// Labels are bounded: `route` is the templated `MatchedPath` (a finite set of route
/// patterns, NOT the raw URI), `method` is the HTTP method, and `status_class` is the
/// 2xx/3xx/4xx/5xx family. The raw path and tenant_id are deliberately NOT used as labels.
///
/// `/metrics`, health probes, and `/shutdown` are skipped so control-plane
/// traffic doesn't inflate the request counters.
/// Cost on the hot path: one `MatchedPath` clone, atomic counter increments, one histogram
/// observe (bounded linear scan), and a gauge inc/dec — no locks held across `.await`.
async fn http_metrics_middleware(
    State(state): State<AppState>,
    matched: Option<axum::extract::MatchedPath>,
    req: Request,
    next: Next,
) -> Response {
    // Resolve the templated route up-front (finite cardinality). Fall back to "unmatched".
    let route: String = matched
        .as_ref()
        .map(|m| m.as_str().to_string())
        .unwrap_or_else(|| "unmatched".to_string());

    // Skip self-instrumentation for the scrape + health endpoints.
    if matches!(
        route.as_str(),
        "/metrics" | "/healthz" | "/readyz" | "/shutdown"
    ) {
        return next.run(req).await;
    }

    let method = http_method_label(req.method()).to_string();
    let sm = state.self_metrics.clone();

    // In-flight gauge: inc on entry, dec on exit (even on panic-free early returns).
    sm.add_gauge("rush_http_requests_in_flight", &[], 1.0);
    let start = std::time::Instant::now();

    let resp = next.run(req).await;

    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    sm.add_gauge("rush_http_requests_in_flight", &[], -1.0);

    let status = resp.status().as_u16();
    let status_class = match status {
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        _ => "5xx",
    };
    sm.inc_counter(
        "rush_http_requests_total",
        &[
            ("route", route.as_str()),
            ("method", method.as_str()),
            ("status_class", status_class),
        ],
        1,
    );
    sm.observe_histogram(
        "rush_http_request_duration_ms",
        &[("route", route.as_str()), ("method", method.as_str())],
        elapsed_ms,
    );

    sm.observe_histogram(
        "rush_http_response_headers_duration_ms",
        &[("route", route.as_str()), ("method", method.as_str())],
        elapsed_ms,
    );
    resp
}

fn http_method_label(method: &axum::http::Method) -> &'static str {
    match method.as_str() {
        "GET" => "GET",
        "HEAD" => "HEAD",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "CONNECT" => "CONNECT",
        "OPTIONS" => "OPTIONS",
        "TRACE" => "TRACE",
        "PATCH" => "PATCH",
        _ => "OTHER",
    }
}

/// Middleware that resolves the tenant for every request. Methods checked in
/// priority order:
///
/// 1. `Authorization: Bearer <api_key>` — resolves the key to a tenant via
///    the config DB. Secure; the key is the trust boundary.
/// 2. `rush_session` cookie — resolves a session to its user, then uses
///    the user's tenant_id.
/// 3. `X-Rush-Tenant: <tenant_name_or_id>` header OR a `/t/{tenant}/…` URL
///    prefix — selects the tenant by name/id. Query and ingest routes then
///    enforce their independent tenant authentication policies. The
///    URL form lets external tools (e.g. Grafana datasources) carry the tenant
///    in the base URL; the header takes precedence when both are present.
/// 4. Fall back to the `"default"` tenant (backward compatible).
async fn tenant_middleware(State(state): State<AppState>, req: Request, next: Next) -> Response {
    rush_api::request_auth::scope(tenant_middleware_scoped(state, req, next)).await
}

async fn tenant_middleware_scoped(state: AppState, mut req: Request, next: Next) -> Response {
    // ── URL-based tenant: /t/{tenant}/<rest> ──
    // Strip the prefix so downstream routes match unchanged, and carry the
    // extracted tenant through the same path as the X-Rush-Tenant header.
    let mut url_tenant: Option<String> = None;
    if let Some(rest) = req.uri().path().strip_prefix("/t/") {
        if let Some(slash) = rest.find('/') {
            let tenant = rest[..slash].to_string();
            if !tenant.is_empty() {
                let new_path = &rest[slash..]; // begins with '/'
                let query = req
                    .uri()
                    .query()
                    .map(|q| format!("?{q}"))
                    .unwrap_or_default();
                if let Ok(uri) = format!("{new_path}{query}").parse() {
                    *req.uri_mut() = uri;
                    url_tenant = Some(tenant);
                }
            }
        }
    }
    // Agent-specific path forms keep their route intact but still participate
    // in the same tenant resolution and key/tenant equality checks.
    if url_tenant.is_none() {
        url_tenant = explicit_ingest_tenant(req.uri().path());
    }

    // Extract all header values we need before any await point so the
    // &Request (whose Body is not Send) is not held across awaits.
    let auth_header: Option<String> = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());
    let agent_key: Option<String> = req
        .headers()
        .get("dd-api-key")
        .or_else(|| req.headers().get("x-amz-firehose-access-key"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());
    // Header wins over the URL prefix when both are present.
    let rush_tenant: Option<String> = req
        .headers()
        .get("x-rush-tenant")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned())
        .or(url_tenant);
    let session_token: Option<String> = handlers::auth::extract_session_cookie(req.headers());
    // sendBeacon cannot set headers, so the RUM routes also read `?api_key=`.
    let query_key = (auth_header.is_none() && agent_key.is_none())
        .then(|| rum_query_api_key(req.method(), req.uri()))
        .flatten();
    let auth_header = auth_header.or_else(|| query_key.as_ref().map(|key| format!("Bearer {key}")));
    let internal_sre = rush_api::internal_auth::sre_agent_token_matches(req.headers());

    // Probe and scrape credentials are independent of tenants. Never look
    // up a scraper bearer token as a tenant API key.
    let resolution = if matches!(req.uri().path(), "/healthz" | "/readyz" | "/metrics") {
        TenantResolution::anonymous("default")
    } else if internal_sre {
        let Some(tenant) = rush_tenant.as_deref().map(str::trim) else {
            return (
                StatusCode::BAD_REQUEST,
                "x-rush-tenant is required for SRE agent requests",
            )
                .into_response();
        };
        if tenant.is_empty() || tenant.eq_ignore_ascii_case(rush_api::audit::AUDIT_TENANT) {
            return (StatusCode::FORBIDDEN, "invalid SRE agent tenant scope").into_response();
        }
        match state.config_db.tenant_access_checked(tenant).await {
            Ok(Some((true, _))) => {}
            Ok(_) => {
                return (StatusCode::FORBIDDEN, "SRE agent tenant is not enabled").into_response();
            }
            Err(_) => {
                return (StatusCode::SERVICE_UNAVAILABLE, "tenant policy unavailable")
                    .into_response();
            }
        }
        TenantResolution {
            tenant_id: tenant.to_string(),
            authenticated: true,
            credential: CredentialKind::InternalSre,
            api_key: None,
        }
    } else {
        resolve_tenant_from_headers(
            &state,
            auth_header,
            agent_key,
            rush_tenant,
            session_token.clone(),
            ingest_signal_for_route(req.method(), req.uri().path()),
        )
        .await
    };
    let resolution = rum_only_query_key(resolution, query_key.as_deref());
    let mut request_identity = match (&resolution.credential, resolution.api_key.as_ref()) {
        (CredentialKind::Session, _) => {
            // Tenant resolution cached this lookup in the request scope.
            let user = match session_token.as_deref() {
                Some(token) => rush_api::request_auth::resolve_session_user(&state, token).await,
                None => None,
            };
            let (actor_id, actor_name) = user.map(|user| (user.0, user.1)).unwrap_or_default();
            RequestIdentity {
                tenant_id: resolution.tenant_id.clone(),
                authenticated: true,
                actor_id,
                actor_name,
                actor_type: "user".to_string(),
                credential_type: "session".to_string(),
            }
        }
        (CredentialKind::QueryKey, Some(grant)) => RequestIdentity {
            tenant_id: resolution.tenant_id.clone(),
            authenticated: true,
            actor_id: grant.id.clone(),
            actor_name: if grant.name.is_empty() {
                "API key".to_string()
            } else {
                grant.name.clone()
            },
            actor_type: "api_key".to_string(),
            credential_type: "query_key".to_string(),
        },
        (kind @ (CredentialKind::IngestKey | CredentialKind::RumKey), Some(grant)) => {
            RequestIdentity {
                tenant_id: resolution.tenant_id.clone(),
                authenticated: true,
                actor_id: grant.id.clone(),
                actor_name: "API key".to_string(),
                actor_type: "api_key".to_string(),
                credential_type: if *kind == CredentialKind::RumKey {
                    "rum_key"
                } else {
                    "ingest_key"
                }
                .to_string(),
            }
        }
        _ => RequestIdentity {
            tenant_id: resolution.tenant_id.clone(),
            authenticated: false,
            actor_id: String::new(),
            actor_name: String::new(),
            actor_type: "anonymous".to_string(),
            credential_type: "anonymous".to_string(),
        },
    };
    if resolution.credential == CredentialKind::QueryKey {
        if let Some(grant) = resolution.api_key.clone() {
            // Lets principal-aware handlers act as this key (see users::require_principal).
            rush_api::request_auth::set_api_key_grant(grant);
        }
    }
    let notebook_route =
        rush_api::notebook_delegation::route_allowed(req.method(), req.uri().path());
    // The shared SRE token alone must not pick the tenant. Every agent call
    // carries the access query-api issued for the investigating caller, which
    // binds the tenant, principal and role.
    let delegated_sre = resolution.credential == CredentialKind::InternalSre
        && sre_route_needs_delegation(req.method(), req.uri().path());
    if notebook_route || delegated_sre {
        match rush_api::notebook_delegation::authorize(
            &state.config_db,
            req.headers(),
            &resolution.tenant_id,
            notebook_route && req.method() == Method::POST,
        )
        .await
        {
            Ok((principal, identity)) => {
                if !sre_route_allowed_for_role(req.uri().path(), &principal.4) {
                    state
                        .audit
                        .log(
                            rush_api::audit::AuditEvent::for_request(
                                "sre_agent.scope_denied",
                                &identity,
                            )
                            .tenant(resolution.tenant_id.clone())
                            .resource("http_route", req.uri().path())
                            .outcome("failure")
                            .changes(
                                serde_json::json!({ "reason": "role_not_allowed" }).to_string(),
                            )
                            .context(rush_api::audit::actor_context_from_headers(req.headers())),
                        )
                        .await;
                    return (
                        StatusCode::FORBIDDEN,
                        "the investigating user's role does not allow this route",
                    )
                        .into_response();
                }
                rush_api::request_auth::set_notebook_principal(principal);
                request_identity = identity;
            }
            Err(error) => {
                let event = if resolution.credential == CredentialKind::InternalSre {
                    rush_api::audit::AuditEvent::new(
                        if notebook_route {
                            "notebook.delegation_denied"
                        } else {
                            "sre_agent.delegation_denied"
                        },
                        "system",
                    )
                    .actor_name("sre-agent")
                } else {
                    rush_api::audit::AuditEvent::for_request(
                        "notebook.delegation_denied",
                        &request_identity,
                    )
                };
                state
                    .audit
                    .log(
                        event
                            .tenant(resolution.tenant_id.clone())
                            .resource("http_route", req.uri().path())
                            .outcome("failure")
                            .context(rush_api::audit::actor_context_from_headers(req.headers())),
                    )
                    .await;
                return error.into_response();
            }
        }
    }
    req.extensions_mut().insert(TenantContext {
        tenant_id: resolution.tenant_id.clone(),
    });
    req.extensions_mut().insert(request_identity);
    req.extensions_mut().insert(resolution);
    // Background telemetry reads must not renew idle browser sessions.
    // Only the explicit, authenticated /auth/activity endpoint rotates them.
    next.run(req).await
}

fn explicit_ingest_tenant(path: &str) -> Option<String> {
    for prefix in ["/api/v2/logs/t/", "/cloudwatch/firehose/t/"] {
        if let Some(tenant) = path.strip_prefix(prefix) {
            if !tenant.is_empty() && !tenant.contains('/') {
                return Some(tenant.to_string());
            }
        }
    }
    None
}

/// The explicit path tenant when it differs from the resolved tenant and so
/// must be checked against it (by name or id) before the handler runs.
fn explicit_ingest_tenant_mismatch(path: &str, resolved_tenant: &str) -> Option<String> {
    explicit_ingest_tenant(path).filter(|requested| requested != resolved_tenant)
}

/// Routes that must remain reachable before a tenant-authenticated session
/// exists. All other routes are subject to the resolved tenant's
/// `auth_required` policy.
fn allows_unauthenticated_tenant_request(method: &axum::http::Method, path: &str) -> bool {
    if method == axum::http::Method::OPTIONS {
        // CORS preflight never carries credentials. The actual request is still
        // checked when the browser sends it.
        return true;
    }

    let setup_validation_token = path
        .strip_prefix("/api/v1/sso/setup-token/")
        .and_then(|rest| rest.strip_suffix("/validate"));
    let scoped_setup_session = (method == axum::http::Method::GET
        && path == "/api/v1/sso/setup-session")
        || (method == axum::http::Method::POST
            && matches!(
                path,
                "/api/v1/sso/setup-token/exchange"
                    | "/api/v1/sso/setup-session/complete"
                    | "/api/v1/sso/providers"
            ));

    let unauthenticated_kubernetes_endpoint = (method == axum::http::Method::POST
        && matches!(
            path,
            "/api/v1/kubernetes/access-events/ingest"
                | "/api/v1/kubernetes/session-chunks/ingest"
                | "/api/v1/kubernetes/gateway/ready"
                | "/api/v1/kubernetes/gateway/authorize"
                | "/api/v1/kubernetes/gateway/rbac/reconcile"
                | "/api/v1/kubernetes/login/start"
                | "/api/v1/kubernetes/login/token"
                | "/api/v1/kubernetes/access-events/client"
        ))
        || (method == axum::http::Method::GET && path == "/api/v1/kubernetes/gateway/rbac");

    unauthenticated_kubernetes_endpoint
        || matches!(
            path,
            "/healthz"
                | "/readyz"
                | "/metrics"
                | "/api/v1/security/csp-report"
                | "/shutdown"
                | "/api/v1/auth/login"
                | "/api/v1/auth/logout"
                | "/api/v1/sso/status"
                | "/auth/sso/login"
                | "/auth/sso/callback"
                | "/auth/sso/acs"
                | "/auth/sso/metadata"
        )
        || scoped_setup_session
        || setup_validation_token.is_some_and(|token| !token.is_empty() && !token.contains('/'))
}

/// Natural-language parsing can create metered provider cost, so a tenant's
/// open-query policy must never authorize it. An interactive browser session
/// is accepted, as is a query API key an admin granted agent access (its LLM
/// use is bounded by its own per-principal quota). Other keys and anonymous
/// tenant selection are not.
fn should_reject_interactive_llm(
    method: &axum::http::Method,
    path: &str,
    credential: &CredentialKind,
    agent_key: bool,
) -> bool {
    *method == axum::http::Method::POST
        && matches!(path, "/api/v1/parse-query" | "/api/v1/parse-promql")
        && *credential != CredentialKind::Session
        && !(*credential == CredentialKind::QueryKey && agent_key)
}

/// Once shutdown starts, readiness is already false and this gate prevents new
/// application/ingest work from entering while existing requests drain.
async fn shutdown_gate_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if state.shutdown.is_requested()
        && !matches!(
            req.uri().path(),
            "/shutdown" | "/healthz" | "/readyz" | "/metrics"
        )
    {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({
                "status": "draining",
                "error": "query-api is shutting down",
            })),
        )
            .into_response();
    }
    next.run(req).await
}

/// Query endpoints participate in workload admission. Ingestion, health,
/// shutdown, authentication/settings mutations, and the long-lived SRE SSE
/// stream keep their purpose-built policies instead of inheriting a generic
/// query timeout.
fn query_workload_for_request(req: &Request) -> Option<WorkloadClass> {
    let path = req.uri().path();
    if ingest_signal_for_route(req.method(), path).is_some()
        || matches!(path, "/healthz" | "/readyz" | "/metrics" | "/shutdown")
        || matches!(
            path,
            "/api/v1/kubernetes/access-events/ingest"
                | "/api/v1/kubernetes/session-chunks/ingest"
                | "/api/v1/kubernetes/gateway/ready"
        )
        || path == "/api/v1/investigate"
        // Source maps are config uploads of up to 20 MiB, not telemetry
        // queries; the query policy would cap the body at 512 KiB.
        || path == "/api/v1/rum/sourcemaps"
    {
        return None;
    }

    if path.starts_with("/api/v1/exports/") {
        return path.ends_with("/download").then_some(WorkloadClass::Export);
    }
    if path.contains("/export") {
        return Some(WorkloadClass::Export);
    }
    if path.starts_with("/jaeger/")
        || path.starts_with("/api/v1/integrations/")
        || path.starts_with("/api/v1/argocd")
        || path.starts_with("/api/v1/flux")
        || path.starts_with("/api/v1/kubernetes")
    {
        return Some(WorkloadClass::Integration);
    }

    let managed = path.starts_with("/api/v1/query")
        || path.starts_with("/api/v1/explore/")
        || path.starts_with("/api/v1/sessions/") && path.ends_with("/dashboard-draft")
        || path.starts_with("/api/v1/logs")
        || path.starts_with("/api/v1/traces")
        || path.starts_with("/api/v1/profiles")
        || path.starts_with("/api/v1/services")
        || path.starts_with("/api/v1/bubbleup")
        || path.starts_with("/api/v1/suggest")
        || path.starts_with("/api/v1/stats")
        || path == "/api/v1/telemetry-quality"
        || path == "/api/v1/setup/status"
        || path.starts_with("/api/v1/deploys/") && path.ends_with("/health")
        || path == "/api/v1/noise-waste"
        || path.starts_with("/api/v1/rum/")
        || path.starts_with("/prom/api/v1/query")
        || path.starts_with("/prom/api/v1/series")
        || path.starts_with("/prom/api/v1/labels")
        || path.starts_with("/prom/api/v1/label/")
        || path.starts_with("/api/v1/monitors/") && path.ends_with("/preview")
        || path == "/api/v1/monitors/forecast/series"
        || path.starts_with("/api/v1/tenants/") && path.ends_with("/retention-metadata")
        || path == "/api/v1/monitors/autocomplete"
        || path.starts_with("/api/v1/detection/rules/") && path.ends_with("/test")
        || path.starts_with("/api/v1/funnels/")
            && (path.ends_with("/run")
                || path.ends_with("/explain")
                || path.ends_with("/drop-offs")
                || path.ends_with("/traces"))
        || path == "/api/v1/insights"
        || path == "/api/v1/usage"
        || path.starts_with("/api/v1/usage/cardinality/")
        || path.starts_with("/api/v1/anomaly-events/")
            && (path.ends_with("/correlations") || path.ends_with("/evidence"));
    if !managed {
        return None;
    }

    // Workload classes select independent capacity and resource budgets.
    // Public request headers cannot authorize a larger or additional pool:
    // the class follows the credential tenant middleware verified, and the
    // dashboard pool additionally needs a verified source (see
    // `dashboard_source_candidate`).
    //
    // PromQL reads by API keys (Grafana, KEDA) get the integration pool so
    // they cannot starve the UI. Keys an admin granted agent access (the MCP
    // server, assistants) are interactive, as is anonymous access: on an
    // open tenant that is the UI itself, and anonymous callers already get
    // the interactive pool for every other read.
    let integration_client = req
        .extensions()
        .get::<TenantResolution>()
        .is_some_and(|resolution| match resolution.credential {
            CredentialKind::QueryKey => !resolution
                .api_key
                .as_ref()
                .is_some_and(|grant| grant.allows_agent()),
            CredentialKind::IngestKey => true,
            _ => false,
        });
    if path.starts_with("/prom/") && integration_client {
        return Some(WorkloadClass::Integration);
    }
    Some(WorkloadClass::Interactive)
}

/// Names the dashboard or notebook a panel or cell read belongs to, as
/// `dashboard:<id>` or `notebook:<id>`. On its own it grants nothing.
const WORKLOAD_SOURCE_HEADER: &str = "x-rush-workload-source";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkloadSourceKind {
    Dashboard,
    Notebook,
}

#[derive(Debug, PartialEq, Eq)]
struct DashboardSourceLookup<'a> {
    kind: WorkloadSourceKind,
    id: &'a str,
    tenant_id: &'a str,
    user_id: &'a str,
}

/// The read-access check that would move an interactive read into the
/// dashboard pool, or `None` when the request cannot qualify. Only signed-in
/// browser sessions qualify: the source must be a dashboard or notebook that
/// user can read in the request's tenant.
fn dashboard_source_candidate(
    req: &Request,
    class: WorkloadClass,
) -> Option<DashboardSourceLookup<'_>> {
    if class != WorkloadClass::Interactive {
        return None;
    }
    let resolution = req.extensions().get::<TenantResolution>()?;
    if resolution.credential != CredentialKind::Session {
        return None;
    }
    let user_id = req.extensions().get::<RequestIdentity>()?.actor_id.as_str();
    if user_id.is_empty() {
        return None;
    }
    let source = req.headers().get(WORKLOAD_SOURCE_HEADER)?.to_str().ok()?;
    let (kind, id) = source.split_once(':')?;
    let kind = match kind {
        "dashboard" => WorkloadSourceKind::Dashboard,
        "notebook" => WorkloadSourceKind::Notebook,
        _ => return None,
    };
    let valid_id = (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    valid_id.then_some(DashboardSourceLookup {
        kind,
        id,
        tenant_id: &resolution.tenant_id,
        user_id,
    })
}

impl DashboardSourceLookup<'_> {
    fn cache_key(&self) -> String {
        format!(
            "{:?}\n{}\n{}\n{}",
            self.kind, self.id, self.tenant_id, self.user_id
        )
    }
}

async fn dashboard_source_readable(
    config_db: &rush_api::clickhouse_config::ConfigDb,
    lookup: DashboardSourceLookup<'_>,
) -> anyhow::Result<bool> {
    match lookup.kind {
        WorkloadSourceKind::Dashboard => {
            config_db
                .dashboard_readable(lookup.id, lookup.tenant_id, lookup.user_id)
                .await
        }
        WorkloadSourceKind::Notebook => {
            config_db
                .notebook_readable(lookup.id, lookup.tenant_id, lookup.user_id)
                .await
        }
    }
}

/// What a dashboard source check found. `Unknown` means the lookup failed or
/// didn't answer in time; `Busy` means it was still waiting for a check slot
/// when the read stopped waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SourceAccess {
    Readable,
    NotReadable,
    Unknown,
    Busy,
}

impl SourceAccess {
    fn label(self) -> &'static str {
        match self {
            SourceAccess::Readable => "readable",
            SourceAccess::NotReadable => "not_readable",
            SourceAccess::Unknown => "unknown",
            SourceAccess::Busy => "busy",
        }
    }
}

/// One source check, shared by every read that names the same source while
/// it runs and, when it finds the source readable, for `ttl` after. The
/// lookup runs in its own task, so it finishes, and its answer is cached,
/// even when every read waiting on it has given up.
struct SharedSourceCheck {
    id: u64,
    started: std::time::Instant,
    answer: futures_util::future::Shared<futures_util::future::BoxFuture<'static, SourceAccess>>,
    /// Set once the lookup holds a check slot.
    lookup_started: Arc<std::sync::atomic::AtomicBool>,
}

/// The source check runs before admission, so no workload pool bounds it.
/// Concurrent reads naming the same source share one lookup (a dashboard's
/// panels load together), at most `in_flight` lookups run at once, each for
/// at most `lookup_timeout`, and a read waits at most `wait` for its answer.
/// Only readable results are cached, for `ttl` per replica: a revoked share
/// keeps the dashboard pool at most that long (each handler still checks data
/// access), and made-up ids never stay in the cache.
struct DashboardSourceChecks {
    checks: dashmap::DashMap<String, Arc<SharedSourceCheck>>,
    in_flight: tokio::sync::Semaphore,
    next_id: std::sync::atomic::AtomicU64,
    capacity: usize,
    ttl: Duration,
    wait: Duration,
    lookup_timeout: Duration,
    /// When the last lookup failed. A failure logs when none is recorded or
    /// the last one is older than `quiet`; a success after `quiet` without
    /// failures logs the recovery.
    last_failure: std::sync::Mutex<Option<std::time::Instant>>,
    quiet: Duration,
}

impl DashboardSourceChecks {
    fn new(in_flight: usize, capacity: usize, ttl: Duration, wait: Duration) -> Self {
        Self {
            checks: dashmap::DashMap::new(),
            in_flight: tokio::sync::Semaphore::new(in_flight),
            next_id: std::sync::atomic::AtomicU64::new(0),
            capacity,
            ttl,
            wait,
            lookup_timeout: Duration::from_secs(10),
            last_failure: std::sync::Mutex::new(None),
            quiet: Duration::from_secs(60),
        }
    }

    /// Records a failure; returns whether it started a new outage (and logged).
    fn note_failure(&self, reason: &dyn std::fmt::Display) -> bool {
        let mut last = self
            .last_failure
            .lock()
            .expect("source check log state poisoned");
        let new_outage = last.is_none_or(|failed| failed.elapsed() >= self.quiet);
        if new_outage {
            tracing::warn!(%reason, "dashboard workload source checks are failing; affected reads get a retryable error or run as interactive");
        }
        *last = Some(std::time::Instant::now());
        new_outage
    }

    fn note_success(&self) {
        let mut last = self
            .last_failure
            .lock()
            .expect("source check log state poisoned");
        if last.is_some_and(|failed| failed.elapsed() >= self.quiet) {
            tracing::info!("dashboard workload source checks recovered");
            *last = None;
        }
    }

    async fn run_lookup(
        &self,
        lookup_started: &std::sync::atomic::AtomicBool,
        check: impl std::future::Future<Output = anyhow::Result<bool>>,
    ) -> SourceAccess {
        let Ok(_permit) = self.in_flight.acquire().await else {
            return SourceAccess::Unknown;
        };
        lookup_started.store(true, std::sync::atomic::Ordering::SeqCst);
        match tokio::time::timeout(self.lookup_timeout, check).await {
            Ok(Ok(readable)) => {
                self.note_success();
                if readable {
                    SourceAccess::Readable
                } else {
                    SourceAccess::NotReadable
                }
            }
            Ok(Err(error)) => {
                self.note_failure(&error);
                SourceAccess::Unknown
            }
            Err(_) => {
                self.note_failure(&"lookup timed out");
                SourceAccess::Unknown
            }
        }
    }

    fn start_check(
        self: &Arc<Self>,
        key: String,
        now: std::time::Instant,
        check: impl std::future::Future<Output = anyhow::Result<bool>> + Send + 'static,
    ) -> Arc<SharedSourceCheck> {
        use futures_util::FutureExt;
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let lookup_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task = tokio::spawn({
            let checks = self.clone();
            let lookup_started = lookup_started.clone();
            async move {
                let access = checks.run_lookup(&lookup_started, check).await;
                // Only readable answers stay; the next read checks again.
                if access != SourceAccess::Readable {
                    checks.checks.remove_if(&key, |_, current| current.id == id);
                }
                access
            }
        });
        let answer = async move { task.await.unwrap_or(SourceAccess::Unknown) }
            .boxed()
            .shared();
        Arc::new(SharedSourceCheck {
            id,
            started: now,
            answer,
            lookup_started,
        })
    }

    /// Makes room for one more entry: drops expired entries, then the oldest
    /// tenth, rather than the whole cache.
    fn make_room(&self, now: std::time::Instant) {
        self.checks
            .retain(|_, entry| now.duration_since(entry.started) < self.ttl);
        if self.checks.len() < self.capacity {
            return;
        }
        let mut by_age: Vec<_> = self
            .checks
            .iter()
            .map(|entry| (entry.started, entry.key().clone()))
            .collect();
        by_age.sort_unstable_by_key(|(started, _)| *started);
        for (_, key) in by_age.into_iter().take(self.capacity / 10 + 1) {
            self.checks.remove(&key);
        }
    }

    /// `check` runs only when this read starts the shared lookup.
    async fn access(
        self: &Arc<Self>,
        key: String,
        check: impl std::future::Future<Output = anyhow::Result<bool>> + Send + 'static,
    ) -> SourceAccess {
        let now = std::time::Instant::now();
        if !self.checks.contains_key(&key) && self.checks.len() >= self.capacity {
            self.make_room(now);
        }
        let mut check = Some(check);
        let entry = {
            let mut slot = self.checks.entry(key.clone()).or_insert_with(|| {
                self.start_check(key.clone(), now, check.take().expect("check unused"))
            });
            if now.duration_since(slot.started) >= self.ttl
                && let Some(check) = check.take()
            {
                *slot = self.start_check(key.clone(), now, check);
            }
            slot.clone()
        };
        match tokio::time::timeout(self.wait, entry.answer.clone()).await {
            Ok(access) => access,
            // The lookup keeps running and later reads get its answer.
            Err(_)
                if entry
                    .lookup_started
                    .load(std::sync::atomic::Ordering::SeqCst) =>
            {
                self.note_failure(&"lookup did not answer in time");
                SourceAccess::Unknown
            }
            Err(_) => SourceAccess::Busy,
        }
    }
}

static DASHBOARD_SOURCE_CHECKS: std::sync::LazyLock<Arc<DashboardSourceChecks>> =
    std::sync::LazyLock::new(|| {
        Arc::new(DashboardSourceChecks::new(
            8,
            4_096,
            Duration::from_secs(30),
            Duration::from_secs(2),
        ))
    });

/// Marks a read that named a dashboard or notebook whose access check
/// couldn't finish. It runs as interactive; if its range fits only the
/// dashboard window, it gets a retryable 503 instead of a 400.
#[derive(Clone, Copy)]
struct UnverifiedDashboardSource {
    /// The dashboard window when the read was classified; a longer range
    /// gets the 400 because retrying can't help it.
    dashboard_max_secs: u64,
}

/// Moves an interactive read into the dashboard pool when its named source
/// is readable. Takes the extracted lookup, not the request: the request body
/// is not `Sync`, so a borrow of it cannot be held across the check.
/// Returns the class and, when the read named a source, what its check found.
async fn dashboard_upgrade<'a, Fut>(
    class: WorkloadClass,
    lookup: Option<DashboardSourceLookup<'a>>,
    checks: &Arc<DashboardSourceChecks>,
    check: impl FnOnce(DashboardSourceLookup<'a>) -> Fut,
) -> (WorkloadClass, Option<SourceAccess>)
where
    Fut: std::future::Future<Output = anyhow::Result<bool>> + Send + 'static,
{
    let Some(lookup) = lookup else {
        return (class, None);
    };
    let key = lookup.cache_key();
    let access = checks.access(key, check(lookup)).await;
    let class = if access == SourceAccess::Readable {
        WorkloadClass::Dashboard
    } else {
        class
    };
    (class, Some(access))
}

fn time_range_error_response(error: TimeRangeError) -> Response {
    let (code, message) = match error {
        TimeRangeError::Malformed => (
            "invalid_time_range",
            "time range must contain valid RFC3339 timestamps or Unix seconds",
        ),
        TimeRangeError::Reversed => (
            "reversed_time_range",
            "time range start must be before or equal to its end",
        ),
        TimeRangeError::TooLarge { .. } => (
            "time_range_too_large",
            "time range exceeds the configured workload limit",
        ),
    };
    rush_api::api_error::ApiError::public(axum::http::StatusCode::BAD_REQUEST, code, message)
        .into_response()
}

fn dashboard_source_unverified_response() -> Response {
    let mut response = rush_api::api_error::ApiError::public(
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "dashboard_source_check_unavailable",
        "dashboard access could not be confirmed in time; retry shortly",
    )
    .into_response();
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

fn validate_range_pair(from: &str, to: &str, max_seconds: u64) -> Result<(), RangeRejection> {
    ValidatedTimeRange::parse(from, to, max_seconds)
        .map(|_| ())
        .map_err(RangeRejection::Range)
}

/// Why a query's time range or body was rejected before dispatch.
#[derive(Debug)]
enum RangeRejection {
    Range(TimeRangeError),
    BodyTooLarge,
}

impl IntoResponse for RangeRejection {
    fn into_response(self) -> Response {
        match self {
            RangeRejection::Range(error) => time_range_error_response(error),
            RangeRejection::BodyTooLarge => rush_api::api_error::ApiError::public(
                axum::http::StatusCode::PAYLOAD_TOO_LARGE,
                "query_body_too_large",
                "query request body exceeds the configured limit",
            )
            .into_response(),
        }
    }
}

#[derive(serde::Deserialize)]
struct RequestTimeRangeEnvelope<'a> {
    #[serde(borrow)]
    time_range: Option<RequestTimeRange<'a>>,
}

#[derive(serde::Deserialize)]
struct RequestTimeRange<'a> {
    #[serde(borrow)]
    from: Option<&'a str>,
    #[serde(borrow)]
    to: Option<&'a str>,
}

fn json_time_range(
    value: RequestTimeRangeEnvelope<'_>,
) -> Result<Option<(&str, &str)>, TimeRangeError> {
    let Some(range) = value.time_range else {
        return Ok(None);
    };
    Ok(Some((
        range.from.ok_or(TimeRangeError::Malformed)?,
        range.to.ok_or(TimeRangeError::Malformed)?,
    )))
}

async fn check_request_time_range(
    req: &mut Request,
    max_seconds: u64,
) -> Result<(), RangeRejection> {
    if let Some(query) = req.uri().query() {
        let values = url::form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect::<std::collections::HashMap<_, _>>();
        let from_to_present = values.contains_key("from") || values.contains_key("to");
        let start_end_present = values.contains_key("start") || values.contains_key("end");
        let pair = if from_to_present {
            Some(
                values
                    .get("from")
                    .zip(values.get("to"))
                    .ok_or(RangeRejection::Range(TimeRangeError::Malformed))?,
            )
        } else if start_end_present {
            Some(
                values
                    .get("start")
                    .zip(values.get("end"))
                    .ok_or(RangeRejection::Range(TimeRangeError::Malformed))?,
            )
        } else {
            None
        };
        if let Some((from, to)) = pair {
            if req.uri().path().starts_with("/jaeger/") {
                // Jaeger sends start/end as Unix microseconds.
                let secs = |value: &str| {
                    value
                        .parse::<i64>()
                        .map(|micros| (micros as f64 / 1_000_000.0).to_string())
                        .map_err(|_| RangeRejection::Range(TimeRangeError::Malformed))
                };
                validate_range_pair(&secs(from)?, &secs(to)?, max_seconds)?;
            } else {
                validate_range_pair(from, to, max_seconds)?;
            }
        }
    }

    if matches!(*req.method(), Method::POST | Method::PUT) {
        const MAX_QUERY_BODY_BYTES: usize = 512 * 1024;
        let body = std::mem::replace(req.body_mut(), axum::body::Body::empty());
        let bytes = match axum::body::to_bytes(body, MAX_QUERY_BODY_BYTES).await {
            Ok(bytes) => bytes,
            Err(_) => return Err(RangeRejection::BodyTooLarge),
        };
        let is_form = req
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| {
                value
                    .trim()
                    .eq_ignore_ascii_case("application/x-www-form-urlencoded")
            });
        let validation = if is_form {
            let mut start = None;
            let mut end = None;
            for (key, value) in url::form_urlencoded::parse(&bytes) {
                let field = match key.as_ref() {
                    "start" => &mut start,
                    "end" => &mut end,
                    _ => continue,
                };
                if field.replace(value).is_some() {
                    return Err(RangeRejection::Range(TimeRangeError::Malformed));
                }
            }
            if start.is_some() || end.is_some() {
                let from = start.ok_or(RangeRejection::Range(TimeRangeError::Malformed))?;
                let to = end.ok_or(RangeRejection::Range(TimeRangeError::Malformed))?;
                validate_range_pair(&from, &to, max_seconds)?;
            }
            None
        } else if bytes.is_empty() {
            None
        } else {
            match serde_json::from_slice::<RequestTimeRangeEnvelope<'_>>(&bytes) {
                Ok(value) => json_time_range(value).map_err(RangeRejection::Range)?,
                // Invalid JSON is still left to the downstream extractor, as
                // before. A valid document with the wrong time_range shape is
                // a stable workload-policy error here.
                Err(error) if error.is_data() => {
                    return Err(RangeRejection::Range(TimeRangeError::Malformed));
                }
                Err(_) => None,
            }
        };
        if let Some((from, to)) = validation {
            validate_range_pair(from, to, max_seconds)?;
        }
        *req.body_mut() = axum::body::Body::from(bytes);
    }
    Ok(())
}

#[cfg(test)]
async fn validate_request_time_range(req: &mut Request, max_seconds: u64) -> Result<(), Response> {
    check_request_time_range(req, max_seconds)
        .await
        .map_err(IntoResponse::into_response)
}

fn admission_error_response(error: AdmissionError) -> Response {
    let retry_after = error.retry_after_secs();
    let (status, code, message) = match error {
        AdmissionError::TenantBusy { .. } => (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            "tenant_query_capacity_exhausted",
            "tenant query capacity is busy; retry shortly",
        ),
        AdmissionError::GlobalBusy { .. } => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "query_capacity_exhausted",
            "query capacity is busy; retry shortly",
        ),
    };
    let mut response = rush_api::api_error::ApiError::public(status, code, message).into_response();
    if let Ok(value) = HeaderValue::from_str(&retry_after.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

async fn query_policy_middleware(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    run_query_policy(
        &state.query_governor,
        &state.self_metrics,
        &DASHBOARD_SOURCE_CHECKS,
        req,
        |lookup| {
            let (kind, id, tenant_id, user_id) = (
                lookup.kind,
                lookup.id.to_owned(),
                lookup.tenant_id.to_owned(),
                lookup.user_id.to_owned(),
            );
            let config_db = state.config_db.clone();
            async move {
                dashboard_source_readable(
                    &config_db,
                    DashboardSourceLookup {
                        kind,
                        id: &id,
                        tenant_id: &tenant_id,
                        user_id: &user_id,
                    },
                )
                .await
            }
        },
        |req| next.run(req),
    )
    .await
}

/// Classify, admit and run one query request. Split from the middleware so
/// tests can drive it with their own governor, source check and handler.
async fn run_query_policy<C, CFut, F, Fut>(
    governor: &QueryGovernor,
    metrics: &rush_api::self_metrics::SelfMetrics,
    checks: &Arc<DashboardSourceChecks>,
    req: Request,
    check: C,
    next: F,
) -> Response
where
    C: FnOnce(DashboardSourceLookup<'_>) -> CFut,
    CFut: std::future::Future<Output = anyhow::Result<bool>> + Send + 'static,
    F: FnOnce(Request) -> Fut,
    Fut: std::future::Future<Output = Response>,
{
    let Some(class) = query_workload_for_request(&req) else {
        return next(req).await;
    };
    let lookup = dashboard_source_candidate(&req, class);
    let (class, access) = dashboard_upgrade(class, lookup, checks, check).await;
    if let Some(access) = access {
        metrics.inc_counter(
            "rush_dashboard_source_checks_total",
            &[("result", access.label())],
            1,
        );
    }
    let unverified = matches!(access, Some(SourceAccess::Unknown | SourceAccess::Busy));
    let mut req = req;
    if unverified {
        req.extensions_mut().insert(UnverifiedDashboardSource {
            dashboard_max_secs: governor.config().dashboard.max_time_range_secs,
        });
    }
    let tenant = req
        .extensions()
        .get::<TenantContext>()
        .map(|context| context.tenant_id.clone())
        .unwrap_or_else(|| "default".to_string());
    let guard = match governor.admit(class, &tenant).await {
        Ok(guard) => guard,
        Err(error) => return admission_error_response(error),
    };
    execute_admitted_query(guard, metrics, class, req, next).await
}

async fn execute_admitted_query<F, Fut>(
    guard: rush_api::query_governor::QueryAdmissionGuard,
    metrics: &rush_api::self_metrics::SelfMetrics,
    class: WorkloadClass,
    mut req: Request,
    next: F,
) -> Response
where
    F: FnOnce(Request) -> Fut,
    Fut: std::future::Future<Output = Response>,
{
    let budget = guard.budget().clone();
    req.extensions_mut().insert(class);
    // Body collection holds the same admission permits as execution, so it
    // must be inside the deadline too. Keep one deadline through streaming.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(budget.request_timeout_secs);
    let label = class.label();
    let result = rush_api::query_governor::with_budget(
        budget.clone(),
        tokio::time::timeout_at(deadline, async {
            match check_request_time_range(&mut req, budget.max_time_range_secs).await {
                Ok(()) => (next(req).await, "completed"),
                // Fits the dashboard window, so a retry once the access check
                // answers can succeed.
                Err(RangeRejection::Range(TimeRangeError::TooLarge { seconds, .. }))
                    if req
                        .extensions()
                        .get::<UnverifiedDashboardSource>()
                        .is_some_and(|source| seconds <= source.dashboard_max_secs) =>
                {
                    (dashboard_source_unverified_response(), "source_unverified")
                }
                Err(rejection) => (rejection.into_response(), "completed"),
            }
        }),
    )
    .await;
    match result {
        Ok((response, outcome)) => {
            let outcome = if class == WorkloadClass::Export && outcome == "completed" {
                "response_ready"
            } else {
                outcome
            };
            metrics.inc_counter(
                "rush_query_requests_total",
                &[("workload", label), ("outcome", outcome)],
                1,
            );
            if class == WorkloadClass::Export {
                rush_api::query_governor::retain_admission_until_body_deadline(
                    response, guard, deadline,
                )
            } else {
                drop(guard);
                response
            }
        }
        Err(_) => {
            drop(guard);
            metrics.inc_counter(
                "rush_query_requests_total",
                &[("workload", label), ("outcome", "timeout")],
                1,
            );
            rush_api::api_error::ApiError::public(
                axum::http::StatusCode::GATEWAY_TIMEOUT,
                "query_timeout",
                "query exceeded its configured workload time budget",
            )
            .into_response()
        }
    }
}

// Match the router's template, never a user-controlled path prefix. Only these
// POSTs are read operations. New routes are private until explicitly reviewed.
fn guest_read_route(method: &Method, route: &str) -> bool {
    let Some(path) = route.strip_prefix("/api/v1/") else {
        return matches!(*method, Method::GET | Method::POST)
            && matches!(
                route,
                "/prom/api/v1/query"
                    | "/prom/api/v1/query_range"
                    | "/prom/api/v1/series"
                    | "/prom/api/v1/labels"
                    | "/prom/api/v1/label/{name}/values"
            );
    };
    match *method {
        Method::GET => matches!(
            path,
            "features"
                | "dashboards"
                | "dashboards/{id}"
                | "monitors"
                | "monitors/{id}"
                | "monitors/{id}/events"
                | "monitors/{id}/preview"
                | "anomaly-rules"
                | "anomaly-rules/{id}"
                | "anomaly-events"
                | "anomaly-events/{event_id}"
                | "anomaly-events/{event_id}/correlations"
                | "slos"
                | "slos/{id}"
                | "slos/{id}/events"
                | "notebooks"
                | "notebooks/{id}"
                | "deploys"
                | "traces/{trace_id}"
                | "settings/log-views"
                | "suggest/{field}"
                | "query/schema"
                | "services"
                | "services/graph"
                | "services/signals"
                | "services/overview"
                | "services/time-breakdown"
                | "services/tag-breakdown"
                | "services/time-breakdown/timeseries"
                | "services/latency-histogram"
                | "services/endpoints"
                | "services/errors"
                | "funnels"
                | "profiles"
                | "profiles/series"
                | "rum/apps"
                | "telemetry-quality"
                | "noise-waste"
        ),
        Method::POST => matches!(
            path,
            "explore/search"
                | "anomaly-events/{event_id}/evidence"
                | "query"
                | "query/execute"
                | "query/count"
                | "query/group"
                | "query/timeseries"
                | "query/metric-previews"
                | "query/scatter"
                | "bubbleup"
                | "logs"
                | "logs/suggest"
                | "logs/detail"
                | "logs/context"
                | "logs/count"
                | "logs/histogram"
                | "logs/group"
                | "logs/patterns"
                | "rum/query"
        ),
        _ => false,
    }
}

fn should_reject_for_tenant_auth(
    method: &axum::http::Method,
    path: &str,
    auth_required: bool,
    authenticated: bool,
) -> bool {
    auth_required && !authenticated && !allows_unauthenticated_tenant_request(method, path)
}

fn ingest_signal_for_route(method: &axum::http::Method, path: &str) -> Option<&'static str> {
    if *method == axum::http::Method::OPTIONS {
        return None;
    }
    if is_explain_collector_route(method, path) {
        return Some("collector");
    }
    if path == "/v1development/profiles" {
        return Some("profiles");
    }
    if matches!(
        path,
        "/v1/logs" | "/api/v1/ingest/logs" | "/datadog/v1/input" | "/api/v2/logs"
    ) || path.starts_with("/api/v2/logs/t/")
        || path.starts_with("/cloudwatch/firehose/t/")
    {
        return Some("logs");
    }
    if matches!(
        path,
        "/v1/traces" | "/datadog/api/v0.2/traces" | "/datadog/v0.3/traces" | "/datadog/v0.4/traces"
    ) {
        return Some("traces");
    }
    if matches!(
        path,
        "/v1/metrics"
            | "/prom/api/v1/write"
            | "/datadog/api/v1/series"
            | "/datadog/api/v2/series"
            | "/datadog/api/v1/check_run"
    ) {
        return Some("metrics");
    }
    if matches!(path, "/api/v1/rum/ingest" | "/api/v1/rum/replay/ingest")
        || is_rum_config_read(method, path)
    {
        return Some("rum");
    }
    if matches!(
        path,
        "/datadog/api/v0.6/stats"
            | "/datadog/api/v0.2/stats"
            | "/datadog/api/v1/validate"
            | "/datadog/api/v1/metadata"
            | "/datadog/api/v2/host_metadata"
            | "/datadog/api/v2/events"
            | "/datadog/api/v1/collector"
            | "/datadog/intake/"
            | "/datadog/intake"
    ) {
        // Agent handshake/metadata routes do not ingest a telemetry signal,
        // but are part of the authenticated ingest surface.
        return Some("control");
    }
    None
}

/// `GET /api/v1/rum/config/{app}`: SDK remote config, under ingest-route auth.
fn is_rum_config_read(method: &axum::http::Method, path: &str) -> bool {
    *method == axum::http::Method::GET
        && path
            .strip_prefix("/api/v1/rum/config/")
            .is_some_and(|app| !app.is_empty() && !app.contains('/'))
}

/// `?api_key=` on the RUM routes only (ingest, replay ingest, config read).
fn rum_query_api_key(method: &Method, uri: &Uri) -> Option<String> {
    if ingest_signal_for_route(method, uri.path()) != Some("rum") {
        return None;
    }
    url::form_urlencoded::parse(uri.query()?.as_bytes())
        .find(|(name, _)| name == "api_key")
        .map(|(_, value)| value.into_owned())
        .filter(|key| !key.is_empty())
}

/// Only RUM keys may travel in a URL. Any other key sent that way is
/// rejected like an unknown key, never used.
fn rum_only_query_key(resolution: TenantResolution, query_key: Option<&str>) -> TenantResolution {
    match (query_key, &resolution.api_key) {
        (Some(key), Some(grant)) if grant.key_type != "rum" => TenantResolution::rejected_key(key),
        _ => resolution,
    }
}

/// RUM keys are browser-safe: no ingest route but the RUM ones accepts them.
fn rum_key_route_denial(credential: &CredentialKind, signal: Option<&str>) -> Option<&'static str> {
    (*credential == CredentialKind::RumKey && signal != Some("rum"))
        .then_some("rum_key_route_not_allowed")
}

/// A key with allowed origins needs a browser `Origin` with the same scheme,
/// host and port as one of them.
fn key_origin_allowed(allowed: &[String], origin: Option<&HeaderValue>) -> bool {
    if allowed.is_empty() {
        return true;
    }
    let Some(origin) = origin
        .and_then(|value| value.to_str().ok())
        .and_then(rush_api::cors::parse_web_origin)
    else {
        return false;
    };
    allowed
        .iter()
        .filter_map(|allowed| rush_api::cors::parse_web_origin(allowed))
        .any(|allowed| rush_api::cors::same_web_origin(&allowed, &origin))
}

fn is_explain_collector_route(method: &axum::http::Method, path: &str) -> bool {
    if *method == axum::http::Method::GET {
        return matches!(
            path,
            "/api/v1/integrations/postgres/explain/poll"
                | "/api/v1/integrations/mysql/explain/poll"
        );
    }
    if *method != axum::http::Method::POST {
        return false;
    }

    [
        "/api/v1/integrations/postgres/explain/",
        "/api/v1/integrations/mysql/explain/",
    ]
    .iter()
    .any(|prefix| {
        path.strip_prefix(prefix)
            .and_then(|rest| rest.strip_suffix("/result"))
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    })
}

fn effective_route_ingest_auth_required(
    signal: Option<&str>,
    stored_ingest_auth_required: bool,
    default_compatibility: bool,
) -> bool {
    signal == Some("collector") || (stored_ingest_auth_required && !default_compatibility)
}

fn ingest_source_for_route(path: &str) -> &'static str {
    if path == "/prom/api/v1/write" {
        "prometheus"
    } else if path.starts_with("/datadog/") || path.starts_with("/api/v2/logs") {
        "datadog"
    } else if path.starts_with("/cloudwatch/firehose/") {
        "cloudwatch"
    } else if path.starts_with("/api/v1/rum/") {
        "rum"
    } else if matches!(
        path,
        "/v1/logs"
            | "/v1/traces"
            | "/v1/metrics"
            | "/v1development/profiles"
            | "/api/v1/ingest/logs"
    ) {
        "otlp"
    } else {
        "other"
    }
}

/// Reject a declared oversized ingest body before axum buffers it for a `Bytes`
/// extractor. `DefaultBodyLimit` below independently enforces the same ceiling
/// for chunked bodies whose final size is not known from Content-Length.
async fn ingest_content_length_limit_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    if ingest_signal_for_route(req.method(), path).is_some()
        && let Some(length) = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok())
        && length > state.ingest_limits.max_compressed_bytes
    {
        state
            .ingest_limits
            .record_rejection(ingest_source_for_route(path), "compressed_bytes");
        return (
            axum::http::StatusCode::PAYLOAD_TOO_LARGE,
            "compressed ingest payload exceeds configured limit",
        )
            .into_response();
    }
    next.run(req).await
}

/// Seconds an ingest client should wait after a 429/503 that carries no more
/// specific hint. Twice the OTel exporters' 5s initial backoff, so a whole
/// fleet of collectors backs off past the first retry wave.
const INGEST_RETRY_AFTER_SECS: u64 = 10;

/// OTel exporters honour `Retry-After` on 429/503, so every ingest overload
/// response gets one unless the rejecting layer already set a better value.
async fn ingest_retry_after_middleware(req: Request, next: Next) -> Response {
    let is_ingest = ingest_signal_for_route(req.method(), req.uri().path()).is_some()
        || req.uri().path() == "/api/v1/frontend/telemetry";
    let mut resp = next.run(req).await;
    if is_ingest {
        add_default_retry_after(&mut resp);
    }
    resp
}

fn add_default_retry_after(resp: &mut Response) {
    if matches!(
        resp.status(),
        axum::http::StatusCode::TOO_MANY_REQUESTS | axum::http::StatusCode::SERVICE_UNAVAILABLE
    ) && !resp.headers().contains_key(header::RETRY_AFTER)
    {
        resp.headers_mut().insert(
            header::RETRY_AFTER,
            HeaderValue::from(INGEST_RETRY_AFTER_SECS),
        );
    }
}

fn should_reject_frontend_telemetry(
    method: &Method,
    path: &str,
    credential: &CredentialKind,
) -> bool {
    method == Method::POST
        && path == "/api/v1/frontend/telemetry"
        && *credential != CredentialKind::Session
}

fn credential_route_denial(
    credential: &CredentialKind,
    ingest_route: bool,
    ingest_auth_required: bool,
) -> Option<&'static str> {
    if ingest_route {
        match credential {
            CredentialKind::IngestKey | CredentialKind::RumKey => None,
            CredentialKind::Anonymous if !ingest_auth_required => None,
            _ => Some("ingest_key_required"),
        }
    } else if matches!(
        credential,
        CredentialKind::IngestKey | CredentialKind::RumKey
    ) {
        Some("query_not_allowed")
    } else {
        None
    }
}

/// SRE agent routes that need the investigating caller's delegated access.
/// Only the LLM readiness probe, which reads no tenant data, goes without.
fn sre_route_needs_delegation(method: &Method, path: &str) -> bool {
    !(method == Method::GET && path == "/api/v1/internal/sre/llm/ready")
}

/// Mirrors the scopes `sre_proxy` grants by role: cluster access is admin-only.
fn sre_route_allowed_for_role(path: &str, role: &str) -> bool {
    path != "/api/v1/internal/kubernetes-access-events" || role == "admin"
}

fn internal_sre_route_allowed(method: &Method, path: &str) -> bool {
    if rush_api::notebook_delegation::route_allowed(method, path) {
        return true;
    }
    match *method {
        Method::POST => {
            matches!(
                path,
                "/api/v1/query"
                    | "/api/v1/query/execute"
                    | "/api/v1/query/count"
                    | "/api/v1/query/group"
                    | "/api/v1/query/timeseries"
                    | "/api/v1/logs"
                    | "/api/v1/logs/count"
                    | "/api/v1/logs/histogram"
                    | "/api/v1/logs/group"
                    | "/api/v1/internal/sre/context"
                    | "/api/v1/internal/sre/llm/chat"
                    | "/api/v1/internal/sre/sessions"
                    | "/api/v1/internal/repository-access-audit"
            ) || path.starts_with("/api/v1/internal/sre/sessions/") && path.ends_with("/turns")
        }
        Method::GET => {
            path == "/api/v1/services"
                || path == "/api/v1/profiles"
                || path == "/api/v1/services/graph"
                || path.starts_with("/api/v1/traces/")
                || path.starts_with("/prom/api/v1/query")
                || path.starts_with("/prom/api/v1/labels")
                || path.starts_with("/prom/api/v1/label/")
                || path.starts_with("/api/v1/internal/sre/sessions")
                || path == "/api/v1/internal/sre/llm/ready"
                || path == "/api/v1/internal/kubernetes-access-events"
        }
        Method::PATCH | Method::DELETE => path.starts_with("/api/v1/internal/sre/sessions/"),
        _ => false,
    }
}

/// Collectors with a revoked key retry constantly. Record one audit event per
/// key prefix per minute so the append-only audit chain isn't flooded.
const REJECTED_KEY_AUDIT_WINDOW: Duration = Duration::from_secs(60);
const REJECTED_KEY_AUDIT_MAX_PREFIXES: usize = 10_000;

struct RejectedKeyAuditThrottle {
    last_audited: std::collections::HashMap<String, std::time::Instant>,
    last_pruned: std::time::Instant,
}

impl RejectedKeyAuditThrottle {
    fn new() -> Self {
        Self {
            last_audited: std::collections::HashMap::new(),
            last_pruned: std::time::Instant::now(),
        }
    }

    fn should_audit(&mut self, prefix: &str, now: std::time::Instant) -> bool {
        if let Some(at) = self.last_audited.get_mut(prefix) {
            if now.duration_since(*at) < REJECTED_KEY_AUDIT_WINDOW {
                return false;
            }
            *at = now;
            return true;
        }
        if self.last_audited.len() >= REJECTED_KEY_AUDIT_MAX_PREFIXES {
            // Prune at most once every five seconds, even under a flood of new keys.
            if now.duration_since(self.last_pruned) >= Duration::from_secs(5) {
                self.last_audited
                    .retain(|_, at| now.duration_since(*at) < REJECTED_KEY_AUDIT_WINDOW);
                self.last_pruned = now;
            }
            if self.last_audited.len() >= REJECTED_KEY_AUDIT_MAX_PREFIXES {
                return false;
            }
        }
        self.last_audited.insert(prefix.to_string(), now);
        true
    }
}

fn should_audit_rejected_key(prefix: &str) -> bool {
    static THROTTLE: std::sync::LazyLock<std::sync::Mutex<RejectedKeyAuditThrottle>> =
        std::sync::LazyLock::new(|| std::sync::Mutex::new(RejectedKeyAuditThrottle::new()));
    THROTTLE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .should_audit(prefix, std::time::Instant::now())
}

fn should_audit_route_denial(signal: Option<&str>) -> bool {
    // Collector execution/control is security-sensitive, not telemetry ingest.
    // Keep query/configuration access denials, but leave ingest failures in logs.
    signal.is_none() || signal == Some("collector")
}

/// Keep telemetry and high-volume read POSTs off the durable mutation path.
/// New state-changing routes are admitted only after an audit intent is fsynced.
fn requires_durable_audit_intent(method: &Method, path: &str) -> bool {
    if !is_state_changing_method(method)
        || ingest_signal_for_route(method, path).is_some()
        || matches!(
            path,
            "/shutdown"
                | "/api/v1/frontend/telemetry"
                | "/api/v1/security/csp-report"
                | "/api/v1/kubernetes/access-events/ingest"
                | "/api/v1/kubernetes/session-chunks/ingest"
        )
    {
        return false;
    }
    if *method != Method::POST || path.ends_with("/export") {
        return true;
    }
    !matches!(
        path,
        "/api/v1/query"
            | "/api/v1/query/execute"
            | "/api/v1/query/count"
            | "/api/v1/query/group"
            | "/api/v1/query/timeseries"
            | "/api/v1/query/metric-previews"
            | "/api/v1/query/scatter"
            | "/api/v1/logs"
            | "/api/v1/logs/suggest"
            | "/api/v1/logs/detail"
            | "/api/v1/logs/context"
            | "/api/v1/logs/count"
            | "/api/v1/logs/histogram"
            | "/api/v1/logs/group"
            | "/api/v1/logs/patterns"
            | "/api/v1/explore/search"
            | "/api/v1/explore/diagnose"
            | "/prom/api/v1/query"
            | "/prom/api/v1/query_range"
            | "/prom/api/v1/series"
            | "/prom/api/v1/labels"
            | "/api/v1/rum/analytics/batch"
            | "/api/v1/rum/analytics/overview"
            | "/api/v1/rum/analytics/breakdown"
            | "/api/v1/traces/sampling-preview"
            | "/api/v1/bubbleup"
            | "/api/v1/internal/sre/context"
            | "/api/v1/parse-query"
            | "/api/v1/parse-promql"
            | "/api/v1/stats"
            | "/api/v1/rum/query"
            | "/api/v1/rum/vitals"
            | "/api/v1/rum/pages"
            | "/api/v1/rum/overview"
            | "/api/v1/rum/errors"
            | "/api/v1/rum/sessions"
            | "/api/v1/rum/summary"
            | "/api/v1/rum/page-backend"
            | "/api/v1/rum/heatmap"
    )
}

async fn audit_mutation_intent_middleware(
    State(state): State<AppState>,
    matched: Option<axum::extract::MatchedPath>,
    req: Request,
    next: Next,
) -> Response {
    if let (Some(route), Some(identity)) = (matched, req.extensions().get::<RequestIdentity>())
        && identity.authenticated
        && requires_durable_audit_intent(req.method(), req.uri().path())
    {
        let event = rush_api::audit::AuditEvent::for_request("request.mutation_intent", identity)
            .resource("http_route", route.as_str())
            .outcome("attempt")
            .metadata(serde_json::json!({ "method": req.method().as_str() }).to_string())
            .context(rush_api::audit::actor_context_from_headers(req.headers()));
        if state.audit.log_required(event).await.is_err() {
            return (StatusCode::SERVICE_UNAVAILABLE, "audit outbox unavailable").into_response();
        }
    }
    next.run(req).await
}

async fn audit_api_key_denial(
    state: &AppState,
    headers: &axum::http::HeaderMap,
    resolution: &TenantResolution,
    reason: &str,
    signal: Option<&str>,
) {
    if !should_audit_route_denial(signal) {
        tracing::warn!(
            tenant_id = %resolution.tenant_id,
            signal,
            reason,
            credential_type = ?resolution.credential,
            "ingestion request rejected"
        );
        return;
    }
    let (action, actor_type) = match resolution.credential {
        CredentialKind::QueryKey | CredentialKind::IngestKey | CredentialKind::RumKey => {
            ("apikey.scope_denied", "api_key")
        }
        CredentialKind::Session => ("ingest.auth_denied", "user"),
        CredentialKind::Anonymous
        | CredentialKind::TenantDenied
        | CredentialKind::TenantCheckUnavailable => ("ingest.auth_denied", "anonymous"),
        CredentialKind::InternalSre => ("sre_agent.scope_denied", "system"),
        CredentialKind::RejectedKey { .. } | CredentialKind::KeyCheckUnavailable => {
            ("apikey.auth_failure", "anonymous")
        }
    };
    let mut event = rush_api::audit::AuditEvent::new(action, actor_type)
        .tenant(resolution.tenant_id.clone())
        .outcome("failure")
        .metadata(
            serde_json::json!({
                "reason": reason,
                "signal": signal,
                "credential_type": format!("{:?}", resolution.credential),
            })
            .to_string(),
        )
        .context(rush_api::audit::actor_context_from_headers(headers));
    if let Some(grant) = &resolution.api_key {
        event = event
            .actor(grant.id.clone(), grant.id.clone())
            .resource("api_key", grant.id.clone());
    } else {
        event = event.resource("tenant", resolution.tenant_id.clone());
    }
    state.audit.log(event).await;
}

/// These handlers authenticate independently of a telemetry tenant. In
/// particular, an admin must still be able to re-enable the last disabled one.
fn tenant_discovery_or_recovery_route(method: &Method, path: &str, admin: bool) -> bool {
    (method == Method::GET && matches!(path, "/api/v1/auth/me" | "/api/v1/tenants"))
        || (admin && (path == "/api/v1/tenants" || path.starts_with("/api/v1/tenants/")))
}

/// Enforce independent query and ingest authentication after tenant resolution
/// but before the handler.
///
/// This is an inner-router middleware so CORS, compression, security headers,
/// request tracing, and metrics still wrap the 401 response. The outer
/// `tenant_middleware` must run first because it also rewrites `/t/{tenant}`
/// paths before routing.
async fn enforce_tenant_auth_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let Some(tenant_id) = req
        .extensions()
        .get::<TenantContext>()
        .map(|tenant| tenant.tenant_id.clone())
    else {
        tracing::error!("tenant auth middleware ran without TenantContext");
        return (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "tenant resolution unavailable",
        )
            .into_response();
    };
    let resolution = req
        .extensions()
        .get::<TenantResolution>()
        .cloned()
        .unwrap_or_else(|| TenantResolution::anonymous(&tenant_id));
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if resolution.credential == CredentialKind::InternalSre
        && !internal_sre_route_allowed(&method, &path)
    {
        tracing::warn!(tenant_id = %tenant_id, path = %path, "SRE agent credential denied for route");
        state
            .audit
            .log(
                rush_api::audit::AuditEvent::new("sre_agent.scope_denied", "system")
                    .actor_name("sre-agent")
                    .tenant(tenant_id.clone())
                    .resource("http_route", path.clone())
                    .outcome("failure")
                    .changes(serde_json::json!({ "reason": "route_not_allowed" }).to_string())
                    .context(rush_api::audit::actor_context_from_headers(req.headers())),
            )
            .await;
        return (
            StatusCode::FORBIDDEN,
            "SRE agent credential is not allowed for this route",
        )
            .into_response();
    }

    // Login/SSO/bootstrap and operational probes must remain reachable even if
    // the config store is temporarily unavailable.
    if allows_unauthenticated_tenant_request(&method, &path) {
        return next.run(req).await;
    }

    match &resolution.credential {
        CredentialKind::RejectedKey { prefix } => {
            if should_audit_rejected_key(prefix) {
                state
                    .audit
                    .log(
                        rush_api::audit::AuditEvent::new("apikey.auth_failure", "anonymous")
                            .tenant(tenant_id.clone())
                            .resource("api_key_prefix", prefix.clone())
                            .outcome("failure")
                            .changes(
                                serde_json::json!({
                                    "reason": "unknown_or_revoked_key",
                                    "prefix": prefix,
                                    "path": path,
                                })
                                .to_string(),
                            )
                            .context(rush_api::audit::actor_context_from_headers(req.headers())),
                    )
                    .await;
            }
            return (StatusCode::UNAUTHORIZED, "API key is invalid or revoked").into_response();
        }
        CredentialKind::KeyCheckUnavailable => {
            return (StatusCode::SERVICE_UNAVAILABLE, "API key check unavailable").into_response();
        }
        CredentialKind::TenantDenied | CredentialKind::TenantCheckUnavailable => {
            // These endpoints authenticate independently and let a user inspect
            // their session and permitted tenants even after losing all grants.
            let caller = if let Some(token) = handlers::auth::extract_session_cookie(req.headers())
            {
                rush_api::request_auth::resolve_session_user(&state, &token).await
            } else {
                None
            };
            if tenant_discovery_or_recovery_route(
                &method,
                &path,
                caller.as_ref().is_some_and(|user| user.4 == "admin"),
            ) {
                return next.run(req).await;
            }
            if resolution.credential == CredentialKind::TenantCheckUnavailable {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "tenant authorization unavailable",
                )
                    .into_response();
            }
            let mut event = rush_api::audit::AuditEvent::new("tenant.access_denied", "anonymous")
                .tenant(tenant_id.clone())
                .resource("tenant", tenant_id.clone())
                .outcome("failure")
                .context(rush_api::audit::actor_context_from_headers(req.headers()));
            if let Some((id, name, _, _, _)) = caller {
                event.actor_type = "user".into();
                event = event.actor(id, name);
            }
            state.audit.log(event).await;
            return (StatusCode::FORBIDDEN, "tenant access denied").into_response();
        }
        _ => {}
    }

    // Session discovery can start without a tenant, even when default is disabled
    // or private. Never turn a denied user or rejected key into a guest.
    if resolution.credential == CredentialKind::Anonymous
        && method == Method::GET
        && path == "/api/v1/auth/me"
    {
        let requested = (req.headers().contains_key("x-rush-tenant") || tenant_id != "default")
            .then_some(tenant_id.as_str());
        return handlers::auth::guest_me(&state, requested)
            .await
            .into_response();
    }

    if should_reject_frontend_telemetry(&method, &path, &resolution.credential) {
        // This narrow telemetry path deliberately rejects unauthenticated users
        // even when a tenant allows anonymous queries. No generic ingest grant.
        return (
            StatusCode::UNAUTHORIZED,
            "frontend telemetry requires a browser session",
        )
            .into_response();
    }

    let agent_key = resolution
        .api_key
        .as_ref()
        .is_some_and(|grant| grant.allows_agent());
    if should_reject_interactive_llm(&method, &path, &resolution.credential, agent_key) {
        tracing::warn!(
            event = "llm.auth_denied",
            tenant_id = %tenant_id,
            path = %path,
            "LLM request requires an interactive session"
        );
        let mut event = rush_api::audit::AuditEvent::new(
            "llm.auth_denied",
            if resolution.api_key.is_some() {
                "api_key"
            } else {
                "anonymous"
            },
        )
        .tenant(tenant_id.clone())
        .resource("http_route", path.clone())
        .outcome("failure")
        .changes(
            serde_json::json!({
                "reason": "interactive_session_required",
            })
            .to_string(),
        )
        .description("LLM request rejected without an interactive session")
        .context(rush_api::audit::actor_context_from_headers(req.headers()));
        if let Some(grant) = resolution.api_key.as_ref() {
            event = event.actor(grant.id.clone(), "API key");
        }
        state.audit.log(event).await;
        return (
            axum::http::StatusCode::UNAUTHORIZED,
            "interactive authentication required for LLM features",
        )
            .into_response();
    }

    // A signed-in user reads RUM config like any other query route (settings UI).
    let ingest_signal = ingest_signal_for_route(&method, &path).filter(|_| {
        !(resolution.credential == CredentialKind::Session && is_rum_config_read(&method, &path))
    });
    // One current snapshot covers admission and every batch in this request.
    // Only the scoped ingest-key outage path can have supplied a prior snapshot.
    let started = std::time::Instant::now();
    let policy_result = if ingest_signal.is_some() {
        let policy = match state.config_db.ingest_policy(&tenant_id).await {
            Err(_) if resolution.credential == CredentialKind::IngestKey => {
                rush_api::request_auth::ingest_policy(&tenant_id)
                    .map(Some)
                    .ok_or_else(|| anyhow::anyhow!("ingest policy unavailable"))
            }
            other => other,
        };
        policy.map(|policy| {
            policy.map(|policy| {
                let flags = (
                    policy.enabled,
                    policy.auth_required,
                    policy.ingest_auth_required,
                );
                rush_api::request_auth::set_ingest_policy(policy);
                flags
            })
        })
    } else {
        state
            .config_db
            .tenant_access_checked(&tenant_id)
            .await
            .map(|flags| flags.map(|(enabled, auth)| (enabled, auth, true)))
    };
    state.self_metrics.record_auth_lookup(
        if ingest_signal.is_some() {
            "tenant_ingest_policy"
        } else {
            "tenant_policy"
        },
        started.elapsed().as_secs_f64() * 1_000.0,
        u64::from(matches!(policy_result, Ok(Some(_)))),
        match &policy_result {
            Ok(Some(_)) => "ok",
            Ok(None) => "not_found",
            Err(_) => "error",
        },
    );
    let Ok(Some((enabled, stored_auth_required, stored_ingest_required))) = policy_result else {
        tracing::warn!(tenant_id = %tenant_id, "tenant policy unavailable");
        return (StatusCode::SERVICE_UNAVAILABLE, "tenant policy unavailable").into_response();
    };
    if !enabled {
        audit_api_key_denial(
            &state,
            req.headers(),
            &resolution,
            "tenant_disabled",
            ingest_signal,
        )
        .await;
        return (StatusCode::FORBIDDEN, "tenant is disabled").into_response();
    }
    let default_compatibility =
        tenant_id == "default" && rush_api::api_key_auth::allow_anonymous_default();
    let auth_required = stored_auth_required && !default_compatibility;
    let ingest_auth_required = effective_route_ingest_auth_required(
        ingest_signal,
        stored_ingest_required,
        default_compatibility,
    );
    let anonymous_ingest = ingest_signal.is_some()
        && resolution.credential == CredentialKind::Anonymous
        && !ingest_auth_required;
    if let Some(reason) = credential_route_denial(
        &resolution.credential,
        ingest_signal.is_some(),
        ingest_auth_required,
    )
    .or_else(|| rum_key_route_denial(&resolution.credential, ingest_signal))
    {
        audit_api_key_denial(&state, req.headers(), &resolution, reason, ingest_signal).await;
        let message = match reason {
            "query_not_allowed" => {
                "ingest-only API keys cannot access query or configuration routes"
            }
            "rum_key_route_not_allowed" => {
                "RUM keys are accepted only on the RUM ingest and config routes"
            }
            _ => "ingest-only API key required",
        };
        return (axum::http::StatusCode::FORBIDDEN, message).into_response();
    }

    if let Some(signal) = ingest_signal {
        // The explicit-tenant handlers write to the path tenant, so it must be
        // the tenant this request authenticated for, keyed or open ingest.
        if let Some(requested_tenant) = explicit_ingest_tenant_mismatch(&path, &tenant_id) {
            if !rush_api::request_auth::ingest_policy(&tenant_id)
                .is_some_and(|policy| policy.matches(&requested_tenant))
            {
                audit_api_key_denial(
                    &state,
                    req.headers(),
                    &resolution,
                    "tenant_not_allowed",
                    Some(signal),
                )
                .await;
                return (
                    axum::http::StatusCode::FORBIDDEN,
                    "tenant not allowed for this request",
                )
                    .into_response();
            }
        }
        if !anonymous_ingest {
            let Some(grant) = resolution.api_key.as_ref() else {
                return (
                    axum::http::StatusCode::FORBIDDEN,
                    "ingest-only API key required",
                )
                    .into_response();
            };
            if signal != "control" && !grant.signals.iter().any(|allowed| allowed == signal) {
                audit_api_key_denial(
                    &state,
                    req.headers(),
                    &resolution,
                    "signal_not_allowed",
                    Some(signal),
                )
                .await;
                return (
                    axum::http::StatusCode::FORBIDDEN,
                    "signal not allowed for API key",
                )
                    .into_response();
            }
            if !grant.source_cidrs.is_empty() {
                let source_ip = req
                    .extensions()
                    .get::<ConnectInfo<SocketAddr>>()
                    .map(|connect| connect.0.ip());
                if !source_ip.is_some_and(|ip| {
                    rush_api::api_key_auth::source_allowed(ip, &grant.source_cidrs)
                }) {
                    audit_api_key_denial(
                        &state,
                        req.headers(),
                        &resolution,
                        "source_not_allowed",
                        Some(signal),
                    )
                    .await;
                    return (
                        axum::http::StatusCode::FORBIDDEN,
                        "source not allowed for API key",
                    )
                        .into_response();
                }
            }
            if !key_origin_allowed(&grant.allowed_origins, req.headers().get(header::ORIGIN)) {
                audit_api_key_denial(
                    &state,
                    req.headers(),
                    &resolution,
                    "origin_not_allowed",
                    Some(signal),
                )
                .await;
                return (
                    axum::http::StatusCode::FORBIDDEN,
                    "origin not allowed for API key",
                )
                    .into_response();
            }
            if let Err(rejection) = state
                .ingest_key_limiter
                .consume(&grant.id, grant.rate_limit_per_minute)
                .await
            {
                let rush_api::ingest_rate::Rejection::Limited(retry_after) = rejection else {
                    state
                        .ingest_limits
                        .record_rejection(ingest_source_for_route(&path), "rate_store");
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "ingest rate check unavailable",
                    )
                        .into_response();
                };
                audit_api_key_denial(
                    &state,
                    req.headers(),
                    &resolution,
                    "rate_limit_exceeded",
                    Some(signal),
                )
                .await;
                return (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    [(header::RETRY_AFTER, HeaderValue::from(retry_after))],
                    "ingest API key rate limit exceeded",
                )
                    .into_response();
            }
        }
    }

    // An explicit UI guest grant never changes ingest, key, or session policy.
    if resolution.credential == CredentialKind::Anonymous && ingest_signal.is_none() {
        let access = match handlers::settings::GuestAccess::load(&state).await {
            Ok(access) => access,
            Err(_) => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "guest access policy unavailable",
                )
                    .into_response();
            }
        };
        if access.enabled {
            if !access.allows(&tenant_id) {
                return (StatusCode::UNAUTHORIZED, "Sign in to access this tenant").into_response();
            }
            let allowed = req
                .extensions()
                .get::<axum::extract::MatchedPath>()
                .is_some_and(|route| guest_read_route(&method, route.as_str()));
            if !allowed {
                return (StatusCode::FORBIDDEN, "Sign in to access this resource").into_response();
            }
            return rush_api::request_auth::with_guest_read(tenant_id, next.run(req)).await;
        }
    }

    if ingest_signal.is_none()
        && should_reject_for_tenant_auth(&method, &path, auth_required, resolution.authenticated)
    {
        tracing::warn!(
            tenant_id = %tenant_id,
            path = %path,
            "unauthenticated request rejected for locked tenant"
        );
        state
            .audit
            .log(
                rush_api::audit::AuditEvent::new("tenant.auth_denied", "anonymous")
                    .tenant(tenant_id.clone())
                    .resource("tenant", tenant_id.clone())
                    .outcome("failure")
                    .metadata(serde_json::json!({ "path": path }).to_string())
                    .context(rush_api::audit::actor_context_from_headers(req.headers())),
            )
            .await;
        return (
            axum::http::StatusCode::UNAUTHORIZED,
            "authentication required for tenant",
        )
            .into_response();
    }

    if let (Some(signal), Some(grant), Some(pending), Some(policy)) = (
        ingest_signal,
        resolution.api_key.as_ref(),
        rush_api::request_auth::take_pending_grant(),
        rush_api::request_auth::ingest_policy(&tenant_id),
    ) {
        state
            .config_db
            .api_key_cache
            .remember(pending, grant, &policy, signal);
    }
    let frontend = path == "/api/v1/frontend/telemetry";
    if method != Method::GET && method != Method::HEAD && (ingest_signal.is_some() || frontend) {
        let (source, cap) = if frontend {
            ("rum", handlers::frontend_telemetry::MAX_BODY_BYTES)
        } else {
            (
                ingest_source_for_route(&path),
                state.ingest_limits.max_compressed_bytes,
            )
        };
        let owner = rush_api::request_auth::ingest_policy(&tenant_id)
            .map(|p| p.id)
            .unwrap_or(tenant_id);
        return match state
            .ingest_limits
            .buffer_request(req, source, &owner, cap)
            .await
        {
            Ok(buffered) => next.run(buffered).await,
            Err(error) => error.into_response(),
        };
    }
    next.run(req).await
}

async fn resolve_tenant_from_headers(
    state: &AppState,
    auth_header: Option<String>,
    dd_key: Option<String>,
    rush_tenant: Option<String>,
    session_token: Option<String>,
    signal: Option<&'static str>,
) -> TenantResolution {
    let resolved = resolve_tenant_inner(
        state,
        auth_header,
        dd_key,
        rush_tenant,
        session_token,
        signal,
    )
    .await;
    // No credential may authorize the reserved audit tenant through the normal
    // telemetry routes. Preserve the denial instead of falling back to default.
    if resolved
        .tenant_id
        .eq_ignore_ascii_case(rush_api::audit::AUDIT_TENANT)
    {
        return TenantResolution::tenant_denied(rush_api::audit::AUDIT_TENANT, false);
    }
    resolved
}

async fn resolve_api_key_credential(
    state: &AppState,
    key: &str,
    signal: Option<&'static str>,
) -> KeyLookup {
    if key.is_empty() {
        return KeyLookup::NotFound;
    }
    let key_hash = handlers::settings::hash_api_key(key);
    let cache = &state.config_db.api_key_cache;
    let pending = cache.begin(&key_hash);
    let started = std::time::Instant::now();
    let result = state.config_db.resolve_api_key(&key_hash).await;
    state.self_metrics.record_auth_lookup(
        "api_key_grant",
        started.elapsed().as_secs_f64() * 1_000.0,
        u64::from(matches!(result, Ok(Some(_)))),
        match &result {
            Ok(Some(_)) => "ok",
            Ok(None) => "not_found",
            Err(_) => "error",
        },
    );
    match result {
        Ok(Some(grant)) => {
            if let Some(pending) = pending.filter(|_| grant.key_type == "ingest") {
                rush_api::request_auth::set_pending_grant(pending);
            }
            KeyLookup::Found(Box::new(TenantResolution::api_key(grant)))
        }
        Ok(None) => {
            cache.remove(&key_hash);
            KeyLookup::NotFound
        }
        Err(_) => {
            if let Some((grant, policy, age)) = signal.and_then(|s| cache.fallback(&key_hash, s)) {
                // No pending grant on this path. Using the fallback cannot extend it.
                rush_api::request_auth::set_ingest_policy(policy);
                state.self_metrics.observe_histogram(
                    "rush_ingest_auth_fallback_age_seconds",
                    &[],
                    age.as_secs_f64(),
                );
                tracing::warn!(
                    age_ms = age.as_millis() as u64,
                    "using bounded ingest authorization during an outage"
                );
                return KeyLookup::Found(Box::new(TenantResolution::api_key(grant)));
            }
            tracing::warn!("API key resolution unavailable");
            KeyLookup::Unavailable
        }
    }
}

/// Resolution for a presented key: a live key, a rejection for unknown or
/// uncheckable `rush_` keys, or `None` to continue with the next credential.
async fn resolve_presented_key(
    state: &AppState,
    key: &str,
    signal: Option<&'static str>,
) -> Option<TenantResolution> {
    presented_key_resolution(resolve_api_key_credential(state, key, signal).await, key)
}

fn presented_key_resolution(lookup: KeyLookup, key: &str) -> Option<TenantResolution> {
    match lookup {
        KeyLookup::Found(resolution) => Some(*resolution),
        KeyLookup::NotFound if looks_like_rush_api_key(key) => {
            Some(TenantResolution::rejected_key(key))
        }
        KeyLookup::Unavailable if looks_like_rush_api_key(key) => {
            Some(TenantResolution::key_check_unavailable())
        }
        KeyLookup::NotFound | KeyLookup::Unavailable => None,
    }
}

async fn resolve_tenant_inner(
    state: &AppState,
    auth_header: Option<String>,
    dd_key: Option<String>,
    rush_tenant: Option<String>,
    session_token: Option<String>,
    signal: Option<&'static str>,
) -> TenantResolution {
    // ── Priority 1: Bearer token → fixed to the key's tenant ──
    // API keys are scoped to one tenant (for collectors, CI, Grafana).
    if let Some(val) = auth_header {
        if val.len() > 7 && val[..7].eq_ignore_ascii_case("bearer ") {
            let key = val[7..].trim();
            if let Some(resolution) = resolve_presented_key(state, key, signal).await {
                return resolution;
            }
            tracing::debug!(method = "api_key", "API key not found");
        }
    }

    // ── Priority 1b: DD-API-KEY header (Datadog agent) ──
    // The Datadog agent sends its API key in this header. Resolve it the
    // same way as a Bearer token so DD agents map to tenants via API keys.
    if let Some(dd_key_val) = dd_key {
        let key = dd_key_val.trim();
        if !key.is_empty() {
            if let Some(resolution) = resolve_presented_key(state, key, signal).await {
                return resolution;
            }
            tracing::debug!(method = "agent_api_key", "API key not found");
        }
    }

    // Sessions must authorize every tenant selection, including the saved
    // default. Never downgrade a valid but unauthorized session to anonymous.
    if let Some(token) = &session_token {
        if let Some((user_id, _, _, default_tenant, role)) =
            rush_api::request_auth::resolve_session_user(state, token).await
        {
            let requested = rush_tenant.as_deref();
            return match state
                .config_db
                .resolve_session_tenant(&user_id, &role, &default_tenant, requested)
                .await
            {
                Ok(Some(tenant)) => TenantResolution::session(tenant),
                Ok(None) => {
                    TenantResolution::tenant_denied(requested.unwrap_or(&default_tenant), false)
                }
                Err(error) => {
                    tracing::error!(%error, "session tenant authorization unavailable");
                    TenantResolution::tenant_denied(requested.unwrap_or(&default_tenant), true)
                }
            };
        }
    }

    // Anonymous selection is still governed by the route-specific query and
    // ingest policies below. An invalid explicit tenant must not select default.
    if let Some(tenant) = rush_tenant
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if tenant.eq_ignore_ascii_case(rush_api::audit::AUDIT_TENANT) {
            return TenantResolution::tenant_denied(tenant, false);
        }
        match state.config_db.tenant_access_checked(tenant).await {
            Ok(Some((true, _))) => {}
            Ok(_) => return TenantResolution::tenant_denied(tenant, false),
            Err(_) => return TenantResolution::tenant_denied(tenant, true),
        }
        return TenantResolution::anonymous(tenant);
    }

    // ── Priority 4: default ──
    TenantResolution::anonymous("default")
}

use axum::extract::State;

/// Build the object-store ingest buffer from `RUSH_BUFFER_S3_*` env (reuses the
/// standard S3/MinIO settings). Returns an error if required vars are missing so
/// the caller can fall back to disk. The caller parses the credentials at
/// startup, because the fallback must not hide an incomplete key pair.
async fn build_object_store_buffer(
    max_bytes: u64,
    credentials: &rush_api::object_store_spool::BufferCredentials,
) -> anyhow::Result<IngestBuffer> {
    let endpoint = std::env::var("RUSH_BUFFER_S3_ENDPOINT").unwrap_or_default();
    let bucket = std::env::var("RUSH_BUFFER_S3_BUCKET").map_err(|_| {
        anyhow::anyhow!("RUSH_BUFFER_S3_BUCKET is required for object_store backend")
    })?;
    let prefix = std::env::var("RUSH_BUFFER_S3_PREFIX").unwrap_or_else(|_| "ingest/".to_string());
    let region = std::env::var("RUSH_BUFFER_S3_REGION")
        .ok()
        .filter(|region| !region.trim().is_empty());
    let s = rush_api::object_store_spool::ObjectStoreSpool::open_s3(
        &endpoint,
        &bucket,
        &prefix,
        region.as_deref(),
        credentials,
        max_bytes,
    )
    .await?;
    Ok(IngestBuffer::ObjectStore(s))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // kube and ClickHouse enable different rustls providers. Pick one before
    // Kubernetes builds its first TLS client, respecting any existing default.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    dotenvy::dotenv().ok();

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("rush_api=info,tower_http=info"));

    let log_format = std::env::var("RUSH_LOG_FORMAT").unwrap_or_else(|_| "pretty".to_string());
    match log_format.as_str() {
        "json" => {
            tracing_subscriber::fmt()
                .json()
                .with_env_filter(filter)
                .init();
        }
        "logfmt" => {
            let layer = tracing_logfmt::layer();
            use tracing_subscriber::layer::SubscriberExt;
            use tracing_subscriber::util::SubscriberInitExt;
            tracing_subscriber::registry()
                .with(filter)
                .with(layer)
                .init();
        }
        _ => {
            tracing_subscriber::fmt().with_env_filter(filter).init();
        }
    }

    let production = rush_api::api_key_auth::production_mode();
    rush_api::api_key_auth::validate_anonymous_default(
        rush_api::api_key_auth::anonymous_default_requested(),
        production,
    )
    .map_err(anyhow::Error::msg)?;
    handlers::sre_proxy::validate_transport()?;
    let api_key_secret = std::env::var("RUSH_API_KEY_SECRET").ok();
    rush_api::handlers::auth::validate_cookie_security()
        .map_err(|error| anyhow::anyhow!("invalid cookie security configuration: {error}"))?;
    rush_api::api_key_auth::validate_api_key_secret(api_key_secret.as_deref(), production)
        .map_err(|error| anyhow::anyhow!("invalid API-key security configuration: {error}"))?;
    if rush_api::api_key_auth::api_key_secret_is_strong(api_key_secret.as_deref()) {
        tracing::info!(
            minimum_bytes = rush_api::api_key_auth::MIN_API_KEY_SECRET_BYTES,
            "RUSH_API_KEY_SECRET is configured and meets the HMAC security minimum"
        );
    } else {
        tracing::warn!(
            "RUSH_API_KEY_SECRET is missing or shorter than 32 bytes; this is allowed only in the explicitly configured development environment"
        );
    }
    tracing::info!(
        edition = rush_api::edition::BUILD_EDITION,
        "starting Rush API"
    );

    let cors_policy = Arc::new(
        CorsPolicy::from_env()
            .map_err(|error| anyhow::anyhow!("invalid CORS configuration: {error}"))?,
    );
    if cors_policy.is_empty() {
        tracing::info!(
            "RUSH_ALLOWED_ORIGINS is unset or empty; cross-origin browser access is disabled"
        );
    }
    let listen_address = rush_api::listen::api_address_from_env()
        .map_err(|error| anyhow::anyhow!("invalid listen configuration: {error}"))?;
    let backend = std::env::var("RUSH_BUFFER_BACKEND").unwrap_or_else(|_| "disk".to_string());
    // Check the keys here: the export store reads the same variables, and the
    // disk fallback below would hide an incomplete pair.
    let buffer_credentials = (backend == "object_store")
        .then(rush_api::object_store_spool::BufferCredentials::from_env)
        .transpose()
        .map_err(|error| anyhow::anyhow!("invalid object-store buffer configuration: {error}"))?;
    for (set, missing) in buffer_credentials
        .iter()
        .flat_map(|credentials| credentials.incomplete_identities())
    {
        tracing::warn!(
            "{set} is set but {missing} is missing or empty; the object-store buffer ignores this AWS identity and uses the next credential source, which can be the EC2 node role"
        );
    }

    // Load rush.toml config (defaults if file missing)
    let wide_config_path =
        std::env::var("RUSH_CONFIG").unwrap_or_else(|_| "./rush.toml".to_string());
    let wide_config = RushConfig::load(&wide_config_path)?;

    let storage = rush_api::storage::open_api(&wide_config).await?;
    let config_db = storage.control.clone();
    let ch = storage.reader.clone();
    let admin_ch = storage.admin.clone();
    // Shared system-health registry is created before the audit writer so
    // outbox degradation is visible even if no one has scraped `/metrics` yet.
    let self_metrics: std::sync::Arc<rush_api::self_metrics::SelfMetrics> =
        std::sync::Arc::new(rush_api::self_metrics::SelfMetrics::new());
    config_db.attach_metrics(self_metrics.clone());
    storage.watch_replicas(&self_metrics);
    let query_governor_config = QueryGovernorConfig::at_startup(
        config_db
            .get_setting(QUERY_LIMITS_SETTING_KEY)
            .await?
            .as_deref(),
    );
    let query_governor = Arc::new(
        QueryGovernor::new(query_governor_config, self_metrics.clone())
            .map_err(anyhow::Error::msg)
            .context("query workload configuration is invalid")?,
    );
    rush_api::query_governor::install_global(query_governor.clone());
    rush_api::query_governor::spawn_limits_reload(query_governor.clone(), config_db.clone());
    let ingest_limits = rush_api::ingest_limits::IngestLimits::from_env(self_metrics.clone())
        .map_err(anyhow::Error::msg)
        .context("ingest limit configuration is invalid")?;
    let llm_gateway = rush_api::llm_gateway::LlmGateway::from_env(self_metrics.clone())
        .await
        .context("LLM gateway configuration is invalid")?;
    if llm_gateway.is_configured() {
        tracing::info!("bounded LLM gateway configured");
    }
    // Build the audit chain before bootstrap tenant mutation so a newly seeded
    // default tenant is recorded like every other tenant creation.
    let audit = std::sync::Arc::new(
        rush_api::audit::AuditLogger::new(admin_ch.clone(), self_metrics.clone())
            .await
            .context("audit logger initialization failed")?,
    );
    audit.spawn_replayer();
    audit
        .log_required(
            rush_api::audit::AuditEvent::new("system.bootstrap_intent", "system")
                .resource("startup", "query-api")
                .outcome("attempt"),
        )
        .await
        .context("audit outbox unavailable before startup mutations")?;
    let rum_rollups = storage.start_maintenance(&audit).await?;
    let export_jobs = Arc::new(handlers::export::ExportJobs::from_env()?);
    export_jobs.spawn_janitor(audit.clone());
    let invalidated_sessions = config_db.invalidate_legacy_session_tokens().await?;
    if invalidated_sessions > 0 {
        audit
            .log(
                rush_api::audit::AuditEvent::new("session.legacy_tokens_invalidate", "system")
                    .tenant("default")
                    .resource("session", "legacy-storage-migration")
                    .changes(
                        serde_json::json!({ "invalidated_count": invalidated_sessions })
                            .to_string(),
                    )
                    .description(
                        "sessions using pre-HMAC token storage were invalidated during startup",
                    ),
            )
            .await;
    }
    let sso_reconciliation = config_db.reconcile_active_sso_provider().await?;
    if sso_reconciliation.changed {
        if !sso_reconciliation.ambiguous_provider_ids.is_empty() {
            tracing::error!(
                provider_count = sso_reconciliation.ambiguous_provider_ids.len(),
                "multiple legacy SSO providers were enabled; SSO was disabled until an administrator selects one"
            );
        }
        audit
            .log(
                rush_api::audit::AuditEvent::new("sso.active_provider_reconcile", "system")
                    .tenant("default")
                    .resource("sso_active_provider", "primary")
                    .outcome("success")
                    .changes(
                        serde_json::json!({
                            "active_provider_id": sso_reconciliation.active_provider_id,
                            "ambiguous_provider_ids": sso_reconciliation.ambiguous_provider_ids,
                        })
                        .to_string(),
                    )
                    .description("legacy SSO enabled-provider state reconciled during startup"),
            )
            .await;
    }
    for provider_id in config_db.legacy_sso_client_secret_ids().await? {
        if !config_db
            .encrypt_legacy_sso_client_secret(&provider_id)
            .await?
        {
            continue;
        }
        audit
            .log(
                rush_api::audit::AuditEvent::new("sso.client_secret_encrypt", "system")
                    .tenant("default")
                    .resource("sso_provider", provider_id)
                    .outcome("success")
                    .changes(serde_json::json!({ "encrypted": true }).to_string())
                    .description("legacy SSO client secret encrypted during startup"),
            )
            .await;
    }
    for (tenant_id, channel_id) in config_db.legacy_plaintext_channel_ids().await? {
        if !config_db
            .encrypt_legacy_channel_secrets(&channel_id, &tenant_id)
            .await?
        {
            continue;
        }
        audit
            .log(
                rush_api::audit::AuditEvent::new("notification_channel.secret_encrypt", "system")
                    .tenant(tenant_id)
                    .resource("notification_channel", channel_id)
                    .outcome("success")
                    .changes(serde_json::json!({ "encrypted": true }).to_string())
                    .description("legacy notification channel secrets encrypted during startup"),
            )
            .await;
    }
    let default_tenant_created = config_db.ensure_default_tenant().await?;
    if default_tenant_created {
        let auth_required = rush_api::api_key_auth::default_tenant_auth_required(
            rush_api::api_key_auth::allow_anonymous_default(),
        );
        audit
            .log(
                rush_api::audit::AuditEvent::new("tenant.create", "system")
                    .tenant("default")
                    .resource("tenant", "default")
                    .outcome("success")
                    .changes(
                        serde_json::json!({
                            "name": "default",
                            "enabled": true,
                            "auth_required": auth_required,
                            "ingest_auth_required": auth_required,
                        })
                        .to_string(),
                    )
                    .description("default tenant created during bootstrap"),
            )
            .await;
    }
    if let Ok(bootstrap_ingest_key) = std::env::var("RUSH_BOOTSTRAP_INGEST_API_KEY") {
        if bootstrap_ingest_key.len() < 32 || !bootstrap_ingest_key.is_ascii() {
            audit
                .log(
                    rush_api::audit::AuditEvent::new("apikey.create", "system")
                        .actor_name("query-api bootstrap")
                        .tenant("default")
                        .resource("api_key", "bootstrap-ingest-default")
                        .outcome("failure")
                        .changes(
                            serde_json::json!({
                                "name": "Helm-managed ingest",
                                "tenant": "default",
                                "key_type": "ingest",
                                "bootstrap": true,
                                "reason": "invalid_key_format",
                            })
                            .to_string(),
                        )
                        .description("Helm-managed ingest API key bootstrap rejected"),
                )
                .await;
            anyhow::bail!(
                "RUSH_BOOTSTRAP_INGEST_API_KEY must contain at least 32 ASCII bytes when configured"
            );
        }
        let key_hash = handlers::settings::hash_api_key(&bootstrap_ingest_key);
        let prefix = bootstrap_ingest_key.chars().take(12).collect::<String>();
        let bootstrap_key = config_db
            .ensure_bootstrap_ingest_api_key(&key_hash, &prefix)
            .await;
        match bootstrap_key {
            Ok(Some(key_id)) => {
                let signals = rush_api::api_key_auth::INGEST_SIGNALS;
                audit
                    .log(
                        rush_api::audit::AuditEvent::new("apikey.create", "system")
                            .actor_name("query-api bootstrap")
                            .tenant("default")
                            .resource("api_key", &key_id)
                            .outcome("success")
                            .changes(
                                serde_json::json!({
                                    "name": "Helm-managed ingest",
                                    "prefix": prefix,
                                    "tenant": "default",
                                    "key_type": "ingest",
                                    "signals": signals,
                                    "rate_limit_per_minute": 1_000_000,
                                    "source_restricted": false,
                                    "bootstrap": true,
                                })
                                .to_string(),
                            )
                            .description("Helm-managed ingest API key created during bootstrap"),
                    )
                    .await;
                tracing::info!(
                    key_id = %key_id,
                    key_prefix = %prefix,
                    "Helm-managed ingest API key registered"
                );
            }
            Ok(None) => {}
            Err(error) => {
                audit
                    .log(
                        rush_api::audit::AuditEvent::new("apikey.create", "system")
                            .actor_name("query-api bootstrap")
                            .tenant("default")
                            .resource("api_key", "bootstrap-ingest-default")
                            .outcome("failure")
                            .changes(
                                serde_json::json!({
                                    "name": "Helm-managed ingest",
                                    "prefix": prefix,
                                    "tenant": "default",
                                    "key_type": "ingest",
                                    "bootstrap": true,
                                    "reason": "bootstrap_store_unavailable",
                                })
                                .to_string(),
                            )
                            .description("Helm-managed ingest API key bootstrap failed"),
                    )
                    .await;
                return Err(error);
            }
        }
    }
    // Reserve the `_audit` tenant (seeded disabled) so it's never an ingest target.
    config_db.ensure_audit_tenant().await?;
    // Seed the UI/tenant global-retention store from rushConfig.retention.defaults
    // (only on a fresh, unseeded cluster) so new tenants inherit the Helm-configured
    // retention instead of a hardcoded 365. traces → apm_days.
    {
        let rd = &wide_config.retention.defaults;
        let default_days = rd.metrics_days.max(rd.traces_days).max(rd.logs_days) as i32;
        config_db
            .ensure_global_retention(
                default_days,
                rd.logs_days as i32,
                rd.metrics_days as i32,
                rd.traces_days as i32,
            )
            .await?;
    }
    let bootstrap_admin = match config_db.ensure_default_admin().await {
        Ok(admin_id) => admin_id,
        Err(error) => {
            let (reason, policy_code) = error
                .downcast_ref::<rush_api::clickhouse_config::PasswordPolicyError>()
                .map(|policy| ("password_policy", Some(policy.code())))
                .unwrap_or(("bootstrap_store_unavailable", None));
            audit
                .log(
                    rush_api::audit::AuditEvent::new("user.create", "system")
                        .actor_name("query-api bootstrap")
                        .tenant("default")
                        .resource("user", "initial-admin")
                        .outcome("failure")
                        .changes(
                            serde_json::json!({
                                "username": "admin",
                                "bootstrap": true,
                                "reason": reason,
                                "policy_code": policy_code,
                            })
                            .to_string(),
                        )
                        .description("initial administrator creation failed"),
                )
                .await;
            return Err(error);
        }
    };
    if let Some(admin_id) = bootstrap_admin {
        audit
            .log(
                rush_api::audit::AuditEvent::new("user.create", "system")
                    .actor_name("query-api bootstrap")
                    .tenant("default")
                    .resource("user", admin_id)
                    .outcome("success")
                    .changes(
                        serde_json::json!({
                            "username": "admin",
                            "role": "admin",
                            "auth_provider": "local",
                            "bootstrap": true,
                        })
                        .to_string(),
                    )
                    .description("initial administrator created from configured secret"),
            )
            .await;
    }
    config_db.ensure_default_groups().await?;
    handlers::auth::validate_sso_only_config()
        .map_err(|error| anyhow::anyhow!("invalid SSO-only configuration: {error}"))?;
    if handlers::auth::sso_only_mode_enabled() {
        config_db
            .validate_break_glass_account(&handlers::auth::break_glass_username())
            .await
            .map_err(|error| anyhow::anyhow!("invalid SSO-only break-glass account: {error}"))?;
    }
    config_db.ensure_default_templates().await?;
    // An older development install may have persisted the bootstrap override.
    // Check both settings even for a disabled default tenant, without changing
    // an administrator's explicit choices on upgrade.
    if production && !default_tenant_created && config_db.may_write_defaults().await {
        let (_, _, _, query_auth, _) = config_db
            .get_tenant("default")
            .await?
            .context("missing default tenant during authentication review")?;
        let ingest_auth = config_db
            .tenant_ingest_auth_required_checked("default")
            .await?
            .context("missing default tenant ingest policy during authentication review")?;
        if !query_auth || !ingest_auth {
            tracing::warn!(
                query_auth_required = query_auth,
                ingest_auth_required = ingest_auth,
                "Review the default tenant in Settings > Tenants. Removing RUSH_ALLOW_ANONYMOUS_DEFAULT does not change stored query or ingest authentication."
            );
        }
    }
    let tenants = config_db.list_tenants().await?;
    let anonymous_query_tenants = tenants
        .iter()
        .filter(|(_, _, enabled, auth_required, _)| *enabled && !*auth_required)
        .map(|(_, name, _, _, _)| name.clone())
        .collect::<Vec<_>>();
    let mut anonymous_ingest_tenants = Vec::new();
    for (id, name, enabled, _, _) in &tenants {
        if *enabled
            && !config_db
                .tenant_ingest_auth_required_checked(id)
                .await?
                .unwrap_or(true)
        {
            anonymous_ingest_tenants.push(name.clone());
        }
    }
    if !anonymous_query_tenants.is_empty() || !anonymous_ingest_tenants.is_empty() {
        tracing::warn!(
            query_tenants = ?anonymous_query_tenants,
            ingest_tenants = ?anonymous_ingest_tenants,
            "enabled tenants permit anonymous access. Review tenant authentication settings"
        );
    }
    if rush_api::api_key_auth::allow_anonymous_default() {
        tracing::warn!("INSECURE DEVELOPMENT OVERRIDE: RUSH_ALLOW_ANONYMOUS_DEFAULT is enabled");
    }
    tracing::info!("config db opened");

    // SMTP config for email notifications (optional)
    let smtp_config = alert_engine::SmtpConfig::from_env();

    // Ingest-buffer drain controls (Phase 3):
    //  RUSH_DRAIN_WORKER_ONLY=true → run only the buffer drain (no HTTP, no engines).
    //  RUSH_RUN_REPLAYER=false     → don't drain in this process (API replicas opt out
    //                                so the drain is single-writer in HA / object-store).
    let drain_only = std::env::var("RUSH_DRAIN_WORKER_ONLY")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(false);
    let run_replayer = std::env::var("RUSH_RUN_REPLAYER")
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
        .unwrap_or(true);
    let expected_query_api_replicas = match std::env::var("RUSH_EXPECTED_QUERY_API_REPLICAS") {
        Ok(raw) => raw.parse::<usize>().map_err(|_| {
            anyhow::anyhow!(
                "RUSH_EXPECTED_QUERY_API_REPLICAS must be a positive integer, got {raw:?}"
            )
        })?,
        Err(_) => 1,
    };
    let require_object_store = std::env::var("RUSH_BUFFER_REQUIRE_OBJECT_STORE")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(false);
    let shutdown_controller = rush_api::shutdown::ShutdownController::new();

    // Validate the deployment contract before starting engines. For an HA
    // rollout this prevents every API replica from replaying the same shared
    // object before the dedicated drain worker is ready.
    buffer_topology::validate(
        &backend,
        &backend,
        expected_query_api_replicas,
        drain_only,
        run_replayer,
        require_object_store,
    )?;

    // System-health self-metrics registry. Single in-process source of truth for the
    // open `/metrics` Prometheus endpoint AND the self-ingested series the stats engine
    // writes into our own metrics tables. Constructed before engine spawns + middleware
    // so the same Arc is shared everywhere.
    rush_api::process_metrics::sample(&self_metrics);
    rush_api::process_metrics::spawn(self_metrics.clone());
    let instance_id = rush_api::stats_engine::configured_instance_id();
    tracing::info!(instance_id = %instance_id, "self-metrics instance identity configured");

    // Spawn background engines (skipped in drain-worker-only mode)
    //
    // Every replica starts every engine, and each engine only runs its cycles
    // on the replica holding its leader lease (see rush_api::leader), so rules
    // are evaluated and notifications sent once however many replicas run.
    // RUSH_RUN_<X>_ENGINE=false still keeps an engine off a given process, for
    // installs that run engines in a dedicated deployment.
    let engine_enabled = |var: &str| -> bool {
        std::env::var(var)
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
            .unwrap_or(true)
    };
    let election = if drain_only {
        None
    } else {
        Some(
            rush_api::leader::LeaderElection::from_env(
                config_db.client.raw().clone(),
                &instance_id,
                self_metrics.clone(),
                Some(shutdown_controller.clone()),
            )
            .await?,
        )
    };
    if let Some(election) = election.as_ref() {
        // Legacy alert-rules engine retired — Monitors (monitor_engine) is the single
        // alerting system. The alert_engine module is kept only for the shared
        // notification infrastructure (SmtpConfig, send_channel_notification) that
        // Monitors and the anomaly engine use; the rule-evaluation loop no longer runs.
        if engine_enabled("RUSH_RUN_SLO_ENGINE") {
            slo_engine::spawn_slo_engine(
                config_db.clone(),
                ch.clone(),
                admin_ch.clone(),
                self_metrics.clone(),
                election.lease(rush_api::leader::SLOS),
                smtp_config.clone(),
            );
        } else {
            tracing::info!(
                "in-process slo engine disabled (RUSH_RUN_SLO_ENGINE=false); expecting a dedicated slo-engine deployment"
            );
        }

        // Anomaly detection engine — evaluates anomaly rules, persists events, and
        // sends notifications. Prometheus-source rules are evaluated in-process.
        //
        // Runs in-process by default. The chart can instead run a dedicated
        // `anomaly_engine` Deployment and set RUSH_RUN_ANOMALY_ENGINE=false here;
        // both take the same lease, so running both is also safe.
        let run_anomaly_in_process = std::env::var("RUSH_RUN_ANOMALY_ENGINE")
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
            .unwrap_or(true);
        if run_anomaly_in_process {
            anomaly_engine::spawn_anomaly_engine(
                config_db.clone(),
                ch.clone(),
                admin_ch.clone(),
                smtp_config.clone(),
                self_metrics.clone(),
                election.lease(rush_api::leader::ANOMALIES),
            );
        } else {
            tracing::info!(
                "in-process anomaly engine disabled (RUSH_RUN_ANOMALY_ENGINE=false); expecting a dedicated anomaly-engine deployment"
            );
        }
        retention_enforcer::spawn_retention_enforcer(
            admin_ch.clone(),
            wide_config.clone(),
            config_db.clone(),
            self_metrics.clone(),
            election.lease(rush_api::leader::RETENTION),
            audit.clone(),
        );
        // stats_engine is spawned after the ingest buffer is built (it emits buffer metrics).

        // Spawn the Datadog-style monitor engine (v2 alerting)
        if engine_enabled("RUSH_RUN_MONITOR_ENGINE") {
            monitor_engine::spawn(
                ch.clone(),
                config_db.clone(),
                smtp_config.clone(),
                self_metrics.clone(),
                election.lease(rush_api::leader::MONITORS),
            );
        } else {
            tracing::info!(
                "in-process monitor engine disabled (RUSH_RUN_MONITOR_ENGINE=false); expecting a dedicated monitor-engine deployment"
            );
        }

        // Seed built-in SIEM detection rules and spawn the SIEM detection engine
        config_db.ensure_default_detection_rules().await?;
        if engine_enabled("RUSH_RUN_SIEM_ENGINE") {
            siem_engine::spawn(
                ch.clone(),
                config_db.clone(),
                self_metrics.clone(),
                election.lease(rush_api::leader::DETECTIONS),
                smtp_config.clone(),
            );
        } else {
            tracing::info!(
                "in-process siem engine disabled (RUSH_RUN_SIEM_ENGINE=false); expecting a dedicated siem-engine deployment"
            );
        }
    } // end `if !drain_only` (background engines)

    // ── Durable write path: spool + writer ──
    let spool_dir = std::env::var("RUSH_SPOOL_DIR").unwrap_or_else(|_| "./data/spool".to_string());
    let spool_max_bytes: u64 = std::env::var("RUSH_SPOOL_MAX_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_147_483_648); // 2 GiB default

    // Backend selection. Disk is the default and needs no object store. The
    // object-store backend is opt-in via RUSH_BUFFER_BACKEND=object_store; a
    // single-replica deployment may fall back to disk, while HA must fail closed.
    let (buffer, effective_backend) = if let Some(credentials) = &buffer_credentials {
        match build_object_store_buffer(spool_max_bytes, credentials).await {
            Ok(b) => {
                tracing::info!(
                    credentials = credentials.mode(),
                    "ingest buffer backend: object_store"
                );
                (std::sync::Arc::new(b), "object_store")
            }
            Err(e) => {
                if require_object_store || expected_query_api_replicas > 1 {
                    return Err(anyhow::anyhow!(
                        "object_store buffer backend failed to initialize and disk fallback is unsafe for this deployment: {e}"
                    ));
                }
                tracing::error!(error = %e, "object_store buffer backend failed to init — falling back to disk");
                let spool = Spool::open(&spool_dir, spool_max_bytes)
                    .expect("failed to open spool directory");
                (std::sync::Arc::new(IngestBuffer::Disk(spool)), "disk")
            }
        }
    } else {
        let spool =
            Spool::open(&spool_dir, spool_max_bytes).expect("failed to open spool directory");
        (std::sync::Arc::new(IngestBuffer::Disk(spool)), "disk")
    };
    buffer_topology::validate(
        &backend,
        effective_backend,
        expected_query_api_replicas,
        drain_only,
        run_replayer,
        require_object_store,
    )?;
    let writer = storage.writer(buffer, self_metrics.clone());
    let replayer_handle = if drain_only || run_replayer {
        Some(writer.clone().spawn_replayer(shutdown_controller.clone()))
    } else {
        None
    };
    // Cross-request insert batching: only the HTTP-serving process buffers
    // ingest rows. The drain-only process never calls `write`, so it needs no
    // flusher (and must not buffer — it only replays the spool).
    if !drain_only {
        let bc = writer.batch_config();
        writer.spawn_flusher();
        tracing::info!(
            batch_rows = bc.max_rows,
            batch_bytes = bc.max_bytes,
            batch_ms = bc.max_age.as_millis() as u64,
            "ingest insert batching configured"
        );
    }
    // Stats engine (emits ingest-buffer depth/age/drain metrics). API process only
    // (`election` is None only in the drain-only process).
    if let Some(election) = election.as_ref() {
        stats_engine::spawn_stats_engine(
            admin_ch.clone(),
            writer.buffer.clone(),
            self_metrics.clone(),
            instance_id,
            election.lease(rush_api::leader::STATS),
        );
    }

    // Drain-worker-only: this process exists solely to drain the ingest buffer
    // into ClickHouse. Don't serve HTTP, run engines, or load the firewall.
    if drain_only {
        let _metrics_server =
            rush_api::worker_metrics::spawn(self_metrics.clone(), shutdown_controller.clone())
                .await?;
        tracing::info!(
            backend = effective_backend,
            "RUSH_DRAIN_WORKER_ONLY — draining ingest buffer to ClickHouse; not serving HTTP"
        );
        shutdown_signal(shutdown_controller.clone(), audit.clone()).await;
        graceful_shutdown_drain(writer, shutdown_controller, replayer_handle).await;
        return Ok(());
    }

    // Metric firewall: load compiled rules now, then refresh periodically so
    // changes (incl. from other replicas) propagate to the ingest hot path.
    if let Ok(fw) = config_db.compiled_metric_firewall().await {
        if let Ok(mut g) = writer.firewall.write() {
            *g = Arc::new(fw);
        }
    }
    {
        let fw_handle = writer.firewall.clone();
        let cdb = config_db.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(30));
            loop {
                tick.tick().await;
                if let Ok(fw) = cdb.compiled_metric_firewall().await {
                    if let Ok(mut g) = fw_handle.write() {
                        *g = Arc::new(fw);
                    }
                }
            }
        });
    }

    // Spawn usage tracker (fire-and-forget signal usage tracking)
    let usage = usage_tracker::spawn(admin_ch.clone(), self_metrics.clone());

    // Spawn usage accumulator (per-tenant ingest metering)
    let usage_accumulator = UsageAccumulator::with_metrics(self_metrics.clone());
    usage_accumulator.spawn_flusher(admin_ch.clone());

    handlers::auth::validate_login_rate_limit_secret()
        .map_err(|error| anyhow::anyhow!("invalid login rate-limit configuration: {error}"))?;
    let login_account_limit_per_minute =
        handlers::auth::login_limit_from_env("RUSH_LOGIN_ACCOUNT_LIMIT_PER_MINUTE", 10)
            .map_err(|error| anyhow::anyhow!("invalid login rate-limit configuration: {error}"))?;
    let login_ip_limit_per_minute =
        handlers::auth::login_limit_from_env("RUSH_LOGIN_IP_LIMIT_PER_MINUTE", 50)
            .map_err(|error| anyhow::anyhow!("invalid login rate-limit configuration: {error}"))?;
    let trusted_proxy_cidrs = std::sync::Arc::new(
        handlers::auth::trusted_proxy_cidrs_from_env()
            .map_err(|error| anyhow::anyhow!("invalid trusted-proxy configuration: {error}"))?,
    );
    let login_limiter: std::sync::Arc<dashmap::DashMap<String, (u32, std::time::Instant)>> =
        std::sync::Arc::new(dashmap::DashMap::new());

    // Spawn background task to evict stale rate-limiter entries (M7)
    {
        let limiter_clone = login_limiter.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                interval.tick().await;
                // Hard cap: if oversized (e.g. IP flood), evict aggressively.
                if limiter_clone.len() > 100_000 {
                    limiter_clone
                        .retain(|_, (_, ts)| ts.elapsed() < std::time::Duration::from_secs(5));
                } else {
                    limiter_clone
                        .retain(|_, (_, ts)| ts.elapsed() < std::time::Duration::from_secs(60));
                }
            }
        });
    }

    let ingest_key_limiter = Arc::new(rush_api::ingest_rate::IngestRate::open(&config_db).await?);
    let frontend_telemetry_limiter: Arc<dashmap::DashMap<String, (u64, std::time::Instant)>> =
        std::sync::Arc::new(dashmap::DashMap::new());

    {
        let limiter = frontend_telemetry_limiter.clone();
        let keys = ingest_key_limiter.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                interval.tick().await;
                keys.cleanup().await;
                limiter.retain(|_, (_, started)| {
                    started.elapsed() < std::time::Duration::from_secs(60)
                });
            }
        });
    }

    // Spawn background task to proactively evict stale suggest cache entries.
    // Without this, entries queried once but never again persist forever.
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            let cache = handlers::suggest::suggest_cache();
            if cache.len() > 10_000 {
                cache.retain(|_, (_, ts)| ts.elapsed() < std::time::Duration::from_secs(5));
            } else {
                cache.retain(|_, (_, ts)| ts.elapsed() < std::time::Duration::from_secs(30));
            }
        }
    });

    // API-managed integration collector supervisor. It is opt-in and feature
    // gated so the community binary never launches paid collectors. Only the
    // replica holding the collectors lease runs them.
    let mut collector_manager = rush_api::integrations::CollectorManager::new(config_db.clone());
    if let Some(election) = election.as_ref().filter(|_| collector_manager.enabled()) {
        collector_manager =
            collector_manager.with_lease(election.lease(rush_api::leader::COLLECTORS));
    }
    let collectors = std::sync::Arc::new(collector_manager);
    collectors.spawn_reconciler();

    let shutdown_audit = audit.clone();
    let state = AppState {
        diagnostics: handlers::health::Diagnostics::start(
            config_db.clone(),
            shutdown_controller.clone(),
        )?,
        ch,
        admin_ch,
        writer,
        config_db,
        usage,
        usage_accumulator,
        config: wide_config,
        cors_policy,
        login_limiter,
        login_account_limit_per_minute,
        login_ip_limit_per_minute,
        trusted_proxy_cidrs,
        ingest_key_limiter,
        frontend_telemetry_limiter,
        audit,
        self_metrics,
        query_governor,
        export_jobs,
        quality_cache: Arc::new(rush_api::quality_engine::QualityCache::new()),
        waste_cache: Arc::new(rush_api::quality_engine::AnalysisCache::new()),
        rum_rollups,
        dashboard_cache: Arc::new(rush_api::dashboard_cache::DashboardCache::default()),
        ingest_limits: ingest_limits.clone(),
        llm_gateway,
        collectors,
        shutdown: shutdown_controller.clone(),
    };

    if !drain_only && engine_enabled("RUSH_RUN_TELEMETRY_QUALITY_ENGINE") {
        if let Some(election) = election.as_ref() {
            rush_api::quality_engine::spawn(
                state.clone(),
                election.lease(rush_api::leader::TELEMETRY_QUALITY),
            );
        }
    }

    let inner = Router::new()
        // Trace endpoints
        .route("/api/v1/traces/{trace_id}", get(handlers::traces::get_trace))
        .route(
            "/api/v1/traces/sampling-preview",
            post(handlers::trace_sampling::preview)
                .layer(DefaultBodyLimit::max(handlers::trace_sampling::MAX_BODY_BYTES)),
        )
        .route("/api/v1/traces/sampling-options", get(handlers::trace_sampling::options))
        .route(
            "/api/v1/settings/trace-sampling",
            get(handlers::trace_sampling::get_draft)
                .put(handlers::trace_sampling::put_draft)
                .layer(DefaultBodyLimit::max(handlers::trace_sampling::MAX_BODY_BYTES)),
        )
        // Jaeger-compatible query API (for Grafana's built-in Jaeger data source).
        // Mount behind /t/{tenant}/jaeger; auth via tenant-scoped API key.
        .route("/jaeger/api/services", get(handlers::jaeger::services))
        .route("/jaeger/api/services/{service}/operations", get(handlers::jaeger::operations))
        .route("/jaeger/api/traces", get(handlers::jaeger::search))
        .route("/jaeger/api/traces/{trace_id}", get(handlers::jaeger::get_trace))
        .route("/jaeger/api/dependencies", get(handlers::jaeger::dependencies))
        // Query endpoints
        .route("/api/v1/query", post(handlers::query::execute_query))
        .route("/api/v1/query/execute", post(handlers::query_contract::execute))
        .route("/api/v1/query/schema", get(handlers::query_contract::schema))
        .route("/api/v1/query/count", post(handlers::query::count_query))
        .route("/api/v1/query/group", post(handlers::query::group_query))
        .route("/api/v1/query/timeseries", post(handlers::query::timeseries_query))
        .route("/api/v1/query/metric-previews", post(handlers::metrics::metric_previews))
        .route("/api/v1/query/scatter", post(handlers::dashboard_panels::scatter))
        .route("/api/v1/explore/search", post(handlers::explore::search))
        .route("/api/v1/explore/diagnose", post(handlers::query_diagnostics::diagnose))
        .route("/api/v1/settings/log-views", get(handlers::log_views::get).put(handlers::log_views::put))
        // Identity behind the current credential (session or API key)
        .route("/api/v1/whoami", get(handlers::whoami::whoami))
        // Saved Explore queries: private to the owner or shared with the tenant
        .route("/api/v1/saved-queries", get(handlers::saved_queries::list).post(handlers::saved_queries::create))
        .route(
            "/api/v1/saved-queries/{id}",
            get(handlers::saved_queries::get)
                .put(handlers::saved_queries::update)
                .delete(handlers::saved_queries::delete),
        )
        // Export current query + results (CSV/JSON), capped by export_max_rows
        .route("/api/v1/query/export", post(handlers::query::export_query))
        // BubbleUp comparison analysis
        .route("/api/v1/bubbleup", post(handlers::bubbleup::bubbleup))
        // Log endpoints
        .route("/api/v1/logs", post(handlers::logs::query_logs))
        .route("/api/v1/logs/suggest", post(handlers::suggest::suggest_log_values))
        .route("/api/v1/logs/detail", post(handlers::logs::get_log_detail))
        .route("/api/v1/logs/context", post(handlers::logs::get_log_context))
        .route("/api/v1/logs/count", post(handlers::logs::count_logs))
        .route("/api/v1/logs/histogram", post(handlers::logs::log_histogram))
        .route("/api/v1/logs/group", post(handlers::logs::group_logs))
        .route("/api/v1/logs/patterns", post(handlers::dashboard_panels::patterns))
        .route("/api/v1/logs/export", post(handlers::logs::export_logs))
        .route(
            "/api/v1/exports/{id}",
            get(handlers::export::get_export_job).delete(handlers::export::cancel_export_job),
        )
        .route(
            "/api/v1/exports/{id}/download",
            get(handlers::export::download_export_job),
        )
        // Service catalog
        .route("/api/v1/services", get(handlers::services::list_services))
        .route("/api/v1/services/graph", get(handlers::services::service_graph))
        .route("/api/v1/services/signals", get(handlers::services::service_signals))
        .route("/api/v1/services/overview", get(handlers::services::service_overview))
        .route("/api/v1/services/time-breakdown", get(handlers::services::service_time_breakdown))
        .route("/api/v1/services/tag-breakdown", get(handlers::services::service_tag_breakdown))
        .route("/api/v1/services/time-breakdown/timeseries", get(handlers::services::service_time_breakdown_timeseries))
        .route("/api/v1/services/latency-histogram", get(handlers::services::service_latency_histogram))
        .route("/api/v1/services/endpoints", get(handlers::services::service_endpoints))
        .route("/api/v1/services/errors", get(handlers::services::service_errors))
        // SRE-agent gateway: live runs and agent-owned templates are proxied,
        // while stored session history is served directly from query-api.
        .route(
            "/api/v1/investigate",
            post(handlers::sre_proxy::investigate).layer(DefaultBodyLimit::max(
                handlers::sre_proxy::MAX_INVESTIGATE_BODY_BYTES,
            )),
        )
        .route("/api/v1/sessions", get(handlers::sre_sessions::list_sessions))
        .route("/api/v1/sessions/{id}/dashboard-draft", post(handlers::dashboard_drafts::create_draft))
        .route(
            "/api/v1/sessions/{id}",
            get(handlers::sre_sessions::get_session)
                .delete(handlers::sre_sessions::delete_session),
        )
        .route("/api/v1/investigation-templates", get(handlers::sre_proxy::list_investigation_templates))
        // Private SRE-agent data plane. The outer middleware accepts the shared
        // internal credential only for this route set and the normal query APIs.
        .route("/api/v1/internal/sre/context", post(handlers::sre_internal::context))
        .route("/api/v1/internal/sre/notebooks", get(handlers::notebooks::list_notebooks).post(handlers::notebooks::create_notebook))
        .route("/api/v1/internal/sre/notebooks/{id}", get(handlers::notebooks::get_notebook))
        .route("/api/v1/internal/sre/notebooks/{id}/cells", post(handlers::notebooks::create_cell))
        .route(
            "/api/v1/internal/sre/llm/chat",
            post(handlers::llm_providers::internal_chat),
        )
        .route(
            "/api/v1/internal/sre/llm/ready",
            get(handlers::llm_providers::internal_ready),
        )
        .route(
            "/api/v1/internal/sre/sessions",
            get(handlers::sre_internal::list_sessions).post(handlers::sre_internal::create_session),
        )
        .route(
            "/api/v1/internal/sre/sessions/{id}",
            get(handlers::sre_internal::get_session)
                .patch(handlers::sre_internal::update_session)
                .delete(handlers::sre_internal::delete_session),
        )
        .route(
            "/api/v1/internal/sre/sessions/{id}/turns",
            get(handlers::sre_internal::get_turns).post(handlers::sre_internal::add_turn),
        )
        // Natural language query parsing (LLM-powered)
        .route("/api/v1/parse-query", post(handlers::parse_query::parse_query))
        .route("/api/v1/parse-promql", post(handlers::parse_promql::parse_promql))
        // Field suggestions
        .route(
            "/api/v1/suggest/{field}",
            get(handlers::suggest::suggest_values),
        )
        // Incident notebook endpoints
        .route(
            "/api/v1/notebooks",
            get(handlers::notebooks::list_notebooks).post(handlers::notebooks::create_notebook),
        )
        .route(
            "/api/v1/notebooks/{id}",
            get(handlers::notebooks::get_notebook)
                .put(handlers::notebooks::update_notebook)
                .delete(handlers::notebooks::delete_notebook),
        )
        .route(
            "/api/v1/notebooks/{id}/cells",
            post(handlers::notebooks::create_cell),
        )
        .route(
            "/api/v1/notebooks/{id}/cells/reorder",
            post(handlers::notebooks::reorder_cells),
        )
        .route(
            "/api/v1/notebooks/{id}/cells/{cell_id}",
            put(handlers::notebooks::update_cell).delete(handlers::notebooks::delete_cell),
        )
        // Dashboard endpoints
        .route(
            "/api/v1/dashboards",
            get(handlers::dashboards::list_dashboards).post(handlers::dashboards::create_dashboard),
        )
        .route(
            "/api/v1/dashboards/import",
            post(handlers::dashboards::import_dashboard),
        )
        .route(
            "/api/v1/dashboards/{id}",
            get(handlers::dashboards::get_dashboard)
                .put(handlers::dashboards::update_dashboard)
                .delete(handlers::dashboards::delete_dashboard),
        )
        .route(
            "/api/v1/dashboards/{id}/widgets",
            post(handlers::dashboards::create_widget),
        )
        .route(
            "/api/v1/dashboards/{id}/widgets/{wid}",
            put(handlers::dashboards::update_widget).delete(handlers::dashboards::delete_widget),
        )
        .route(
            "/api/v1/dashboards/{id}/export",
            get(handlers::dashboards::export_dashboard),
        )
        .route(
            "/api/v1/dashboards/{id}/versions",
            get(handlers::dashboards::list_dashboard_versions),
        )
        .route(
            "/api/v1/dashboards/{id}/versions/{version_id}",
            get(handlers::dashboards::get_dashboard_version),
        )
        .route(
            "/api/v1/dashboards/{id}/versions/{version_id}/restore",
            post(handlers::dashboards::restore_dashboard_version),
        )
        // Dashboard template endpoints
        .route(
            "/api/v1/dashboard-templates",
            get(handlers::dashboards::list_dashboard_templates),
        )
        .route(
            "/api/v1/dashboard-templates/{tid}/create",
            post(handlers::dashboards::create_from_template),
        )
        // Notification channels
        .route(
            "/api/v1/channels",
            get(handlers::alerts::list_channels).post(handlers::alerts::create_channel),
        )
        .route(
            "/api/v1/channels/{id}",
            put(handlers::alerts::update_channel).delete(handlers::alerts::delete_channel),
        )
        .route(
            "/api/v1/channels/{id}/notify",
            post(handlers::alerts::notify_channel),
        )
        .route(
            "/api/v1/channels/{id}/test",
            post(handlers::alerts::test_channel),
        )
        .route(
            "/api/v1/notifications/log",
            get(handlers::alerts::list_notification_log),
        )
        .route(
            "/api/v1/alert-routes",
            get(handlers::alerts::list_alert_routes)
                .post(handlers::alerts::create_alert_route),
        )
        .route(
            "/api/v1/alert-routes/{id}",
            put(handlers::alerts::update_alert_route)
                .delete(handlers::alerts::delete_alert_route),
        )
        // Legacy alert-rules endpoints removed (system retired in favor of Monitors).
        // Trace Funnels
        .route(
            "/api/v1/funnels",
            get(handlers::funnels::list_funnels).post(handlers::funnels::create_funnel),
        )
        .route(
            "/api/v1/funnels/{id}",
            put(handlers::funnels::update_funnel).delete(handlers::funnels::delete_funnel),
        )
        .route(
            "/api/v1/funnels/{id}/run",
            post(handlers::funnels::run_funnel),
        )
        .route(
            "/api/v1/funnels/{id}/explain",
            post(handlers::funnels::explain),
        )
        .route(
            "/api/v1/funnels/{id}/drop-offs",
            post(handlers::funnels::funnel_traces)
                .layer(axum::Extension(handlers::funnels::TraceGroup::Dropped)),
        )
        .route(
            "/api/v1/funnels/{id}/traces",
            post(handlers::funnels::funnel_traces)
                .layer(axum::Extension(handlers::funnels::TraceGroup::Reached)),
        )
        // Maintenance Windows
        .route(
            "/api/v1/maintenance-windows",
            get(handlers::maintenance::list_windows).post(handlers::maintenance::create_window),
        )
        .route(
            "/api/v1/maintenance-windows/{id}",
            delete(handlers::maintenance::delete_window),
        )
        // Monitors (Datadog-style v2 alerting)
        .route(
            "/api/v1/monitors",
            get(handlers::monitors::list_monitors).post(handlers::monitors::create_monitor),
        )
        .route(
            "/api/v1/monitors/autocomplete",
            get(handlers::monitors::autocomplete),
        )
        .route(
            "/api/v1/monitors/suggest",
            post(handlers::monitors::suggest),
        )
        .route(
            "/api/v1/monitors/preview",
            post(handlers::monitors::preview_monitor),
        )
        .route(
            "/api/v1/monitors/forecast/series",
            get(handlers::monitors::forecast_series),
        )
        .route(
            "/api/v1/monitors/{id}",
            get(handlers::monitors::get_monitor)
                .put(handlers::monitors::update_monitor)
                .delete(handlers::monitors::delete_monitor),
        )
        .route(
            "/api/v1/monitors/{id}/preview",
            get(handlers::monitors::saved_monitor_preview),
        )
        .route(
            "/api/v1/monitors/{id}/events",
            get(handlers::monitors::list_monitor_events),
        )
        .route(
            "/api/v1/monitors/{id}/mute",
            post(handlers::monitors::mute_monitor),
        )
        .route(
            "/api/v1/monitors/{id}/unmute",
            post(handlers::monitors::unmute_monitor),
        )
        // SLOs
        .route(
            "/api/v1/slos",
            get(handlers::slos::list_slos).post(handlers::slos::create_slo),
        )
        .route(
            "/api/v1/slos/{id}",
            get(handlers::slos::get_slo)
                .put(handlers::slos::update_slo)
                .delete(handlers::slos::delete_slo),
        )
        .route(
            "/api/v1/slos/{id}/events",
            get(handlers::slos::list_slo_events),
        )
        .route(
            "/api/v1/slos/{id}/maintenance-exclusions",
            put(handlers::slos::replace_maintenance_exclusions),
        )
        // Anomaly rules
        .route(
            "/api/v1/anomaly-rules",
            get(handlers::anomalies::list_anomaly_rules)
                .post(handlers::anomalies::create_anomaly_rule),
        )
        .route(
            "/api/v1/anomaly-rules/{id}",
            get(handlers::anomalies::get_anomaly_rule)
                .put(handlers::anomalies::update_anomaly_rule)
                .delete(handlers::anomalies::delete_anomaly_rule),
        )
        .route(
            "/api/v1/anomaly-events",
            get(handlers::anomalies::list_all_anomaly_events),
        )
        .route(
            "/api/v1/anomaly-events/{event_id}",
            get(handlers::anomalies::get_anomaly_event),
        )
        .route(
            "/api/v1/anomaly-events/{event_id}/correlations",
            get(handlers::anomalies::get_event_correlations),
        )
        .route(
            "/api/v1/anomaly-events/{event_id}/evidence",
            post(handlers::anomalies::event_evidence),
        )
        .route(
            "/api/v1/anomaly-events/{event_id}/analyze",
            post(handlers::anomalies::analyze_anomaly_event),
        )
        .route("/api/v1/insights", get(handlers::insights::get_insights))
        .route("/api/v1/telemetry-quality", get(handlers::telemetry_quality::get_quality))
        .route("/api/v1/setup/status", get(handlers::setup::status))
        .route("/api/v1/noise-waste", get(handlers::noise_waste::get_advisor))
        // SIEM Detection rules
        .route(
            "/api/v1/detection/rules",
            get(handlers::detection::list_detection_rules)
                .post(handlers::detection::create_detection_rule),
        )
        .route(
            "/api/v1/detection/rules/{id}",
            get(handlers::detection::get_detection_rule)
                .put(handlers::detection::update_detection_rule)
                .delete(handlers::detection::delete_detection_rule),
        )
        .route(
            "/api/v1/detection/rules/{id}/test",
            post(handlers::detection::test_detection_rule),
        )
        .route(
            "/api/v1/detection/events",
            get(handlers::detection::list_detection_events),
        )
        // Prometheus-compatible metrics API (for Grafana)
        .route(
            "/prom/api/v1/query",
            get(handlers::metrics::prom_query).post(handlers::metrics::prom_query_post),
        )
        .route(
            "/prom/api/v1/query_range",
            get(handlers::metrics::prom_query_range).post(handlers::metrics::prom_query_range_post),
        )
        .route(
            "/prom/api/v1/series",
            get(handlers::metrics::prom_series).post(handlers::metrics::prom_series_post),
        )
        .route(
            "/prom/api/v1/labels",
            get(handlers::metrics::prom_labels).post(handlers::metrics::prom_labels),
        )
        .route(
            "/prom/api/v1/label/{name}/values",
            get(handlers::metrics::prom_label_values),
        )
        // Prometheus remote write
        .route(
            "/prom/api/v1/write",
            post(handlers::remote_write::prom_remote_write),
        )
        // Deploy markers
        .route(
            "/api/v1/deploys/{id}/health",
            get(handlers::deployment_health::get).post(handlers::deployment_health::save),
        )
        .route(
            "/api/v1/deploys",
            get(handlers::deploys::list_deploys).post(handlers::deploys::create_deploy),
        )
        // Service Links (service → GitHub repo mapping)
        .route(
            "/api/v1/service-links",
            get(handlers::service_links::list_service_links)
                .post(handlers::service_links::create_service_link),
        )
        .route(
            "/api/v1/service-links/{service_name}",
            delete(handlers::service_links::delete_service_link),
        )
        // Internal-only audit sink for source-code reads performed by sre-agent.
        .route(
            "/api/v1/internal/repository-access-audit",
            post(handlers::repository_access::audit_repository_access),
        )
        // Feature flags (public — no auth)
        .route("/api/v1/features", get(handlers::settings::get_features))
        .route("/api/v1/license", get(handlers::license::get_license))
        // Global Explore defaults (admin-only setters, read through /features).
        .route("/api/v1/settings/explore-default", put(handlers::settings::set_explore_default))
        .route("/api/v1/settings/guest-access", get(handlers::settings::get_guest_access).put(handlers::settings::set_guest_access))
        .route("/api/v1/settings/export-max-rows", put(handlers::settings::set_export_max_rows))
        .route(
            "/api/v1/settings/query-limits",
            get(handlers::settings::get_query_limits).put(handlers::settings::set_query_limits),
        )
        .route("/api/v1/settings/config", get(handlers::settings::get_runtime_config))
        .route(
            "/api/v1/settings/password-policy",
            get(handlers::settings::get_password_policy).put(handlers::settings::set_password_policy),
        )
        .route(
            "/api/v1/settings/session-policy",
            get(handlers::settings::get_session_policy).put(handlers::settings::set_session_policy),
        )
        .route(
            "/api/v1/settings/sre-agent",
            get(handlers::settings::get_sre_agent_settings).put(handlers::settings::set_sre_agent_settings),
        )
        .route(
            "/api/v1/settings/sre-agent/models",
            get(handlers::settings::list_sre_agent_models),
        )
        .route(
            "/api/v1/settings/llm/providers",
            get(handlers::llm_providers::list_providers)
                .post(handlers::llm_providers::create_provider),
        )
        .route(
            "/api/v1/settings/llm/providers/{id}",
            axum::routing::put(handlers::llm_providers::update_provider)
                .delete(handlers::llm_providers::delete_provider),
        )
        .route(
            "/api/v1/settings/llm/providers/{id}/models",
            get(handlers::llm_providers::discover_models),
        )
        .route(
            "/api/v1/settings/llm/models",
            get(handlers::llm_providers::list_models)
                .post(handlers::llm_providers::create_model),
        )
        .route(
            "/api/v1/settings/llm/models/{id}",
            axum::routing::put(handlers::llm_providers::update_model)
                .delete(handlers::llm_providers::delete_model),
        )
        // User-facing model/thinking menu (the admin-defined policy). Any
        // authenticated user can read it to populate the investigation pickers.
        .route(
            "/api/v1/sre-agent/options",
            get(handlers::settings::get_sre_agent_options),
        )
        .route(
            "/api/v1/settings/deploy-markers",
            get(handlers::settings::get_deploy_markers_setting).put(handlers::settings::set_deploy_markers_setting),
        )
        .route(
            "/api/v1/settings/rum",
            get(handlers::settings::get_rum_setting).put(handlers::settings::set_rum_setting),
        )
        .route(
            "/api/v1/settings/cloudwatch",
            get(handlers::settings::get_cloudwatch_setting).put(handlers::settings::set_cloudwatch_setting),
        )
        // API Keys (settings)
        .route(
            "/api/v1/api-keys",
            get(handlers::settings::list_api_keys).post(handlers::settings::create_api_key),
        )
        .route(
            "/api/v1/api-keys/{id}",
            delete(handlers::settings::delete_api_key),
        )
        // Custom skills (user-defined investigation playbooks)
        .route(
            "/api/v1/custom-skills",
            get(handlers::custom_skills::list_custom_skills)
                .post(handlers::custom_skills::create_custom_skill),
        )
        .route(
            "/api/v1/custom-skills/{id}",
            get(handlers::custom_skills::get_custom_skill)
                .put(handlers::custom_skills::update_custom_skill)
                .delete(handlers::custom_skills::delete_custom_skill),
        )
        // Tenants (multi-tenant isolation boundaries)
        .route(
            "/api/v1/tenants",
            get(handlers::tenants::list_tenants)
                .post(handlers::tenants::create_tenant),
        )
        .route(
            "/api/v1/tenants/{id}",
            delete(handlers::tenants::delete_tenant),
        )
        .route(
            "/api/v1/tenants/{id}/toggle",
            put(handlers::tenants::toggle_tenant),
        )
        .route(
            "/api/v1/tenants/{id}/auth",
            put(handlers::tenants::set_auth_required),
        )
        .route(
            "/api/v1/tenants/{id}/ingest-auth",
            put(handlers::tenants::set_ingest_auth_required),
        )
        // Per-tenant ingest signal enable/disable (logs / apm / metrics / rum)
        .route(
            "/api/v1/tenants/{id}/signals",
            get(handlers::tenants::get_tenant_signals)
                .put(handlers::tenants::set_tenant_signals),
        )
        // Global retention caps (default + per-signal maximums)
        .route(
            "/api/v1/retention/global",
            get(handlers::retention::get_global_retention)
                .put(handlers::retention::set_global_retention),
        )
        // Ingest buffer status (durable spool depth + backend)
        .route("/api/v1/ingest/buffer", get(handlers::ingest_buffer::buffer_status))
        // Metric firewall (ingest-time block / drop-label rules)
        .route(
            "/api/v1/metric-firewall",
            get(handlers::metric_firewall::list)
                .post(handlers::metric_firewall::create),
        )
        .route(
            "/api/v1/metric-firewall/{id}",
            put(handlers::metric_firewall::update)
                .delete(handlers::metric_firewall::delete),
        )
        .route(
            "/api/v1/metric-firewall/preview",
            post(handlers::metric_firewall::preview).layer(DefaultBodyLimit::max(
                handlers::metric_firewall::MAX_PREVIEW_BODY_BYTES,
            )),
        )
        // Tenant retention overrides
        .route(
            "/api/v1/tenants/{id}/retention",
            get(handlers::retention::get_tenant_retention)
                .put(handlers::retention::set_tenant_retention),
        )
        .route(
            "/api/v1/tenants/{id}/retention-metadata",
            get(handlers::retention::tenant_retention_metadata),
        )
        .route(
            "/api/v1/tenants/{id}/retention-rules",
            get(handlers::retention::get_tenant_retention_rules)
                .put(handlers::retention::set_tenant_retention_rules),
        )
        .route(
            "/api/v1/tenants/{id}/retention/{signal}",
            delete(handlers::retention::delete_tenant_retention),
        )
        // Users (user management)
        .route(
            "/api/v1/users",
            get(handlers::users::list_users)
                .post(handlers::users::create_user),
        )
        .route(
            "/api/v1/users/{id}",
            delete(handlers::users::delete_user),
        )
        .route(
            "/api/v1/users/{id}/password",
            put(handlers::users::change_password),
        )
        .route(
            "/api/v1/users/{id}/toggle",
            put(handlers::users::toggle_user),
        )
        // Groups (RBAC group management)
        .route(
            "/api/v1/groups",
            get(handlers::groups::list_groups)
                .post(handlers::groups::create_group),
        )
        .route(
            "/api/v1/groups/{id}",
            put(handlers::groups::update_group)
                .delete(handlers::groups::delete_group),
        )
        .route(
            "/api/v1/groups/{id}/tenants",
            put(handlers::groups::set_group_tenants),
        )
        // User group membership
        .route(
            "/api/v1/users/{user_id}/groups",
            get(handlers::groups::get_user_groups)
                .put(handlers::groups::set_user_groups),
        )
        // Dedicated session-authenticated, restricted health telemetry for this UI.
        // General RUM/telemetry ingestion continues to require ingest credentials.
        .route(
            "/api/v1/frontend/telemetry",
            post(handlers::frontend_telemetry::ingest)
                .layer(DefaultBodyLimit::max(handlers::frontend_telemetry::MAX_BODY_BYTES)),
        )
        // RUM (Real User Monitoring)
        .route("/api/v1/rum/ingest", post(handlers::rum::ingest))
        .route("/api/v1/rum/apps", get(handlers::rum::list_apps))
        .route("/api/v1/rum/cohorts", get(handlers::rum::returning_users))
        .route("/api/v1/rum/query", post(handlers::rum::query_events))
        .route("/api/v1/rum/vitals", post(handlers::rum::vitals))
        .route("/api/v1/rum/pages", post(handlers::rum::pages))
        .route("/api/v1/rum/overview", post(handlers::rum::app_overview))
        .route("/api/v1/rum/errors", post(handlers::rum::errors))
        .route("/api/v1/rum/errors/{fingerprint}", get(handlers::rum::error_detail))
        .route(
            "/api/v1/rum/errors/{fingerprint}/status",
            post(handlers::rum::set_error_status),
        )
        .route(
            "/api/v1/rum/sourcemaps",
            get(handlers::rum::list_sourcemaps)
                .post(handlers::rum::upload_sourcemap)
                .delete(handlers::rum::delete_sourcemap)
                .layer(DefaultBodyLimit::max(handlers::rum::MAX_SOURCEMAP_BODY_BYTES)),
        )
        .route("/api/v1/rum/sessions", post(handlers::rum::sessions))
        .route("/api/v1/rum/summary", post(handlers::rum::summary))
        .route(
            "/api/v1/rum/config/{app_name}",
            get(handlers::rum::get_config).put(handlers::rum::put_config),
        )
        .route("/api/v1/rum/analytics/batch", post(handlers::rum::analytics_batch))
        .route("/api/v1/rum/analytics/overview", post(handlers::rum::analytics_overview))
        .route("/api/v1/rum/analytics/breakdown", post(handlers::rum::analytics_breakdown))
        .route("/api/v1/rum/page-backend", post(handlers::rum::page_backend))
        .route("/api/v1/rum/heatmap", post(handlers::rum::heatmap))
        .route("/api/v1/rum/session/{id}", get(handlers::rum::session_detail))
        .route("/api/v1/rum/session/{id}/traces", get(handlers::rum::session_traces))
        .route("/api/v1/rum/trace/{trace_id}/session", get(handlers::rum::trace_session))
        .route("/api/v1/rum/replay/ingest", post(handlers::rum::ingest_replay))
        .route("/api/v1/rum/replay/available/{app_name}", get(handlers::rum::list_replay_sessions))
        .route(
            "/api/v1/rum/replay/{id}",
            get(handlers::rum::get_replay).delete(handlers::rum::delete_replay),
        )
        // Browser CSP telemetry is intentionally public so login/SSO violations
        // can report before a session exists. Its body has a tighter route cap.
        .route(
            "/api/v1/security/csp-report",
            post(handlers::csp_reports::ingest_csp_report).layer(
                DefaultBodyLimit::max(handlers::csp_reports::MAX_CSP_REPORT_BYTES),
            ),
        )
        // ArgoCD integration
        .route("/api/v1/argocd/applications", get(handlers::argocd::list_applications))
        .route("/api/v1/argocd/applications/{name}", get(handlers::argocd::get_application))
        .route("/api/v1/argocd/applicationsets", get(handlers::argocd::list_applicationsets))
        .route("/api/v1/fluxcd/resources", get(handlers::fluxcd::list_resources))
        .route("/api/v1/fluxcd/sources", get(handlers::fluxcd::list_sources))
        .route("/api/v1/fluxcd/resources/{kind}/{name}", get(handlers::fluxcd::get_resource))
        .route("/api/v1/kubernetes/summary", get(handlers::kubernetes::summary))
        .route("/api/v1/kubernetes/namespaces", get(handlers::kubernetes::list_namespaces))
        .route("/api/v1/kubernetes/resources/{kind}", get(handlers::kubernetes::list_resources))
        .route("/api/v1/kubernetes/resources/{kind}/{namespace}/{name}", get(handlers::kubernetes::get_resource))
        // Stats
        .route("/api/v1/stats", post(handlers::stats::get_stats))
        .route("/api/v1/stats/partitions", axum::routing::get(handlers::stats::get_storage_partitions))
        // Signal usage
        .route("/api/v1/usage", get(handlers::usage::get_usage))
        .route("/api/v1/usage/cardinality/{metric}", get(handlers::usage::get_label_breakdown))
        // Usage metering (per-tenant ingest volume)
        .route("/api/v1/usage/summary", get(handlers::usage_metering::usage_summary))
        .route("/api/v1/usage/breakdown", get(handlers::usage_metering::usage_breakdown))
        .route("/api/v1/usage/tenant-breakdown", get(handlers::usage_metering::usage_tenant_breakdown))
        .route("/api/v1/usage/tenants", get(handlers::usage_metering::usage_tenants))
        // ═══ Datadog Agent Ingestion ═══
        // Logs (agent log forwarder sends to {logs_dd_url}/api/v2/logs)
        .route("/datadog/v1/input", post(handlers::dd_logs::ingest_logs))
        .route("/api/v2/logs", post(handlers::dd_logs::ingest_logs))
        .route("/api/v2/logs/t/{tenant}", post(handlers::dd_logs::ingest_logs_with_tenant))
        // Metrics
        .route("/datadog/api/v1/series", post(handlers::dd_metrics::ingest_v1))
        .route("/datadog/api/v2/series", post(handlers::dd_metrics::ingest_v2))
        .route("/datadog/api/v1/check_run", post(handlers::dd_metrics::check_run))
        // Traces (dd-trace libs use PUT, dd-agent trace writer uses POST)
        .route("/datadog/api/v0.2/traces", any(handlers::dd_traces::ingest_agent))
        .route("/datadog/v0.3/traces", any(handlers::dd_traces::ingest_v03))
        .route("/datadog/v0.4/traces", any(handlers::dd_traces::ingest_v04))
        // ═══ OTLP/HTTP Ingest (OTel Collector) ═══
        .route("/v1/traces",  post(handlers::otlp::ingest_otlp_traces))
        .route("/v1/logs",    post(handlers::otlp::ingest_otlp_logs))
        .route("/v1/metrics", post(handlers::otlp::ingest_otlp_metrics))
        .route("/v1development/profiles", post(handlers::profiles::ingest))
        .route("/api/v1/profiles", get(handlers::profiles::query))
        .route("/api/v1/profiles/series", get(handlers::profiles::series))
        // Vector JSON logs
        .route("/api/v1/ingest/logs", post(handlers::otlp::ingest_vector_logs))
        // ═══ AWS CloudWatch Logs Ingestion (Kinesis Data Firehose HTTP endpoint) ═══
        // Tenant comes from the URL path and must match the scoped ingest key
        // supplied in X-Amz-Firehose-Access-Key or Authorization: Bearer.
        .route("/cloudwatch/firehose/t/{tenant}", post(handlers::cloudwatch::ingest_firehose_with_tenant))
        // Trace stats from agent trace writer
        .route("/datadog/api/v0.6/stats", any(handlers::dd_common::stub_ok))
        .route("/datadog/api/v0.2/stats", any(handlers::dd_common::stub_ok))
        // Validate & metadata stubs
        .route("/datadog/api/v1/validate", post(handlers::dd_common::validate))
        .route("/datadog/api/v1/metadata", any(handlers::dd_common::stub_ok))
        .route("/datadog/api/v2/host_metadata", any(handlers::dd_common::stub_ok))
        .route("/datadog/api/v2/events", any(handlers::dd_common::stub_ok))
        .route("/datadog/api/v1/collector", any(handlers::dd_common::stub_ok))
        .route("/datadog/intake/", any(handlers::dd_common::stub_ok))
        .route("/datadog/intake", any(handlers::dd_common::stub_ok))
        // SSO login flow (OIDC + SAML)
        .route("/auth/sso/login", get(handlers::sso::sso_login))
        .route("/auth/sso/callback", get(handlers::sso::sso_callback))
        .route(
            "/auth/sso/acs",
            post(handlers::sso::sso_acs)
                .layer(DefaultBodyLimit::max(handlers::sso::MAX_SAML_RESPONSE_BYTES)),
        )
        .route("/auth/sso/metadata", get(handlers::sso::sso_metadata))
        // SSO config admin endpoints
        .route(
            "/api/v1/sso/providers",
            get(handlers::sso::list_sso_providers).post(handlers::sso::save_sso_provider),
        )
        .route(
            "/api/v1/sso/providers/{id}",
            delete(handlers::sso::delete_sso_provider),
        )
        .route(
            "/api/v1/sso/mappings",
            get(handlers::sso::list_idp_group_mappings).post(handlers::sso::create_idp_group_mapping),
        )
        .route(
            "/api/v1/sso/mappings/{id}",
            put(handlers::sso::update_idp_group_mapping).delete(handlers::sso::delete_idp_group_mapping),
        )
        .route("/api/v1/sso/status", get(handlers::sso::sso_status))
        .route(
            "/api/v1/sso/setup-token",
            post(handlers::sso::create_setup_token),
        )
        .route(
            "/api/v1/sso/setup-token/exchange",
            post(handlers::sso::exchange_setup_token),
        )
        .route(
            "/api/v1/sso/setup-session",
            get(handlers::sso::validate_setup_session),
        )
        .route(
            "/api/v1/sso/setup-session/complete",
            post(handlers::sso::complete_setup_session),
        )
        // Auth
        .route("/api/v1/auth/login", post(handlers::auth::login))
        .route("/api/v1/auth/logout", post(handlers::auth::logout))
        .route("/api/v1/auth/me", get(handlers::auth::me))
        .route("/api/v1/auth/activity", post(handlers::auth::activity))
        .route(
            "/api/v1/auth/sessions",
            get(handlers::auth::list_sessions),
        )
        .route(
            "/api/v1/auth/sessions/{id}",
            delete(handlers::auth::revoke_session),
        )
        .route(
            "/api/v1/auth/admin/sessions",
            get(handlers::auth::list_all_sessions),
        )
        .route(
            "/api/v1/auth/admin/sessions/{id}",
            delete(handlers::auth::admin_revoke_session),
        )
        // Tamper-evident audit log (admin only)
        .route("/api/v1/audit", get(handlers::audit::list_audit))
        .route("/api/v1/audit/verify", get(handlers::audit::verify_audit))
        // Health
        .route("/healthz", get(handlers::health::healthz))
        .route("/readyz", get(handlers::health::readyz))
        .route("/shutdown", post(handlers::shutdown::shutdown))
        .route("/metrics", get(handlers::health::metrics))
        .route("/api/v1/system/diagnostics", get(handlers::health::diagnostics))
        // The same metrics for the admin Capacity page, admin session required.
        .route("/api/v1/system/metrics", get(handlers::health::system_metrics))
        // Catch-all for unmatched DD agent paths (debug logging)
        .fallback(|req: axum::http::Request<axum::body::Body>| async move {
            tracing::warn!(
                method = %req.method(),
                path = request_log_path(req.uri()),
                content_type = req.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("none"),
                "unmatched request"
            );
            (axum::http::StatusCode::NOT_FOUND, "not found")
        });

    // Edition routes receive the same auth, tenant, CSRF, CORS, limits, and
    // observability layers as core routes.
    let inner = rush_api::edition::routes(inner)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            rush_api::dashboard_cache::middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            audit_mutation_intent_middleware,
        ))
        // The outer tenant middleware resolves credentials and rewrites
        // `/t/{tenant}` before routing. Enforce the resulting tenant policy here
        // so the CORS/security/metrics layers below still wrap rejected requests.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            query_policy_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            enforce_tenant_auth_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            csrf_protection_middleware,
        ))
        .layer(state.cors_policy.layer())
        .layer(CompressionLayer::new())
        .layer(axum::middleware::from_fn(security_headers_middleware))
        // API RED self-metrics (rush_http_*). Applied as a router layer so the
        // MatchedPath (templated route) is populated by routing before it runs.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            http_metrics_middleware,
        ))
        .layer(TraceLayer::new_for_http().make_span_with(
            |request: &axum::http::Request<axum::body::Body>| {
                tracing::info_span!(
                    "http.request",
                    method = %request.method(),
                    path = request_log_path(request.uri()),
                    version = ?request.version(),
                )
            },
        ))
        // Override axum's fixed 2 MiB default with the startup-validated compressed
        // ingest ceiling. Handlers still check the actual body and record the
        // protocol/reason-specific rejection metric before decoding.
        .layer(DefaultBodyLimit::max(ingest_limits.max_compressed_bytes))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ingest_content_length_limit_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            shutdown_gate_middleware,
        ))
        // Outermost inner layer, so rejections from every layer above get the hint.
        .layer(axum::middleware::from_fn(ingest_retry_after_middleware))
        // Keep a writer handle for the graceful-shutdown flush before `state` is
        // consumed by `with_state`.
        .with_state(state.clone());

    // Wrap the whole router so tenant resolution runs BEFORE routing. This matters
    // for the `/t/{tenant}/…` URL prefix: the middleware strips it and rewrites the
    // path, and routing must then run on the rewritten path. `Router::layer` runs
    // *after* routing, so applying tenant_middleware there can't affect the match.
    let app = Router::new()
        .fallback_service(inner)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            tenant_middleware,
        ))
        .layer(axum::middleware::from_fn(
            rush_api::api_error::public_error_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            audit_client_ip_middleware,
        ))
        // Keep this layer last (outermost): every check of the client address
        // depends on it when the listener is dual-stack.
        .layer(axum::middleware::from_fn(
            rush_api::listen::canonical_peer_middleware,
        ));
    let shutdown_writer = state.writer.clone();

    rush_api::handlers::sso::validate_base_url_config()
        .map_err(|error| anyhow::anyhow!("invalid canonical URL configuration: {error}"))?;

    let listener = rush_api::listen::bind(listen_address).await?;
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        address = %listener.local_addr()?,
        backend = ?state.config.storage.backend,
        row_policies = rush_api::row_policy_supported(),
        "rush-api started"
    );

    // Graceful shutdown: on SIGINT/SIGTERM, stop accepting new connections, let
    // in-flight requests finish, then flush any buffered ingest rows so the
    // cross-request batcher never drops in-memory rows on a clean shutdown.
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal(shutdown_controller.clone(), shutdown_audit))
    .await?;
    // Engines stopped acting when shutdown began; make sure Keeper hears it so
    // another replica takes over now rather than after the lease TTL.
    rush_api::leader::wait_for_release(Duration::from_secs(3)).await;
    graceful_shutdown_drain(shutdown_writer, shutdown_controller, replayer_handle).await;

    Ok(())
}

/// Resolve when a shutdown signal (Ctrl-C / SIGTERM) is received.
///
/// A signal that starts the shutdown is audited here. `POST /shutdown` audits
/// its own request, so a signal arriving after it adds nothing.
async fn shutdown_signal(
    shutdown: rush_api::shutdown::ShutdownController,
    audit: std::sync::Arc<rush_api::audit::AuditLogger>,
) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    let signal = tokio::select! {
        _ = ctrl_c => Some("SIGINT"),
        _ = terminate => Some("SIGTERM"),
        _ = shutdown.wait_for_request() => None,
    };
    let first_request = shutdown.request();
    if let (Some(signal), true) = (signal, first_request) {
        // AUDIT: process shutdown started by a signal.
        audit
            .log(
                rush_api::audit::AuditEvent::new("system.shutdown", "system")
                    .resource("query_api", "shutdown")
                    .metadata(
                        serde_json::json!({ "trigger": "signal", "signal": signal }).to_string(),
                    ),
            )
            .await;
    }
}

/// Stop admitting work, flush in-memory batches, then keep retrying the durable
/// spool until both layers are empty. If ClickHouse stays unavailable, this
/// intentionally waits until Kubernetes' termination grace period expires
/// instead of claiming a clean shutdown and losing queued telemetry.
async fn graceful_shutdown_drain(
    writer: ChWriter,
    shutdown: rush_api::shutdown::ShutdownController,
    replayer_handle: Option<tokio::task::JoinHandle<()>>,
) {
    tracing::info!("graceful shutdown: flushing buffered ingest batches");
    writer.flush_all().await;
    shutdown.begin_drain();
    let replayer_handle =
        replayer_handle.unwrap_or_else(|| writer.clone().spawn_replayer(shutdown.clone()));

    loop {
        if writer.has_pending_batches().await {
            writer.flush_all().await;
        }
        if !writer.has_pending_batches().await
            && writer.spool_segments() == 0
            && writer.spool_bytes() == 0
        {
            shutdown.finish();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    if let Err(error) = replayer_handle.await {
        tracing::warn!(%error, "graceful shutdown: replayer task ended with an error");
    }
    tracing::info!("graceful shutdown: durable ingest queue is empty");
}

#[cfg(test)]
mod query_deadline_tests {
    use super::*;
    use axum::body::{Body, Bytes};
    use futures_util::StreamExt;
    use rush_api::self_metrics::SelfMetrics;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn governor() -> (QueryGovernor, Arc<SelfMetrics>) {
        let mut config = QueryGovernorConfig::default();
        config.interactive.global_concurrency = 1;
        config.interactive.per_tenant_concurrency = 1;
        config.interactive.queue_timeout_ms = 0;
        config.interactive.request_timeout_secs = 1;
        config.interactive.max_execution_time_secs = 1;
        let metrics = Arc::new(SelfMetrics::new());
        (
            QueryGovernor::new(config, metrics.clone()).unwrap(),
            metrics,
        )
    }

    struct DropMarker(Arc<AtomicBool>);

    impl Drop for DropMarker {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn stalled_request(dropped: Arc<AtomicBool>) -> Request {
        let marker = DropMarker(dropped);
        let first = futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"{"))]);
        let tail = futures_util::stream::once(async move {
            let _marker = marker;
            std::future::pending::<Result<Bytes, std::io::Error>>().await
        });
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query")
            .body(Body::from_stream(first.chain(tail)))
            .unwrap()
    }

    #[tokio::test]
    async fn workload_headers_cannot_increase_budgets_or_bypass_tenant_capacity() {
        let (governor, _) = governor();
        let normal = Request::builder()
            .uri("/api/v1/query")
            .body(Body::empty())
            .unwrap();
        let guard = governor
            .admit(query_workload_for_request(&normal).unwrap(), "tenant-a")
            .await
            .unwrap();
        let expected_budget = guard.budget().clone();
        for value in [
            "dashboard",
            "DASHBOARD",
            "background",
            "export",
            "integration",
            "unknown",
        ] {
            let request = Request::builder()
                .uri("/api/v1/query/timeseries")
                .header("x-rush-workload", value)
                .body(Body::empty())
                .unwrap();
            let class = query_workload_for_request(&request).unwrap();
            assert_eq!(class, WorkloadClass::Interactive);
            assert!(matches!(
                governor.admit(class, "tenant-a").await,
                Err(AdmissionError::TenantBusy { .. })
            ));
        }
        drop(guard);
        let next = governor
            .admit(WorkloadClass::Interactive, "tenant-a")
            .await
            .unwrap();
        assert_eq!(next.budget(), &expected_budget);
        assert_eq!(next.budget().max_time_range_secs, 7 * 24 * 60 * 60);
        assert_eq!(next.budget().request_timeout_secs, 1);
        assert_eq!(next.budget().max_execution_time_secs, 1);
    }

    #[tokio::test]
    async fn slow_body_times_out_before_dispatch_and_releases_query_capacity() {
        let (governor, metrics) = governor();
        let guard = governor
            .admit(WorkloadClass::Interactive, "tenant-a")
            .await
            .unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let dispatched = Arc::new(AtomicBool::new(false));
        let handler_called = dispatched.clone();
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            execute_admitted_query(
                guard,
                &metrics,
                WorkloadClass::Interactive,
                stalled_request(dropped.clone()),
                move |_| async move {
                    handler_called.store(true, Ordering::SeqCst);
                    StatusCode::OK.into_response()
                },
            ),
        )
        .await
        .expect("the query deadline must cover an incomplete body");
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert!(!dispatched.load(Ordering::SeqCst));
        assert!(
            dropped.load(Ordering::SeqCst),
            "the upload stream must be cancelled"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["error"]["code"], "query_timeout");
        assert!(
            governor
                .admit(WorkloadClass::Interactive, "tenant-a")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn cancelling_a_body_read_releases_query_capacity() {
        let (governor, metrics) = governor();
        let guard = governor
            .admit(WorkloadClass::Interactive, "tenant-a")
            .await
            .unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let mut work = Box::pin(execute_admitted_query(
            guard,
            &metrics,
            WorkloadClass::Interactive,
            stalled_request(dropped.clone()),
            |_| async { StatusCode::OK.into_response() },
        ));
        assert!(futures_util::poll!(work.as_mut()).is_pending());
        assert!(matches!(
            governor.admit(WorkloadClass::Interactive, "tenant-a").await,
            Err(AdmissionError::TenantBusy { .. })
        ));
        drop(work);
        assert!(dropped.load(Ordering::SeqCst));
        assert!(
            governor
                .admit(WorkloadClass::Interactive, "tenant-a")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn unverified_dashboard_reads_get_a_retryable_error_only_when_a_retry_can_help() {
        let (governor, metrics) = governor();
        let (day, month) = (24 * 60 * 60, 30 * 24 * 60 * 60);
        for (unverified, range_secs, expected) in [
            // Too long for interactive but within the dashboard window.
            (true, month, StatusCode::SERVICE_UNAVAILABLE),
            // Too long for the dashboard window too: a retry can't help.
            (true, 3 * month, StatusCode::BAD_REQUEST),
            (false, month, StatusCode::BAD_REQUEST),
            (true, day, StatusCode::OK),
        ] {
            let guard = governor
                .admit(WorkloadClass::Interactive, "tenant-a")
                .await
                .unwrap();
            let mut req = Request::builder()
                .uri(format!("/api/v1/query/timeseries?from=0&to={range_secs}"))
                .body(Body::empty())
                .unwrap();
            if unverified {
                req.extensions_mut().insert(UnverifiedDashboardSource {
                    dashboard_max_secs: month,
                });
            }
            let response = execute_admitted_query(
                guard,
                &metrics,
                WorkloadClass::Interactive,
                req,
                |_| async { StatusCode::OK.into_response() },
            )
            .await;
            assert_eq!(
                response.status(),
                expected,
                "unverified={unverified} range={range_secs}"
            );
            if expected == StatusCode::SERVICE_UNAVAILABLE {
                assert_eq!(response.headers()[header::RETRY_AFTER], "1");
            }
        }
        let text = metrics.render_prometheus();
        assert!(text.contains(
            "rush_query_requests_total{outcome=\"source_unverified\",workload=\"interactive\"} 1"
        ));
    }

    #[tokio::test]
    async fn deadline_preserves_valid_bodies_and_handler_dispatch() {
        let (governor, metrics) = governor();
        let guard = governor
            .admit(WorkloadClass::Interactive, "tenant-a")
            .await
            .unwrap();
        let raw = r#"{"time_range":{"from":"100","to":"130"}}"#;
        let req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query")
            .body(Body::from(raw))
            .unwrap();
        let response = execute_admitted_query(
            guard,
            &metrics,
            WorkloadClass::Interactive,
            req,
            |req| async move {
                let bytes = axum::body::to_bytes(req.into_body(), 1024).await.unwrap();
                assert_eq!(bytes, raw);
                StatusCode::OK.into_response()
            },
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            governor
                .admit(WorkloadClass::Interactive, "tenant-a")
                .await
                .is_ok()
        );
    }
}

#[cfg(test)]
mod tenant_auth_tests {
    use super::{
        CredentialKind, DashboardSourceChecks, DashboardSourceLookup, KeyLookup,
        REJECTED_KEY_AUDIT_MAX_PREFIXES, REJECTED_KEY_AUDIT_WINDOW, RejectedKeyAuditThrottle,
        SourceAccess, TenantResolution, WorkloadSourceKind, allows_unauthenticated_tenant_request,
        api_key_public_prefix, credential_route_denial, dashboard_source_candidate,
        dashboard_upgrade, effective_route_ingest_auth_required, explicit_ingest_tenant,
        ingest_signal_for_route, internal_sre_route_allowed, is_explain_collector_route,
        is_state_changing_method, key_origin_allowed, presented_key_resolution,
        query_workload_for_request, request_log_path, request_origin_allowed_with_policy,
        requires_csrf_origin, requires_durable_audit_intent, rum_key_route_denial,
        rum_only_query_key, rum_query_api_key, run_query_policy, should_audit_rejected_key,
        should_audit_route_denial, should_reject_for_tenant_auth, should_reject_interactive_llm,
        trust_forwarded_origin_headers, validate_request_time_range,
    };
    use axum::body::Body;
    use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri, header};
    use axum::response::IntoResponse;
    use rush_api::clickhouse_config::ApiKeyGrant;
    use rush_api::cors::CorsPolicy;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;

    #[test]
    fn arbitrary_http_methods_do_not_create_unbounded_metric_labels() {
        assert_eq!(super::http_method_label(&axum::http::Method::GET), "GET");
        assert_eq!(
            super::http_method_label(
                &axum::http::Method::from_bytes(b"CUSTOM-TENANT-SECRET").unwrap()
            ),
            "OTHER"
        );
    }

    #[test]
    fn frontend_health_is_a_separate_session_only_contract() {
        let path = "/api/v1/frontend/telemetry";
        assert_eq!(ingest_signal_for_route(&Method::POST, path), None);
        assert!(!super::should_reject_frontend_telemetry(
            &Method::POST,
            path,
            &CredentialKind::Session
        ));
        for kind in [
            CredentialKind::Anonymous,
            CredentialKind::QueryKey,
            CredentialKind::IngestKey,
            CredentialKind::InternalSre,
        ] {
            assert!(super::should_reject_frontend_telemetry(
                &Method::POST,
                path,
                &kind
            ));
        }
        assert!(requires_csrf_origin(
            &Method::POST,
            path,
            Some(&CredentialKind::Session),
            false
        ));
        assert_eq!(
            credential_route_denial(&CredentialKind::Session, true, false),
            Some("ingest_key_required")
        );
        assert_eq!(
            credential_route_denial(&CredentialKind::Session, true, true),
            Some("ingest_key_required")
        );
    }

    #[test]
    fn startup_validates_api_key_secret_before_running_migrations() {
        let source = include_str!("main.rs");
        let main_body = source
            .split_once("async fn main() -> anyhow::Result<()> {")
            .expect("main function")
            .1
            .split("#[cfg(test)]\nmod tenant_auth_tests")
            .next()
            .expect("main function body");
        let validation = main_body
            .find("validate_api_key_secret")
            .expect("API-key secret validation");
        let migrations = main_body
            .find("storage::open_api")
            .expect("storage startup, including migrations");

        assert!(validation < migrations);
    }

    #[test]
    fn ingestion_denials_do_not_create_user_audit_events() {
        for (_, signal) in INGEST_ROUTES {
            assert!(!should_audit_route_denial(Some(signal)), "{signal}");
        }
        assert!(!should_audit_route_denial(Some("control")));
        assert!(should_audit_route_denial(None));
        assert!(should_audit_route_denial(Some("collector")));
    }

    const INGEST_ROUTES: &[(&str, &str)] = &[
        ("/v1development/profiles", "profiles"),
        ("/v1/logs", "logs"),
        ("/api/v1/ingest/logs", "logs"),
        ("/datadog/v1/input", "logs"),
        ("/api/v2/logs", "logs"),
        ("/api/v2/logs/t/acme", "logs"),
        ("/cloudwatch/firehose/t/acme", "logs"),
        ("/v1/traces", "traces"),
        ("/datadog/api/v0.2/traces", "traces"),
        ("/datadog/v0.3/traces", "traces"),
        ("/datadog/v0.4/traces", "traces"),
        ("/v1/metrics", "metrics"),
        ("/prom/api/v1/write", "metrics"),
        ("/datadog/api/v1/series", "metrics"),
        ("/datadog/api/v2/series", "metrics"),
        ("/datadog/api/v1/check_run", "metrics"),
        ("/api/v1/rum/ingest", "rum"),
        ("/api/v1/rum/replay/ingest", "rum"),
        ("/datadog/api/v0.6/stats", "control"),
        ("/datadog/api/v0.2/stats", "control"),
        ("/datadog/api/v1/validate", "control"),
        ("/datadog/api/v1/metadata", "control"),
        ("/datadog/api/v2/host_metadata", "control"),
        ("/datadog/api/v2/events", "control"),
        ("/datadog/api/v1/collector", "control"),
        ("/datadog/intake/", "control"),
        ("/datadog/intake", "control"),
    ];

    #[test]
    fn request_logs_exclude_query_parameters() {
        let uri: axum::http::Uri = "/auth/sso/callback?code=secret&state=private"
            .parse()
            .unwrap();
        assert_eq!(request_log_path(&uri), "/auth/sso/callback");
        assert!(!request_log_path(&uri).contains("secret"));
    }

    #[test]
    fn auth_and_sso_route_contract_is_complete() {
        let source = include_str!("main.rs");
        for route in [
            ".route(\"/auth/sso/login\", get(handlers::sso::sso_login))",
            ".route(\"/auth/sso/callback\", get(handlers::sso::sso_callback))",
            "post(handlers::sso::sso_acs)\n                .layer(DefaultBodyLimit::max(handlers::sso::MAX_SAML_RESPONSE_BYTES))",
            ".route(\"/auth/sso/metadata\", get(handlers::sso::sso_metadata))",
            ".route(\"/api/v1/sso/status\", get(handlers::sso::sso_status))",
            ".route(\"/api/v1/auth/login\", post(handlers::auth::login))",
            ".route(\"/api/v1/auth/logout\", post(handlers::auth::logout))",
            ".route(\"/api/v1/auth/me\", get(handlers::auth::me))",
            ".route(\"/api/v1/auth/activity\", post(handlers::auth::activity))",
        ] {
            assert!(
                source.contains(route),
                "missing auth route contract: {route}"
            );
        }
    }

    #[test]
    fn explain_collector_routes_are_exact_and_method_scoped() {
        for (method, path) in [
            (Method::GET, "/api/v1/integrations/postgres/explain/poll"),
            (Method::GET, "/api/v1/integrations/mysql/explain/poll"),
            (
                Method::POST,
                "/api/v1/integrations/postgres/explain/job-123/result",
            ),
            (
                Method::POST,
                "/api/v1/integrations/mysql/explain/job-123/result",
            ),
        ] {
            assert!(is_explain_collector_route(&method, path), "{method} {path}");
            assert_eq!(ingest_signal_for_route(&method, path), Some("collector"));
        }

        for (method, path) in [
            (Method::POST, "/api/v1/integrations/postgres/explain"),
            (Method::GET, "/api/v1/integrations/postgres/explain/job-123"),
            (Method::POST, "/api/v1/integrations/postgres/explain/poll"),
            (
                Method::GET,
                "/api/v1/integrations/postgres/explain/job-123/result",
            ),
            (
                Method::POST,
                "/api/v1/integrations/postgres/explain/a/b/result",
            ),
        ] {
            assert!(
                !is_explain_collector_route(&method, path),
                "{method} {path}"
            );
            assert_eq!(ingest_signal_for_route(&method, path), None);
        }
    }

    #[test]
    fn internal_sre_credential_is_confined_to_read_and_investigation_routes() {
        for (method, path) in [
            (Method::GET, "/api/v1/profiles"),
            (Method::POST, "/api/v1/query"),
            (Method::POST, "/api/v1/query/timeseries"),
            (Method::POST, "/api/v1/logs"),
            (
                Method::GET,
                "/api/v1/traces/0123456789abcdef0123456789abcdef",
            ),
            (Method::GET, "/prom/api/v1/query_range"),
            (Method::POST, "/api/v1/internal/sre/context"),
            (Method::POST, "/api/v1/internal/sre/sessions"),
            (Method::PATCH, "/api/v1/internal/sre/sessions/session-1"),
            (Method::DELETE, "/api/v1/internal/sre/sessions/session-1"),
        ] {
            assert!(internal_sre_route_allowed(&method, path), "{method} {path}");
        }

        for (method, path) in [
            (Method::POST, "/v1development/profiles"),
            (Method::POST, "/api/v1/profiles"),
            (Method::DELETE, "/api/v1/profiles"),
            (Method::GET, "/api/v1/profiles/export"),
            (Method::POST, "/v1/logs"),
            (Method::POST, "/api/v1/investigate"),
            (Method::POST, "/api/v1/logs/export"),
            (Method::GET, "/api/v1/audit"),
            (Method::PUT, "/api/v1/settings"),
            (Method::DELETE, "/api/v1/users/admin"),
        ] {
            assert!(
                !internal_sre_route_allowed(&method, path),
                "{method} {path}"
            );
        }
    }

    #[test]
    fn sre_agent_tenant_and_role_come_from_the_delegated_caller() {
        for (method, path) in [
            (Method::POST, "/api/v1/query"),
            (Method::POST, "/api/v1/logs"),
            (Method::GET, "/prom/api/v1/query_range"),
            (Method::GET, "/api/v1/traces/abc"),
            (Method::GET, "/api/v1/internal/sre/sessions"),
            (Method::POST, "/api/v1/internal/sre/context"),
            (Method::POST, "/api/v1/internal/sre/llm/chat"),
            (Method::GET, "/api/v1/internal/kubernetes-access-events"),
        ] {
            assert!(
                super::sre_route_needs_delegation(&method, path),
                "{method} {path}"
            );
        }
        assert!(!super::sre_route_needs_delegation(
            &Method::GET,
            "/api/v1/internal/sre/llm/ready"
        ));
        let kube = "/api/v1/internal/kubernetes-access-events";
        assert!(super::sre_route_allowed_for_role(kube, "admin"));
        assert!(!super::sre_route_allowed_for_role(kube, "write"));
        assert!(!super::sre_route_allowed_for_role(kube, "viewer"));
        assert!(super::sre_route_allowed_for_role("/api/v1/query", "viewer"));
    }

    #[test]
    fn collector_control_routes_ignore_open_ingest_compatibility() {
        assert!(effective_route_ingest_auth_required(
            Some("collector"),
            false,
            true,
        ));
        assert!(!effective_route_ingest_auth_required(
            Some("metrics"),
            false,
            true,
        ));
        assert!(effective_route_ingest_auth_required(
            Some("metrics"),
            true,
            false,
        ));
    }

    #[test]
    fn workload_policy_classifies_queries_and_preserves_explicit_bypasses() {
        let quality = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/telemetry-quality?minutes=1440")
            .header("x-rush-workload", "export")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&quality),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );
        let advisor = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/noise-waste?minutes=1440")
            .header("x-rush-workload", "export")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&advisor),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );
        let autocomplete = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/monitors/autocomplete?type=label_key&metric=cpu")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&autocomplete),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );
        let unified = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query/execute")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&unified),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );
        assert!(internal_sre_route_allowed(
            &Method::POST,
            "/api/v1/query/execute"
        ));
        assert!(!internal_sre_route_allowed(
            &Method::DELETE,
            "/api/v1/query/execute"
        ));
        assert!(should_reject_for_tenant_auth(
            &Method::POST,
            "/api/v1/query/execute",
            true,
            false
        ));
        let draft = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/sessions/session-1/dashboard-draft")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&draft),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&request),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );

        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query/timeseries")
            .header("x-rush-workload", "dashboard")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&request),
            Some(rush_api::query_governor::WorkloadClass::Interactive)
        );

        let export = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/logs/export")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&export),
            Some(rush_api::query_governor::WorkloadClass::Export)
        );
        let status = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/exports/job-id")
            .body(Body::empty())
            .unwrap();
        assert_eq!(query_workload_for_request(&status), None);
        let download = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/exports/job-id/download")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            query_workload_for_request(&download),
            Some(rush_api::query_governor::WorkloadClass::Export)
        );

        for (method, path) in [
            (Method::POST, "/v1/traces"),
            (Method::GET, "/healthz"),
            (Method::POST, "/shutdown"),
            (Method::POST, "/api/v1/investigate"),
            // The Capacity page must load while query capacity is saturated.
            (Method::GET, "/api/v1/system/metrics"),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            assert_eq!(query_workload_for_request(&request), None, "{path}");
        }
    }

    #[test]
    fn telemetry_reads_outside_the_query_prefixes_are_admitted() {
        for (method, path) in [
            (Method::POST, "/api/v1/funnels/f-1/run"),
            (Method::POST, "/api/v1/funnels/f-1/drop-offs"),
            (Method::POST, "/api/v1/funnels/f-1/explain"),
            (Method::POST, "/api/v1/funnels/f-1/traces"),
            (Method::POST, "/api/v1/detection/rules/r-1/test"),
            (Method::GET, "/api/v1/insights"),
            (Method::GET, "/api/v1/deploys/d1/health"),
            (Method::POST, "/api/v1/deploys/d1/health"),
            (Method::GET, "/api/v1/setup/status"),
            (Method::GET, "/api/v1/usage"),
            (Method::GET, "/api/v1/usage/cardinality/http_requests_total"),
            (Method::GET, "/api/v1/anomaly-events/e-1/correlations"),
            (Method::POST, "/api/v1/anomaly-events/e-1/evidence"),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                query_workload_for_request(&request),
                Some(rush_api::query_governor::WorkloadClass::Interactive),
                "{path}"
            );
        }
        // Funnel CRUD, the billing-period metering reads (a pre-aggregated
        // table) and the LLM analysis call stay outside the interactive pool.
        for (method, path) in [
            (Method::POST, "/api/v1/funnels"),
            (Method::GET, "/api/v1/usage/summary"),
            (Method::POST, "/api/v1/anomaly-events/e-1/analyze"),
        ] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            assert_eq!(query_workload_for_request(&request), None, "{path}");
        }
    }

    fn resolved(credential: CredentialKind, user_id: &str) -> Request<Body> {
        let mut request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query/timeseries")
            .body(Body::empty())
            .unwrap();
        request.extensions_mut().insert(TenantResolution {
            tenant_id: "tenant-a".to_string(),
            authenticated: credential != CredentialKind::Anonymous,
            credential,
            api_key: None,
        });
        request.extensions_mut().insert(rush_api::RequestIdentity {
            tenant_id: "tenant-a".to_string(),
            authenticated: true,
            actor_id: user_id.to_string(),
            actor_name: String::new(),
            actor_type: "user".to_string(),
            credential_type: "session".to_string(),
        });
        request
    }

    fn with_path_and_source(mut request: Request<Body>, path: &str, source: &str) -> Request<Body> {
        *request.uri_mut() = path.parse().unwrap();
        request.headers_mut().insert(
            "x-rush-workload-source",
            HeaderValue::from_str(source).unwrap(),
        );
        request
            .headers_mut()
            .insert("x-rush-workload", HeaderValue::from_static("dashboard"));
        request
    }

    #[tokio::test]
    async fn dashboard_upgrade_is_shared_cached_and_bounded() {
        use rush_api::query_governor::WorkloadClass;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        async fn classify(
            request: &Request<Body>,
            checks: &Arc<DashboardSourceChecks>,
            calls: &Arc<AtomicUsize>,
            delay: Duration,
            answer: anyhow::Result<bool>,
        ) -> (WorkloadClass, Option<SourceAccess>) {
            let class = query_workload_for_request(request).unwrap();
            let calls = calls.clone();
            dashboard_upgrade(
                class,
                dashboard_source_candidate(request, class),
                checks,
                |lookup| {
                    assert_eq!(lookup.user_id, "user-1");
                    // Counted when the lookup runs: a shared or cached
                    // answer never runs it.
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(delay).await;
                        answer
                    }
                },
            )
            .await
        }
        let panel = |id: &str| {
            with_path_and_source(
                resolved(CredentialKind::Session, "user-1"),
                "/api/v1/query/timeseries",
                &format!("dashboard:{id}"),
            )
        };
        let key = |id| {
            DashboardSourceLookup {
                kind: WorkloadSourceKind::Dashboard,
                id,
                tenant_id: "tenant-a",
                user_id: "user-1",
            }
            .cache_key()
        };
        let readable = (WorkloadClass::Dashboard, Some(SourceAccess::Readable));
        let quick = Duration::ZERO;
        let checks = Arc::new(DashboardSourceChecks::new(
            1,
            3,
            Duration::from_secs(60),
            Duration::from_secs(5),
        ));
        let calls = Arc::new(AtomicUsize::new(0));

        // A whole dashboard loading at once shares one lookup, even with a
        // single check slot, and every panel is upgraded.
        let panels: Vec<_> = (0..20).map(|_| panel("dash-1")).collect();
        let outcomes = futures_util::future::join_all(panels.iter().map(|request| {
            classify(
                request,
                &checks,
                &calls,
                Duration::from_millis(20),
                Ok(true),
            )
        }))
        .await;
        assert!(outcomes.iter().all(|outcome| *outcome == readable));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // ...and later reads reuse it.
        assert_eq!(
            classify(&panel("dash-1"), &checks, &calls, quick, Ok(false)).await,
            readable
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Unreadable and failed answers stay interactive and aren't cached.
        for failed in [false, true] {
            for _ in 0..2 {
                let answer = if failed {
                    Err(anyhow::anyhow!("down"))
                } else {
                    Ok(false)
                };
                let expected = if failed {
                    SourceAccess::Unknown
                } else {
                    SourceAccess::NotReadable
                };
                assert_eq!(
                    classify(&panel("dash-2"), &checks, &calls, quick, answer).await,
                    (WorkloadClass::Interactive, Some(expected))
                );
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        assert!(!checks.checks.contains_key(&key("dash-2")));

        // A failed lookup is shared by the reads waiting on it.
        let panels: Vec<_> = (0..10).map(|_| panel("dash-3")).collect();
        let outcomes = futures_util::future::join_all(panels.iter().map(|request| {
            classify(
                request,
                &checks,
                &calls,
                Duration::from_millis(20),
                Err(anyhow::anyhow!("down")),
            )
        }))
        .await;
        let failed = (WorkloadClass::Interactive, Some(SourceAccess::Unknown));
        assert!(outcomes.iter().all(|outcome| *outcome == failed));
        assert_eq!(calls.load(Ordering::SeqCst), 6);

        // Without a session there is no lookup at all.
        let mut keyed = panel("dash-4");
        keyed
            .extensions_mut()
            .get_mut::<TenantResolution>()
            .unwrap()
            .credential = CredentialKind::QueryKey;
        assert_eq!(
            classify(&keyed, &checks, &calls, quick, Ok(true)).await,
            (WorkloadClass::Interactive, None)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 6);

        // The cache drops its oldest entries when full, not all of them.
        for id in ["dash-5", "dash-6", "dash-7"] {
            classify(&panel(id), &checks, &calls, quick, Ok(true)).await;
        }
        assert_eq!(checks.checks.len(), 3);
        assert!(!checks.checks.contains_key(&key("dash-1")));
        for id in ["dash-5", "dash-6", "dash-7"] {
            assert!(checks.checks.contains_key(&key(id)), "{id}");
        }
    }

    #[tokio::test]
    async fn a_slow_lookup_still_answers_later_reads() {
        use rush_api::query_governor::WorkloadClass;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let checks = Arc::new(DashboardSourceChecks::new(
            1,
            8,
            Duration::from_secs(60),
            Duration::from_millis(100),
        ));
        let calls = Arc::new(AtomicUsize::new(0));
        let request = with_path_and_source(
            resolved(CredentialKind::Session, "user-1"),
            "/api/v1/query/timeseries",
            "dashboard:dash-slow",
        );
        let class = query_workload_for_request(&request).unwrap();
        let classify = |delay: Duration| {
            let calls = calls.clone();
            dashboard_upgrade(
                class,
                dashboard_source_candidate(&request, class),
                &checks,
                move |_| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(delay).await;
                    Ok(true)
                },
            )
        };
        // The lookup takes 250 ms; the first read gives up after 100 ms.
        assert_eq!(
            classify(Duration::from_millis(250)).await,
            (WorkloadClass::Interactive, Some(SourceAccess::Unknown))
        );
        // A read arriving while the lookup runs joins it instead of starting
        // another, and gets the answer when it lands.
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            classify(Duration::ZERO).await,
            (WorkloadClass::Dashboard, Some(SourceAccess::Readable))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reads_waiting_for_a_check_slot_are_busy_not_failed() {
        use rush_api::query_governor::WorkloadClass;
        use std::time::Duration;

        let checks = Arc::new(DashboardSourceChecks::new(
            1,
            8,
            Duration::from_secs(60),
            Duration::from_millis(20),
        ));
        let request = with_path_and_source(
            resolved(CredentialKind::Session, "user-1"),
            "/api/v1/query/timeseries",
            "dashboard:dash-queued",
        );
        let class = query_workload_for_request(&request).unwrap();
        let busy = checks.in_flight.try_acquire().unwrap();
        assert_eq!(
            dashboard_upgrade(
                class,
                dashboard_source_candidate(&request, class),
                &checks,
                |_| async { Ok(true) },
            )
            .await,
            (WorkloadClass::Interactive, Some(SourceAccess::Busy))
        );
        assert!(checks.last_failure.lock().unwrap().is_none());
        // Once a slot frees up, the queued lookup runs and is cached.
        drop(busy);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            dashboard_upgrade(
                class,
                dashboard_source_candidate(&request, class),
                &checks,
                |_| async { Ok(false) },
            )
            .await,
            (WorkloadClass::Dashboard, Some(SourceAccess::Readable))
        );
    }

    #[test]
    fn source_check_outages_log_once_and_again_after_a_quiet_period() {
        use std::time::Duration;
        let mut checks =
            DashboardSourceChecks::new(1, 2, Duration::from_secs(60), Duration::from_secs(1));
        assert!(checks.note_failure(&"down"));
        // Further failures during the outage don't log again...
        assert!(!checks.note_failure(&"down"));
        // ...and a success right after one doesn't end it.
        checks.note_success();
        assert!(checks.last_failure.lock().unwrap().is_some());
        // After the quiet period a failure starts a new outage even without
        // a success in between, and a success ends it.
        checks.quiet = Duration::ZERO;
        assert!(checks.note_failure(&"down again"));
        checks.note_success();
        assert!(checks.last_failure.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn query_policy_marks_unverified_dashboard_reads() {
        use rush_api::query_governor::{QueryGovernor, QueryGovernorConfig, WorkloadClass};
        use rush_api::self_metrics::SelfMetrics;
        use std::time::Duration;

        let month = 30 * 24 * 60 * 60;
        let governor =
            QueryGovernor::new(QueryGovernorConfig::default(), Arc::new(SelfMetrics::new()))
                .unwrap();
        for (answer, slots_busy, expected_status, expected_class, result) in [
            (
                Ok(true),
                false,
                StatusCode::OK,
                Some(WorkloadClass::Dashboard),
                "readable",
            ),
            (
                Ok(false),
                false,
                StatusCode::BAD_REQUEST,
                None,
                "not_readable",
            ),
            (
                Err(anyhow::anyhow!("down")),
                false,
                StatusCode::SERVICE_UNAVAILABLE,
                None,
                "unknown",
            ),
            (
                Ok(true),
                true,
                StatusCode::SERVICE_UNAVAILABLE,
                None,
                "busy",
            ),
        ] {
            let metrics = SelfMetrics::new();
            let checks = Arc::new(DashboardSourceChecks::new(
                1,
                8,
                Duration::from_secs(60),
                Duration::from_millis(200),
            ));
            let _held = slots_busy.then(|| checks.in_flight.try_acquire().unwrap());
            let request = with_path_and_source(
                resolved(CredentialKind::Session, "user-1"),
                &format!("/api/v1/query/timeseries?from=0&to={month}"),
                "dashboard:dash-1",
            );
            let seen_window = std::sync::Mutex::new(None);
            let response = run_query_policy(
                &governor,
                &metrics,
                &checks,
                request,
                |_| async move { answer },
                |_| async {
                    *seen_window.lock().unwrap() = rush_api::query_governor::active_budget()
                        .map(|budget| budget.max_time_range_secs);
                    StatusCode::OK.into_response()
                },
            )
            .await;
            assert_eq!(response.status(), expected_status, "{result}");
            if expected_class == Some(WorkloadClass::Dashboard) {
                assert_eq!(*seen_window.lock().unwrap(), Some(month));
            }
            assert!(
                metrics.render_prometheus().contains(&format!(
                    "rush_dashboard_source_checks_total{{result=\"{result}\"}} 1"
                )),
                "{result}"
            );
        }
    }

    #[test]
    fn dashboard_pool_needs_a_session_and_a_named_dashboard_or_notebook() {
        use rush_api::query_governor::WorkloadClass;
        fn candidate(request: &Request<Body>) -> Option<DashboardSourceLookup<'_>> {
            query_workload_for_request(request)
                .and_then(|class| dashboard_source_candidate(request, class))
        }

        let request = with_path_and_source(
            resolved(CredentialKind::Session, "user-1"),
            "/api/v1/query/timeseries",
            "dashboard:dash-1",
        );
        assert_eq!(
            candidate(&request),
            Some(DashboardSourceLookup {
                kind: WorkloadSourceKind::Dashboard,
                id: "dash-1",
                tenant_id: "tenant-a",
                user_id: "user-1",
            })
        );
        let request = with_path_and_source(
            resolved(CredentialKind::Session, "user-1"),
            "/prom/api/v1/query_range",
            "notebook:nb_2",
        );
        assert_eq!(
            candidate(&request).map(|lookup| lookup.kind),
            Some(WorkloadSourceKind::Notebook)
        );

        // The header alone, a non-session caller, or a malformed source never
        // reaches the read-access check, so it stays in its verified class.
        let header_only = resolved(CredentialKind::Session, "user-1");
        assert_eq!(candidate(&header_only), None);
        for credential in [
            CredentialKind::QueryKey,
            CredentialKind::Anonymous,
            CredentialKind::InternalSre,
        ] {
            let request = with_path_and_source(
                resolved(credential, "user-1"),
                "/api/v1/query/timeseries",
                "dashboard:dash-1",
            );
            assert_eq!(candidate(&request), None);
        }
        let anonymous_session = with_path_and_source(
            resolved(CredentialKind::Session, ""),
            "/api/v1/query/timeseries",
            "dashboard:dash-1",
        );
        assert_eq!(candidate(&anonymous_session), None);
        for source in [
            "dashboard:",
            "dashboard",
            "monitor:m-1",
            "dashboard:../x",
            "dashboard:a b",
            &format!("dashboard:{}", "a".repeat(129)),
        ] {
            let request = with_path_and_source(
                resolved(CredentialKind::Session, "user-1"),
                "/api/v1/query/timeseries",
                source,
            );
            assert_eq!(candidate(&request), None, "{source}");
        }
        // Export and integration routes keep their own pools.
        for path in ["/api/v1/logs/export", "/jaeger/api/traces"] {
            let request = with_path_and_source(
                resolved(CredentialKind::Session, "user-1"),
                path,
                "dashboard:dash-1",
            );
            let class = query_workload_for_request(&request).unwrap();
            assert_ne!(class, WorkloadClass::Interactive, "{path}");
            assert_eq!(dashboard_source_candidate(&request, class), None, "{path}");
        }
    }

    #[test]
    fn prometheus_reads_by_plain_api_keys_use_the_integration_pool() {
        use rush_api::query_governor::WorkloadClass;
        let key = |agent: bool| ApiKeyGrant {
            id: "key-id".to_string(),
            name: "client".to_string(),
            tenant_id: "tenant-a".to_string(),
            key_type: "query".to_string(),
            role: String::new(),
            agent,
            signals: Vec::new(),
            rate_limit_per_minute: 100,
            source_cidrs: Vec::new(),
            allowed_origins: Vec::new(),
        };
        for (credential, grant, expected) in [
            (CredentialKind::Session, None, WorkloadClass::Interactive),
            (
                CredentialKind::InternalSre,
                None,
                WorkloadClass::Interactive,
            ),
            (CredentialKind::Anonymous, None, WorkloadClass::Interactive),
            (
                CredentialKind::QueryKey,
                Some(key(false)),
                WorkloadClass::Integration,
            ),
            (
                CredentialKind::QueryKey,
                Some(key(true)),
                WorkloadClass::Interactive,
            ),
        ] {
            for path in [
                "/prom/api/v1/query_range",
                "/prom/api/v1/series",
                "/prom/api/v1/labels",
                "/prom/api/v1/label/job/values",
            ] {
                let mut request = resolved(credential.clone(), "user-1");
                *request.uri_mut() = path.parse().unwrap();
                request
                    .extensions_mut()
                    .get_mut::<TenantResolution>()
                    .unwrap()
                    .api_key = grant.clone();
                assert_eq!(
                    query_workload_for_request(&request),
                    Some(expected),
                    "{credential:?} agent={:?} {path}",
                    grant.as_ref().map(|grant| grant.agent)
                );
            }
        }
        // Non-Prometheus reads by an API key stay interactive.
        let request = resolved(CredentialKind::QueryKey, "user-1");
        assert_eq!(
            query_workload_for_request(&request),
            Some(WorkloadClass::Interactive)
        );
    }

    #[tokio::test]
    async fn prometheus_get_and_form_post_enforce_the_same_range_budget() {
        for max_seconds in [60, 7 * 24 * 60 * 60, 30 * 24 * 60 * 60] {
            let values = "query=1&start=0&end=691200&step=3600";
            let mut get = Request::builder()
                .uri(format!("/prom/api/v1/query_range?{values}"))
                .body(Body::empty())
                .unwrap();
            let mut post = Request::builder()
                .method(Method::POST)
                .uri("/prom/api/v1/query_range")
                .header(
                    header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded; charset=UTF-8",
                )
                .body(Body::from(values))
                .unwrap();
            let get_result = validate_request_time_range(&mut get, max_seconds).await;
            let post_result = validate_request_time_range(&mut post, max_seconds).await;
            assert_eq!(get_result.is_ok(), max_seconds >= 691200);
            assert_eq!(get_result.is_ok(), post_result.is_ok());
            if let (Err(get), Err(post)) = (get_result, post_result) {
                assert_eq!(get.status(), axum::http::StatusCode::BAD_REQUEST);
                assert_eq!(get.status(), post.status());
                let get = axum::body::to_bytes(get.into_body(), 4096).await.unwrap();
                let post = axum::body::to_bytes(post.into_body(), 4096).await.unwrap();
                let get: serde_json::Value = serde_json::from_slice(&get).unwrap();
                let post: serde_json::Value = serde_json::from_slice(&post).unwrap();
                assert_eq!(get["error"]["code"], "time_range_too_large");
                assert_eq!(get["error"]["code"], post["error"]["code"]);
                assert_eq!(get["error"]["message"], post["error"]["message"]);
            } else {
                let body = axum::body::to_bytes(post.into_body(), 4096).await.unwrap();
                assert_eq!(body, values);
            }
        }
    }

    #[tokio::test]
    async fn prometheus_form_range_rejects_malformed_reversed_and_ambiguous_values() {
        for body in [
            "start=0",
            "end=60",
            "start=bad&end=60",
            "start=NaN&end=60",
            "start=61&end=60",
            "start=0&start=1&end=60",
            "start=0&end=1&end=2",
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri("/prom/api/v1/query_range")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(body))
                .unwrap();
            assert_eq!(
                validate_request_time_range(&mut request, 60)
                    .await
                    .unwrap_err()
                    .status(),
                axum::http::StatusCode::BAD_REQUEST,
                "{body}"
            );
        }
        let body = "query=sum%28rate%28requests%5B5m%5D%29%29&start=0.25&end=60.25&step=15";
        let mut request = Request::builder()
            .method(Method::POST)
            .uri("/prom/api/v1/query_range")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(body))
            .unwrap();
        validate_request_time_range(&mut request, 60).await.unwrap();
        assert_eq!(
            axum::body::to_bytes(request.into_body(), 4096)
                .await
                .unwrap(),
            body
        );
    }

    #[tokio::test]
    async fn workload_time_validation_rejects_partial_and_oversized_ranges() {
        let mut partial = Request::builder()
            .method(Method::GET)
            .uri("/prom/api/v1/query_range?start=100")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            validate_request_time_range(&mut partial, 60)
                .await
                .unwrap_err()
                .status(),
            axum::http::StatusCode::BAD_REQUEST
        );

        let mut oversized = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"time_range":{"from":"2026-08-10T00:00:00Z","to":"2026-08-10T00:02:00Z"}}"#,
            ))
            .unwrap();
        assert_eq!(
            validate_request_time_range(&mut oversized, 60)
                .await
                .unwrap_err()
                .status(),
            axum::http::StatusCode::BAD_REQUEST
        );

        let mut wrong_shape = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query")
            .body(Body::from(r#"{"time_range":"last hour"}"#))
            .unwrap();
        assert_eq!(
            validate_request_time_range(&mut wrong_shape, 60)
                .await
                .unwrap_err()
                .status(),
            axum::http::StatusCode::BAD_REQUEST
        );

        let mut invalid_json = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/query")
            .body(Body::from("{"))
            .unwrap();
        assert!(
            validate_request_time_range(&mut invalid_json, 60)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn jaeger_search_ranges_are_read_as_microseconds() {
        let range = |path: &str, end: &str| {
            Request::builder()
                .uri(format!(
                    "{path}?service=api&start=1785000000000000&end={end}"
                ))
                .body(Body::empty())
                .unwrap()
        };
        // One hour, as Grafana sends it.
        let mut hour = range("/jaeger/api/traces", "1785003600000000");
        assert!(validate_request_time_range(&mut hour, 3600).await.is_ok());
        let mut too_long = range("/jaeger/api/traces", "1785003601000000");
        assert!(
            validate_request_time_range(&mut too_long, 3600)
                .await
                .is_err()
        );
        // Other routes keep reading start/end as seconds.
        let mut prom = range("/prom/api/v1/query_range", "1785003600000000");
        assert!(validate_request_time_range(&mut prom, 3600).await.is_err());
    }

    #[test]
    fn guest_access_only_allows_explicit_reads() {
        for (method, path) in [
            (Method::GET, "/api/v1/dashboards/{id}"),
            (Method::GET, "/api/v1/monitors/{id}/preview"),
            (Method::POST, "/api/v1/anomaly-events/{event_id}/evidence"),
            (Method::POST, "/api/v1/explore/search"),
            (Method::POST, "/api/v1/logs"),
            (Method::GET, "/prom/api/v1/query_range"),
        ] {
            assert!(super::guest_read_route(&method, path));
        }
        for (method, path) in [
            (Method::POST, "/api/v1/dashboards"),
            (Method::POST, "/api/v1/monitors/preview"),
            (Method::PUT, "/api/v1/slos/{id}/maintenance-exclusions"),
            (Method::GET, "/api/v1/channels"),
            (Method::DELETE, "/api/v1/notebooks/{id}"),
            (Method::PUT, "/api/v1/notebooks/{id}/cells/{cell_id}"),
            (Method::DELETE, "/api/v1/dashboards/{id}"),
            (Method::GET, "/api/v1/dashboards/{id}/versions"),
            (Method::GET, "/api/v1/setup/status"),
            (Method::GET, "/api/v1/deploys/{id}/health"),
            (Method::POST, "/api/v1/deploys/{id}/health"),
            (Method::GET, "/api/v1/settings"),
            (Method::POST, "/api/v1/logs/export"),
            (Method::GET, "/api/v1/new-endpoint"),
        ] {
            assert!(!super::guest_read_route(&method, path));
        }
    }

    #[test]
    fn locked_tenant_rejects_unauthenticated_data_requests() {
        assert!(should_reject_for_tenant_auth(
            &Method::POST,
            "/api/v1/query",
            true,
            false,
        ));
        assert!(should_reject_for_tenant_auth(
            &Method::POST,
            "/v1/traces",
            true,
            false,
        ));
        assert!(should_reject_for_tenant_auth(
            &Method::POST,
            "/api/v1/explore/search",
            true,
            false,
        ));
    }

    #[test]
    fn open_tenant_preserves_backwards_compatible_access() {
        assert!(!should_reject_for_tenant_auth(
            &Method::POST,
            "/api/v1/query",
            false,
            false,
        ));
    }

    #[test]
    fn csrf_only_classifies_mutating_methods_as_state_changing() {
        assert!(is_state_changing_method(&Method::POST));
        assert!(is_state_changing_method(&Method::PUT));
        assert!(is_state_changing_method(&Method::PATCH));
        assert!(is_state_changing_method(&Method::DELETE));
        assert!(!is_state_changing_method(&Method::GET));
        assert!(!is_state_changing_method(&Method::OPTIONS));
    }

    #[test]
    fn csrf_covers_login_and_every_setup_session_mutation() {
        for path in [
            "/api/v1/auth/login",
            "/api/v1/sso/setup-token/exchange",
            "/api/v1/sso/setup-session/complete",
            "/api/v1/sso/providers",
        ] {
            assert!(requires_csrf_origin(
                &Method::POST,
                path,
                Some(&CredentialKind::Anonymous),
                false,
            ));
        }
        assert!(requires_csrf_origin(
            &Method::DELETE,
            "/api/v1/users/user-1",
            Some(&CredentialKind::Session),
            false,
        ));
        assert!(!requires_csrf_origin(
            &Method::POST,
            "/auth/sso/acs",
            Some(&CredentialKind::Anonymous),
            false,
        ));
        assert!(!requires_csrf_origin(
            &Method::GET,
            "/api/v1/sso/setup-session",
            Some(&CredentialKind::Anonymous),
            true,
        ));
    }

    #[test]
    fn csrf_covers_every_cookie_mutation_whatever_the_resolved_credential() {
        // A key header or an unknown tenant path changes the resolved
        // credential, but handlers still read the cookie.
        for credential in [
            None,
            Some(&CredentialKind::QueryKey),
            Some(&CredentialKind::TenantDenied),
            Some(&CredentialKind::Anonymous),
        ] {
            assert!(requires_csrf_origin(
                &Method::DELETE,
                "/api/v1/tenants/acme",
                credential,
                true,
            ));
        }
        assert!(!requires_csrf_origin(
            &Method::POST,
            "/api/v1/query",
            Some(&CredentialKind::QueryKey),
            false,
        ));
        assert!(!requires_csrf_origin(
            &Method::GET,
            "/api/v1/users",
            Some(&CredentialKind::QueryKey),
            true,
        ));
    }

    #[test]
    fn csrf_accepts_exactly_configured_frontend_origins() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://localhost:5173"),
        );
        headers.insert(header::HOST, HeaderValue::from_static("localhost:8080"));

        assert!(!request_origin_allowed_with_policy(
            &headers, false, None, None, false,
        ));
        let policy = CorsPolicy::parse(Some("http://localhost:5173")).unwrap();
        assert!(request_origin_allowed_with_policy(
            &headers,
            false,
            None,
            Some(&policy),
            false,
        ));
    }

    #[test]
    fn csrf_development_allows_local_ui_beside_a_public_sso_base_url() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://localhost:5173"),
        );
        headers.insert(header::HOST, HeaderValue::from_static("localhost:8080"));
        let policy = CorsPolicy::parse(Some("http://localhost:5173")).unwrap();

        assert!(request_origin_allowed_with_policy(
            &headers,
            false,
            Some("https://rush-dev.example.com"),
            Some(&policy),
            false,
        ));
    }

    #[tokio::test]
    async fn login_rejection_only_suggests_a_valid_configured_origin() {
        for (configured, expected) in [
            (
                Some("https://Rush.example.com:443/"),
                Some("https://rush.example.com"),
            ),
            (Some("http://localhost:8080"), Some("http://localhost:8080")),
            (Some("https://user:secret@rush.example.com"), None),
            (Some("https://rush.example.com/path?token=secret"), None),
            (Some("javascript:secret"), None),
            (None, None),
        ] {
            let response = super::login_origin_rejection(configured);
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            let body = axum::body::to_bytes(response.into_body(), 2048)
                .await
                .unwrap();
            let data: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(data["error"]["code"], "login_origin_mismatch");
            assert_eq!(data["error"]["public_origin"].as_str(), expected);
            assert!(!data.to_string().contains("secret"));
        }
    }

    #[test]
    fn csrf_production_uses_only_the_canonical_origin() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("internal:8080"));
        let attacker_policy = CorsPolicy::parse(Some("https://attacker.example.com")).unwrap();
        headers.insert(
            header::HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("attacker.example.com"),
        );
        headers.insert(
            header::HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        );

        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://rush.example.com"),
        );
        assert!(request_origin_allowed_with_policy(
            &headers,
            true,
            Some("https://rush.example.com"),
            Some(&attacker_policy),
            true,
        ));

        for origin in [
            "http://rush.example.com",
            "https://rush.example.com:8443",
            "https://attacker.example.com",
        ] {
            headers.insert(header::ORIGIN, HeaderValue::from_static(origin));
            assert!(!request_origin_allowed_with_policy(
                &headers,
                true,
                Some("https://rush.example.com"),
                Some(&attacker_policy),
                true,
            ));
        }
        assert!(!request_origin_allowed_with_policy(
            &headers, true, None, None, false,
        ));
    }

    #[test]
    fn csrf_rejects_null_and_untrusted_forwarded_origins() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("rush.internal:8080"));

        headers.insert(header::ORIGIN, HeaderValue::from_static("null"));
        assert!(!request_origin_allowed_with_policy(
            &headers, false, None, None, false,
        ));

        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://attacker.example.com"),
        );
        headers.insert(
            header::HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        );
        headers.insert(
            header::HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("attacker.example.com"),
        );
        assert!(!request_origin_allowed_with_policy(
            &headers, false, None, None, false,
        ));

        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://edge.example.com"),
        );
        headers.insert(
            header::HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("edge.example.com"),
        );
        assert!(request_origin_allowed_with_policy(
            &headers, false, None, None, true,
        ));
    }

    #[test]
    fn csrf_trusts_forwarded_origin_only_from_configured_development_proxy() {
        let trusted = vec!["10.42.0.0/16".to_string()];
        let trusted_peer = Some(IpAddr::V4(Ipv4Addr::new(10, 42, 1, 9)));
        let untrusted_peer = Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)));

        assert!(trust_forwarded_origin_headers(
            false,
            true,
            trusted_peer,
            &trusted,
        ));
        assert!(!trust_forwarded_origin_headers(
            false,
            true,
            untrusted_peer,
            &trusted,
        ));
        assert!(!trust_forwarded_origin_headers(
            true,
            true,
            trusted_peer,
            &trusted,
        ));
        assert!(!trust_forwarded_origin_headers(
            false,
            false,
            trusted_peer,
            &trusted,
        ));
    }

    #[test]
    fn valid_credentials_unlock_a_locked_tenant() {
        assert!(!should_reject_for_tenant_auth(
            &Method::POST,
            "/api/v1/query",
            true,
            true,
        ));
    }

    #[test]
    fn bootstrap_and_operational_routes_remain_public() {
        for (method, path) in [
            (Method::POST, "/api/v1/auth/login"),
            (Method::POST, "/api/v1/auth/logout"),
            (Method::GET, "/api/v1/sso/status"),
            (Method::GET, "/auth/sso/login"),
            (Method::GET, "/auth/sso/callback"),
            (Method::POST, "/auth/sso/acs"),
            (Method::GET, "/auth/sso/metadata"),
            (Method::GET, "/api/v1/sso/setup-token/example/validate"),
            (Method::POST, "/api/v1/sso/setup-token/exchange"),
            (Method::GET, "/api/v1/sso/setup-session"),
            (Method::POST, "/api/v1/sso/setup-session/complete"),
            (Method::POST, "/api/v1/sso/providers"),
            (Method::GET, "/healthz"),
            (Method::GET, "/readyz"),
            (Method::GET, "/metrics"),
            (Method::POST, "/api/v1/security/csp-report"),
            (Method::OPTIONS, "/api/v1/query"),
        ] {
            assert!(
                allows_unauthenticated_tenant_request(&method, path),
                "expected {method} {path} to remain public"
            );
            assert!(!should_reject_for_tenant_auth(&method, path, true, false,));
        }
    }

    #[test]
    fn authenticated_only_routes_are_not_accidentally_exempted() {
        assert!(!allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/auth/activity"
        ));
        assert!(!allows_unauthenticated_tenant_request(
            &Method::PUT,
            "/api/v1/settings/session-policy"
        ));
        assert!(!allows_unauthenticated_tenant_request(
            &Method::PUT,
            "/api/v1/settings/password-policy"
        ));
        for path in [
            "/api/v1/auth/me",
            "/api/v1/settings/password-policy",
            "/api/v1/settings/session-policy",
            "/api/v1/sso/providers",
            "/api/v1/sso/setup-token",
            "/api/v1/sso/setup-token/example/complete",
            "/api/v1/sso/setup-token/example/complete/validate",
            "/api/v1/audit",
            "/api/v1/parse-query",
            "/api/v1/parse-promql",
            "/api/v1/system/metrics",
            "/api/v1/system/diagnostics",
        ] {
            assert!(!allows_unauthenticated_tenant_request(&Method::GET, path));
        }
    }

    #[test]
    fn open_query_tenants_still_require_interactive_auth_for_llm_parsing() {
        for path in ["/api/v1/parse-query", "/api/v1/parse-promql"] {
            assert!(should_reject_interactive_llm(
                &Method::POST,
                path,
                &CredentialKind::Anonymous,
                false,
            ));
            assert!(should_reject_interactive_llm(
                &Method::POST,
                path,
                &CredentialKind::QueryKey,
                false,
            ));
            assert!(!should_reject_interactive_llm(
                &Method::POST,
                path,
                &CredentialKind::Session,
                false,
            ));
            // Agent access is honored only on a query key.
            assert!(!should_reject_interactive_llm(
                &Method::POST,
                path,
                &CredentialKind::QueryKey,
                true,
            ));
            for credential in [CredentialKind::Anonymous, CredentialKind::IngestKey] {
                assert!(should_reject_interactive_llm(
                    &Method::POST,
                    path,
                    &credential,
                    true,
                ));
            }
        }
    }

    #[test]
    fn every_ingest_family_is_classified_by_signal() {
        for &(path, signal) in INGEST_ROUTES {
            assert_eq!(
                ingest_signal_for_route(&Method::POST, path),
                Some(signal),
                "incorrect ingest signal for {path}"
            );
        }
        assert_eq!(
            ingest_signal_for_route(&Method::POST, "/api/v1/query"),
            None
        );
        assert_eq!(
            ingest_signal_for_route(&Method::GET, "/v1/logs"),
            Some("logs")
        );
        assert_eq!(ingest_signal_for_route(&Method::OPTIONS, "/v1/logs"), None);
    }

    #[test]
    fn ingest_overload_responses_get_a_retry_after_without_overriding_one() {
        use super::{INGEST_RETRY_AFTER_SECS, add_default_retry_after};
        use axum::{http::StatusCode, response::IntoResponse};
        let retry_after = |status: StatusCode, existing: Option<&'static str>| {
            let mut resp = status.into_response();
            if let Some(v) = existing {
                resp.headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static(v));
            }
            add_default_retry_after(&mut resp);
            resp.headers()
                .get(header::RETRY_AFTER)
                .map(|v| v.to_str().unwrap().to_string())
        };
        let default = Some(INGEST_RETRY_AFTER_SECS.to_string());
        assert_eq!(retry_after(StatusCode::TOO_MANY_REQUESTS, None), default);
        assert_eq!(retry_after(StatusCode::SERVICE_UNAVAILABLE, None), default);
        assert_eq!(
            retry_after(StatusCode::TOO_MANY_REQUESTS, Some("42")),
            Some("42".to_string())
        );
        assert_eq!(retry_after(StatusCode::OK, None), None);
        assert_eq!(retry_after(StatusCode::BAD_REQUEST, None), None);
    }

    #[test]
    fn disabled_tenants_are_rejected_before_any_route_grant() {
        let handler = include_str!("main.rs")
            .split_once("async fn enforce_tenant_auth_middleware")
            .unwrap()
            .1;
        let disabled = handler.find("if !enabled {").unwrap();
        assert!(disabled < handler.find("credential_route_denial(").unwrap());
        assert!(disabled < handler.find("api_key_cache").unwrap());
    }

    #[test]
    fn tenant_in_ingest_path_is_explicit_and_unambiguous() {
        assert_eq!(
            explicit_ingest_tenant("/api/v2/logs/t/acme"),
            Some("acme".to_string())
        );
        assert_eq!(
            explicit_ingest_tenant("/cloudwatch/firehose/t/acme"),
            Some("acme".to_string())
        );
        assert_eq!(explicit_ingest_tenant("/api/v2/logs/t/acme/extra"), None);
    }

    #[test]
    fn open_ingest_cannot_write_into_another_path_tenant() {
        for path in ["/api/v2/logs/t/locked", "/cloudwatch/firehose/t/locked"] {
            assert_eq!(
                super::explicit_ingest_tenant_mismatch(path, "open").as_deref(),
                Some("locked")
            );
        }
        assert_eq!(
            super::explicit_ingest_tenant_mismatch("/api/v2/logs/t/open", "open"),
            None
        );
        assert_eq!(
            super::explicit_ingest_tenant_mismatch("/v1/logs", "open"),
            None
        );
        // The path check must cover anonymous open ingest, not only keyed requests.
        let source = include_str!("main.rs");
        let gate = source
            .split("if let Some(signal) = ingest_signal {")
            .nth(1)
            .expect("ingest gate");
        let check = gate
            .find("explicit_ingest_tenant_mismatch(&path, &tenant_id)")
            .expect("path tenant check");
        assert!(check < gate.find("if !anonymous_ingest {").expect("keyed branch"));
    }

    #[test]
    fn unknown_rush_keys_are_rejected_instead_of_falling_through() {
        let key = "rush_qry_0123456789abcdef";
        assert_eq!(
            presented_key_resolution(KeyLookup::NotFound, key)
                .unwrap()
                .credential,
            CredentialKind::RejectedKey {
                prefix: "rush_qry_012".to_string()
            }
        );
        assert_eq!(
            presented_key_resolution(KeyLookup::Unavailable, key)
                .unwrap()
                .credential,
            CredentialKind::KeyCheckUnavailable
        );
        let rejected = presented_key_resolution(KeyLookup::NotFound, key).unwrap();
        assert!(!rejected.authenticated);
        assert!(rejected.api_key.is_none());
        // Other bearer tokens keep falling through to session/anonymous resolution.
        assert!(presented_key_resolution(KeyLookup::NotFound, "some-other-token").is_none());
        assert!(presented_key_resolution(KeyLookup::Unavailable, "eyJhbGciOi").is_none());
        // The stored prefix never exposes more than 12 characters of the presented key.
        assert_eq!(api_key_public_prefix(key).len(), 12);
    }

    #[test]
    fn rejected_key_audits_are_throttled_per_prefix() {
        let prefix = format!("rush_qry_t{}", std::process::id() % 100);
        assert!(should_audit_rejected_key(&prefix));
        assert!(!should_audit_rejected_key(&prefix));
        assert!(should_audit_rejected_key(&format!("{prefix}x")));
    }

    #[test]
    fn durable_audit_intent_covers_mutations_without_touching_ingest_or_query_reads() {
        for path in [
            "/api/v1/users",
            "/api/v1/api-keys",
            "/api/v1/dashboards",
            "/api/v1/notebooks",
            "/api/v1/internal/repository-access-audit",
            "/api/v1/logs/export",
            "/api/v1/auth/activity",
            "/api/v1/investigate",
        ] {
            assert!(requires_durable_audit_intent(&Method::POST, path), "{path}");
        }
        assert!(requires_durable_audit_intent(
            &Method::PUT,
            "/api/v1/users/123"
        ));
        assert!(requires_durable_audit_intent(
            &Method::POST,
            "/api/v1/query/saved"
        ));
        for path in [
            "/v1/logs",
            "/api/v1/rum/ingest",
            "/api/v1/frontend/telemetry",
            "/api/v1/query",
            "/api/v1/logs",
            "/prom/api/v1/query",
        ] {
            assert!(
                !requires_durable_audit_intent(&Method::POST, path),
                "{path}"
            );
        }
        assert!(!requires_durable_audit_intent(
            &Method::GET,
            "/api/v1/users"
        ));
    }

    #[test]
    fn rejected_key_audit_map_stays_bounded_and_reuses_expired_slots() {
        let mut throttle = RejectedKeyAuditThrottle::new();
        let now = std::time::Instant::now();
        for index in 0..REJECTED_KEY_AUDIT_MAX_PREFIXES {
            assert!(throttle.should_audit(&format!("rush_{index:07}"), now));
        }
        assert!(!throttle.should_audit("rush_overflow", now));
        assert_eq!(throttle.last_audited.len(), REJECTED_KEY_AUDIT_MAX_PREFIXES);
        assert!(throttle.should_audit("rush_0000000", now + REJECTED_KEY_AUDIT_WINDOW));
        assert!(throttle.should_audit("rush_overflow", now + REJECTED_KEY_AUDIT_WINDOW));
        assert_eq!(throttle.last_audited.len(), 2);
    }

    #[test]
    fn only_explicit_ingest_keys_receive_ingest_credentials() {
        let grant = |key_type: &str| ApiKeyGrant {
            id: "key-id".to_string(),
            name: "CI".to_string(),
            tenant_id: "default".to_string(),
            key_type: key_type.to_string(),
            role: String::new(),
            agent: false,
            signals: vec!["logs".to_string()],
            rate_limit_per_minute: 100,
            source_cidrs: Vec::new(),
            allowed_origins: Vec::new(),
        };
        assert_eq!(
            TenantResolution::api_key(grant("ingest")).credential,
            CredentialKind::IngestKey
        );
        assert_eq!(
            TenantResolution::api_key(grant("query")).credential,
            CredentialKind::QueryKey
        );
        assert_eq!(
            TenantResolution::api_key(grant("legacy")).credential,
            CredentialKind::QueryKey
        );
    }

    #[test]
    fn source_map_uploads_bypass_the_query_body_cap() {
        let request = |method: Method, path: &str| {
            Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap()
        };
        assert!(
            query_workload_for_request(&request(Method::POST, "/api/v1/rum/sourcemaps")).is_none()
        );
        assert!(query_workload_for_request(&request(Method::POST, "/api/v1/rum/errors")).is_some());
    }

    #[test]
    fn rum_keys_are_accepted_only_on_the_three_rum_routes() {
        let grant = |key_type: &str| ApiKeyGrant {
            id: "key-id".to_string(),
            name: "web".to_string(),
            tenant_id: "default".to_string(),
            key_type: key_type.to_string(),
            role: String::new(),
            agent: false,
            signals: vec!["rum".to_string()],
            rate_limit_per_minute: 100,
            source_cidrs: Vec::new(),
            allowed_origins: vec!["https://shop.example.com".to_string()],
        };
        let rum = TenantResolution::api_key(grant("rum"));
        assert_eq!(rum.credential, CredentialKind::RumKey);
        assert!(grant("rum").query_role().is_none());

        // Ingest routes: only the RUM signal; query routes: never.
        for path in ["/api/v1/rum/ingest", "/api/v1/rum/replay/ingest"] {
            let signal = ingest_signal_for_route(&Method::POST, path);
            assert_eq!(signal, Some("rum"));
            assert_eq!(credential_route_denial(&rum.credential, true, true), None);
            assert_eq!(rum_key_route_denial(&rum.credential, signal), None);
        }
        let config = ingest_signal_for_route(&Method::GET, "/api/v1/rum/config/web");
        assert_eq!(config, Some("rum"));
        assert_eq!(rum_key_route_denial(&rum.credential, config), None);
        for (method, path) in [
            (Method::PUT, "/api/v1/rum/config/web"),
            (Method::GET, "/api/v1/rum/config/"),
            (Method::GET, "/api/v1/rum/config/web/extra"),
            (Method::GET, "/api/v1/rum/apps"),
            (Method::POST, "/api/v1/rum/overview"),
            (Method::POST, "/api/v1/rum/sessions"),
        ] {
            assert_ne!(
                ingest_signal_for_route(&method, path),
                Some("rum"),
                "{method} {path}"
            );
        }
        assert_eq!(
            credential_route_denial(&rum.credential, false, true),
            Some("query_not_allowed")
        );
        for other in [
            Some("logs"),
            Some("traces"),
            Some("control"),
            Some("collector"),
            None,
        ] {
            assert_eq!(
                rum_key_route_denial(&rum.credential, other),
                Some("rum_key_route_not_allowed"),
                "{other:?}"
            );
        }
        assert_eq!(
            rum_key_route_denial(&CredentialKind::IngestKey, Some("logs")),
            None
        );
    }

    #[test]
    fn api_key_query_parameter_is_read_only_on_rum_routes_and_only_for_rum_keys() {
        let uri = |s: &str| s.parse::<Uri>().unwrap();
        assert_eq!(
            rum_query_api_key(
                &Method::POST,
                &uri("/api/v1/rum/ingest?api_key=rush_rum_a%2Bb")
            ),
            Some("rush_rum_a+b".to_string())
        );
        assert_eq!(
            rum_query_api_key(&Method::GET, &uri("/api/v1/rum/config/web?x=1&api_key=k")),
            Some("k".to_string())
        );
        for (method, path) in [
            (Method::POST, "/v1/logs?api_key=k"),
            (Method::GET, "/api/v1/rum/apps?api_key=k"),
            (Method::PUT, "/api/v1/rum/config/web?api_key=k"),
            (Method::POST, "/api/v1/rum/ingest?api_key="),
            (Method::POST, "/api/v1/rum/ingest"),
        ] {
            assert_eq!(
                rum_query_api_key(&method, &uri(path)),
                None,
                "{method} {path}"
            );
        }
        let grant = |key_type: &str| ApiKeyGrant {
            id: "key-id".to_string(),
            name: String::new(),
            tenant_id: "default".to_string(),
            key_type: key_type.to_string(),
            role: String::new(),
            agent: false,
            signals: vec!["rum".to_string()],
            rate_limit_per_minute: 100,
            source_cidrs: Vec::new(),
            allowed_origins: Vec::new(),
        };
        for key_type in ["ingest", "query", "legacy"] {
            let resolution = rum_only_query_key(
                TenantResolution::api_key(grant(key_type)),
                Some("rush_ing_secret"),
            );
            assert!(matches!(
                resolution.credential,
                CredentialKind::RejectedKey { .. }
            ));
            assert!(resolution.api_key.is_none());
        }
        let rum = rum_only_query_key(TenantResolution::api_key(grant("rum")), Some("rush_rum_k"));
        assert_eq!(rum.credential, CredentialKind::RumKey);
        // Header-borne keys are not affected.
        let ingest = rum_only_query_key(TenantResolution::api_key(grant("ingest")), None);
        assert_eq!(ingest.credential, CredentialKind::IngestKey);
    }

    #[test]
    fn rum_key_origins_must_match_exactly() {
        let allowed = vec!["https://shop.example.com".to_string()];
        let origin = |v: &str| HeaderValue::from_str(v).unwrap();
        assert!(key_origin_allowed(&[], None));
        assert!(key_origin_allowed(
            &allowed,
            Some(&origin("https://shop.example.com"))
        ));
        assert!(key_origin_allowed(
            &allowed,
            Some(&origin("https://shop.example.com:443"))
        ));
        for bad in [
            "http://shop.example.com",
            "https://shop.example.com:8443",
            "https://evil.example.com",
            "https://shop.example.com.evil.test",
            "null",
        ] {
            assert!(!key_origin_allowed(&allowed, Some(&origin(bad))), "{bad}");
        }
        assert!(!key_origin_allowed(&allowed, None));
    }

    #[test]
    fn auth_required_ingestion_rejects_anonymous_and_query_credentials() {
        for &(path, _) in INGEST_ROUTES {
            assert!(ingest_signal_for_route(&Method::POST, path).is_some());
            for credential in [
                CredentialKind::Anonymous,
                CredentialKind::Session,
                CredentialKind::QueryKey,
            ] {
                assert_eq!(
                    credential_route_denial(&credential, true, true),
                    Some("ingest_key_required"),
                    "{credential:?} unexpectedly authorized for locked ingest route {path}"
                );
            }
            assert_eq!(
                credential_route_denial(&CredentialKind::IngestKey, true, true),
                None,
                "ingest key rejected for locked ingest route {path}"
            );
        }
    }

    #[test]
    fn no_auth_ingestion_accepts_anonymous_across_every_ingest_family() {
        for &(path, _) in INGEST_ROUTES {
            assert!(ingest_signal_for_route(&Method::POST, path).is_some());
            assert_eq!(
                credential_route_denial(&CredentialKind::Anonymous, true, false),
                None,
                "anonymous request rejected for open ingest route {path}"
            );
        }
    }

    #[test]
    fn no_auth_ingestion_does_not_grant_ingest_scope_to_other_credentials() {
        for credential in [CredentialKind::Session, CredentialKind::QueryKey] {
            assert_eq!(
                credential_route_denial(&credential, true, false),
                Some("ingest_key_required")
            );
        }
        assert_eq!(
            credential_route_denial(&CredentialKind::IngestKey, true, false),
            None
        );
        assert_eq!(
            credential_route_denial(&CredentialKind::IngestKey, false, false),
            Some("query_not_allowed")
        );
    }

    #[test]
    fn open_ingestion_does_not_open_query_access() {
        assert_eq!(
            credential_route_denial(&CredentialKind::Anonymous, true, false),
            None
        );
        assert!(should_reject_for_tenant_auth(
            &Method::POST,
            "/api/v1/query",
            true,
            false,
        ));
    }

    #[test]
    fn exports_follow_the_same_open_or_locked_query_boundary() {
        for path in ["/api/v1/query/export", "/api/v1/logs/export"] {
            assert!(!should_reject_for_tenant_auth(
                &Method::POST,
                path,
                false,
                false,
            ));
            assert!(should_reject_for_tenant_auth(
                &Method::POST,
                path,
                true,
                false,
            ));
            assert!(!should_reject_for_tenant_auth(
                &Method::POST,
                path,
                true,
                true,
            ));
            assert_eq!(
                credential_route_denial(&CredentialKind::IngestKey, false, false),
                Some("query_not_allowed")
            );
        }
    }

    #[test]
    fn live_key_check_precedes_any_ingest_fallback() {
        let resolver = include_str!("main.rs")
            .split_once("async fn resolve_api_key_credential")
            .unwrap()
            .1;
        assert!(
            resolver.find("config_db.resolve_api_key").unwrap()
                < resolver.find("cache.fallback").unwrap()
        );
        assert!(resolver.contains("cache.remove(&key_hash)"));
    }

    /// On a dual-stack listener, a layer outside the conversion sees
    /// `::ffff:a.b.c.d`, which no IPv4 address rule matches.
    #[test]
    fn peer_address_conversion_stays_the_outermost_layer() {
        let app = include_str!("main.rs")
            .split_once("let app = Router::new()")
            .unwrap()
            .1
            .split_once("let shutdown_writer")
            .unwrap()
            .0;
        let outermost = &app[app.rfind(".layer(").unwrap()..];
        assert!(outermost.contains("canonical_peer_middleware"));
    }

    #[test]
    fn sensitive_administrative_reads_keep_explicit_admin_guards() {
        for (name, source) in [
            ("audit", include_str!("handlers/audit.rs")),
            (
                "SSO provider configuration",
                include_str!("handlers/sso.rs"),
            ),
            ("tenant administration", include_str!("handlers/tenants.rs")),
            (
                "API key administration",
                include_str!("handlers/settings.rs"),
            ),
        ] {
            assert!(
                source.contains("require_admin"),
                "{name} lost its explicit admin authorization guard"
            );
        }
    }

    #[test]
    fn kubernetes_gateway_routes_keep_their_distinct_auth_boundaries() {
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/access-events/ingest",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/session-chunks/ingest",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/gateway/ready",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/gateway/authorize",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::GET,
            "/api/v1/kubernetes/gateway/rbac",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/gateway/rbac/reconcile",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/login/start",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/login/token",
        ));
        assert!(!allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/login/approve",
        ));
        assert!(allows_unauthenticated_tenant_request(
            &Method::POST,
            "/api/v1/kubernetes/access-events/client",
        ));
        assert!(!requires_csrf_origin(
            &Method::POST,
            "/api/v1/kubernetes/gateway/authorize",
            Some(&CredentialKind::Session),
            true,
        ));
        assert!(!requires_csrf_origin(
            &Method::POST,
            "/api/v1/kubernetes/gateway/ready",
            None,
            false,
        ));
    }

    #[test]
    fn kubernetes_recording_routes_are_registered_with_body_limits() {
        let source = include_str!("main.rs");
        for route in [
            "/api/v1/settings/kubernetes-logging",
            "/api/v1/settings/kubernetes-logging/clients/{id}",
            "/api/v1/settings/kubernetes-logging/roles",
            "/api/v1/settings/kubernetes-logging/roles/{id}",
            "/api/v1/kubernetes/login/start",
            "/api/v1/kubernetes/login/approve",
            "/api/v1/kubernetes/login/details",
            "/api/v1/kubernetes/login/token",
            "/api/v1/kubernetes/gateway/authorize",
            "/api/v1/kubernetes/gateway/ready",
            "/api/v1/kubernetes/gateway/rbac",
            "/api/v1/kubernetes/gateway/rbac/reconcile",
            "/api/v1/kubernetes/access-events/ingest",
            "/api/v1/kubernetes/access-events/client",
            "/api/v1/kubernetes/session-chunks/ingest",
            "/api/v1/kubernetes/access-events",
            "/api/v1/kubernetes/access-events/{id}",
            "/api/v1/kubernetes/sessions/{id}/chunks",
            "/api/v1/kubernetes/access-events/export",
        ] {
            assert!(source.contains(route), "missing route {route}");
        }
        assert!(source.contains("MAX_ACCESS_EVENT_BODY_BYTES"));
        assert!(source.contains("MAX_CLIENT_ENRICHMENT_BODY_BYTES"));
        assert!(source.contains("MAX_SESSION_CHUNK_BODY_BYTES"));
        assert!(source.contains("MAX_GATEWAY_AUTHORIZE_BODY_BYTES"));
    }

    #[test]
    fn kubernetes_logging_settings_keep_the_authenticated_tenant_boundary() {
        for (method, path) in [
            (&Method::GET, "/api/v1/settings/kubernetes-logging"),
            (&Method::PUT, "/api/v1/settings/kubernetes-logging"),
            (
                &Method::DELETE,
                "/api/v1/settings/kubernetes-logging/clients/kcs_0123456789abcdef01234567",
            ),
            (&Method::POST, "/api/v1/settings/kubernetes-logging/roles"),
            (
                &Method::PUT,
                "/api/v1/settings/kubernetes-logging/roles/grant-1",
            ),
            (
                &Method::DELETE,
                "/api/v1/settings/kubernetes-logging/roles/grant-1",
            ),
        ] {
            assert!(!allows_unauthenticated_tenant_request(method, path));
        }
    }
    #[test]
    fn tenant_recovery_routes_do_not_authorize_telemetry_access() {
        use super::tenant_discovery_or_recovery_route as allowed;
        assert!(allowed(&Method::GET, "/api/v1/auth/me", false));
        assert!(allowed(&Method::GET, "/api/v1/tenants", false));
        assert!(allowed(
            &Method::PUT,
            "/api/v1/tenants/default/toggle",
            true
        ));
        assert!(!allowed(
            &Method::PUT,
            "/api/v1/tenants/default/toggle",
            false
        ));
        assert!(!allowed(&Method::GET, "/api/v1/tenants-extra", true));
        for admin in [true, false] {
            assert!(!allowed(&Method::POST, "/api/v1/query", admin));
            assert!(!allowed(&Method::POST, "/api/v1/logs", admin));
            assert!(!allowed(&Method::POST, "/v1/traces", admin));
        }
    }

    #[tokio::test]
    async fn responses_default_to_no_store_and_keep_a_handler_cache_policy() {
        use axum::routing::get;
        use tower::ServiceExt;

        let app = axum::Router::new()
            .route("/api/v1/auth/me", get(|| async { "{}" }))
            .route(
                "/api/v1/stream",
                get(|| async { ([(header::CACHE_CONTROL, "no-cache")], "data") }),
            )
            .layer(axum::middleware::from_fn(
                super::security_headers_middleware,
            ));
        for (uri, expected) in [
            ("/api/v1/auth/me", "no-store"),
            ("/api/v1/stream", "no-cache"),
            ("/api/v1/missing", "no-store"),
        ] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let values: Vec<_> = response
                .headers()
                .get_all(header::CACHE_CONTROL)
                .iter()
                .collect();
            assert_eq!(values, [expected], "{uri}");
        }
    }
}
