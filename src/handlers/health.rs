use axum::{
    Json,
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

use crate::AppState;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Debug)]
struct AuthenticationPosture {
    production: bool,
    compatibility_override: bool,
    anonymous_query_tenants: Vec<String>,
    anonymous_ingest_tenants: Vec<String>,
}

impl AuthenticationPosture {
    fn secure(&self) -> bool {
        !self.compatibility_override
            && self.anonymous_query_tenants.is_empty()
            && self.anonymous_ingest_tenants.is_empty()
    }

    fn ready(&self) -> bool {
        !self.production || !self.compatibility_override
    }
}

const REFRESH: Duration = Duration::from_secs(10);
const MAX_AGE: Duration = Duration::from_secs(30);
const MAX_NAMES: usize = 100;

#[derive(clickhouse::Row, serde::Deserialize)]
struct OpenTenant {
    name: String,
    open_query: u8,
    open_ingest: u8,
}

#[derive(Debug)]
struct Snapshot {
    auth: AuthenticationPosture,
    truncated: bool,
    sampled: Instant,
}

#[derive(Clone)]
pub struct Diagnostics {
    snapshot: watch::Receiver<Option<Arc<Snapshot>>>,
    scrape_token: Option<Arc<str>>,
}

async fn sample(db: &crate::clickhouse_config::ConfigDb) -> anyhow::Result<Snapshot> {
    // One read per refresh, including the inherited ingest policy. Bound both
    // the number and size of names retained in the diagnostics response.
    let rows = db
        .client
        .query(
            "SELECT leftUTF8(t.name, 256) AS name, toUInt8(t.auth_required = 0) AS open_query,
                toUInt8(ifNull(a.required, t.auth_required) = 0) AS open_ingest
         FROM config_tenants AS t FINAL
         LEFT JOIN (SELECT tenant_id, toNullable(ingest_auth_required) AS required
                    FROM config_tenant_ingest_auth FINAL WHERE is_deleted = 0) AS a
           ON a.tenant_id = t.id
         WHERE t.is_deleted = 0 AND t.enabled != 0 AND (open_query OR open_ingest)
         ORDER BY t.id LIMIT ?
         SETTINGS join_use_nulls = 0, use_query_cache = 0, max_execution_time = 4",
        )
        .bind(MAX_NAMES + 1)
        .fetch_all::<OpenTenant>()
        .await?;
    let mut auth = AuthenticationPosture {
        production: crate::api_key_auth::production_mode(),
        compatibility_override: crate::api_key_auth::anonymous_default_requested(),
        anonymous_query_tenants: vec![],
        anonymous_ingest_tenants: vec![],
    };
    let truncated = rows.len() > MAX_NAMES;
    for row in rows.into_iter().take(MAX_NAMES) {
        if row.open_query != 0 {
            auth.anonymous_query_tenants.push(row.name.clone());
        }
        if row.open_ingest != 0 {
            auth.anonymous_ingest_tenants.push(row.name);
        }
    }
    Ok(Snapshot {
        auth,
        truncated,
        sampled: Instant::now(),
    })
}

impl Diagnostics {
    pub fn start(
        db: Arc<crate::clickhouse_config::ConfigDb>,
        shutdown: crate::shutdown::ShutdownController,
    ) -> anyhow::Result<Self> {
        let scrape_token = std::env::var("RUSH_QUERY_API_METRICS_TOKEN").ok();
        if let Some(value) = &scrape_token {
            anyhow::ensure!(
                value.len() >= 32 && value.bytes().all(|b| b.is_ascii_graphic()),
                "RUSH_QUERY_API_METRICS_TOKEN must contain at least 32 visible ASCII characters without spaces"
            );
        }
        let (tx, snapshot) = watch::channel(None);
        tokio::spawn(async move {
            loop {
                let next = match tokio::time::timeout(Duration::from_secs(5), sample(&db)).await {
                    Ok(Ok(snapshot)) => Some(Arc::new(snapshot)),
                    Ok(Err(error)) => {
                        tracing::error!(%error, "readiness policy refresh failed");
                        None
                    }
                    Err(_) => {
                        tracing::error!("readiness policy refresh timed out");
                        None
                    }
                };
                if tx.send(next).is_err() {
                    break;
                }
                tokio::select! {
                    _ = shutdown.wait_for_request() => break,
                    _ = tx.closed() => break,
                    _ = tokio::time::sleep(REFRESH) => {}
                }
            }
        });
        Ok(Self {
            snapshot,
            scrape_token: scrape_token.map(Arc::from),
        })
    }

    fn fresh(&self) -> Option<Arc<Snapshot>> {
        self.snapshot
            .borrow()
            .clone()
            .filter(|s| s.sampled.elapsed() < MAX_AGE)
    }
}

pub async fn healthz() -> Json<Value> {
    Json(json!({"status": "ok"}))
}

pub async fn diagnostics(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, (StatusCode, String)> {
    crate::handlers::users::require_admin(&state, &headers).await?;
    let snapshot = state.diagnostics.fresh().ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "diagnostics unavailable".into(),
    ))?;
    let auth = &snapshot.auth;
    let audit = state.audit.health();
    let secure = crate::row_policy_supported() && auth.secure() && audit.ready;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "shutdown": state.shutdown.is_requested(),
            "tenant_isolation": crate::tenant_isolation_status(),
            "authentication": {
                "age_seconds": snapshot.sampled.elapsed().as_secs(),
                "truncated": snapshot.truncated,
                "environment": if auth.production { "production" } else { "development" },
                "anonymous_default_compatibility": auth.compatibility_override,
                "anonymous_query_tenants": auth.anonymous_query_tenants,
                "anonymous_ingest_tenants": auth.anonymous_ingest_tenants,
            },
            "audit": {
                "status": if audit.ready { "ok" } else { "degraded" },
                "pending_events": audit.pending_events,
                "pending_bytes": audit.pending_bytes,
                "max_bytes": audit.max_bytes,
                "write_failures": audit.write_failures,
            },
            "secure": secure,
            "engines": crate::leader::status(),
        })),
    )
        .into_response())
}

pub async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    let shutting_down = state.shutdown.is_requested();
    let ready = !shutting_down
        && crate::tenant_isolation_ready()
        && state.diagnostics.fresh().is_some_and(|s| s.auth.ready())
        && state.audit.health().ready;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(
            json!({"status": if ready { "ready" } else if shutting_down { "draining" } else { "not_ready" }}),
        ),
    )
}

fn authorized_scrape(headers: &HeaderMap, configured: Option<&str>, production: bool) -> bool {
    use subtle::ConstantTimeEq;
    let Some(expected) = configured else {
        return !production;
    };
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some((scheme, value)) = values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
    else {
        return false;
    };
    values.next().is_none()
        && scheme.eq_ignore_ascii_case("bearer")
        && bool::from(value.as_bytes().ct_eq(expected.as_bytes()))
}

pub async fn metrics(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !authorized_scrape(
        &headers,
        state.diagnostics.scrape_token.as_deref(),
        crate::api_key_auth::production_mode(),
    ) {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response();
    }
    self_metrics_response(&state)
}

/// Prometheus text exposition (0.0.4) of the process-global self-metrics registry,
/// shared by the `/metrics` scrape route and [`system_metrics`].
pub fn self_metrics_response(state: &AppState) -> Response {
    let audit = state.audit.health();
    state.self_metrics.set_gauge(
        "rush_audit_degraded",
        &[],
        if audit.ready { 0.0 } else { 1.0 },
    );
    state
        .self_metrics
        .set_gauge("rush_audit_outbox_events", &[], audit.pending_events as f64);
    state
        .self_metrics
        .set_gauge("rush_audit_outbox_bytes", &[], audit.pending_bytes as f64);
    state
        .self_metrics
        .set_gauge("rush_audit_outbox_max_bytes", &[], audit.max_bytes as f64);
    state.self_metrics.set_gauge(
        "rush_audit_write_failures_total",
        &[],
        audit.write_failures as f64,
    );
    let body = state.self_metrics.render_prometheus();
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

/// `GET /api/v1/system/metrics`: the same self-metrics for the admin Capacity
/// page, behind an admin browser session (API keys are rejected). The registry
/// carries no tenant labels. The route stays outside query admission so it
/// answers while query capacity is saturated. Reads are not audited: the page
/// polls it.
pub async fn system_metrics(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, (StatusCode, String)> {
    crate::handlers::users::require_admin(&state, &headers).await?;
    let mut response = self_metrics_response(&state);
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrapers_must_present_one_dedicated_token() {
        let mut h = HeaderMap::new();
        assert!(!authorized_scrape(&h, None, true));
        assert!(authorized_scrape(&h, None, false));
        assert!(!authorized_scrape(&h, Some("abc"), false));
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer abc"),
        );
        assert!(authorized_scrape(&h, Some("abc"), true));
        assert!(!authorized_scrape(&h, Some("abd"), true));
        h.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer abc"),
        );
        assert!(!authorized_scrape(&h, Some("abc"), true));
    }

    #[test]
    fn uninitialized_failed_and_old_snapshots_are_unready() {
        let (tx, snapshot) = watch::channel(None);
        let d = Diagnostics {
            snapshot,
            scrape_token: None,
        };
        assert!(d.fresh().is_none());
        for age in [Duration::ZERO, MAX_AGE] {
            tx.send(Some(Arc::new(Snapshot {
                auth: AuthenticationPosture {
                    production: true,
                    compatibility_override: false,
                    anonymous_ingest_tenants: vec![],
                    anonymous_query_tenants: vec![],
                },
                truncated: false,
                sampled: Instant::now() - age,
            })))
            .unwrap();
            assert_eq!(d.fresh().is_some(), age < MAX_AGE);
        }
        tx.send(None).unwrap();
        assert!(d.fresh().is_none());
    }

    #[test]
    fn production_allows_explicit_tenant_open_modes_but_marks_them_insecure() {
        let open_tenant = AuthenticationPosture {
            production: true,
            compatibility_override: false,
            anonymous_query_tenants: vec!["default".to_string()],
            anonymous_ingest_tenants: vec!["default".to_string()],
        };
        assert!(open_tenant.ready());
        assert!(!open_tenant.secure());

        let override_enabled = AuthenticationPosture {
            production: true,
            compatibility_override: true,
            anonymous_query_tenants: Vec::new(),
            anonymous_ingest_tenants: Vec::new(),
        };
        assert!(!override_enabled.ready());
        assert!(!override_enabled.secure());
    }

    #[test]
    fn development_compatibility_is_ready_but_prominently_insecure() {
        let posture = AuthenticationPosture {
            production: false,
            compatibility_override: true,
            anonymous_query_tenants: vec!["default".to_string()],
            anonymous_ingest_tenants: vec!["default".to_string()],
        };
        assert!(posture.ready());
        assert!(!posture.secure());
    }

    #[test]
    fn locked_production_is_ready_and_secure() {
        let posture = AuthenticationPosture {
            production: true,
            compatibility_override: false,
            anonymous_query_tenants: Vec::new(),
            anonymous_ingest_tenants: Vec::new(),
        };
        assert!(posture.ready());
        assert!(posture.secure());
    }
}
