use super::*;
use crate::handlers::logs::{LOG_ORDER, build_log_where};
use crate::query_builder::build_where_clause;
use clickhouse::Row;
use serde::{Deserialize, Serialize};

const ROWS_PER_SERVICE: usize = 100;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRequest {
    services: Vec<String>,
}

impl EvidenceRequest {
    fn validate(&self) -> Result<(), (StatusCode, String)> {
        if !(1..=MAX_CORRELATED_SERVICES).contains(&self.services.len())
            || self
                .services
                .iter()
                .any(|s| s.trim().is_empty() || s.len() > 1024)
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "expected 1 to 10 non-empty service names of at most 1024 bytes each".into(),
            ));
        }
        Ok(())
    }
}

// Match the search endpoints' field names and nanosecond timestamps. Only
// project what the evidence table displays, including embedded span events.
#[derive(Row, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct EvidenceLog {
    timestamp: i64,
    service_name: String,
    severity_text: String,
    body: String,
    trace_id: String,
}

#[derive(Row, Deserialize, Serialize)]
struct EvidenceSpan {
    timestamp: i64,
    service_name: String,
    trace_id: String,
    status: String,
    duration_ns: u64,
    http_method: String,
    http_path: String,
    http_status_code: u16,
    event_names: Vec<String>,
    event_timestamps: Vec<i64>,
    event_attributes: Vec<String>,
}

#[derive(Serialize)]
struct Evidence {
    logs: Option<Vec<EvidenceLog>>,
    spans: Option<Vec<EvidenceSpan>>,
    meta: serde_json::Value,
}

/// One request for the services selected by the anomaly charts. The stored
/// event determines the time window and span status, never the request body.
pub async fn event_evidence(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(event_id): Path<String>,
    Json(req): Json<EvidenceRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    req.validate()?;
    let event = load_event(&state, &event_id, &tenant.tenant_id).await?;
    let Some(window) = correlation_window(&event.metric, &event.created_at)? else {
        return Ok(Json(Evidence {
            logs: Some(vec![]),
            spans: Some(vec![]),
            meta: serde_json::json!({"partial": false}),
        }));
    };
    fetch_evidence(&state.ch, &tenant.tenant_id, &window, &req.services)
        .await
        .map(Json)
}

async fn fetch_evidence(
    ch: &clickhouse::Client,
    tenant_id: &str,
    window: &CorrelationWindow,
    services: &[String],
) -> Result<Evidence, (StatusCode, String)> {
    // The middleware cannot see this server-derived window in the request body.
    if crate::query_governor::active_budget().is_some_and(|budget| {
        2 * CORRELATION_RADIUS.whole_seconds().unsigned_abs() > budget.max_time_range_secs
    }) {
        return Err((
            StatusCode::BAD_REQUEST,
            "time range exceeds the configured workload limit".into(),
        ));
    }
    // LIMIT BY prevents a busy service from consuming the entire result.
    // The outer limit lets ClickHouse stop once all services are full.
    let limit = ROWS_PER_SERVICE * services.len();
    let logs_where = build_log_where(&[], &window.from, &window.to, None, tenant_id)?
        .with_where_extra("ServiceName IN ?")
        .to_sql();
    let logs_sql = format!(
        "SELECT ?fields FROM logs {logs_where} ORDER BY {LOG_ORDER} \
         LIMIT {ROWS_PER_SERVICE} BY ServiceName LIMIT {limit}"
    );
    let spans_where = build_where_clause(&[], &window.from, &window.to)
        .with_prewhere_prefix("tenant_id = ?")
        .with_where_extra("service_name IN ? AND http_status_code = ?")
        .to_sql();
    let spans_sql = format!(
        "SELECT ?fields FROM spans {spans_where} ORDER BY timestamp DESC, span_id DESC \
         LIMIT {ROWS_PER_SERVICE} BY service_name LIMIT {limit}"
    );
    let (logs, spans) = tokio::join!(
        crate::tenant_query(ch, &logs_sql, tenant_id)
            .bind(services)
            .fetch_all::<EvidenceLog>(),
        crate::tenant_query(ch, &spans_sql, tenant_id)
            .bind(tenant_id)
            .bind(services)
            .bind(window.status_code)
            .fetch_all::<EvidenceSpan>()
    );
    if let (Err(log_error), Err(_)) = (&logs, &spans) {
        return Err(crate::api_error::internal_legacy(
            "anomalies.evidence",
            log_error,
        ));
    }
    // A failed signal is null, distinct from a successful empty result.
    Ok(Evidence {
        meta: serde_json::json!({"partial": logs.is_err() || spans.is_err()}),
        logs: logs.ok(),
        spans: spans.ok(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers};

    #[test]
    fn validates_service_batch_and_rejects_scope_overrides() {
        for services in [
            vec![],
            vec![" ".into()],
            vec!["x".repeat(1025)],
            vec!["x".into(); 11],
        ] {
            assert_eq!(
                EvidenceRequest { services }.validate().unwrap_err().0,
                StatusCode::BAD_REQUEST
            );
        }
        let services = (0..10).map(|i| format!("shop-{i}")).collect();
        EvidenceRequest { services }.validate().unwrap();
        assert!(
            serde_json::from_str::<EvidenceRequest>(r#"{"services":["cart"],"tenant_id":"other"}"#)
                .is_err()
        );
    }

    #[test]
    fn correlation_window_uses_the_event_in_utc() {
        let at = "2026-11-13T01:02:03.456+01:00";
        let window = correlation_window(r#"http_total{status_code="502"}"#, at)
            .unwrap()
            .unwrap();
        assert_eq!(window.status_code, 502);
        assert_eq!(window.from, "2026-11-12 23:57:03");
        assert_eq!(window.to, "2026-11-13 00:07:03");
        assert!(correlation_window("cpu", at).unwrap().is_none());
        assert!(correlation_window(r#"http_total{status_code="99999"}"#, at).is_err());
    }

    #[tokio::test]
    async fn server_derived_window_respects_the_workload_limit() {
        let mut budget = crate::query_governor::QueryGovernorConfig::default().interactive;
        budget.max_time_range_secs = 599;
        let window = correlation_window(r#"requests{status_code="503"}"#, "2026-11-13T01:02:03Z")
            .unwrap()
            .unwrap();
        let ch = clickhouse::Client::default();
        let result = crate::query_governor::with_budget(
            budget,
            fetch_evidence(&ch, "test", &window, &["shop".into()]),
        )
        .await;
        assert!(matches!(result, Err((StatusCode::BAD_REQUEST, _))));
    }

    #[tokio::test]
    async fn two_reads_keep_partial_results_and_report_total_failure() {
        let mock = Mock::new();
        let ch = clickhouse::Client::default()
            .with_url(mock.url())
            .with_validation(false);
        let window = correlation_window(r#"requests{status_code="503"}"#, "2026-11-13T01:02:03Z")
            .unwrap()
            .unwrap();
        let services: Vec<_> = (0..10).map(|i| format!("shop-{i}")).collect();
        mock.add(handlers::provide(Vec::<String>::new()));
        mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
        let partial = fetch_evidence(&ch, "test", &window, &services)
            .await
            .unwrap();
        assert_eq!(partial.meta["partial"], true);
        assert_ne!(partial.logs.is_some(), partial.spans.is_some());

        for _ in 0..2 {
            mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
        }
        assert!(matches!(
            fetch_evidence(&ch, "test", &window, &services).await,
            Err((StatusCode::INTERNAL_SERVER_ERROR, _))
        ));
    }
}
