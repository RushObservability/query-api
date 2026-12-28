use super::*;
use axum::http::HeaderMap;
use serde_json::json;

#[derive(Deserialize)]
pub struct SignalParams {
    service: String,
}

#[derive(Deserialize, Row)]
struct SignalCounts {
    monitors: u64,
    alerting: u64,
    warning: u64,
    slos: u64,
    breaching: u64,
    anomaly_rules: u64,
    firing: u64,
}

/// The service header needs counts across all tabs, independent of the chart window.
pub async fn service_signals(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<SignalParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    crate::handlers::users::require_principal(&state, &headers).await?;
    if params.service.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "service is required".into()));
    }

    // A monitor can match directly and through multiple filters. Count it once.
    let counts = state.config_db.client.query(
        "WITH ? AS wanted_tenant, ? AS wanted_service
         SELECT monitors, alerting, warning, slos, breaching, anomaly_rules, firing
         FROM (
             SELECT count() AS monitors, countIf(state = 'alert') AS alerting,
                    countIf(state = 'warn') AS warning
             FROM config_monitors FINAL
             WHERE tenant_id = wanted_tenant AND is_deleted = 0 AND enabled = 1
               AND (JSONExtractString(query_config, 'service') = wanted_service OR
                    arrayExists(f -> lower(JSONExtractString(f, 'field')) IN ('service_name', 'servicename')
                                  AND JSON_VALUE(f, '$.value') = wanted_service,
                                JSONExtractArrayRaw(query_config, 'filters')))
         ) AS monitor_counts CROSS JOIN (
             SELECT count() AS slos, countIf(state = 'breaching') AS breaching
             FROM config_slos FINAL
             WHERE tenant_id = wanted_tenant AND is_deleted = 0 AND enabled = 1
               AND service_name = wanted_service
         ) AS slo_counts CROSS JOIN (
             SELECT count() AS anomaly_rules, countIf(state = 'anomalous') AS firing
             FROM config_anomaly_rules FINAL
             WHERE tenant_id = wanted_tenant AND is_deleted = 0 AND enabled = 1
               AND service_name = wanted_service
         ) AS anomaly_counts"
    )
    .bind(&tenant.tenant_id)
    .bind(&params.service)
    .fetch_one::<SignalCounts>()
    .await
    .map_err(|e| crate::api_error::internal_legacy("service_signals", e))?;

    Ok(Json(json!({
        "monitors": {"total": counts.monitors, "alerting": counts.alerting, "warning": counts.warning},
        "slos": {"total": counts.slos, "breaching": counts.breaching},
        "anomaly_rules": {"total": counts.anomaly_rules, "firing": counts.firing},
    })))
}

#[derive(Serialize)]
struct ServiceOverview {
    latency_histogram: Option<LatencyHistResponse>,
    time_breakdown: Option<ServiceTimeBreakdownResponse>,
    time_breakdown_timeseries: Option<ServiceTimeBreakdownTimeseriesResponse>,
    endpoints: Option<EndpointsResponse>,
    endpoint_errors: Option<ErrorsResponse>,
    meta: serde_json::Value,
}

/// Return each overview panel in the same shape as its standalone read.
pub async fn service_overview(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Query(params): Query<TimeBreakdownParams>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if params.service.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "service is required".into()));
    }
    fetch_overview(&state.ch, &tenant.tenant_id, &params)
        .await
        .map(Json)
}

async fn fetch_overview(
    ch: &clickhouse::Client,
    tenant_id: &str,
    params: &TimeBreakdownParams,
) -> Result<ServiceOverview, (StatusCode, String)> {
    let service = &params.service;
    let minutes = params.minutes;
    // Histogram and breakdown each run two queries. Limit the batch to three
    // simultaneous ClickHouse reads under one request permit.
    let ((breakdown, histogram), (series, endpoints, errors)) = tokio::join!(
        async {
            let breakdown = fetch_time_breakdown(ch, tenant_id, params).await;
            let histogram = fetch_latency_histogram(ch, tenant_id, service, minutes).await;
            (breakdown, histogram)
        },
        async {
            let series = fetch_time_breakdown_timeseries(ch, tenant_id, params).await;
            let endpoints = fetch_endpoints(ch, tenant_id, service, minutes, "server").await;
            let errors = fetch_errors(ch, tenant_id, service, minutes, "endpoint").await;
            (series, endpoints, errors)
        }
    );

    let failed = [
        breakdown.is_err(),
        histogram.is_err(),
        series.is_err(),
        endpoints.is_err(),
        errors.is_err(),
    ];
    if failed.iter().all(|&f| f) {
        return Err((StatusCode::INTERNAL_SERVER_ERROR, "query failed".into()));
    }
    // A failed panel is null. The dashboard cache skips partial responses.
    Ok(ServiceOverview {
        latency_histogram: histogram.ok(),
        time_breakdown: breakdown.ok(),
        time_breakdown_timeseries: series.ok(),
        endpoints: endpoints.ok(),
        endpoint_errors: errors.ok(),
        meta: json!({"partial": failed.contains(&true)}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers};

    #[tokio::test]
    async fn overview_keeps_successful_panels_and_rejects_total_failure() {
        let mock = Mock::new();
        let ch = clickhouse::Client::default()
            .with_url(mock.url())
            .with_validation(false);
        let params = TimeBreakdownParams {
            service: "shop".into(),
            minutes: 60,
            interval: "1m".into(),
        };
        // Empty rows are valid for lists, but the breakdown requires a totals row.
        // The empty error list also triggers the all-span fallback.
        for _ in 0..8 {
            mock.add(handlers::provide(Vec::<String>::new()));
        }
        let result = fetch_overview(&ch, "default", &params).await.unwrap();
        assert_eq!(result.meta["partial"], true);
        assert!(result.time_breakdown.is_none());
        assert!(result.endpoints.unwrap().endpoints.is_empty());
        assert!(result.endpoint_errors.unwrap().groups.is_empty());

        for _ in 0..7 {
            mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
        }
        assert!(matches!(
            fetch_overview(&ch, "default", &params).await,
            Err((StatusCode::INTERNAL_SERVER_ERROR, _))
        ));
    }
}
