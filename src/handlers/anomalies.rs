use crate::timestamps::{TimestampExt, parse_rfc3339};
use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use std::collections::HashMap;

use crate::AppState;
use crate::TenantContext;
use crate::handlers::users::{require_principal, require_principal_write, require_write};
use crate::llm_gateway::{LlmCaller, LlmOperation, MAX_ANOMALY_ADDITIONAL_CONTEXT_BYTES};
use crate::models::anomaly::*;

mod evidence;
pub use evidence::event_evidence;

const MAX_CORRELATED_SERVICES: usize = 10;
const CORRELATION_RADIUS: time::Duration = time::Duration::minutes(5);
static STATUS_CODE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r#"status_code="(\d+)""#).unwrap());

async fn load_event(
    state: &AppState,
    event_id: &str,
    tenant_id: &str,
) -> Result<AnomalyEvent, (StatusCode, String)> {
    state
        .config_db
        .get_anomaly_event(event_id, tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "anomaly event not found".to_string()))
}

/// Recent logs of the correlated services. `from`/`to` are formatted
/// `YYYY-MM-DD HH:MM:SS` times and `services` are already quoted literals.
/// `Timestamp` is not in the logs primary key, so the key columns bound the
/// read to the window instead of every partition.
fn correlation_logs_sql(
    escaped_tenant: &str,
    from: &str,
    to: &str,
    services: &[String],
    limit: u32,
) -> String {
    format!(
        "SELECT toString(Timestamp) as timestamp, \
                ServiceName as service_name, \
                SeverityText as severity_text, \
                Body as body, \
                TraceId as trace_id \
         FROM logs \
         WHERE tenant_id = '{escaped_tenant}' \
           AND TimestampDate >= toDate('{from}') AND TimestampDate <= toDate('{to}') \
           AND TimestampTime >= toDateTime('{from}') AND TimestampTime <= toDateTime('{to}') \
           AND Timestamp >= parseDateTimeBestEffort('{from}') \
           AND Timestamp <= parseDateTimeBestEffort('{to}') \
           AND ServiceName IN ({}) \
         ORDER BY Timestamp DESC \
         LIMIT {limit}",
        services.join(", ")
    )
}

pub async fn analyze_anomaly_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(event_id): Path<String>,
    Json(req): Json<AnalyzeAnomalyRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // LLM analysis stays session-only: API keys use the SRE agent handoff instead.
    let caller = require_write(&state, &headers).await?;
    if req.additional_context.len() > MAX_ANOMALY_ADDITIONAL_CONTEXT_BYTES {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "additional context must not exceed {MAX_ANOMALY_ADDITIONAL_CONTEXT_BYTES} bytes"
            ),
        ));
    }
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(tenant_id);
    // 1. Look up event
    let event = load_event(&state, &event_id, tenant_id).await?;

    // 2. Look up rule
    let rule = state
        .config_db
        .get_anomaly_rule(&event.rule_id, tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "anomaly rule not found".to_string()))?;

    // 3. Fetch correlations (services + logs)
    let mut corr_services: Vec<(String, u64)> = vec![];
    let mut corr_logs: Vec<CorrelationLog> = vec![];

    if let Some(caps) = STATUS_CODE.captures(&event.metric) {
        if let Ok(status_code) = caps[1].parse::<u16>() {
            let event_ts = parse_rfc3339(&event.created_at)
                .map(|value| value.to_offset(time::UtcOffset::UTC))
                .ok();

            if let Some(ts) = event_ts {
                // The route is not admitted as a whole because its LLM call
                // outlives the interactive request timeout; the permit covers
                // only these reads and is released before the call.
                let _admission = match crate::query_governor::global() {
                    Some(governor) => Some(
                        governor
                            .admit(crate::query_governor::WorkloadClass::Interactive, tenant_id)
                            .await
                            .map_err(|_| {
                                (
                                    StatusCode::TOO_MANY_REQUESTS,
                                    "query capacity is busy; retry shortly".to_string(),
                                )
                            })?,
                    ),
                    None => None,
                };
                let from = ts - CORRELATION_RADIUS;
                let to = ts + CORRELATION_RADIUS;
                let from_str = from.clickhouse_seconds();
                let to_str = to.clickhouse_seconds();

                // Service breakdown
                let svc_query = format!(
                    "SELECT service_name, \
                            toString(toStartOfInterval(timestamp, INTERVAL 1 MINUTE)) as bucket, \
                            count() as count \
                     FROM spans \
                     WHERE tenant_id = '{escaped_tenant}' \
                       AND timestamp >= '{}' AND timestamp <= '{}' \
                       AND http_status_code = {} \
                     GROUP BY service_name, bucket \
                     ORDER BY service_name, bucket",
                    from_str, to_str, status_code
                );

                if let Ok(rows) = crate::tenant_query(&state.ch, &svc_query, tenant_id)
                    .fetch_all::<CorrelatedBucket>()
                    .await
                {
                    let mut svc_totals: HashMap<String, u64> = HashMap::new();
                    for row in &rows {
                        *svc_totals.entry(row.service_name.clone()).or_default() += row.count;
                    }
                    let mut sorted: Vec<(String, u64)> = svc_totals.into_iter().collect();
                    sorted.sort_by(|a, b| b.1.cmp(&a.1));
                    sorted.truncate(MAX_CORRELATED_SERVICES);
                    let svc_names: Vec<String> = sorted
                        .iter()
                        .filter(|(n, _)| {
                            n.chars().all(|c| {
                                c.is_alphanumeric() || matches!(c, '-' | '_' | '.' | '/' | ':')
                            })
                        })
                        .map(|(n, _)| format!("'{n}'"))
                        .collect();
                    corr_services = sorted;

                    // Fetch logs for top services
                    if !svc_names.is_empty() {
                        let log_query = correlation_logs_sql(
                            &escaped_tenant,
                            &from_str,
                            &to_str,
                            &svc_names,
                            50,
                        );

                        if let Ok(logs) = crate::tenant_query(&state.ch, &log_query, tenant_id)
                            .fetch_all::<CorrelationLog>()
                            .await
                        {
                            corr_logs = logs;
                        }
                    }
                }
            }
        }
    }

    // 4. Select the model; provider configuration and credentials remain in
    // the shared LLM gateway.
    let model = "gpt-5".to_string();

    // 5. Build system prompt
    let system_prompt = "You are an observability expert analyzing anomaly events from a monitoring system. \
        Given the anomaly event details, the rule configuration, correlated services, and sample logs, \
        provide a clear root-cause analysis. Structure your response with:\n\
        ## Summary\nA brief 1-2 sentence summary of the anomaly.\n\
        ## Root Cause Analysis\nDetailed analysis of what likely caused the anomaly.\n\
        ## Correlated Evidence\nKey evidence from the correlated services and logs.\n\
        ## Recommended Actions\nSpecific steps to investigate or remediate the issue.\n\
        Be concise, specific, and actionable. Reference specific services, metrics, and log entries where relevant.";

    // 6. Build user message
    let split_labels: serde_json::Value =
        serde_json::from_str(&rule.split_labels).unwrap_or(serde_json::json!([]));

    let mut user_msg = format!(
        "## Anomaly Event\n\
         - **Metric**: {}\n\
         - **Value**: {:.4}\n\
         - **Expected**: {:.4}\n\
         - **Deviation**: {:.1}σ\n\
         - **State**: {}\n\
         - **Timestamp**: {}\n\n\
         ## Rule Configuration\n\
         - **Name**: {}\n\
         - **Pattern**: {}\n\
         - **Source**: {}\n\
         - **Sensitivity**: {:.1}σ\n\
         - **Alpha**: {:.2}\n\
         - **Window**: {}s\n\
         - **Split Labels**: {}\n",
        event.metric,
        event.value,
        event.expected,
        event.deviation,
        event.state,
        event.created_at,
        rule.name,
        rule.pattern,
        rule.source,
        rule.sensitivity,
        rule.alpha,
        rule.window_secs,
        split_labels
    );

    if !corr_services.is_empty() {
        user_msg.push_str("\n## Correlated Services\n");
        for (name, count) in &corr_services {
            user_msg.push_str(&format!("- **{}**: {} requests\n", name, count));
        }
    }

    if !corr_logs.is_empty() {
        user_msg.push_str("\n## Sample Logs (most recent 50)\n");
        for log in corr_logs.iter().take(20) {
            let bounded_body = log.body.chars().take(1_024).collect::<String>();
            user_msg.push_str(&format!(
                "- [{}] [{}] **{}**: {}\n",
                log.timestamp, log.severity_text, log.service_name, bounded_body
            ));
        }
    }

    if !req.additional_context.is_empty() {
        user_msg.push_str(&format!(
            "\n## Additional Context\n{}\n",
            req.additional_context
        ));
    }

    // 7. Call the bounded shared gateway. The requested token count is
    // intentionally above the default cap to preserve quality where operators
    // raise the cap; the gateway always enforces its configured hard bound.
    let analysis = state
        .llm_gateway
        .chat(
            LlmOperation::AnalyzeAnomaly,
            &LlmCaller::new(caller.0, tenant_id),
            &model,
            system_prompt,
            &user_msg,
            16_384,
            None,
        )
        .await?;

    Ok(Json(AnalyzeAnomalyResponse { analysis, model }))
}

pub async fn list_anomaly_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let rules = state
        .config_db
        .list_anomaly_rules(&tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;
    let responses: Vec<AnomalyRuleResponse> =
        rules.into_iter().map(AnomalyRuleResponse::from).collect();
    Ok(Json(serde_json::json!({ "rules": responses })))
}

pub async fn create_anomaly_rule(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<CreateAnomalyRuleRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    let valid_sources = ["prometheus", "apm"];
    if !valid_sources.contains(&req.source.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid source: {}", req.source),
        ));
    }
    crate::handlers::detection::validate_rule_schedule(
        req.window_secs,
        "eval_interval_secs",
        req.eval_interval_secs,
    )?;

    let id = uuid::Uuid::new_v4().to_string();
    let split_labels = serde_json::to_string(&req.split_labels)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let channel_ids = serde_json::to_string(&req.notification_channel_ids)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    state
        .config_db
        .create_anomaly_rule(
            &id,
            &tenant.tenant_id,
            &req.name,
            &req.description,
            req.enabled,
            &req.source,
            &req.pattern,
            &req.query,
            &req.service_name,
            &req.apm_metric,
            req.sensitivity,
            req.alpha,
            req.eval_interval_secs,
            req.window_secs,
            &split_labels,
            &channel_ids,
        )
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;

    let rule = state
        .config_db
        .get_anomaly_rule(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read created rule".to_string(),
            )
        })?;

    // AUDIT: anomaly rule created.
    state.audit.log(
        crate::audit::AuditEvent::new("anomaly_rule.create", "user")
            .actor(caller.0.clone(), caller.1.clone())
            .tenant(tenant.tenant_id.clone())
            .resource("anomaly_rule", id.clone())
            .changes(serde_json::json!({ "name": req.name, "source": req.source, "enabled": req.enabled }).to_string())
            .description("anomaly rule created")
            .context(crate::audit::actor_context_from_headers(&headers)),
    ).await;

    Ok((StatusCode::CREATED, Json(AnomalyRuleResponse::from(rule))))
}

pub async fn get_anomaly_rule(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let rule = state
        .config_db
        .get_anomaly_rule(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "anomaly rule not found".to_string()))?;
    let events = state
        .config_db
        .list_anomaly_events(&id, &tenant.tenant_id, 20)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;

    Ok(Json(serde_json::json!({
        "rule": AnomalyRuleResponse::from(rule),
        "events": events,
    })))
}

pub async fn update_anomaly_rule(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<UpdateAnomalyRuleRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    let valid_sources = ["prometheus", "apm"];
    if !valid_sources.contains(&req.source.as_str()) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid source: {}", req.source),
        ));
    }
    crate::handlers::detection::validate_rule_schedule(
        req.window_secs,
        "eval_interval_secs",
        req.eval_interval_secs,
    )?;

    let split_labels = serde_json::to_string(&req.split_labels)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let channel_ids = serde_json::to_string(&req.notification_channel_ids)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    let updated = state
        .config_db
        .update_anomaly_rule(
            &id,
            &tenant.tenant_id,
            &req.name,
            &req.description,
            req.enabled,
            &req.source,
            &req.pattern,
            &req.query,
            &req.service_name,
            &req.apm_metric,
            req.sensitivity,
            req.alpha,
            req.eval_interval_secs,
            req.window_secs,
            &split_labels,
            &channel_ids,
        )
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;
    if !updated {
        return Err((StatusCode::NOT_FOUND, "anomaly rule not found".to_string()));
    }

    let rule = state
        .config_db
        .get_anomaly_rule(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to read rule".to_string(),
            )
        })?;

    // AUDIT: anomaly rule updated.
    state.audit.log(
        crate::audit::AuditEvent::new("anomaly_rule.update", "user")
            .actor(caller.0.clone(), caller.1.clone())
            .tenant(tenant.tenant_id.clone())
            .resource("anomaly_rule", id.clone())
            .changes(serde_json::json!({ "name": req.name, "source": req.source, "enabled": req.enabled }).to_string())
            .description("anomaly rule updated")
            .context(crate::audit::actor_context_from_headers(&headers)),
    ).await;

    Ok(Json(AnomalyRuleResponse::from(rule)))
}

pub async fn delete_anomaly_rule(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let caller = require_principal_write(&state, &headers).await?;
    let deleted = state
        .config_db
        .delete_anomaly_rule(&id, &tenant.tenant_id)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;
    if !deleted {
        return Err((StatusCode::NOT_FOUND, "anomaly rule not found".to_string()));
    }

    // AUDIT: anomaly rule deleted.
    state
        .audit
        .log(
            crate::audit::AuditEvent::new("anomaly_rule.delete", "user")
                .actor(caller.0.clone(), caller.1.clone())
                .tenant(tenant.tenant_id.clone())
                .resource("anomaly_rule", id.clone())
                .description("anomaly rule deleted")
                .context(crate::audit::actor_context_from_headers(&headers)),
        )
        .await;

    Ok(StatusCode::NO_CONTENT)
}

pub async fn list_all_anomaly_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let events = state
        .config_db
        .list_all_anomaly_events(&tenant.tenant_id, 200)
        .await
        .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;
    Ok(Json(serde_json::json!({ "events": events })))
}

pub async fn get_anomaly_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(event_id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let event = load_event(&state, &event_id, &tenant.tenant_id).await?;
    Ok(Json(event))
}

struct CorrelationWindow {
    status_code: u16,
    from: String,
    to: String,
}

fn correlation_window(
    metric: &str,
    created_at: &str,
) -> Result<Option<CorrelationWindow>, (StatusCode, String)> {
    let Some(caps) = STATUS_CODE.captures(metric) else {
        return Ok(None);
    };
    let status_code = caps[1].parse().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "invalid status_code in metric".to_string(),
        )
    })?;
    let ts = parse_rfc3339(created_at)
        .map(|value| value.to_offset(time::UtcOffset::UTC))
        .map_err(|e| crate::api_error::internal_legacy("anomalies.event_timestamp", e))?;
    Ok(Some(CorrelationWindow {
        status_code,
        from: (ts - CORRELATION_RADIUS).clickhouse_seconds(),
        to: (ts + CORRELATION_RADIUS).clickhouse_seconds(),
    }))
}

pub async fn get_event_correlations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(event_id): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_principal(&state, &headers).await?;
    let tenant_id = &tenant.tenant_id;
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    // 1. Look up the event
    let event = load_event(&state, &event_id, tenant_id).await?;

    let Some(CorrelationWindow {
        status_code,
        from: from_str,
        to: to_str,
    }) = correlation_window(&event.metric, &event.created_at)?
    else {
        return Ok(Json(CorrelationResponse {
            status_code: 0,
            window_from: event.created_at.clone(),
            window_to: event.created_at,
            services: vec![],
            logs: vec![],
        }));
    };

    // 4. ClickHouse query — service breakdown with 1-minute buckets
    let bucket_query = format!(
        "SELECT service_name, \
                toString(toStartOfInterval(timestamp, INTERVAL 1 MINUTE)) as bucket, \
                count() as count \
         FROM spans \
         WHERE tenant_id = '{escaped_tenant}' \
           AND timestamp >= '{}' AND timestamp <= '{}' \
           AND http_status_code = {} \
         GROUP BY service_name, bucket \
         ORDER BY service_name, bucket",
        from_str, to_str, status_code
    );

    let bucket_rows: Vec<CorrelatedBucket> =
        crate::tenant_query(&state.ch, &bucket_query, tenant_id)
            .fetch_all()
            .await
            .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?;

    // 5. Group by service, compute totals, take top 10
    let mut svc_map: HashMap<String, Vec<ServiceBucket>> = HashMap::new();
    let mut svc_totals: HashMap<String, u64> = HashMap::new();
    for row in &bucket_rows {
        svc_map
            .entry(row.service_name.clone())
            .or_default()
            .push(ServiceBucket {
                timestamp: row.bucket.clone(),
                count: row.count,
            });
        *svc_totals.entry(row.service_name.clone()).or_default() += row.count;
    }

    let mut services: Vec<CorrelatedService> = svc_map
        .into_iter()
        .map(|(name, buckets)| {
            let total = svc_totals.get(&name).copied().unwrap_or(0);
            CorrelatedService {
                name,
                total,
                buckets,
            }
        })
        .collect();
    services.sort_by(|a, b| b.total.cmp(&a.total));
    services.truncate(MAX_CORRELATED_SERVICES);

    // 6. ClickHouse query — logs for top services
    let logs = if !services.is_empty() {
        let svc_list: Vec<String> = services
            .iter()
            .filter(|s| {
                s.name
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.' | '/' | ':'))
            })
            .map(|s| format!("'{}'", s.name))
            .collect();
        let log_query = correlation_logs_sql(&escaped_tenant, &from_str, &to_str, &svc_list, 200);

        crate::tenant_query(&state.ch, &log_query, tenant_id)
            .fetch_all::<CorrelationLog>()
            .await
            .map_err(|e| crate::api_error::internal_legacy("anomalies", e))?
    } else {
        vec![]
    };

    // 7. Return response
    Ok(Json(CorrelationResponse {
        status_code,
        window_from: from_str,
        window_to: to_str,
        services,
        logs,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn correlation_logs_are_bounded_by_the_logs_key_columns() {
        let sql = correlation_logs_sql(
            "acme",
            "2026-11-07 04:25:00",
            "2026-11-07 04:35:00",
            &["'checkout'".to_string(), "'cart'".to_string()],
            50,
        );
        assert!(sql.contains("tenant_id = 'acme'"));
        assert!(sql.contains(
            "TimestampDate >= toDate('2026-11-07 04:25:00') AND TimestampDate <= toDate('2026-11-07 04:35:00')"
        ));
        assert!(sql.contains(
            "TimestampTime >= toDateTime('2026-11-07 04:25:00') AND TimestampTime <= toDateTime('2026-11-07 04:35:00')"
        ));
        assert!(sql.contains("ServiceName IN ('checkout', 'cart')"));
        assert!(sql.ends_with("LIMIT 50"));
        assert!(!sql.contains('?'));
    }
}
