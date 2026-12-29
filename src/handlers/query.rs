pub use crate::storage::queries::query::{
    SpanExportRequest, execute_query, export_query, timeseries_query,
};
use crate::{
    AppState, TenantContext,
    models::query::{CountQueryRequest, QueryRequest},
    storage::TelemetryRead,
};
use axum::{Extension, Json, extract::State, http::StatusCode, response::IntoResponse};

/// Count events bucketed by time interval.
pub async fn count_query(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<CountQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_spans", "spans");
    // The interval is client-supplied: clamp so (range / interval) <= 2000 buckets
    // (a 1s interval over 30d would otherwise be ~2.6M GROUP BY buckets).
    let interval = crate::query_builder::clamp_bucket_interval(
        &req.interval,
        &req.time_range.from,
        &req.time_range.to,
        2000,
    )
    .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let buckets = state
        .ch
        .span_counts(&tenant.tenant_id, &req, interval)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "traces", handler = "count_query", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(buckets))
}

/// Group-by query for breakdowns.
pub async fn group_query(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<QueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_spans", "spans");
    if req.group_by.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "group_by must have at least one field".to_string(),
        ));
    }
    // Multi-column group_by used to silently return the generated SQL text instead of
    // executing it. Fail loudly instead — the UI only ever sends a single group_by.
    if req.group_by.len() > 1 {
        return Err((
            StatusCode::BAD_REQUEST,
            "multi-column group_by is not supported yet; pass a single group_by field".to_string(),
        ));
    }

    let rows = state
        .ch
        .span_groups(&tenant.tenant_id, &req, &req.group_by[0])
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "traces", handler = "group_query", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    let json_rows: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|(value, count)| {
            serde_json::json!({
                &req.group_by[0]: value,
                "count": count,
            })
        })
        .collect();

    Ok(Json(serde_json::json!({ "groups": json_rows })))
}
