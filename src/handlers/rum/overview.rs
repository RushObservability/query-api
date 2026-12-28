use axum::{Extension, Json, extract::State, http::StatusCode};
use serde_json::{Value, json};

use super::{RumAppQuery, RumPageRow, RumVitalRow, errors, query_failed, sessions};
use crate::{AppState, TenantContext, rum_rollup::Kind};

/// POST /api/v1/rum/overview — one app's summary, p75 vitals, top 20 pages,
/// 20 recent sessions and 10 active issues. A failed panel is null, an empty list is [].
pub async fn app_overview(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<RumAppQuery>,
) -> Result<Json<Value>, (StatusCode, String)> {
    if req.app_name.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "app_name is required".into()));
    }
    let tenant = &tenant.tenant_id;
    let app = req.app_name.clone();
    let mut query = req.scoped();
    query.limit = 20;
    query.offset = 0;

    // Keep at most three reads in flight under one admission permit. Each pair
    // runs independently of the other's result, including on partial failures.
    let ((summary, vitals), (sessions, pages), errors) = tokio::join!(
        async {
            let summary = sessions::fetch_summary(&state.ch, tenant, &query).await;
            let vitals = state
                .rum_rollups
                .fetch_all::<RumVitalRow>(Kind::Vitals, &query, tenant, &state.ch)
                .await
                .map_err(query_failed("vitals"));
            (summary, vitals)
        },
        async {
            let sessions = sessions::recent_sessions(&state, tenant, &app, &query).await;
            let pages = state
                .rum_rollups
                .fetch_all::<RumPageRow>(Kind::Pages, &query, tenant, &state.ch)
                .await
                .map_err(query_failed("pages"));
            (sessions, pages)
        },
        errors::overview_errors(&state, tenant, &app, &query),
    );
    let failed = [
        summary.is_err(),
        vitals.is_err(),
        sessions.is_err(),
        pages.is_err(),
        errors.is_err(),
    ];
    if failed.iter().all(|&f| f) {
        return Err((StatusCode::INTERNAL_SERVER_ERROR, "query failed".into()));
    }
    Ok(Json(json!({
        "summary": summary.ok(),
        "vitals": vitals.ok(),
        "pages": pages.ok(),
        "sessions": sessions.ok(),
        "errors": errors.ok(),
        "meta": { "partial": failed.contains(&true) },
    })))
}
