use super::*;
use std::collections::BTreeMap;

#[derive(Deserialize)]
pub struct AnalyticsBatchRequest {
    #[serde(flatten)]
    base: RumAppQuery,
    dimensions: Vec<String>,
    breakdown_limit: Option<u64>,
    percentile: Option<u8>,
}

// Tag each dimension's values before expanding them. Separate ARRAY JOINs
// would multiply the rows of a session that viewed more than one page.
fn breakdowns_sql(
    clauses: &QueryClauses,
    dimensions: &[String],
    limit: u64,
) -> Result<String, ApiError> {
    if !(1..=4).contains(&dimensions.len()) {
        return Err((StatusCode::BAD_REQUEST, "expected 1 to 4 dimensions".into()));
    }
    let mut arrays = Vec::new();
    for (i, dimension) in dimensions.iter().enumerate() {
        if dimensions[..i].contains(dimension) {
            return Err((StatusCode::BAD_REQUEST, "duplicate dimension".into()));
        }
        // Only allowlisted names and their fixed aggregates enter the SQL.
        let values = breakdown_values(dimension)
            .ok_or_else(|| (StatusCode::BAD_REQUEST, "unsupported dimension".into()))?;
        arrays.push(format!("arrayMap(v -> ('{dimension}', v), {values})"));
    }
    Ok(format!(
        "SELECT toString(dim.2) AS value, uniqExact(visitor) AS visitors,
                uniqExact(SessionId) AS sessions, if(dim.1 = 'path', count(), sum(pv)) AS page_views,
                uniqExactIf(SessionId, {BOUNCED}) / uniqExact(SessionId) AS bounce_rate,
                dim.1 AS dimension
         FROM ({PER_SESSION}, arrayConcat({}) AS dimensions FROM rum {} GROUP BY SessionId)
         ARRAY JOIN dimensions AS dim
         WHERE dim.1 NOT IN ('path', 'entry_page', 'exit_page') OR dim.2 != ''
         GROUP BY dim.1, dim.2 ORDER BY dimension, visitors DESC, value LIMIT {} BY dimension",
        arrays.join(", "),
        clauses.to_sql(),
        limit.clamp(1, 500),
    ))
}

/// POST /api/v1/rum/analytics/batch — overview, up to four breakdowns and page vitals.
/// breakdown_limit defaults to 10 per dimension. limit and percentile retain the vitals defaults.
pub async fn analytics_batch(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<AnalyticsBatchRequest>,
) -> Result<impl IntoResponse, ApiError> {
    fetch_batch(&state.ch, &tenant.tenant_id, req)
        .await
        .map(Json)
}

async fn fetch_batch(
    ch: &clickhouse::Client,
    tenant: &str,
    req: AnalyticsBatchRequest,
) -> Result<serde_json::Value, ApiError> {
    let query = req.base.scoped();
    let range = &query.time_range;
    let previous = previous_window(&range.from, &range.to)?;
    let percentile = checked_percentile(req.percentile)?;
    let clauses = session_clauses(&query.filters, &range.from, &range.to, tenant);
    let sql = breakdowns_sql(&clauses, &req.dimensions, req.breakdown_limit.unwrap_or(10))?;

    // Overview runs two reads. Keep at most three in flight under one request permit.
    let (overview, (rows, vitals)) =
        tokio::join!(fetch_overview(ch, tenant, &query, previous), async {
            let rows = crate::tenant_query(ch, &sql, tenant)
                .fetch_all::<(BreakdownRow, String)>()
                .await
                .map_err(query_failed("analytics_batch"));
            let vitals = fetch_vitals(ch, tenant, &query, percentile, true).await;
            (rows, vitals)
        });
    let failed = [overview.is_err(), rows.is_err(), vitals.is_err()];
    if failed.iter().all(|&f| f) {
        return Err((StatusCode::INTERNAL_SERVER_ERROR, "query failed".into()));
    }
    let breakdowns = rows.ok().map(|rows| {
        let mut groups: BTreeMap<_, _> = req
            .dimensions
            .into_iter()
            .map(|d| (d, Vec::new()))
            .collect();
        for (row, dimension) in rows {
            groups.entry(dimension).or_default().push(row);
        }
        groups
    });
    Ok(serde_json::json!({
        "overview": overview.ok(),
        "breakdowns": breakdowns,
        "vitals": vitals.ok(),
        "percentile": percentile,
        "meta": { "partial": failed.contains(&true) },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers};
    use serde_json::json;

    fn request() -> AnalyticsBatchRequest {
        serde_json::from_value(json!({
            "app_name": "shop",
            "time_range": {"from": "2026-12-01T00:00:00Z", "to": "2026-12-02T00:00:00Z"},
            "dimensions": ["path", "referrer_domain", "browser", "country"]
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn rejects_invalid_batches_before_reading() {
        let mock = Mock::new();
        let ch = clickhouse::Client::default().with_url(mock.url());
        for dimensions in [
            vec![],
            vec!["country", "country"],
            vec!["path", "browser", "country", "device", "os"],
            vec!["path", "UserId"],
        ] {
            let mut req = request();
            req.dimensions = dimensions.into_iter().map(String::from).collect();
            assert_eq!(
                fetch_batch(&ch, "t1", req).await.unwrap_err().0,
                StatusCode::BAD_REQUEST
            );
        }
        let mut req = request();
        req.percentile = Some(50);
        assert_eq!(
            fetch_batch(&ch, "t1", req).await.unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
        let mut req = request();
        req.base.query.time_range.to = req.base.query.time_range.from.clone();
        assert_eq!(
            fetch_batch(&ch, "t1", req).await.unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn four_reads_keep_empty_panels_distinct_from_failed_panels() {
        let mock = Mock::new();
        let ch = clickhouse::Client::default()
            .with_url(mock.url())
            .with_validation(false);
        // Only the two overview queries require a totals row.
        for _ in 0..4 {
            mock.add(handlers::provide(Vec::<String>::new()));
        }
        let batch = fetch_batch(&ch, "t1", request()).await.unwrap();
        assert_eq!(
            batch,
            json!({
                "overview": null, "meta": {"partial": true}, "percentile": 75,
                "breakdowns": {"path": [], "referrer_domain": [], "browser": [], "country": []},
                "vitals": []
            })
        );
        for _ in 0..4 {
            mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
        }
        let error = fetch_batch(&ch, "t1", request()).await.unwrap_err();
        assert_eq!(
            error,
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        );
    }
}
