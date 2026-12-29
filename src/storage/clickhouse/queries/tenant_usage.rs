use crate::{
    AppState,
    handlers::tenants::{DroppedCounts, TenantResponse},
};
use std::collections::HashMap;

#[derive(clickhouse::Row, serde::Deserialize)]
struct DroppedRow {
    tenant_id: String,
    signal: String,
    events: u64,
}

impl DroppedCounts {
    fn record(&mut self, row: DroppedRow) {
        match row.signal.as_str() {
            "logs_dropped" => self.logs = row.events,
            "apm_dropped" => self.apm = row.events,
            "metrics_dropped" => self.metrics = row.events,
            "rum_dropped" => self.rum = row.events,
            "profiles_dropped" => self.profiles = row.events,
            _ => {}
        }
    }
}

const DROPPED_SQL: &str = "SELECT tenant_id, signal, sum(events_count) AS events
    FROM observability.tenant_usage
    WHERE tenant_id IN ?
      AND signal IN ('logs_dropped','apm_dropped','metrics_dropped','rum_dropped','profiles_dropped')
      AND bucket >= now() - INTERVAL 24 HOUR
    GROUP BY tenant_id, signal";

/// Only the admin directory may aggregate usage across the visible tenants.
pub(crate) async fn directory_dropped_counts(
    state: &AppState,
    tenants: &[TenantResponse],
) -> HashMap<String, DroppedCounts> {
    let ids: Vec<_> = tenants.iter().map(|t| t.id.as_str()).collect();
    let mut counts = HashMap::<String, DroppedCounts>::new();
    if ids.is_empty() {
        return counts;
    }
    match state
        .admin_ch
        .query(DROPPED_SQL)
        .bind(&ids)
        .fetch_all::<DroppedRow>()
        .await
    {
        Ok(rows) => {
            for row in rows {
                counts.entry(row.tenant_id.clone()).or_default().record(row);
            }
        }
        Err(error) => tracing::warn!(%error, "tenant drop counts unavailable"),
    }
    counts
}

/// Dropped-event counts are best effort. Keep single reads under the tenant row policy.
pub(crate) async fn dropped_counts(state: &AppState, tenant_id: &str) -> DroppedCounts {
    let mut out = DroppedCounts::default();
    match crate::tenant_query(&state.ch, DROPPED_SQL, tenant_id)
        .bind([tenant_id])
        .fetch_all::<DroppedRow>()
        .await
    {
        Ok(rows) => {
            for row in rows {
                out.record(row);
            }
        }
        Err(error) => tracing::warn!(%error, %tenant_id, "tenant drop counts unavailable"),
    }
    out
}
