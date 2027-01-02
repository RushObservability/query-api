//! Read-only setup checks for the tenant selected by session middleware.
//! Use event times because hourly usage buckets can include dropped batches.
use crate::{AppState, TenantContext, handlers::users::require_auth, timestamps::TimestampExt};
use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};

const FRESH_MS: i64 = 15 * 60 * 1000;

// Only these fixed identifiers ever enter the SQL. The tenant and times are bound.
const SOURCES: &[(&str, &str, &[&str])] = &[
    ("logs", "Timestamp", &["logs"]),
    ("apm", "timestamp", &["spans"]),
    (
        "metrics",
        "TimeUnix",
        &[
            "metrics_gauge",
            "metrics_sum",
            "metrics_histogram",
            "metrics_exp_histogram",
            "metrics_summary",
        ],
    ),
    ("rum", "Timestamp", &["rum"]),
    ("profiles", "timestamp", &["profile_samples"]),
];

#[derive(Serialize)]
pub struct SetupStatus {
    tenant: String,
    checked_at_ms: i64,
    window_seconds: u64,
    fresh_seconds: i64,
    signals: Vec<Signal>,
}

#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Status {
    Fresh,
    Stale,
    NeverSeen,
    Disabled,
    Unavailable,
}

#[derive(Serialize)]
struct Signal {
    signal: &'static str,
    status: Status,
    last_seen_ms: Option<i64>,
}

#[derive(clickhouse::Row, Deserialize)]
struct Latest {
    last_seen_ms: Option<i64>,
}

fn latest_sql(column: &str, tables: &[&str]) -> String {
    // Raw timestamps alone cannot prune the log and RUM partition keys.
    let partitions = match tables {
        ["logs"] => {
            "AND TimestampDate BETWEEN toDate(window_start) AND toDate(window_end) \
                     AND TimestampTime BETWEEN toDateTime(window_start) AND toDateTime(window_end)"
        }
        ["rum"] => "AND TimestampTime BETWEEN toDateTime(window_start) AND toDateTime(window_end)",
        _ => "",
    };
    let parts = tables.iter().map(|table| format!(
        "SELECT maxOrNull(toUnixTimestamp64Milli({column})) AS latest FROM observability.{table} \
         WHERE tenant_id = ? AND {column} >= window_start AND {column} < window_end {partitions}"
    )).collect::<Vec<_>>().join(" UNION ALL ");
    format!(
        "WITH fromUnixTimestamp64Milli(?) AS window_start, fromUnixTimestamp64Milli(?) AS window_end \
         SELECT maxOrNull(latest) AS last_seen_ms FROM ({parts})"
    )
}

async fn latest(
    client: &clickhouse::Client,
    tenant: &str,
    column: &str,
    tables: &[&str],
    from: i64,
    now: i64,
) -> clickhouse::error::Result<Option<i64>> {
    let sql = latest_sql(column, tables);
    // A busy tenant normally needs only the recent slice. Search the older
    // partitions only when there were no recent observations for this signal.
    let recent = (now - FRESH_MS).max(from);
    for (start, end) in [(recent, now + 1), (from, recent)] {
        if start >= end {
            continue;
        }
        let mut query = crate::tenant_query(client, &sql, tenant)
            .with_setting("max_threads", "1")
            .with_setting("timeout_overflow_mode", "throw")
            .bind(start)
            .bind(end);
        for _ in tables {
            query = query.bind(tenant);
        }
        let last = query.fetch_one::<Latest>().await?.last_seen_ms;
        if last.is_some() {
            return Ok(last);
        }
    }
    Ok(None)
}

fn observation(signal: &'static str, now: i64, result: Result<Option<i64>, ()>) -> Signal {
    let status = match result {
        Ok(Some(last)) if now - last <= FRESH_MS => Status::Fresh,
        Ok(Some(_)) => Status::Stale,
        Ok(None) => Status::NeverSeen,
        Err(()) => Status::Unavailable,
    };
    Signal {
        signal,
        status,
        last_seen_ms: result.ok().flatten(),
    }
}

pub async fn status(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
) -> Result<Json<SetupStatus>, (StatusCode, String)> {
    require_auth(&state, &headers).await?;
    let tenant = tenant.tenant_id;
    let policy = state
        .config_db
        .ingest_policy(&tenant)
        .await
        .map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "setup check unavailable".into(),
            )
        })?
        .filter(|policy| policy.enabled && policy.name == tenant)
        .ok_or_else(|| (StatusCode::FORBIDDEN, "tenant unavailable".to_string()))?;
    let now = time::OffsetDateTime::now_utc().unix_millis();
    let budget = crate::query_governor::active_budget()
        .unwrap_or_else(|| crate::query_governor::QueryGovernorConfig::default().interactive);
    let window_seconds = budget.max_time_range_secs;
    // Leave room for the other signals and policy reads if one table stalls.
    let per_signal =
        std::time::Duration::from_secs(budget.request_timeout_secs) / (SOURCES.len() as u32 + 1);
    let from = now - window_seconds as i64 * 1000;
    let mut signals = Vec::with_capacity(SOURCES.len());
    for &(signal, column, tables) in SOURCES {
        let enabled = if signal == "rum" && policy.allows(signal) {
            state
                .config_db
                .get_setting("rum_enabled")
                .await
                .map(|value| value.as_deref() != Some("false"))
                .ok()
        } else {
            Some(policy.allows(signal))
        };
        let row = match enabled {
            Some(false) => Signal {
                signal,
                status: Status::Disabled,
                last_seen_ms: None,
            },
            None => observation(signal, now, Err(())),
            Some(true) => {
                let check = latest(&state.ch, &tenant, column, tables, from, now);
                let result = tokio::time::timeout(per_signal, check)
                    .await
                    .unwrap_or(Err(clickhouse::error::Error::TimedOut))
                    .map_err(|error| tracing::warn!(%error, signal, "setup check unavailable"));
                observation(signal, now, result)
            }
        };
        signals.push(row);
    }
    Ok(Json(SetupStatus {
        tenant,
        checked_at_ms: now,
        window_seconds,
        fresh_seconds: (FRESH_MS / 1000).min(window_seconds as i64),
        signals,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_empty_history_from_failed_checks_and_includes_fresh_boundary() {
        let check = |result| observation("logs", FRESH_MS + 10, result);
        assert_eq!(check(Ok(Some(10))).status, Status::Fresh);
        assert_eq!(check(Ok(Some(9))).status, Status::Stale);
        assert_eq!(check(Ok(Some(9))).last_seen_ms, Some(9));
        assert_eq!(check(Ok(None)).status, Status::NeverSeen);
        assert_eq!(check(Err(())).status, Status::Unavailable);
    }

    #[test]
    fn every_source_limits_reads_to_the_selected_tenant_and_window() {
        for &(_, column, tables) in SOURCES {
            let sql = latest_sql(column, tables);
            assert_eq!(sql.matches("WHERE tenant_id = ?").count(), tables.len());
            assert_eq!(sql.matches("fromUnixTimestamp64Milli(?)").count(), 2);
            assert_eq!(sql.matches(">= window_start").count(), tables.len());
            assert_eq!(sql.matches("< window_end").count(), tables.len());
        }
    }
}
