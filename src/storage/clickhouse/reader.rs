use super::reader_grants;
use crate::query_governor;
use clickhouse::{Client, query::Query};
use std::sync::{
    OnceLock,
    atomic::{AtomicU8, Ordering},
};

/// Process-wide tenant-isolation state.
///
/// 0 = not initialized (fail closed), 1 = verified/enforcing,
/// 2 = explicit insecure development override.
static TENANT_ISOLATION_STATE: AtomicU8 = AtomicU8::new(0);

/// Per-query ClickHouse memory guardrails, read once from the environment. These
/// are ClickHouse *server* settings attached to every read via [`tenant_query`]:
/// they bound how much memory a single query can consume server-side and let
/// large aggregations/sorts spill to disk instead of failing. `max_result_rows`
/// (set separately in `tenant_query`) bounds rows streamed back to this process;
/// these bound CH-side working memory, a different failure mode.
struct QueryGuards {
    /// `max_memory_usage` — per-query byte ceiling.
    max_memory_usage: String,
    /// Threshold (bytes) applied to both `max_bytes_before_external_group_by`
    /// and `max_bytes_before_external_sort`, so heavy GROUP BY / ORDER BY spill
    /// to disk rather than erroring (graceful degradation).
    max_bytes_external: String,
    /// `max_threads` — optional per-query CPU fan-out cap; only emitted when
    /// `RUSH_CH_MAX_THREADS` is set (None → ClickHouse default).
    max_threads: Option<String>,
}

static QUERY_GUARDS: OnceLock<QueryGuards> = OnceLock::new();

/// Read the read-path memory guardrails from the environment once and cache them.
/// Mirrors the env-parse idiom in `ch_writer::BatchConfig::from_env`.
fn query_guards() -> &'static QueryGuards {
    QUERY_GUARDS.get_or_init(|| {
        // 4 GiB default per-query ceiling.
        let max_memory: u64 = std::env::var("RUSH_CH_MAX_MEMORY_USAGE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(4_000_000_000u64);
        // Spill threshold defaults to half the memory ceiling so a query starts
        // spilling well before it hits the hard cap.
        let max_external: u64 = std::env::var("RUSH_CH_MAX_BYTES_EXTERNAL")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(max_memory / 2);
        let max_threads = std::env::var("RUSH_CH_MAX_THREADS")
            .ok()
            .filter(|s| s.parse::<u64>().is_ok());
        QueryGuards {
            max_memory_usage: max_memory.to_string(),
            max_bytes_external: max_external.to_string(),
            max_threads,
        }
    })
}

/// Verify that ClickHouse accepts the custom setting used by the row policies.
pub async fn probe_row_policy_support(ch: &Client) -> anyhow::Result<()> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    #[allow(dead_code)]
    struct Probe {
        n: u8,
    }
    let result = ch
        .query("SELECT 1 AS n")
        .with_setting("rush_tenant_id", "probe")
        .fetch_one::<Probe>()
        .await;
    result.map(|_| ()).map_err(|error| {
        anyhow::anyhow!(
            "ClickHouse rejected rush_tenant_id; configure custom_settings_prefixes='rush_': {error}"
        )
    })
}

/// Verify the tenant read principal cannot read tables outside row-policy
/// scope, so a read-path SQL bug cannot reach config or audit data.
/// `audit_events` has no row policy and must stay unreadable by this user.
pub async fn verify_read_grants(admin: &Client, read: &Client, user: &str) -> anyhow::Result<()> {
    reader_grants::verify(admin, read, user).await?;
    #[derive(clickhouse::Row, serde::Deserialize)]
    #[allow(dead_code)]
    struct Probe {
        n: u64,
    }
    let result = read
        .query("SELECT count() AS n FROM observability.audit_events WHERE 0")
        .fetch_one::<Probe>()
        .await
        .map(|_| ());
    read_grants_verdict(result)
}

fn read_grants_verdict(result: Result<(), clickhouse::error::Error>) -> anyhow::Result<()> {
    match result {
        Ok(()) => anyhow::bail!(
            "CLICKHOUSE_READ_USER can read observability.audit_events; \
             grant it SELECT on the telemetry tables only"
        ),
        // 497 is ACCESS_DENIED; the bare code is what the client keeps for an empty body.
        Err(clickhouse::error::Error::BadResponse(reason))
            if reason.contains("ACCESS_DENIED")
                || reason.contains("Code: 497")
                || reason == "497" =>
        {
            Ok(())
        }
        Err(error) => Err(anyhow::anyhow!(
            "could not verify ClickHouse read-user grants: {error}"
        )),
    }
}

/// Mark row-policy enforcement verified after both policy inspection and a
/// tenant-scoped read-principal probe succeed.
pub fn mark_row_policy_enforced() {
    TENANT_ISOLATION_STATE.store(1, Ordering::SeqCst);
}

/// Enable the explicit development-only compatibility mode. Production Helm
/// values never set this state.
pub fn mark_insecure_tenant_read_override() {
    TENANT_ISOLATION_STATE.store(2, Ordering::SeqCst);
}

/// Returns true only after row-policy behavior was verified at startup.
pub fn row_policy_supported() -> bool {
    TENANT_ISOLATION_STATE.load(Ordering::SeqCst) == 1
}

pub fn tenant_isolation_ready() -> bool {
    matches!(TENANT_ISOLATION_STATE.load(Ordering::SeqCst), 1 | 2)
}

pub fn tenant_isolation_status() -> &'static str {
    match TENANT_ISOLATION_STATE.load(Ordering::SeqCst) {
        1 => "enforced",
        2 => "insecure_development_override",
        _ => "uninitialized",
    }
}

/// Create a ClickHouse query with the tenant setting used by ClickHouse row
/// policies. The setting is omitted only in the explicit development override.
pub fn tenant_query(ch: &Client, sql: &str, tenant_id: &str) -> Query {
    // Read guardrails: cap result sets so a single pathological query (PromQL over a
    // huge range, export with a wide window, etc.) cannot stream unbounded rows into
    // this process. `break` truncates silently at the cap instead of erroring, which
    // is acceptable for the read path. Note: deliberately NOT setting readonly=2 here
    // because this client is shared with paths that set their own settings.
    // Memory guardrails: cap CH-side working memory for a single query and let
    // heavy GROUP BY / ORDER BY spill to disk instead of OOMing the server. These
    // complement the row cap below (which bounds rows streamed back to us).
    let active_budget = query_governor::active_budget()
        .or_else(|| query_governor::global().map(|governor| governor.config().background));
    let guards = query_guards();
    let max_result_rows = active_budget
        .as_ref()
        .map(|budget| budget.max_result_rows.to_string())
        .unwrap_or_else(|| "500000".to_string());
    let max_memory_usage = active_budget
        .as_ref()
        .map(|budget| budget.max_memory_usage.to_string())
        .unwrap_or_else(|| guards.max_memory_usage.clone());
    let spill_threshold = active_budget
        .as_ref()
        .map(|budget| budget.spill_threshold_bytes.to_string())
        .unwrap_or_else(|| guards.max_bytes_external.clone());
    let mut q = ch
        .query(sql)
        .with_setting("max_result_rows", max_result_rows.as_str())
        .with_setting("result_overflow_mode", "throw")
        .with_setting("max_memory_usage", max_memory_usage.as_str())
        .with_setting(
            "max_bytes_before_external_group_by",
            spill_threshold.as_str(),
        )
        .with_setting("max_bytes_before_external_sort", spill_threshold.as_str())
        // Dropping the HTTP handler future (client disconnect, navigation, or
        // request timeout) closes the ClickHouse response and cancels its
        // read-only query rather than leaving server work detached.
        .with_setting("cancel_http_readonly_queries_on_client_close", "1")
        // ClickHouse 26.2 query condition cache: caches the per-granule match bitset
        // for a WHERE predicate so repeated identical predicates (dashboard refreshes,
        // the count+list+histogram+timeseries siblings of one Explore search, monitor/
        // detection eval re-runs, service-map polls) skip re-evaluating skip indexes and
        // re-reading granules. Safe on these MergeTree reads (no FINAL on the read path).
        .with_setting("use_query_condition_cache", "1");
    if let Some(budget) = &active_budget {
        let max_execution_time = budget.max_execution_time_secs.to_string();
        let max_rows_to_read = budget.max_rows_to_read.to_string();
        let max_bytes_to_read = budget.max_bytes_to_read.to_string();
        let max_threads = budget.max_threads.to_string();
        q = q
            .with_setting("max_execution_time", max_execution_time.as_str())
            .with_setting("max_rows_to_read", max_rows_to_read.as_str())
            .with_setting("read_overflow_mode", "throw")
            .with_setting("max_bytes_to_read", max_bytes_to_read.as_str())
            .with_setting("max_threads", max_threads.as_str());
    } else if let Some(n) = &guards.max_threads {
        q = q.with_setting("max_threads", n.as_str());
    }
    if TENANT_ISOLATION_STATE.load(Ordering::SeqCst) == 2 {
        q
    } else {
        // Uninitialized is intentionally fail closed: ClickHouse will reject
        // this setting when support is absent instead of silently running an
        // unscoped application query.
        q.with_setting("rush_tenant_id", tenant_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::error::Error;

    #[test]
    fn read_grants_verdict_requires_access_denied() {
        assert!(read_grants_verdict(Ok(())).is_err());
        let denied = "Code: 497. DB::Exception: rushquery: Not enough privileges. (ACCESS_DENIED)";
        assert!(read_grants_verdict(Err(Error::BadResponse(denied.into()))).is_ok());
        assert!(read_grants_verdict(Err(Error::BadResponse("497".into()))).is_ok());
        let missing = "Code: 60. DB::Exception: Unknown table (UNKNOWN_TABLE)";
        assert!(read_grants_verdict(Err(Error::BadResponse(missing.into()))).is_err());
        assert!(read_grants_verdict(Err(Error::TimedOut)).is_err());
    }
}
