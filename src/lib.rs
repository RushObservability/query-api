pub mod alert_engine;
pub mod anomaly_engine;
pub mod api_error;
pub mod api_key_auth;
pub mod api_key_cache;
pub mod audit;
pub mod buffer_topology;
pub mod ch_writer;
pub mod clickhouse_client;
pub mod clickhouse_config;
pub mod clickhouse_ddl;
pub mod config;
pub mod cors;
pub mod dashboard_cache;
pub mod detection_query;
pub mod edition;
pub mod engine_metrics;
pub mod eval_state;
pub mod github_repository_policy;
pub mod handlers;
pub mod ingest_limits;
pub mod ingest_rate;
pub mod instrumentation_score;
pub mod integrations;
pub mod internal_auth;
pub mod leader;
pub mod license;
pub mod listen;
pub mod llm_gateway;
pub mod llm_providers;
pub mod metric_firewall;
pub mod migrations;
pub mod models;
pub mod monitor_engine;
pub mod monitor_forecast;
pub mod notebook_delegation;
pub mod notification_metrics;
pub mod object_store_spool;
pub mod outbound;
pub mod pagination;
pub mod process_metrics;
pub mod promql;
pub mod quality_engine;
pub mod query_builder;
pub mod query_governor;
mod reader_grants;
pub mod replica_guard;
pub mod replicated_write;
pub mod request_auth;
pub mod retention_enforcer;
pub mod rollup;
pub mod rum_rollup;
pub mod saml;
pub mod self_metrics;
mod service_tags;
mod service_transport;
pub mod shutdown;
pub mod siem_engine;
pub mod slo_engine;
pub mod spool;
pub mod stats_engine;
mod timestamps;
pub mod usage_accumulator;
pub mod usage_tracker;
pub mod worker_metrics;

use clickhouse::Client;
use clickhouse::query::Query;
use dashmap::DashMap;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, RwLock};
use std::time::Instant;

use ch_writer::ChWriter;
use clickhouse_config::ConfigDb;
use config::RushConfig;
use usage_accumulator::UsageAccumulator;
use usage_tracker::UsageTracker;

/// Tenant context extracted from the authenticated request by middleware.
/// Every handler that queries ClickHouse must use this to scope data access.
#[derive(Clone, Debug)]
pub struct TenantContext {
    pub tenant_id: String,
}

/// Authenticated identity resolved by tenant middleware. Handlers use this for
/// API-key callers because browser-session lookup is not available for keys.
#[derive(Clone, Debug)]
pub struct RequestIdentity {
    pub tenant_id: String,
    pub authenticated: bool,
    pub actor_id: String,
    pub actor_name: String,
    pub actor_type: String,
    pub credential_type: String,
}

/// Process-wide tenant-isolation state.
///
/// 0 = not initialized (fail closed), 1 = verified/enforcing,
/// 2 = explicit insecure development override.
static TENANT_ISOLATION_STATE: AtomicU8 = AtomicU8::new(0);

/// The tenant rule for each telemetry table, as `additional_table_filters`.
///
/// ClickHouse applies it to every read of these tables. It is the same rule as
/// in the row policies, but it comes with the query, so it also holds on a
/// replica that lacks the policies. The fixed tables are always in it.
static TENANT_TABLE_FILTERS: LazyLock<RwLock<TenantTableFilters>> =
    LazyLock::new(|| RwLock::new(TenantTableFilters::default()));

struct TenantTableFilters {
    /// Backing tables of views, which have generated names.
    generated: BTreeSet<String>,
    setting: Arc<str>,
}

impl Default for TenantTableFilters {
    fn default() -> Self {
        Self {
            generated: BTreeSet::new(),
            setting: migrations::tenant_table_filters(&BTreeSet::new()).into(),
        }
    }
}

impl TenantTableFilters {
    /// Names are never removed. The list can come from a replica that does not
    /// have all tables yet, and a filter for a missing table does nothing.
    fn add(&mut self, tables: &[String]) {
        let known = self.generated.len();
        self.generated.extend(tables.iter().cloned());
        if self.generated.len() > known {
            self.setting = migrations::tenant_table_filters(&self.generated).into();
        }
    }
}

/// Limit reads of these tables to the tenant of the query, too.
pub(crate) fn add_tenant_tables(tables: &[String]) {
    TENANT_TABLE_FILTERS.write().unwrap().add(tables);
}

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
///
/// On replicated ClickHouse the grants of every replica count. Rush also starts
/// if only the server that it reaches lacks the user, because that server
/// rejects every tenant read.
pub async fn verify_read_grants(admin: &Client, read: &Client, user: &str) -> anyhow::Result<()> {
    reader_grants::verify(admin, user).await?;
    match read
        .query("SELECT currentUser()")
        .fetch_one::<String>()
        .await
    {
        Ok(actual) => anyhow::ensure!(
            actual == user,
            "CLICKHOUSE_READ_USER does not match the authenticated ClickHouse principal"
        ),
        Err(error) if replica_guard::lacks_read_user(admin, user, &error).await => return Ok(()),
        Err(error) => return Err(error.into()),
    }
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
    match result {
        // Each request can reach another server.
        Err(error)
            if replica_guard::lacks_tables(&error)
                || replica_guard::lacks_read_user(admin, user, &error).await =>
        {
            Ok(())
        }
        result => read_grants_verdict(result),
    }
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

/// Mark tenant isolation verified: ClickHouse applies the filter of each tenant
/// query, and without replication also every row policy. On replicated
/// ClickHouse, `replica_guard` watches the row policies.
pub fn mark_row_policy_enforced() {
    TENANT_ISOLATION_STATE.store(1, Ordering::SeqCst);
}

/// Enable the explicit development-only compatibility mode. Production Helm
/// values never set this state.
pub fn mark_insecure_tenant_read_override() {
    TENANT_ISOLATION_STATE.store(2, Ordering::SeqCst);
}

/// Returns true only after tenant isolation was verified at startup.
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
/// policies, and with the same rule as a filter for this query. Both are omitted
/// only in the explicit development override.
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
        let filters = TENANT_TABLE_FILTERS.read().unwrap().setting.clone();
        q.with_setting("rush_tenant_id", tenant_id)
            .with_setting("additional_table_filters", filters.as_ref())
    }
}

#[derive(Clone)]
pub struct AppState {
    /// Tenant-scoped, SELECT-only ClickHouse client. All telemetry reads use it.
    pub ch: Client,
    /// Privileged migration/write client. Never use this for tenant telemetry reads.
    pub admin_ch: Client,
    /// Durable write path: inserts go through ChWriter which spools to disk on CH failure.
    pub writer: ChWriter,
    pub config_db: Arc<ConfigDb>,
    pub usage: UsageTracker,
    pub usage_accumulator: UsageAccumulator,
    pub config: RushConfig,
    /// Startup-validated exact cross-origin browser allowlist.
    pub cors_policy: Arc<cors::CorsPolicy>,
    /// Per-axis login attempt counter for rate limiting: (attempts, window_start).
    /// Keys contain only keyed hashes, never raw usernames or client addresses.
    pub login_limiter: Arc<DashMap<String, (u32, Instant)>>,
    pub login_account_limit_per_minute: u32,
    pub login_ip_limit_per_minute: u32,
    /// Only direct peers in these networks may supply client forwarding headers.
    pub trusted_proxy_cidrs: Arc<Vec<String>>,
    pub ingest_key_limiter: Arc<ingest_rate::IngestRate>,
    /// Session-only browser telemetry is not an ingest-key grant.
    pub frontend_telemetry_limiter: Arc<DashMap<String, (u64, Instant)>>,
    /// Tamper-evident audit log writer (hash-chained, serialized). Shared.
    pub audit: Arc<audit::AuditLogger>,
    /// In-process system-health self-metrics registry. Updated on the HTTP hot path,
    /// the ingest path, and engine loops; rendered at the open `GET /metrics` endpoint
    /// and self-ingested into our own metrics tables by the stats engine each tick.
    pub self_metrics: Arc<self_metrics::SelfMetrics>,
    pub diagnostics: handlers::health::Diagnostics,
    /// Live-reconfigurable workload admission and ClickHouse query budgets.
    pub query_governor: Arc<query_governor::QueryGovernor>,
    /// Expiring tenant-scoped asynchronous export objects and progress state.
    pub export_jobs: Arc<handlers::export::ExportJobs>,
    pub quality_cache: Arc<quality_engine::QualityCache>,
    pub waste_cache: Arc<quality_engine::AnalysisCache<handlers::noise_waste::WasteResponse>>,
    pub rum_rollups: Arc<rum_rollup::RumRollups>,
    pub dashboard_cache: Arc<dashboard_cache::DashboardCache>,
    /// Startup-validated byte/entity limits and bounded blocking decode admission.
    pub ingest_limits: ingest_limits::IngestLimits,
    /// Startup-validated, rate-limited outbound LLM client. Handlers never
    /// receive provider credentials or construct their own LLM HTTP clients.
    pub llm_gateway: llm_gateway::LlmGateway,
    /// API-managed integration collector supervisor. The community build keeps
    /// this disabled unless a collector feature and manager setting are present.
    pub collectors: Arc<integrations::CollectorManager>,
    /// Coordinates readiness, HTTP admission, and durable ingest draining.
    pub shutdown: shutdown::ShutdownController,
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

#[cfg(test)]
mod tenant_table_filter_tests {
    use super::TenantTableFilters;

    #[test]
    fn a_shorter_list_does_not_remove_a_table() {
        let inner = ".inner_id.12f631ec-c195-4164-becb-584e3bf96aca".to_string();
        let mut filters = TenantTableFilters::default();
        assert!(filters.setting.contains("'observability.logs':"));
        assert!(!filters.setting.contains(&inner));

        filters.add(&["logs".to_string(), inner.clone()]);
        let complete = filters.setting.clone();
        assert!(complete.contains(&format!("'observability.{inner}':")));

        // A replica that is not ready yet knows the fixed tables only.
        filters.add(&["logs".to_string()]);
        assert_eq!(filters.setting, complete);
    }
}
