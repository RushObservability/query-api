pub mod alert_engine;
pub mod anomaly_engine;
pub mod api_error;
pub mod api_key_auth;
pub mod api_key_cache;
pub mod audit;
pub mod buffer_topology;
pub mod config;
pub mod cors;
pub mod dashboard_cache;
pub mod edition;
pub mod engine_metrics;
pub mod eval_state;
pub mod github_repository_policy;
pub mod handlers;
pub mod ingest_limits;
pub mod instrumentation_score;
pub mod integrations;
pub mod internal_auth;
pub mod license;
pub mod listen;
pub mod llm_gateway;
pub mod llm_providers;
pub mod metric_firewall;
pub mod models;

pub mod notebook_delegation;
pub mod notification_metrics;
pub mod object_store_spool;
pub mod outbound;
pub mod pagination;
pub mod process_metrics;
pub mod promql;
pub mod query_governor;
pub mod request_auth;
pub mod rollup;
pub mod saml;
pub mod self_metrics;
mod service_tags;
mod service_transport;
pub mod shutdown;
pub mod siem_engine;
pub mod spool;
pub mod storage;
mod timestamps;
pub mod worker_metrics;

use dashmap::DashMap;
use std::sync::Arc;
use std::time::Instant;

// Preserve the public API used by the licensed overlay and integration tests.
pub use storage::{
    ch_writer, clickhouse_client, clickhouse_config, clickhouse_ddl, detection_query, ingest_rate,
    leader, mark_insecure_tenant_read_override, mark_row_policy_enforced, migrations,
    monitor_engine, monitor_forecast, probe_row_policy_support, quality_engine, query_builder,
    replica_guard, replicated_write, retention_enforcer, row_policy_supported, rum_rollup,
    slo_engine, stats_engine, tenant_isolation_ready, tenant_isolation_status, tenant_query,
    usage_accumulator, usage_tracker, verify_read_grants,
};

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

#[derive(Clone)]
pub struct AppState {
    /// Tenant-scoped, read-only client. All telemetry reads use it.
    pub ch: storage::Reader,
    /// Privileged migration/write client. Never use this for tenant telemetry reads.
    pub admin_ch: storage::Admin,
    /// Failed batches go to the configured durable buffer for replay.
    pub writer: storage::Writer,
    pub config_db: Arc<storage::Control>,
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
