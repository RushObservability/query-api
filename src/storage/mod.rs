//! Select one storage implementation for the entire process. Backend selection
//! happens before migrations. An unknown backend must never open a fallback DB.
pub mod clickhouse;
pub mod ingest;

use crate::config::RushConfig;
use crate::handlers::profiles::{ProfileQuery, ProfileSeries, StackResult};
use crate::models::{
    query::{CountBucket, CountQueryRequest, QueryRequest},
    trace::WideEvent,
};
use serde::Deserialize;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    #[default]
    ClickHouse,
}

// Only ClickHouse is compiled today. Keep backend-specific modules behind
// this facade so shared callers never select their own storage implementation.
pub use ch_writer::ChWriter as Writer;
pub use clickhouse::{
    Admin, Reader, Store, ch_writer, clickhouse_client, clickhouse_config, clickhouse_ddl,
    detection_query, ingest_rate, leader, mark_insecure_tenant_read_override,
    mark_row_policy_enforced, migrations, monitor_engine, monitor_forecast,
    probe_row_policy_support, quality_engine, queries, query_builder, replica_guard,
    replicated_write, retention_enforcer, row_policy_supported, rum_rollup, slo_engine,
    stats_engine, tenant_isolation_ready, tenant_isolation_status, tenant_query, usage_accumulator,
    usage_tracker, verify_read_grants,
};
pub use clickhouse_config::ConfigDb as Control;

#[derive(Clone, Copy)]
enum Role {
    Api { insecure_tenant_reads: bool },
    Worker,
}

pub async fn open_api(config: &RushConfig) -> anyhow::Result<Store> {
    let insecure_tenant_reads = crate::api_key_auth::allow_insecure_tenant_reads();
    crate::api_key_auth::validate_insecure_tenant_read_override(
        insecure_tenant_reads,
        crate::api_key_auth::production_mode(),
    )
    .map_err(|error| anyhow::anyhow!("invalid tenant-isolation configuration: {error}"))?;
    // Report invalid configuration first. The edition gate still precedes
    // every API connection, migration, background task and HTTP listener.
    crate::edition::validate_startup()?;
    open(
        config,
        Role::Api {
            insecure_tenant_reads,
        },
    )
    .await
}

pub async fn open_worker(config: &RushConfig) -> anyhow::Result<Store> {
    open(config, Role::Worker).await
}

async fn open(config: &RushConfig, role: Role) -> anyhow::Result<Store> {
    match config.storage.backend {
        Backend::ClickHouse => clickhouse::open(config, role).await,
    }
}

/// Typed lookups used by the HTTP, Jaeger and profiling endpoints. Each
/// implementation owns its query plan and applies tenant isolation on reads.
pub(crate) trait TelemetryRead {
    async fn span_counts(
        &self,
        tenant: &str,
        req: &CountQueryRequest,
        interval: &str,
    ) -> anyhow::Result<Vec<CountBucket>>;
    async fn span_groups(
        &self,
        tenant: &str,
        req: &QueryRequest,
        field: &str,
    ) -> anyhow::Result<Vec<(String, u64)>>;
    async fn trace_rows(&self, tenant: &str, trace_id: &str) -> anyhow::Result<Vec<WideEvent>>;
    async fn profile_series(
        &self,
        tenant: &str,
        q: &ProfileQuery,
    ) -> anyhow::Result<Vec<ProfileSeries>>;
    async fn profile_stacks(
        &self,
        tenant: &str,
        q: &ProfileQuery,
    ) -> anyhow::Result<Vec<StackResult>>;
}
