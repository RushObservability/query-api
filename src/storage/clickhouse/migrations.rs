use std::collections::BTreeSet;

use anyhow::Context;
use clickhouse::Client;

use crate::config::RushConfig;

mod span_service_projection;
pub use span_service_projection::spawn_span_service_projection_maintenance;

#[cfg(test)]
mod profile_storage_tests {
    use super::*;
    use crate::timestamps::TimestampExt;
    use crate::{
        ch_writer::{SpoolBatch, try_insert},
        models::profile::ProfileRow,
    };

    #[test]
    fn profile_upgrade_is_additive_and_preserves_legacy_cpu_values() {
        assert!(PROFILE_SAMPLE_TYPE_UPGRADE.contains(
            "ADD COLUMN IF NOT EXISTS profile_type LowCardinality(String) DEFAULT 'cpu' AFTER pod"
        ));
        assert!(!PROFILE_SAMPLE_TYPE_UPGRADE.contains("DROP"));
        assert!(!PROFILE_SAMPLE_TYPE_UPGRADE.contains("MODIFY ORDER"));
    }

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at RUSH_TEST_CLICKHOUSE_URL"]
    async fn profiles_upgrade_legacy_and_fresh_tables_idempotently() -> anyhow::Result<()> {
        let client = Client::default().with_url(std::env::var("RUSH_TEST_CLICKHOUSE_URL")?);
        let database = format!("profiles_upgrade_{}", uuid::Uuid::new_v4().simple());
        client
            .query(&format!("CREATE DATABASE {database}"))
            .execute()
            .await?;
        let result: anyhow::Result<()> = async {
            let fresh = MIGRATIONS.iter().find(|sql| sql.starts_with("CREATE TABLE IF NOT EXISTS observability.profile_samples")).unwrap()
                .replace("observability.profile_samples", &format!("{database}.profile_samples"));
            let legacy = fresh.replace("        profile_type LowCardinality(String),\n", "")
                .replace("pod, profile_type, profile_id", "pod, profile_id");
            client.query(&legacy).execute().await?;
            client.query(&format!("INSERT INTO {database}.profile_samples (tenant_id, timestamp, service_name, profile_id, cpu_nanoseconds, frames) VALUES ('default', now64(9), 'legacy', 'legacy-id', 25, ['main', 'work'])")).execute().await?;
            assert!(upgrade_profile_sample_type(&client, &database).await?);
            assert!(!upgrade_profile_sample_type(&client, &database).await?);
            let old_cpu = client.query(&format!("SELECT sum(cpu_nanoseconds) FROM {database}.profile_samples FINAL WHERE service_name = 'legacy' AND profile_type = 'cpu'"))
                .fetch_one::<u64>().await?;
            assert_eq!(old_cpu, 25);
            client.query(&format!("INSERT INTO {database}.profile_samples (tenant_id, timestamp, service_name, profile_type, profile_id, cpu_nanoseconds, frames) VALUES ('default', now64(9), 'demo', 'sampled_cpu', 'new-id', 1000000, ['main', 'decodeDatabaseRows'])")).execute().await?;
            let sampled_cpu = client.query(&format!("SELECT sum(cpu_nanoseconds) FROM {database}.profile_samples FINAL WHERE profile_type = 'sampled_cpu'"))
                .fetch_one::<u64>().await?;
            assert_eq!(sampled_cpu, 1000000);
            let series = client.query(&format!("SELECT DISTINCT profile_type FROM {database}.profile_samples ORDER BY profile_type")).fetch_all::<String>().await?;
            assert_eq!(series, ["cpu", "sampled_cpu"]);
            // A fresh table already has the column and needs no upgrade.
            client.query(&fresh.replace(".profile_samples", ".fresh_samples")).execute().await?;
            client.query(&format!("RENAME TABLE {database}.profile_samples TO {database}.upgraded_samples, {database}.fresh_samples TO {database}.profile_samples")).execute().await?;
            assert!(!upgrade_profile_sample_type(&client, &database).await?);
            Ok(())
        }.await;
        client
            .query(&format!("DROP DATABASE {database}"))
            .execute()
            .await?;
        result
    }

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at RUSH_TEST_CLICKHOUSE_URL with rush_ custom settings"]
    async fn profiles_store_deduplicate_and_isolate_tenants() -> anyhow::Result<()> {
        let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let database = format!("profiles_test_{id}");
        let user = format!("profiles_read_{id}");
        let admin = Client::default().with_url(&url);
        admin
            .query(&format!("CREATE DATABASE {database}"))
            .execute()
            .await?;
        let ddl = MIGRATIONS
            .iter()
            .find(|s| s.starts_with("CREATE TABLE IF NOT EXISTS observability.profile_samples"))
            .unwrap()
            .replace(
                "observability.profile_samples",
                &format!("{database}.profile_samples"),
            );
        admin.query(&ddl).execute().await?;
        admin
            .query(&format!("CREATE USER {user}"))
            .execute()
            .await?;
        admin
            .query(&format!(
                "GRANT SELECT ON {database}.profile_samples TO {user}"
            ))
            .execute()
            .await?;
        admin.query(&format!("CREATE ROW POLICY tenant_isolation ON {database}.profile_samples USING tenant_id = getSetting('rush_tenant_id') TO {user}")).execute().await?;
        let writer = admin.clone().with_database(&database);
        let timestamp = time::OffsetDateTime::now_utc().unix_nanos().unwrap();
        let row = ProfileRow {
            tenant_id: "tenant_a".into(),
            timestamp,
            service_name: "test".into(),
            service_version: "v1".into(),
            pod: "pod".into(),
            profile_type: "cpu".into(),
            profile_id: "one".into(),
            sample_index: 0,
            value_index: 0,
            duration_nano: 100,
            cpu_nanoseconds: 25,
            frames: vec!["main".into(), "work".into()],
            trace_id: String::new(),
            span_id: String::new(),
        };
        try_insert(
            &writer,
            &SpoolBatch::Profiles(vec![
                row.clone(),
                row.clone(),
                ProfileRow {
                    tenant_id: "tenant_b".into(),
                    cpu_nanoseconds: 999,
                    ..row
                },
            ]),
        )
        .await?;
        #[derive(serde::Deserialize, clickhouse::Row)]
        struct Aggregate {
            tenant: String,
            cpu: u64,
            frames: Vec<String>,
        }
        let read = Client::default()
            .with_url(&url)
            .with_database(&database)
            .with_user(&user);
        crate::mark_row_policy_enforced();
        let rows = crate::tenant_query(&read, "SELECT tenant_id AS tenant, sum(cpu_nanoseconds) AS cpu, any(frames) AS frames FROM profile_samples FINAL GROUP BY tenant_id", "tenant_a").fetch_all::<Aggregate>().await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tenant, "tenant_a");
        assert_eq!(rows[0].cpu, 25);
        assert_eq!(rows[0].frames, ["main", "work"]);
        let read_back = crate::tenant_query(&read, "SELECT frames, sum(toFloat64(cpu_nanoseconds))/1e9 AS cpu_seconds FROM profile_samples FINAL WHERE tenant_id = ? AND timestamp >= fromUnixTimestamp64Milli(?) AND timestamp < fromUnixTimestamp64Milli(?) AND service_name = ? AND profile_type = ? GROUP BY frames", "tenant_a").bind("tenant_a").bind(timestamp / 1_000_000 - 1).bind(timestamp / 1_000_000 + 1).bind("test").bind("cpu").fetch_all::<crate::handlers::profiles::StackResult>().await?;
        assert_eq!(read_back.len(), 1);
        admin
            .query(&format!("DROP DATABASE {database}"))
            .execute()
            .await?;
        admin.query(&format!("DROP USER {user}")).execute().await?;
        Ok(())
    }
}

const LOG_SERVICE_PROJECTION_NAME: &str = "idx_logs_by_service";
const LOG_SERVICE_PROJECTION_DDL: &str = "ALTER TABLE observability.logs ADD PROJECTION IF NOT EXISTS idx_logs_by_service (\
     SELECT tenant_id, ServiceName, Timestamp, _part_offset \
     ORDER BY (tenant_id, ServiceName, Timestamp))";
const LOG_BODY_NGRAM_INDEX_NAME: &str = "idx_body_ngram_g4";
const LOG_BODY_NGRAM_INDEX_DDL: &str = "ALTER TABLE observability.logs ADD INDEX IF NOT EXISTS \
     idx_body_ngram_g4 lower(Body) TYPE ngrambf_v1(4, 32768, 3, 0) GRANULARITY 4";
const LEGACY_LOG_BODY_NGRAM_INDEXES: &[&str] = &["idx_body_ngram"];
/// `off` drops the logs n-gram substring index on ClickHouse 26.2+, where the
/// `text` index still serves whole-word search. Building it is about 30% of a
/// logs part write; without it `*substring*` searches scan Body unpruned.
const NGRAM_INDEX_ENV: &str = "RUSH_LOGS_NGRAM_INDEX";

/// `RUSH_LOGS_NGRAM_INDEX`: on (default) or off. None for an unrecognized value.
fn ngram_index_switch(value: Option<&str>) -> Option<bool> {
    match value.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None | Some("" | "on" | "true" | "1" | "yes") => Some(true),
        Some("off" | "false" | "0" | "no") => Some(false),
        Some(_) => None,
    }
}

const PROFILE_SAMPLE_TYPE_UPGRADE: &str =
    "ADD COLUMN IF NOT EXISTS profile_type LowCardinality(String) DEFAULT 'cpu' AFTER pod";

/// Persist original insert coordinates so slim list rows can lazy-load full
/// attributes after background part merges. Metadata-only.
const LOG_BLOCK_COLUMNS_DDL: &str = "ALTER TABLE observability.logs MODIFY SETTING \
     enable_block_number_column = 1, enable_block_offset_column = 1";

/// ClickHouse's BAD_ARGUMENTS error code.
const BAD_ARGUMENTS: u32 = 36;
/// ClickHouse's TIMEOUT_EXCEEDED error code.
const TIMEOUT_EXCEEDED: u32 = 159;

fn log_block_columns_enabled(engine_full: &str) -> bool {
    ["enable_block_number_column", "enable_block_offset_column"]
        .iter()
        .all(|setting| engine_full.contains(&format!("{setting} = 1")))
}

/// Turn on the block columns for log tables created before they existed.
/// Current ClickHouse patches reject this ALTER, even when the table already has
/// both settings, so it runs only when one is missing. A rejection is not fatal:
/// log details then use the lookup that does not need block coordinates.
async fn ensure_log_block_columns(client: &Client) -> anyhow::Result<()> {
    let engine_full = client
        .query(
            "SELECT engine_full FROM system.tables \
             WHERE database = 'observability' AND name = 'logs'",
        )
        .fetch_one::<String>()
        .await?;
    if log_block_columns_enabled(&engine_full) {
        return Ok(());
    }
    match crate::clickhouse_ddl::execute(client, LOG_BLOCK_COLUMNS_DDL).await {
        Err(error) if crate::clickhouse_client::error_code(&error) == Some(BAD_ARGUMENTS) => {
            tracing::warn!(
                %error,
                "ClickHouse refused to enable block columns on observability.logs; \
                 log details use the slower lookup"
            );
            Ok(())
        }
        result => Ok(result?),
    }
}

/// Upgrade the pre-measurement profile schema without rebuilding stored parts.
/// Called after audit initialization, before the writer or HTTP server starts.
/// Existing rows already store normalized CPU nanoseconds, so they default to cpu.
/// Keep the legacy sorting key: profile IDs identify each single-type profile.
pub async fn upgrade_profile_sample_type(client: &Client, database: &str) -> anyhow::Result<bool> {
    validate_clickhouse_identifier(database)?;
    let exists = client.query("SELECT count() FROM system.columns WHERE database = ? AND table = 'profile_samples' AND name = 'profile_type'")
        .bind(database).fetch_one::<u64>().await?;
    if exists > 0 {
        return Ok(false);
    }
    crate::clickhouse_ddl::execute(
        client,
        &format!("ALTER TABLE `{database}`.profile_samples {PROFILE_SAMPLE_TYPE_UPGRADE}"),
    )
    .await?;
    tracing::info!(
        database,
        "upgraded profile_samples: added profile_type with legacy CPU default"
    );
    Ok(true)
}

/// Ordered list of DDL statements to ensure the observability schema exists.
/// v2: Multi-tenant schema — every table carries tenant_id as the first ORDER BY column.
/// Starts with DROP TABLE IF EXISTS for all v1 tables, then recreates with v2 schemas.
pub(crate) const MIGRATIONS: &[&str] = &[
    // ── Database ──
    "CREATE DATABASE IF NOT EXISTS observability",
    r"CREATE TABLE IF NOT EXISTS observability.profile_samples (
        tenant_id LowCardinality(String),
        timestamp DateTime64(9) CODEC(Delta, ZSTD(1)),
        service_name LowCardinality(String),
        service_version LowCardinality(String),
        pod LowCardinality(String),
        profile_type LowCardinality(String),
        profile_id String,
        sample_index UInt64,
        value_index UInt64,
        duration_nano UInt64,
        cpu_nanoseconds UInt64,
        frames Array(LowCardinality(String)) CODEC(ZSTD(1)),
        trace_id String,
        span_id String
    ) ENGINE = ReplacingMergeTree
    PARTITION BY toDate(timestamp)
    ORDER BY (tenant_id, service_name, timestamp, service_version, pod, profile_type, profile_id, sample_index, value_index)
    TTL toDateTime(timestamp) + INTERVAL 7 DAY DELETE",
    // ── OTel traces ──
    // NOTE: `spans_raw` (the OTel-native landing table) and its `spans_mv` transform are
    // GONE. query-api now reshapes OTel spans into the wide `spans` row in Rust at ingest
    // (see `impl From<TraceInsertRow> for WideEvent`) and inserts directly into `spans` —
    // one physical table for spans, no duplicate raw copy. The `spans_by_trace` and
    // `services` MVs (below) read FROM `spans` and fire on the direct insert. Existing
    // deployments drop the old objects via the DROP statements below.

    // ── Wide events (v2: multi-tenant flattened query-friendly schema) ──
    r"CREATE TABLE IF NOT EXISTS observability.spans
(
    `tenant_id` LowCardinality(String),
    `timestamp` DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(1)),
    `trace_id` String CODEC(ZSTD(1)),
    `span_id` String CODEC(ZSTD(1)),
    `parent_span_id` String CODEC(ZSTD(1)),
    `service_name` LowCardinality(String) CODEC(ZSTD(1)),
    `span_name` LowCardinality(String) CODEC(ZSTD(1)),
    `kind` LowCardinality(String) CODEC(ZSTD(1)),
    `status` LowCardinality(String) CODEC(ZSTD(1)),
    `duration_ns` UInt64 CODEC(ZSTD(1)),
    `http_method` LowCardinality(String) CODEC(ZSTD(1)),
    `http_path` String CODEC(ZSTD(1)),
    `http_status_code` UInt16 CODEC(ZSTD(1)),
    `attributes` String CODEC(ZSTD(1)),
    `event_names` Array(LowCardinality(String)),
    `event_timestamps` Array(DateTime64(9, 'UTC')),
    `event_attributes` Array(String),
    `link_trace_ids` Array(String),
    `link_span_ids` Array(String),
    PROJECTION idx_spans_by_service (
        SELECT tenant_id, service_name, timestamp, duration_ns, kind, status,
            http_status_code, http_method, http_path, span_name
        ORDER BY (tenant_id, service_name, timestamp)
    ),
    INDEX idx_trace_id trace_id TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_span_id span_id TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_parent_span_id parent_span_id TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_service_name service_name TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_span_name span_name TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_http_method http_method TYPE set(16) GRANULARITY 4,
    INDEX idx_status status TYPE set(8) GRANULARITY 4,
    INDEX idx_http_status http_status_code TYPE minmax GRANULARITY 1,
    INDEX idx_duration duration_ns TYPE minmax GRANULARITY 1
    -- Free-text search index (text on 26.2+, ngrambf fallback below) is added
    -- version-aware by apply_skip_indexes(), not inline, so CREATE TABLE works on any version.
)
ENGINE = MergeTree()
PARTITION BY toDate(timestamp)
ORDER BY (tenant_id, timestamp, service_name, trace_id, span_id)
TTL toDateTime(timestamp) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // Append only: WideEvent / SELECT * and old durable spool rows stay compatible.
    "ALTER TABLE observability.spans ADD COLUMN IF NOT EXISTS resource_attributes String DEFAULT '' CODEC(ZSTD(1))",
    // ── Drop the legacy spans_raw landing table + its transform MV ──
    // Spans are now ingested directly into `spans` (the transform moved to Rust). Drop the
    // MV before the table (the MV depends on it). No-ops on a fresh install; on existing
    // deployments they reclaim the duplicate raw copy. Order matters: these run after the
    // `spans` CREATE above and before the `spans_by_trace`/`services` MVs below.
    "DROP VIEW IF EXISTS observability.spans_mv",
    "DROP TABLE IF EXISTS observability.spans_raw SYNC",
    // ── MV: trace index for fast trace-id lookups (v2: tenant-scoped) ──
    r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.spans_by_trace
ENGINE = MergeTree()
PARTITION BY toDate(timestamp)
ORDER BY (tenant_id, trace_id, timestamp)
AS SELECT
    tenant_id, trace_id, span_id, parent_span_id, service_name,
    http_method, http_path, http_status_code,
    duration_ns, status, timestamp
FROM observability.spans",
    // ── MV: service catalog (v2: tenant-scoped) ──
    r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.services
ENGINE = ReplacingMergeTree(last_seen)
ORDER BY (tenant_id, service_name, http_path, http_method)
AS SELECT
    tenant_id, service_name, http_path, http_method,
    max(timestamp) AS last_seen,
    count() AS request_count
FROM observability.spans
GROUP BY tenant_id, service_name, http_path, http_method",
    // ── Gauge metrics (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_gauge
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ResourceSchemaUrl` String CODEC(ZSTD(1)),
    `ScopeName` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeVersion` String CODEC(ZSTD(1)),
    `ScopeAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeDroppedAttrCount` UInt32 CODEC(ZSTD(1)),
    `ScopeSchemaUrl` String CODEC(ZSTD(1)),
    `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricDescription` String CODEC(ZSTD(1)),
    `MetricUnit` String CODEC(ZSTD(1)),
    `Attributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `StartTimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `TimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `Value` Float64 CODEC(Gorilla, ZSTD(1)),
    `Flags` UInt32 CODEC(ZSTD(1)),
    `Exemplars.FilteredAttributes` Array(Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
    `Exemplars.TimeUnix` Array(DateTime64(9)) CODEC(ZSTD(1)),
    `Exemplars.Value` Array(Float64) CODEC(ZSTD(1)),
    `Exemplars.SpanId` Array(String) CODEC(ZSTD(1)),
    `Exemplars.TraceId` Array(String) CODEC(ZSTD(1)),
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_value Value TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree()
PARTITION BY toDate(TimeUnix)
ORDER BY (tenant_id, MetricName, ServiceName, TimeUnix)
TTL toDateTime(TimeUnix) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // ── Sum metrics (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_sum
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ResourceSchemaUrl` String CODEC(ZSTD(1)),
    `ScopeName` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeVersion` String CODEC(ZSTD(1)),
    `ScopeAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeDroppedAttrCount` UInt32 CODEC(ZSTD(1)),
    `ScopeSchemaUrl` String CODEC(ZSTD(1)),
    `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricDescription` String CODEC(ZSTD(1)),
    `MetricUnit` String CODEC(ZSTD(1)),
    `Attributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `StartTimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `TimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `Value` Float64 CODEC(Gorilla, ZSTD(1)),
    `Flags` UInt32 CODEC(ZSTD(1)),
    `Exemplars.FilteredAttributes` Array(Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
    `Exemplars.TimeUnix` Array(DateTime64(9)) CODEC(ZSTD(1)),
    `Exemplars.Value` Array(Float64) CODEC(ZSTD(1)),
    `Exemplars.SpanId` Array(String) CODEC(ZSTD(1)),
    `Exemplars.TraceId` Array(String) CODEC(ZSTD(1)),
    `AggregationTemporality` Int32 CODEC(ZSTD(1)),
    `IsMonotonic` Boolean CODEC(Delta, ZSTD(1)),
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_value Value TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree()
PARTITION BY toDate(TimeUnix)
ORDER BY (tenant_id, MetricName, ServiceName, TimeUnix)
TTL toDateTime(TimeUnix) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // ── Histogram metrics (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_histogram
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ResourceSchemaUrl` String CODEC(ZSTD(1)),
    `ScopeName` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeVersion` String CODEC(ZSTD(1)),
    `ScopeAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeDroppedAttrCount` UInt32 CODEC(ZSTD(1)),
    `ScopeSchemaUrl` String CODEC(ZSTD(1)),
    `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricDescription` String CODEC(ZSTD(1)),
    `MetricUnit` String CODEC(ZSTD(1)),
    `Attributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `StartTimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `TimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `Count` UInt64 CODEC(Delta, ZSTD(1)),
    `Sum` Float64 CODEC(ZSTD(1)),
    `BucketCounts` Array(UInt64) CODEC(ZSTD(1)),
    `ExplicitBounds` Array(Float64) CODEC(ZSTD(1)),
    `Flags` UInt32 CODEC(ZSTD(1)),
    `Min` Float64 CODEC(ZSTD(1)),
    `Max` Float64 CODEC(ZSTD(1)),
    `AggregationTemporality` Int32 CODEC(ZSTD(1)),
    `Exemplars.FilteredAttributes` Array(Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
    `Exemplars.TimeUnix` Array(DateTime64(9)) CODEC(ZSTD(1)),
    `Exemplars.Value` Array(Float64) CODEC(ZSTD(1)),
    `Exemplars.SpanId` Array(String) CODEC(ZSTD(1)),
    `Exemplars.TraceId` Array(String) CODEC(ZSTD(1)),
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_min Min TYPE minmax GRANULARITY 1,
    INDEX idx_max Max TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree()
PARTITION BY toDate(TimeUnix)
ORDER BY (tenant_id, MetricName, ServiceName, TimeUnix)
TTL toDateTime(TimeUnix) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // ── Exponential Histogram metrics (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_exp_histogram
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ResourceSchemaUrl` String CODEC(ZSTD(1)),
    `ScopeName` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeVersion` String CODEC(ZSTD(1)),
    `ScopeAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeDroppedAttrCount` UInt32 CODEC(ZSTD(1)),
    `ScopeSchemaUrl` String CODEC(ZSTD(1)),
    `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricDescription` String CODEC(ZSTD(1)),
    `MetricUnit` String CODEC(ZSTD(1)),
    `Attributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `StartTimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `TimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `Count` UInt64 CODEC(Delta, ZSTD(1)),
    `Sum` Float64 CODEC(ZSTD(1)),
    `Scale` Int32 CODEC(ZSTD(1)),
    `ZeroCount` UInt64 CODEC(ZSTD(1)),
    `PositiveOffset` Int32 CODEC(ZSTD(1)),
    `PositiveBucketCounts` Array(UInt64) CODEC(ZSTD(1)),
    `NegativeOffset` Int32 CODEC(ZSTD(1)),
    `NegativeBucketCounts` Array(UInt64) CODEC(ZSTD(1)),
    `Flags` UInt32 CODEC(ZSTD(1)),
    `Min` Float64 CODEC(ZSTD(1)),
    `Max` Float64 CODEC(ZSTD(1)),
    `AggregationTemporality` Int32 CODEC(ZSTD(1)),
    `Exemplars.FilteredAttributes` Array(Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
    `Exemplars.TimeUnix` Array(DateTime64(9)) CODEC(ZSTD(1)),
    `Exemplars.Value` Array(Float64) CODEC(ZSTD(1)),
    `Exemplars.SpanId` Array(String) CODEC(ZSTD(1)),
    `Exemplars.TraceId` Array(String) CODEC(ZSTD(1)),
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_min Min TYPE minmax GRANULARITY 1,
    INDEX idx_max Max TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree()
PARTITION BY toDate(TimeUnix)
ORDER BY (tenant_id, MetricName, ServiceName, TimeUnix)
TTL toDateTime(TimeUnix) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // ── Summary metrics (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_summary
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ResourceSchemaUrl` String CODEC(ZSTD(1)),
    `ScopeName` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeVersion` String CODEC(ZSTD(1)),
    `ScopeAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeDroppedAttrCount` UInt32 CODEC(ZSTD(1)),
    `ScopeSchemaUrl` String CODEC(ZSTD(1)),
    `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricName` LowCardinality(String) CODEC(ZSTD(1)),
    `MetricDescription` String CODEC(ZSTD(1)),
    `MetricUnit` String CODEC(ZSTD(1)),
    `Attributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `StartTimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `TimeUnix` DateTime64(9) CODEC(Delta, ZSTD(1)),
    `Count` UInt64 CODEC(Delta, ZSTD(1)),
    `Sum` Float64 CODEC(ZSTD(1)),
    `ValueAtQuantiles` Nested(Quantile Float64, Value Float64) CODEC(ZSTD(1)),
    `Flags` UInt32 CODEC(ZSTD(1)),
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_sum Sum TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree()
PARTITION BY toDate(TimeUnix)
ORDER BY (tenant_id, MetricName, ServiceName, TimeUnix)
TTL toDateTime(TimeUnix) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // ── OTel Logs (v2: multi-tenant with SIEM materialized columns) ──
    r"CREATE TABLE IF NOT EXISTS observability.logs
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `Timestamp` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `TimestampDate` Date DEFAULT toDate(Timestamp),
    `TimestampTime` DateTime DEFAULT toDateTime(Timestamp),
    `TraceId` String CODEC(ZSTD(1)),
    `SpanId` String CODEC(ZSTD(1)),
    `TraceFlags` UInt32 CODEC(ZSTD(1)),
    `SeverityText` LowCardinality(String) CODEC(ZSTD(1)),
    `SeverityNumber` UInt8 CODEC(ZSTD(1)),
    `Body` String CODEC(ZSTD(3)),
    `ServiceName` LowCardinality(String) CODEC(ZSTD(1)),
    `ResourceSchemaUrl` LowCardinality(String) CODEC(ZSTD(1)),
    `ResourceAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `ScopeSchemaUrl` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeName` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeVersion` LowCardinality(String) CODEC(ZSTD(1)),
    `ScopeAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `LogAttributes` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `EventName` LowCardinality(String) CODEC(ZSTD(1)),
    `mat_k8s_namespace` LowCardinality(String) MATERIALIZED ResourceAttributes['k8s.namespace.name'],
    `mat_k8s_pod` String MATERIALIZED ResourceAttributes['k8s.pod.name'],
    `mat_k8s_container` LowCardinality(String) MATERIALIZED ResourceAttributes['k8s.container.name'],
    `mat_k8s_deployment` LowCardinality(String) MATERIALIZED ResourceAttributes['k8s.deployment.name'],
    `mat_environment` LowCardinality(String) MATERIALIZED coalesce(
        nullIf(ResourceAttributes['deployment.environment.name'], ''),
        ResourceAttributes['deployment.environment']
    ),
    `mat_source_ip` String MATERIALIZED LogAttributes['net.peer.ip'],
    `mat_user_id` String MATERIALIZED LogAttributes['enduser.id'],
    `mat_action` LowCardinality(String) MATERIALIZED LogAttributes['audit.action'],
    PROJECTION idx_logs_by_service (
        SELECT tenant_id, ServiceName, Timestamp, _part_offset
        ORDER BY (tenant_id, ServiceName, Timestamp)
    ),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_service_name ServiceName TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_severity SeverityText TYPE set(8) GRANULARITY 4,
    INDEX idx_source_ip mat_source_ip TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_user_id mat_user_id TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_key_g4 mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_res_attr_value_g4 mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_log_attr_key_g4 mapKeys(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_log_attr_value_g4 mapValues(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY TimestampDate
PRIMARY KEY (tenant_id, TimestampDate, TimestampTime, ServiceName, SeverityText)
ORDER BY (tenant_id, TimestampDate, TimestampTime, ServiceName, SeverityText, Timestamp)
TTL TimestampDate + toIntervalDay(30)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1,
    enable_block_number_column = 1, enable_block_offset_column = 1",
    // ── Signal usage tracking (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.signal_usage
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `signal_name` LowCardinality(String),
    `signal_type` LowCardinality(String),
    `source` LowCardinality(String),
    `last_queried_at` DateTime64(3) DEFAULT now64(3),
    `query_count` UInt64 DEFAULT 1
)
ENGINE = ReplacingMergeTree(last_queried_at)
ORDER BY (tenant_id, signal_type, signal_name, source)
TTL toDateTime(last_queried_at) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192",
    // Exact per-query samples back the low/average/high latency and result-count
    // summaries on the Usage page. event_id makes writer retries idempotent.
    r"CREATE TABLE IF NOT EXISTS observability.signal_query_stats
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `event_id` String,
    `signal_name` LowCardinality(String),
    `signal_type` LowCardinality(String),
    `source` LowCardinality(String),
    `queried_at` DateTime64(3) DEFAULT now64(3),
    `duration_ms` UInt64,
    `result_rows` UInt64
)
ENGINE = ReplacingMergeTree(queried_at)
PARTITION BY toYYYYMM(queried_at)
ORDER BY (tenant_id, event_id)
TTL toDateTime(queried_at) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192",
    // ── RUM (Real User Monitoring) events (v2: multi-tenant) ──
    r"CREATE TABLE IF NOT EXISTS observability.rum
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `Timestamp` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `TimestampTime` DateTime DEFAULT toDateTime(Timestamp),
    `AppName` LowCardinality(String) CODEC(ZSTD(1)),
    `AppVersion` LowCardinality(String) CODEC(ZSTD(1)),
    `Environment` LowCardinality(String) CODEC(ZSTD(1)),
    `SessionId` String CODEC(ZSTD(1)),
    `UserId` String CODEC(ZSTD(1)),
    `PageUrl` String CODEC(ZSTD(1)),
    `PagePath` String CODEC(ZSTD(1)),
    `ViewName` String CODEC(ZSTD(1)),
    `Referrer` String CODEC(ZSTD(1)),
    `BrowserName` LowCardinality(String) CODEC(ZSTD(1)),
    `BrowserVersion` LowCardinality(String) CODEC(ZSTD(1)),
    `OsName` LowCardinality(String) CODEC(ZSTD(1)),
    `OsVersion` LowCardinality(String) CODEC(ZSTD(1)),
    `DeviceType` LowCardinality(String) CODEC(ZSTD(1)),
    `ScreenWidth` UInt16 CODEC(ZSTD(1)),
    `ScreenHeight` UInt16 CODEC(ZSTD(1)),
    `EventType` LowCardinality(String) CODEC(ZSTD(1)),
    `EventName` String CODEC(ZSTD(1)),
    `VitalName` LowCardinality(String) CODEC(ZSTD(1)),
    `VitalValue` Float64 CODEC(Gorilla, ZSTD(1)),
    `VitalRating` LowCardinality(String) CODEC(ZSTD(1)),
    `ErrorMessage` String CODEC(ZSTD(1)),
    `ErrorStack` String CODEC(ZSTD(1)),
    `ErrorType` LowCardinality(String) CODEC(ZSTD(1)),
    `InteractionTarget` String CODEC(ZSTD(1)),
    `InteractionType` LowCardinality(String) CODEC(ZSTD(1)),
    `DurationMs` Float64 CODEC(Gorilla, ZSTD(1)),
    `TraceId` String CODEC(ZSTD(1)),
    `SpanId` String CODEC(ZSTD(1)),
    `Attributes` String CODEC(ZSTD(1)),
    INDEX idx_session_id SessionId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_user_id UserId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_error_message ErrorMessage TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 8,
    INDEX idx_vital_name VitalName TYPE set(20) GRANULARITY 4,
    INDEX idx_vital_value VitalValue TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toDate(TimestampTime)
PRIMARY KEY (tenant_id, AppName, EventType, TimestampTime)
ORDER BY (tenant_id, AppName, EventType, TimestampTime, PagePath, Timestamp)
TTL toDateTime(Timestamp) + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // Append only (RumRecord column order): RUM SDK wire format v2 fields.
    RUM_V2_COLUMNS,
    // ── Session replay chunks (rrweb DOM snapshot + mutation events) ──
    r"CREATE TABLE IF NOT EXISTS observability.rum_replay
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `session_id` String CODEC(ZSTD(1)),
    `app_name` LowCardinality(String) CODEC(ZSTD(1)),
    `chunk_idx` UInt32,
    `chunk_ts` DateTime64(3) CODEC(Delta(8), ZSTD(1)),
    `events_json` String CODEC(ZSTD(3))
)
ENGINE = MergeTree
ORDER BY (tenant_id, session_id, chunk_idx)
TTL toDateTime(chunk_ts) + INTERVAL 7 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1",
    // A codec-only change is metadata: new and merged parts use ZSTD(3).
    "ALTER TABLE observability.rum_replay MODIFY COLUMN events_json String CODEC(ZSTD(3))",
    // Replay listings sum chunk sizes without reading the chunks.
    "ALTER TABLE observability.rum_replay ADD COLUMN IF NOT EXISTS events_bytes UInt64 MATERIALIZED length(events_json)",
    RUM_SESSIONS_MV,
    // ── Tenant usage metering (per-tenant ingest volume tracking) ──
    r"CREATE TABLE IF NOT EXISTS observability.tenant_usage
(
    `tenant_id` LowCardinality(String),
    `signal` LowCardinality(String),
    `bucket` DateTime DEFAULT toStartOfHour(now()),
    `events_count` UInt64,
    `bytes_count` UInt64
)
ENGINE = SummingMergeTree()
ORDER BY (tenant_id, signal, bucket)
TTL bucket + INTERVAL 400 DAY DELETE
SETTINGS index_granularity = 8192",
    // ════════════════════════════════════════════════════════════════════
    // Metric rollups (1m + 1h pre-aggregation for gauge + sum)
    //
    // Goal: coarse-window PromQL/stat reads scan tiny pre-bucketed tables instead of
    // millions of raw samples, while staying NUMERICALLY IDENTICAL to a raw read for
    // the safe aggregations.
    //
    // Engine choice: AggregatingMergeTree with *State columns. This is the only engine
    // that expresses avg AND last (argMax) correctly:
    //   - avg via avgState/avgMerge carries (sum,count) internally, so merging partial
    //     states across buckets yields the exact weighted mean (NOT avg-of-avgs).
    //   - last via argMaxState(Value, TimeUnix)/argMaxMerge picks the true latest sample
    //     by wall-clock time across merged buckets.
    //   - min/max/count merge trivially and exactly.
    // SummingMergeTree was rejected: it cannot express avg or last.
    //
    // GAUGE rollups store: avg, min, max, last(argMax by TimeUnix), count + anyLast
    // MetricDescription/MetricUnit. A coarse gauge query (avg/min/max/last/count over a
    // step) reads these directly.
    //
    // SUM (counter) rollups store: last(argMax by TimeUnix), min, max, count. They do
    // NOT store a precomputed rate and do NOT store sum-of-values: rate()/increase()
    // need adjacent RAW samples for counter-reset detection and MUST read raw (see
    // promql/eval.rs source-selection). The rollup only serves a counter's *instant*
    // value (the last sample in a bucket).
    //
    // Both 1m and 1h are built directly FROM RAW (not cascaded 1h-from-1m). ClickHouse
    // has no generic "re-aggregate an existing State into a coarser State" combinator
    // usable inside a chained MV, so a pure-MV cascade can't be expressed without an
    // approximation. Building both from raw was verified numerically identical to
    // 1h-from-raw on live CH, so correctness is guaranteed and the extra raw read for
    // the 1h MV happens once per insert batch (cheap, amortized).
    //
    // Backfill of pre-existing raw data is handled separately in backfill_rollups();
    // MVs only capture rows inserted after creation.
    // ════════════════════════════════════════════════════════════════════

    // ── Gauge 1-minute rollup target ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_gauge_1m
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ServiceName` LowCardinality(String),
    `MetricName` LowCardinality(String),
    `Attributes` Map(LowCardinality(String), String),
    `bucket` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `MetricDescription` AggregateFunction(anyLast, String),
    `MetricUnit` AggregateFunction(anyLast, String),
    `avg_state` AggregateFunction(avg, Float64),
    `min_state` AggregateFunction(min, Float64),
    `max_state` AggregateFunction(max, Float64),
    `last_state` AggregateFunction(argMax, Float64, DateTime64(9)),
    `cnt_state` AggregateFunction(count)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toDate(bucket)
ORDER BY (tenant_id, MetricName, ServiceName, Attributes, bucket)
TTL toDateTime(bucket) + INTERVAL 365 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1, storage_policy = 'tiered'",
    // ── Gauge 1-hour rollup target ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_gauge_1h
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ServiceName` LowCardinality(String),
    `MetricName` LowCardinality(String),
    `Attributes` Map(LowCardinality(String), String),
    `bucket` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `MetricDescription` AggregateFunction(anyLast, String),
    `MetricUnit` AggregateFunction(anyLast, String),
    `avg_state` AggregateFunction(avg, Float64),
    `min_state` AggregateFunction(min, Float64),
    `max_state` AggregateFunction(max, Float64),
    `last_state` AggregateFunction(argMax, Float64, DateTime64(9)),
    `cnt_state` AggregateFunction(count)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toDate(bucket)
ORDER BY (tenant_id, MetricName, ServiceName, Attributes, bucket)
TTL toDateTime(bucket) + INTERVAL 730 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1, storage_policy = 'tiered'",
    // ── Sum 1-minute rollup target ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_sum_1m
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ServiceName` LowCardinality(String),
    `MetricName` LowCardinality(String),
    `Attributes` Map(LowCardinality(String), String),
    `bucket` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `MetricDescription` AggregateFunction(anyLast, String),
    `MetricUnit` AggregateFunction(anyLast, String),
    `last_state` AggregateFunction(argMax, Float64, DateTime64(9)),
    `min_state` AggregateFunction(min, Float64),
    `max_state` AggregateFunction(max, Float64),
    `cnt_state` AggregateFunction(count)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toDate(bucket)
ORDER BY (tenant_id, MetricName, ServiceName, Attributes, bucket)
TTL toDateTime(bucket) + INTERVAL 365 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1, storage_policy = 'tiered'",
    // ── Sum 1-hour rollup target ──
    r"CREATE TABLE IF NOT EXISTS observability.metrics_sum_1h
(
    `tenant_id` LowCardinality(String) DEFAULT 'default',
    `ServiceName` LowCardinality(String),
    `MetricName` LowCardinality(String),
    `Attributes` Map(LowCardinality(String), String),
    `bucket` DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    `MetricDescription` AggregateFunction(anyLast, String),
    `MetricUnit` AggregateFunction(anyLast, String),
    `last_state` AggregateFunction(argMax, Float64, DateTime64(9)),
    `min_state` AggregateFunction(min, Float64),
    `max_state` AggregateFunction(max, Float64),
    `cnt_state` AggregateFunction(count)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toDate(bucket)
ORDER BY (tenant_id, MetricName, ServiceName, Attributes, bucket)
TTL toDateTime(bucket) + INTERVAL 730 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1, storage_policy = 'tiered'",
    // ── MV: metrics_gauge → metrics_gauge_1m ──
    r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.metrics_gauge_1m_mv
TO observability.metrics_gauge_1m
AS SELECT
    tenant_id, ServiceName, MetricName, Attributes,
    toStartOfInterval(TimeUnix, INTERVAL 1 MINUTE) AS bucket,
    anyLastState(MetricDescription) AS MetricDescription,
    anyLastState(MetricUnit) AS MetricUnit,
    avgState(Value) AS avg_state,
    minState(Value) AS min_state,
    maxState(Value) AS max_state,
    argMaxState(Value, TimeUnix) AS last_state,
    countState() AS cnt_state
FROM observability.metrics_gauge
GROUP BY tenant_id, ServiceName, MetricName, Attributes, bucket",
    // ── MV: metrics_gauge → metrics_gauge_1h (from raw, not cascaded) ──
    r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.metrics_gauge_1h_mv
TO observability.metrics_gauge_1h
AS SELECT
    tenant_id, ServiceName, MetricName, Attributes,
    toStartOfInterval(TimeUnix, INTERVAL 1 HOUR) AS bucket,
    anyLastState(MetricDescription) AS MetricDescription,
    anyLastState(MetricUnit) AS MetricUnit,
    avgState(Value) AS avg_state,
    minState(Value) AS min_state,
    maxState(Value) AS max_state,
    argMaxState(Value, TimeUnix) AS last_state,
    countState() AS cnt_state
FROM observability.metrics_gauge
GROUP BY tenant_id, ServiceName, MetricName, Attributes, bucket",
    // ── MV: metrics_sum → metrics_sum_1m ──
    r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.metrics_sum_1m_mv
TO observability.metrics_sum_1m
AS SELECT
    tenant_id, ServiceName, MetricName, Attributes,
    toStartOfInterval(TimeUnix, INTERVAL 1 MINUTE) AS bucket,
    anyLastState(MetricDescription) AS MetricDescription,
    anyLastState(MetricUnit) AS MetricUnit,
    argMaxState(Value, TimeUnix) AS last_state,
    minState(Value) AS min_state,
    maxState(Value) AS max_state,
    countState() AS cnt_state
FROM observability.metrics_sum
GROUP BY tenant_id, ServiceName, MetricName, Attributes, bucket",
    // ── MV: metrics_sum → metrics_sum_1h (from raw, not cascaded) ──
    r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.metrics_sum_1h_mv
TO observability.metrics_sum_1h
AS SELECT
    tenant_id, ServiceName, MetricName, Attributes,
    toStartOfInterval(TimeUnix, INTERVAL 1 HOUR) AS bucket,
    anyLastState(MetricDescription) AS MetricDescription,
    anyLastState(MetricUnit) AS MetricUnit,
    argMaxState(Value, TimeUnix) AS last_state,
    minState(Value) AS min_state,
    maxState(Value) AS max_state,
    countState() AS cnt_state
FROM observability.metrics_sum
GROUP BY tenant_id, ServiceName, MetricName, Attributes, bucket",
    // ── services MV: key on http.route only ──
    // `spans.http_path` falls back to the raw http.target / url.path, which made one
    // catalog row per concrete URL (`/orders?id=…`). Spans without a route collapse into
    // one row per service and method. Idempotent; existing rows age out with the TTL.
    SERVICES_MV_QUERY,
];

const RUM_V2_COLUMNS: &str = "ALTER TABLE observability.rum \
    ADD COLUMN IF NOT EXISTS `AnonymousId` String CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `UtmSource` LowCardinality(String) CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `UtmMedium` LowCardinality(String) CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `UtmCampaign` String CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `UtmTerm` String CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `UtmContent` String CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `Timezone` LowCardinality(String) CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `Language` LowCardinality(String) CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `ViewportWidth` UInt16 CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `ViewportHeight` UInt16 CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `SdkVersion` LowCardinality(String) CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `Country` LowCardinality(String) CODEC(ZSTD(1)), \
    ADD COLUMN IF NOT EXISTS `ErrorFingerprint` String CODEC(ZSTD(1))";

/// Per-session RUM rollup. Inner storage (no `TO`) on purpose: the tenant read
/// user may read `.inner_id.*` backing tables, which get row policies at
/// startup, so no new grant is needed. Readers resolve the inner table name
/// (see `mv_inner_table`). Rows of one session can span days (partitions);
/// readers merge them with GROUP BY. Only rows inserted after creation are
/// captured; there is no backfill.
const RUM_SESSIONS_MV: &str = r"CREATE MATERIALIZED VIEW IF NOT EXISTS observability.rum_sessions_mv
ENGINE = AggregatingMergeTree
PARTITION BY event_day
ORDER BY (tenant_id, AppName, SessionId)
TTL event_day + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1
AS SELECT
    tenant_id, AppName, SessionId, toDate(Timestamp) AS event_day,
    minSimpleState(Timestamp) AS first_seen,
    maxSimpleState(Timestamp) AS last_seen,
    argMinIfState(PagePath, Timestamp, EventType = 'pageview') AS entry_page_state,
    argMaxIfState(PagePath, Timestamp, EventType = 'pageview') AS exit_page_state,
    sumSimpleState(toUInt64(EventType = 'pageview')) AS pageview_events,
    sumSimpleState(toUInt64(EventType = 'error')) AS error_events,
    sumSimpleState(toUInt64(EventType = 'frustration')) AS frustration_events,
    sumSimpleState(toUInt64(EventType = 'console' AND EventName = 'error')) AS console_error_events,
    sumSimpleState(toUInt64(EventType = 'interaction' AND InteractionType = 'click')) AS click_events,
    maxSimpleState(UserId) AS max_user_id,
    maxSimpleState(AnonymousId) AS max_anonymous_id,
    maxSimpleState(toString(BrowserName)) AS max_browser,
    maxSimpleState(toString(OsName)) AS max_os,
    maxSimpleState(toString(DeviceType)) AS max_device,
    maxSimpleState(toString(Country)) AS max_country,
    maxSimpleState(toString(Environment)) AS max_environment,
    argMinState(Referrer, Timestamp) AS first_referrer,
    argMinState(toString(UtmSource), Timestamp) AS first_utm_source,
    argMinState(toString(UtmMedium), Timestamp) AS first_utm_medium,
    argMinState(UtmCampaign, Timestamp) AS first_utm_campaign
FROM observability.rum
WHERE SessionId != ''
GROUP BY tenant_id, AppName, SessionId, event_day";

const SERVICES_MV_QUERY: &str = r"ALTER TABLE observability.services MODIFY QUERY
SELECT
    tenant_id, service_name,
    JSONExtractString(attributes, 'http.route') AS http_path,
    http_method,
    max(timestamp) AS last_seen,
    count() AS request_count
FROM observability.spans
GROUP BY tenant_id, service_name, http_path, http_method";

/// Row-level security policies for tenant isolation (defense-in-depth).
///
/// These are applied ONLY when ClickHouse is configured with
/// `custom_settings_prefixes = 'rush_'`. Without that server config,
/// `getSetting('rush_tenant_id')` is a hard error that breaks all queries.
///
/// Call `apply_row_policies()` after `probe_row_policy_support()` confirms
/// the custom setting is accepted.
const ROW_POLICY_TABLES: &[&str] = &[
    "logs",
    "spans",
    "spans_by_trace",
    "services",
    "metrics_gauge",
    "metrics_sum",
    "metrics_histogram",
    "metrics_exp_histogram",
    "metrics_summary",
    // Metric rollups carry tenant_id too — same row-level isolation as raw.
    "metrics_gauge_1m",
    "metrics_gauge_1h",
    "metrics_sum_1m",
    "metrics_sum_1h",
    "rum",
    "rum_replay",
    "profile_samples",
    "signal_usage",
    "signal_query_stats",
    "tenant_usage",
];

fn validate_clickhouse_identifier(value: &str) -> anyhow::Result<()> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        anyhow::bail!("invalid ClickHouse identifier: {value:?}");
    }
    Ok(())
}

pub(crate) fn quote_table_identifier(value: &str) -> anyhow::Result<String> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
    {
        anyhow::bail!("invalid ClickHouse table identifier: {value:?}");
    }
    Ok(format!("`{value}`"))
}

/// Rows that a tenant read may return. The row policies and the filter in each
/// query use the same rule. An empty tenant matches nothing.
const TENANT_RULE: &str =
    "notEmpty(getSetting('rush_tenant_id')) AND tenant_id = getSetting('rush_tenant_id')";
/// A tenant that does not exist, so that a read as this one must find no rows.
const POLICY_PROBE_TENANT: &str = "__rush_policy_probe__";

fn row_policy_sql(table: &str, read_user: &str, alter: bool) -> anyhow::Result<String> {
    let verb = if alter {
        "ALTER ROW POLICY"
    } else {
        "CREATE ROW POLICY IF NOT EXISTS"
    };
    let table = quote_table_identifier(table)?;
    Ok(format!(
        "{verb} tenant_isolation ON observability.{table} \
         FOR SELECT USING {TENANT_RULE} TO {read_user}"
    ))
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct TenantTableRow {
    table: String,
}

fn is_managed_policy_table(table: &str) -> bool {
    ROW_POLICY_TABLES.contains(&table) || table.starts_with(".inner_id.")
}

/// Return every table that needs tenant isolation. Named telemetry tables stay
/// explicit so a new public table fails closed until reviewed. ClickHouse owns
/// `.inner_id.*` backing tables for materialized views, so their generated names
/// must be discovered after migrations and protected before startup continues.
pub(crate) async fn tenant_policy_tables(client: &Client) -> anyhow::Result<Vec<String>> {
    // A replica that is not ready yet does not have all tables.
    let rows = crate::replica_guard::on_every_server(client, |table| {
        format!(
            "SELECT DISTINCT table FROM {} \
             WHERE database = 'observability' AND name = 'tenant_id' \
               AND NOT startsWith(table, 'config_') \
               AND table != 'audit_events' \
               AND NOT endsWith(table, '_mv')",
            table("columns")
        )
    })
    .fetch_all::<TenantTableRow>()
    .await?;
    let missing: Vec<String> = rows
        .iter()
        .filter(|row| !is_managed_policy_table(&row.table))
        .map(|row| row.table.clone())
        .collect();
    if !missing.is_empty() {
        anyhow::bail!(
            "tenant-bearing telemetry tables lack row-policy enrollment: {}",
            missing.join(", ")
        );
    }

    let mut tables: Vec<String> = ROW_POLICY_TABLES
        .iter()
        .map(|table| (*table).to_string())
        .collect();
    tables.extend(
        rows.into_iter()
            .filter(|row| row.table.starts_with(".inner_id."))
            .map(|row| row.table),
    );
    tables.sort_unstable();
    tables.dedup();
    Ok(tables)
}

/// Create or replace strict row policies on every tenant-scoped telemetry
/// table. Existing permissive policies are altered in place during upgrades.
pub async fn apply_row_policies(client: &Client, read_user: &str) -> anyhow::Result<()> {
    validate_clickhouse_identifier(read_user)?;
    let tables = tenant_policy_tables(client).await?;
    tracing::info!(
        read_user,
        "applying row-level security policies ({} tables)",
        tables.len()
    );
    let mut refused = None;
    for table in &tables {
        for alter in [false, true] {
            let sql = row_policy_sql(table, read_user, alter)?;
            match crate::clickhouse_ddl::execute(client, &sql).await {
                // One replica can refuse a policy that the others accept. Go on,
                // so that the others get every policy. A timeout would repeat
                // for each table.
                Err(error)
                    if crate::clickhouse_ddl::replicated()
                        && crate::clickhouse_client::error_code(&error)
                            .is_some_and(|code| code != TIMEOUT_EXCEEDED) =>
                {
                    refused.get_or_insert(error);
                }
                result => result?,
            }
        }
    }
    refused.map_or(Ok(()), |error| Err(error.into()))
}

/// Value of `additional_table_filters` that limits every tenant table to the
/// tenant of the query. `tables` adds to the fixed ones.
pub(crate) fn tenant_table_filters(tables: &BTreeSet<String>) -> String {
    let names: BTreeSet<&str> = ROW_POLICY_TABLES
        .iter()
        .copied()
        .chain(tables.iter().map(String::as_str))
        // The names come from ClickHouse. One with a quote would end the text.
        // Startup stops for such a name, because it cannot be protected.
        .filter(|table| quote_table_identifier(table).is_ok())
        .collect();
    let rule = TENANT_RULE.replace('\'', "\\'");
    let filters: Vec<_> = names
        .iter()
        .map(|table| format!("'observability.{table}':'{rule}'"))
        .collect();
    format!("{{{}}}", filters.join(","))
}

/// Set up both protections for tenant reads at startup: the filter that Rush
/// sends with each query, and the row policies on the server.
///
/// The filter must work, or startup stops. Without replication, the policies
/// must be correct too. On replicated ClickHouse, Rush also starts if a replica
/// lacks policies: the filter holds there, and `replica_guard` reports and
/// repairs the replica. False means that the policies are not verified.
pub async fn enforce_row_policies(
    admin: &Client,
    read: &Client,
    read_user: &str,
) -> anyhow::Result<bool> {
    let applied = apply_row_policies(admin, read_user).await;
    if !crate::clickhouse_ddl::replicated() {
        applied?;
        verify_tenant_filter(admin, read, read_user).await?;
        verify_row_policies(admin, read, read_user).await?;
        return Ok(true);
    }
    verify_tenant_filter(admin, read, read_user).await?;
    let verified = match applied {
        Ok(()) => verify_row_policies(admin, read, read_user).await,
        error => error,
    };
    if let Err(error) = &verified {
        tracing::error!(
            %error,
            "tenant row policies are not verified on every ClickHouse replica; tenant reads are \
             limited by the filter in each query"
        );
    }
    Ok(verified.is_ok())
}

/// Verify that ClickHouse applies the filter that [`crate::tenant_query`] sends.
async fn verify_tenant_filter(
    admin: &Client,
    read: &Client,
    read_user: &str,
) -> anyhow::Result<()> {
    let tables = tenant_policy_tables(admin).await?;
    super::add_tenant_tables(&tables);

    // No policy limits `system.one`, so only the filter can hide its row.
    let unfiltered = |client: &Client| {
        client
            .query("SELECT count() FROM system.one")
            .with_setting("additional_table_filters", "{'system.one':'dummy = 1'}")
            .fetch_one::<u64>()
    };
    let rows = match unfiltered(read).await {
        Err(error) if crate::replica_guard::lacks_read_user(admin, read_user, &error).await => {
            unfiltered(admin).await
        }
        result => result,
    };
    anyhow::ensure!(
        rows.context("the tenant filter could not be verified")? == 0,
        "ClickHouse does not apply additional_table_filters, which limits tenant reads"
    );

    // The admin user has no policy either, so a table with rows proves that the
    // filter names it correctly.
    for table in &tables {
        let table_identifier = quote_table_identifier(table)?;
        let sql = format!(
            "SELECT count() FROM (SELECT 1 FROM observability.{table_identifier} \
             WHERE tenant_id != getSetting('rush_tenant_id') LIMIT 1)"
        );
        let leaked = match crate::tenant_query(admin, &sql, POLICY_PROBE_TENANT)
            .fetch_one::<u64>()
            .await
        {
            Err(error) if crate::replica_guard::lacks_tables(&error) => continue,
            result => result?,
        };
        anyhow::ensure!(
            leaked == 0,
            "the tenant filter does not limit observability.{table}"
        );
    }
    Ok(())
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct ShowPolicyRow {
    statement: String,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct IsolationProbeRow {
    leaked: u64,
}

/// Whether a policy limits rows to the tenant setting and rejects an empty one.
pub(crate) fn is_strict_policy(filter: &str) -> bool {
    filter.contains("tenant_id = getSetting('rush_tenant_id')")
        && filter.contains("notEmpty(getSetting('rush_tenant_id'))")
        && !filter.contains("getSetting('rush_tenant_id') = ''")
}

/// Verify policy definition and behavior through the SELECT-only application
/// principal. This checks more than custom-setting support: every expected
/// table must have the strict policy, target the read user, and suppress rows
/// whose tenant differs from the per-query setting.
pub async fn verify_row_policies(
    admin: &Client,
    read: &Client,
    read_user: &str,
) -> anyhow::Result<()> {
    validate_clickhouse_identifier(read_user)?;
    let tables = tenant_policy_tables(admin).await?;
    for table in &tables {
        let table_identifier = quote_table_identifier(table)?;
        let show =
            format!("SHOW CREATE ROW POLICY tenant_isolation ON observability.{table_identifier}");
        let ddl = admin.query(&show).fetch_one::<ShowPolicyRow>().await?;
        if !is_strict_policy(&ddl.statement) || !ddl.statement.contains(read_user) {
            anyhow::bail!(
                "row policy on observability.{table} is missing, permissive, or targets the wrong user"
            );
        }

        let probe = format!(
            "SELECT count() AS leaked FROM observability.{table_identifier} \
             WHERE tenant_id != getSetting('rush_tenant_id')"
        );
        let row = read
            .query(&probe)
            .with_setting("rush_tenant_id", POLICY_PROBE_TENANT)
            .with_setting("max_execution_time", "10")
            .fetch_one::<IsolationProbeRow>()
            .await?;
        if row.leaked != 0 {
            anyhow::bail!("row policy leak detected on observability.{table}");
        }
    }
    Ok(())
}

/// Run all migrations against ClickHouse.
///
/// Connects **without** a default database so that `CREATE DATABASE` succeeds
/// even on a fresh instance. Every statement uses `IF NOT EXISTS` so this is
/// safe to call on every startup.
pub async fn run(
    url: &str,
    user: &str,
    password: &str,
    _config: &RushConfig,
) -> anyhow::Result<()> {
    let client = crate::clickhouse_client::connect(url)?
        .with_validation(false)
        .with_user(user)
        .with_password(password);

    let replicated = crate::clickhouse_ddl::init_from_env()?;
    crate::replica_guard::preflight(&client, replicated).await?;
    if replicated {
        crate::replica_guard::create_databases(&client).await?;
    }

    tracing::info!(
        replicated,
        "running clickhouse migrations ({} statements)",
        MIGRATIONS.len()
    );

    for (i, sql) in MIGRATIONS.iter().enumerate() {
        let preview: String = sql.chars().take(80).collect();
        tracing::debug!("migration {}/{}: {}...", i + 1, MIGRATIONS.len(), preview);
        crate::clickhouse_ddl::execute(&client, sql)
            .await
            .map_err(|e| {
                tracing::error!("migration {}/{} failed: {e}", i + 1, MIGRATIONS.len());
                e
            })?;
    }

    ensure_log_block_columns(&client).await?;

    // Audit log table. Built separately from the static MIGRATIONS list because
    // its TTL is env-driven (RUSH_AUDIT_RETENTION_DAYS) and must be format!ed in.
    if let Err(e) = create_audit_table(&client.clone().with_database("observability")).await {
        tracing::error!("audit_events migration failed: {e}");
        return Err(e);
    }

    tracing::info!("clickhouse migrations complete");

    // One-time backfill of the metric rollups from pre-existing raw data. The MVs only
    // capture rows inserted AFTER they exist, so historical windows would be empty
    // without this. Guarded to run only when a rollup table is empty, so re-running
    // migrations on a populated DB is a no-op.
    if let Err(e) = backfill_rollups(&client).await {
        // Non-fatal: an empty rollup just means coarse-window reads fall back to raw
        // (source selection always treats an empty/short rollup window conservatively).
        tracing::warn!("metric rollup backfill failed (non-fatal): {e}");
    }

    Ok(())
}

/// Create the append-only, hash-chained audit log table.
///
/// `observability.audit_events` is an **immutable** `MergeTree` (NOT
/// ReplacingMergeTree) — rows are never updated or merged-away by key, so the
/// hash chains stay intact. The existing `seq` sort key is preserved; writer
/// identity is checked with `chain_id`. The table is partitioned monthly.
/// Retention is its own long TTL (default 730 days,
/// overridable via `RUSH_AUDIT_RETENTION_DAYS`) and is deliberately exempt from
/// the per-tenant retention enforcer (see `retention_enforcer.rs`).
pub(crate) async fn create_audit_table(client: &Client) -> anyhow::Result<()> {
    let retention_days: u64 = std::env::var("RUSH_AUDIT_RETENTION_DAYS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(730);

    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS audit_events (
  id String,
  seq UInt64,
  chain_id String DEFAULT '',
  timestamp DateTime64(9),
  tenant_id String DEFAULT '_audit',
  actor_id String, actor_name String, actor_type String,
  action String,
  resource_type String, resource_id String,
  outcome String,
  ip_address String, user_agent String, request_id String,
  changes String DEFAULT '',
  description String DEFAULT '',
  metadata String DEFAULT '',
  key_id String DEFAULT '',
  segment_id String DEFAULT '',
  prev_hash String DEFAULT '', hash String DEFAULT ''
) ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY seq
TTL toDateTime(timestamp) + INTERVAL {retention_days} DAY
SETTINGS index_granularity = 8192"
    );

    tracing::info!(retention_days, "creating audit_events table");
    crate::clickhouse_ddl::execute(client, &ddl).await?;
    // Additive migration for QAPI-SEC-11. Empty identifiers preserve the
    // canonical format and verification behavior of pre-rotation rows.
    crate::clickhouse_ddl::execute(
        client,
        "ALTER TABLE audit_events ADD COLUMN IF NOT EXISTS key_id String DEFAULT '' AFTER metadata",
    )
    .await?;
    crate::clickhouse_ddl::execute(client, "ALTER TABLE audit_events ADD COLUMN IF NOT EXISTS segment_id String DEFAULT '' AFTER key_id").await?;
    Ok(())
}

/// Upgrade an existing audit table when its writer starts. The caller records
/// the schema change as soon as the upgraded audit logger is available.
pub(crate) async fn upgrade_audit_writer_chains(client: &Client) -> anyhow::Result<bool> {
    let present = client
        .query("SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'audit_events' AND name = 'chain_id'")
        .fetch_one::<u64>()
        .await?;
    if present != 0 {
        return Ok(false);
    }
    // Empty chain_id preserves the old global chain and its signed bytes.
    crate::clickhouse_ddl::execute(
        client,
        "ALTER TABLE audit_events ADD COLUMN IF NOT EXISTS chain_id String DEFAULT '' AFTER seq",
    )
    .await?;
    Ok(true)
}

/// Number of distinct (table, source, interval) rollup backfills.
const ROLLUP_BACKFILLS: &[(&str, &str, &str)] = &[
    // (target_table, source_raw_table, interval_expr)
    ("metrics_gauge_1m", "metrics_gauge", "1 MINUTE"),
    ("metrics_gauge_1h", "metrics_gauge", "1 HOUR"),
    ("metrics_sum_1m", "metrics_sum", "1 MINUTE"),
    ("metrics_sum_1h", "metrics_sum", "1 HOUR"),
];

/// One-time backfill of metric rollups from existing raw data.
///
/// MVs only see rows inserted after they are created, so without a backfill any query
/// over historical (pre-MV) windows would find the rollups empty. We populate each
/// rollup once from the full raw history via `INSERT ... SELECT ... GROUP BY`.
///
/// Idempotency / safety: each target is backfilled ONLY if it is currently empty. On a
/// DB that already has rollup data (from a previous boot or live MV ingestion) this is a
/// no-op, so the migration stays safe to re-run. The aggregate expressions are byte-for-
/// byte the same as the MV definitions, so backfilled buckets and MV-captured buckets are
/// the same AggregatingMergeTree states and merge cleanly.
///
/// NOTE: there is a benign double-count window: a row inserted into raw *after* the MV
/// is created but *before* the backfill SELECT runs is captured by both the MV and the
/// backfill. For count/avg this would double it. To avoid that we only backfill the
/// CLOSED past — strictly before the backfill start instant — and let the MV own
/// everything from that instant forward. We compute the cutover as the max bucket the
/// MV could already have produced is irrelevant; instead we bound the backfill to
/// `TimeUnix < <cutover>` where cutover = start-of-current-minute/hour, and rely on the
/// emptiness guard so we never backfill a table the MV has already started filling.
async fn backfill_rollups(client: &Client) -> anyhow::Result<()> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct CountRow {
        c: u64,
    }

    for (target, source, interval) in ROLLUP_BACKFILLS {
        // Emptiness guard: skip if the rollup already has any data.
        let count_sql = format!("SELECT count() AS c FROM observability.{target}");
        let existing = client
            .query(&count_sql)
            .fetch_one::<CountRow>()
            .await
            .map(|r| r.c)
            .unwrap_or(0);
        if existing > 0 {
            tracing::info!("rollup {target} already has {existing} rows, skipping backfill");
            continue;
        }

        // Build the State-producing SELECT. For sums we omit avg (rate uses raw only);
        // for gauges we include avg. Cutover bound: only backfill buckets that have fully
        // closed (strictly before the current interval start) so the live MV — which
        // starts capturing the moment it exists — owns the in-progress bucket and there
        // is no overlap/double-count between backfill and MV.
        let is_gauge = source.contains("gauge");
        let cutover = if interval.contains("MINUTE") {
            "toStartOfMinute(now64(9))"
        } else {
            "toStartOfHour(now64(9))"
        };

        let avg_col = if is_gauge {
            "avgState(Value) AS avg_state,\n    "
        } else {
            ""
        };
        // Column order MUST match the target table definition exactly.
        let select_cols = if is_gauge {
            format!(
                "anyLastState(MetricDescription) AS MetricDescription,\n    \
                 anyLastState(MetricUnit) AS MetricUnit,\n    \
                 {avg_col}minState(Value) AS min_state,\n    \
                 maxState(Value) AS max_state,\n    \
                 argMaxState(Value, TimeUnix) AS last_state,\n    \
                 countState() AS cnt_state"
            )
        } else {
            "anyLastState(MetricDescription) AS MetricDescription,\n    \
             anyLastState(MetricUnit) AS MetricUnit,\n    \
             argMaxState(Value, TimeUnix) AS last_state,\n    \
             minState(Value) AS min_state,\n    \
             maxState(Value) AS max_state,\n    \
             countState() AS cnt_state"
                .to_string()
        };

        let insert_sql = format!(
            "INSERT INTO observability.{target} \
             SELECT tenant_id, ServiceName, MetricName, Attributes, \
             toStartOfInterval(TimeUnix, INTERVAL {interval}) AS bucket, \
             {select_cols} \
             FROM observability.{source} \
             WHERE TimeUnix < {cutover} \
             GROUP BY tenant_id, ServiceName, MetricName, Attributes, bucket"
        );

        tracing::info!("backfilling rollup {target} from {source} (interval {interval})");
        client
            .query(&insert_sql)
            .with_setting("max_execution_time", "600")
            .execute()
            .await?;
        tracing::info!("rollup {target} backfill complete");
    }

    Ok(())
}

/// Spawn background maintenance tasks (retention TTLs, storage policies).
/// These run asynchronously so the API starts serving immediately.
pub fn spawn_maintenance(
    url: &str,
    user: &str,
    password: &str,
    config: RushConfig,
) -> anyhow::Result<()> {
    let client = crate::clickhouse_client::connect(url)?
        .with_validation(false)
        .with_user(user)
        .with_password(password);
    tokio::spawn(async move {
        if let Err(e) = apply_retention_ttl(&client, &config).await {
            tracing::error!("background retention TTL application failed: {e}");
        }
        apply_storage_policy(&client, &config).await;
        apply_log_schema_optimizations(&client).await;
        apply_log_service_projection(&client).await;
        apply_skip_indexes(&client).await;
        apply_log_attr_index_granularity(&client).await;
        tracing::info!("background maintenance tasks complete");
    });
    Ok(())
}

struct LogColumnOptimization {
    name: &'static str,
    expected_type: &'static str,
    expected_expression_fragment: Option<&'static str>,
    definition: &'static str,
}

// Keep existing tables aligned with the definitions selected by the schema
// benchmark. Repeated metadata uses LowCardinality. Pod names stay plain String
// because 200,000 distinct values made LowCardinality nearly five times slower.
// Keep this list in sync with the fresh logs schema above.
const LOG_COLUMN_OPTIMIZATIONS: &[LogColumnOptimization] = &[
    LogColumnOptimization {
        name: "ResourceSchemaUrl",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: None,
        definition: "LowCardinality(String) CODEC(ZSTD(1))",
    },
    LogColumnOptimization {
        name: "ScopeSchemaUrl",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: None,
        definition: "LowCardinality(String) CODEC(ZSTD(1))",
    },
    LogColumnOptimization {
        name: "ScopeName",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: None,
        definition: "LowCardinality(String) CODEC(ZSTD(1))",
    },
    LogColumnOptimization {
        name: "ScopeVersion",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: None,
        definition: "LowCardinality(String) CODEC(ZSTD(1))",
    },
    LogColumnOptimization {
        name: "mat_k8s_namespace",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: Some("k8s.namespace.name"),
        definition: "LowCardinality(String) MATERIALIZED ResourceAttributes['k8s.namespace.name']",
    },
    LogColumnOptimization {
        name: "mat_k8s_pod",
        expected_type: "String",
        expected_expression_fragment: Some("k8s.pod.name"),
        definition: "String MATERIALIZED ResourceAttributes['k8s.pod.name']",
    },
    LogColumnOptimization {
        name: "mat_k8s_container",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: Some("k8s.container.name"),
        definition: "LowCardinality(String) MATERIALIZED ResourceAttributes['k8s.container.name']",
    },
    LogColumnOptimization {
        name: "mat_k8s_deployment",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: Some("k8s.deployment.name"),
        definition: "LowCardinality(String) MATERIALIZED ResourceAttributes['k8s.deployment.name']",
    },
    LogColumnOptimization {
        name: "mat_environment",
        expected_type: "LowCardinality(String)",
        expected_expression_fragment: Some("deployment.environment.name"),
        definition: "LowCardinality(String) MATERIALIZED coalesce(nullIf(ResourceAttributes['deployment.environment.name'], ''), ResourceAttributes['deployment.environment'])",
    },
];

/// Bring existing logs tables up to the storage-efficient column definitions
/// used by fresh installs. ALTERs run only when system.columns shows a mismatch;
/// conversion is non-blocking maintenance so API startup is never held hostage by
/// a large historical table. The environment expression affects new parts. Reads
/// retain a map fallback for older parts, avoiding an automatic full-table rewrite.
async fn apply_log_schema_optimizations(client: &Client) {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct ColumnDefinitionRow {
        type_name: String,
        default_expression: String,
    }

    let mut modifications = Vec::new();
    let mut changed_columns = Vec::new();

    for optimization in LOG_COLUMN_OPTIMIZATIONS {
        let inspect_sql = format!(
            "SELECT type AS type_name, default_expression \
             FROM system.columns \
             WHERE database = 'observability' AND table = 'logs' \
               AND name = '{}' LIMIT 1",
            optimization.name
        );
        let current = match client
            .query(&inspect_sql)
            .fetch_optional::<ColumnDefinitionRow>()
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => {
                tracing::warn!(column = optimization.name, "logs column is missing");
                continue;
            }
            Err(e) => {
                tracing::warn!(column = optimization.name, error = %e, "could not inspect logs column");
                continue;
            }
        };

        let type_matches = current.type_name == optimization.expected_type;
        let expression_matches = optimization
            .expected_expression_fragment
            .is_none_or(|fragment| current.default_expression.contains(fragment));
        if type_matches && expression_matches {
            continue;
        }

        tracing::debug!(
            column = optimization.name,
            old_type = current.type_name,
            "logs column needs optimization"
        );
        modifications.push(format!(
            "MODIFY COLUMN `{}` {}",
            optimization.name, optimization.definition
        ));
        changed_columns.push(optimization.name);
    }

    if modifications.is_empty() {
        return;
    }

    // One ALTER creates at most one mutation pass over historical parts. Issuing
    // one ALTER per column would make a large logs table do the same I/O repeatedly.
    let alter_sql = format!(
        "ALTER TABLE observability.logs {}",
        modifications.join(", ")
    );
    tracing::info!(
        columns = changed_columns.join(","),
        "optimizing logs columns"
    );
    if let Err(e) = crate::clickhouse_ddl::execute(client, &alter_sql).await {
        tracing::warn!(
            columns = changed_columns.join(","),
            error = %e,
            "could not optimize logs columns"
        );
    }
}

/// Add the compact service-first projection measured by
/// `perf/log-service-projection-benchmark.sh`. It stores only the tenant,
/// service, timestamp, and base-row offset, adding about 5% in the 10-million-row
/// test while reducing service count and histogram p95 by 57-71%.
async fn apply_log_service_projection(client: &Client) {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct ProjectionStateRow {
        definition_count: u64,
        parent_parts: u64,
        projected_parts: u64,
    }

    let inspect_sql = format!(
        "SELECT \
           (SELECT count() FROM system.projections \
            WHERE database = 'observability' AND table = 'logs' \
              AND name = '{LOG_SERVICE_PROJECTION_NAME}') AS definition_count, \
           (SELECT count() FROM system.parts \
            WHERE active AND rows > 0 AND database = 'observability' AND table = 'logs') AS parent_parts, \
           (SELECT uniqExact(parent_name) FROM system.projection_parts \
            WHERE active AND database = 'observability' AND table = 'logs' \
              AND name = '{LOG_SERVICE_PROJECTION_NAME}') AS projected_parts"
    );
    let state = match client
        .query(&inspect_sql)
        .fetch_one::<ProjectionStateRow>()
        .await
    {
        Ok(row) => row,
        Err(e) => {
            tracing::warn!(error = %e, "could not inspect logs service projection");
            return;
        }
    };

    if state.definition_count == 0 {
        tracing::info!(
            projection = LOG_SERVICE_PROJECTION_NAME,
            "creating lightweight logs service projection"
        );
        if let Err(e) = crate::clickhouse_ddl::execute(client, LOG_SERVICE_PROJECTION_DDL).await {
            tracing::warn!(
                projection = LOG_SERVICE_PROJECTION_NAME,
                error = %e,
                "failed to create logs service projection"
            );
            return;
        }
    }

    if state.parent_parts == state.projected_parts {
        return;
    }

    // Existing parts need a one-time mutation. Wait inside this background
    // maintenance task so a failed materialization is retried on the next start.
    let materialize = format!(
        "ALTER TABLE observability.logs MATERIALIZE PROJECTION {LOG_SERVICE_PROJECTION_NAME} \
         SETTINGS mutations_sync = 1"
    );
    if let Err(e) = crate::clickhouse_ddl::execute(client, &materialize).await {
        tracing::warn!(
            projection = LOG_SERVICE_PROJECTION_NAME,
            error = %e,
            "failed to materialize logs service projection"
        );
    }
}

/// Maintain the free-text search skip indexes on spans and logs. Idempotent
/// and version-aware.
///
/// On ClickHouse 26.2+ the search index is a native `text` (inverted) index: exact
/// token→row postings that don't saturate as the vocabulary grows (the spans
/// search blob has ~97k distinct 4-grams per granule, which over-saturated the old
/// 65536-bit ngrambf filter). Below 26.2, `text` indexes don't exist, so we fall back
/// to an `ngrambf_v1` index on the same expression. The `ngrams(4)` tokenizer (and the
/// 4-gram bloom filter) both preserve substring `LIKE '%term%'` pruning.
///
/// CRITICAL: this is **create-before-drop**. We create/verify the desired index FIRST,
/// and only drop superseded indexes once the desired one exists. A drop-then-create
/// order would, on a version where the create fails, leave the table with NO search
/// index — turning every free-text query into a full scan.
async fn index_exists(client: &Client, table: &str, name: &str) -> bool {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct IndexRow {
        count: u64,
    }
    let sql = format!(
        "SELECT count() as count FROM system.data_skipping_indices \
         WHERE database = 'observability' AND table = '{table}' AND name = '{name}'"
    );
    client
        .query(&sql)
        .fetch_one::<IndexRow>()
        .await
        .map(|r| r.count > 0)
        .unwrap_or(false)
}

/// The logs attribute-map bloom filters at granularity 4 (granularity 1 cost
/// about 7% of ClickHouse insert CPU). Versioned names let an upgrade create
/// and materialize the new index before dropping the granularity-1 one, so
/// attribute lookups keep their pruning throughout.
struct LogAttrIndex {
    legacy: &'static str,
    name: &'static str,
    ddl: &'static str,
}

const LOG_ATTR_INDEXES: [LogAttrIndex; 4] = [
    LogAttrIndex {
        legacy: "idx_res_attr_key",
        name: "idx_res_attr_key_g4",
        ddl: "ALTER TABLE observability.logs ADD INDEX IF NOT EXISTS \
              idx_res_attr_key_g4 mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 4",
    },
    LogAttrIndex {
        legacy: "idx_res_attr_value",
        name: "idx_res_attr_value_g4",
        ddl: "ALTER TABLE observability.logs ADD INDEX IF NOT EXISTS \
              idx_res_attr_value_g4 mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 4",
    },
    LogAttrIndex {
        legacy: "idx_log_attr_key",
        name: "idx_log_attr_key_g4",
        ddl: "ALTER TABLE observability.logs ADD INDEX IF NOT EXISTS \
              idx_log_attr_key_g4 mapKeys(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 4",
    },
    LogAttrIndex {
        legacy: "idx_log_attr_value",
        name: "idx_log_attr_value_g4",
        ddl: "ALTER TABLE observability.logs ADD INDEX IF NOT EXISTS \
              idx_log_attr_value_g4 mapValues(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 4",
    },
];

/// Create-before-drop upgrade of the logs map bloom filters to granularity 4.
/// A legacy index is dropped only after its replacement is materialized.
async fn apply_log_attr_index_granularity(client: &Client) {
    for index in &LOG_ATTR_INDEXES {
        if !index_exists(client, "logs", index.legacy).await {
            continue; // fresh install, or already upgraded
        }
        if let Err(e) = crate::clickhouse_ddl::execute(client, index.ddl).await {
            tracing::warn!(index = index.name, error = %e, "failed to add logs attribute index; keeping the old one");
            continue;
        }
        let materialize = format!(
            "ALTER TABLE observability.logs MATERIALIZE INDEX {} SETTINGS mutations_sync = 2",
            index.name
        );
        if let Err(e) = crate::clickhouse_ddl::execute(client, &materialize).await {
            tracing::warn!(index = index.name, error = %e, "failed to materialize logs attribute index; keeping the old one");
            continue;
        }
        tracing::info!(
            index = index.legacy,
            replacement = index.name,
            "dropping granularity-1 logs attribute index"
        );
        let drop_ddl = format!(
            "ALTER TABLE observability.logs DROP INDEX IF EXISTS {}",
            index.legacy
        );
        if let Err(e) = crate::clickhouse_ddl::execute(client, &drop_ddl).await {
            tracing::warn!(index = index.legacy, error = %e, "failed to drop granularity-1 logs attribute index");
        }
    }
}

async fn apply_skip_indexes(client: &Client) {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct VerRow {
        v: String,
    }

    // Full type string of an existing skip index (e.g. `text(tokenizer = ngrams(4))`),
    // used to detect a stale definition that needs rebuilding.
    async fn index_type_full(client: &Client, table: &str, name: &str) -> Option<String> {
        let sql = format!(
            "SELECT type_full AS v FROM system.data_skipping_indices \
             WHERE database = 'observability' AND table = '{table}' AND name = '{name}' LIMIT 1"
        );
        client
            .query(&sql)
            .fetch_one::<VerRow>()
            .await
            .ok()
            .map(|r| r.v)
    }

    // Native `text` indexes are GA in 26.2+. Be conservative on parse failure.
    let text_supported = match client
        .query("SELECT version() AS v")
        .fetch_one::<VerRow>()
        .await
    {
        Ok(r) => {
            let mut parts = r.v.split('.');
            let major: u32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let minor: u32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            major > 26 || (major == 26 && minor >= 2)
        }
        Err(_) => false,
    };
    tracing::info!(text_supported, "selecting search index strategy");
    let ngram_wanted = match ngram_index_switch(std::env::var(NGRAM_INDEX_ENV).ok().as_deref()) {
        Some(on) => on,
        None => {
            tracing::warn!("{NGRAM_INDEX_ENV} must be on or off; keeping the substring index");
            true
        }
    };
    if !ngram_wanted && !text_supported {
        tracing::warn!(
            "{NGRAM_INDEX_ENV}=off is ignored below ClickHouse 26.2: the n-gram index is the only logs body index there"
        );
    }

    // Per table: the desired index for each strategy, and what to drop on each path.
    // (table, text_name, text_ddl, ngram_name, ngram_ddl, drop_on_text, drop_on_ngram)
    struct Plan {
        table: &'static str,
        text_name: &'static str,
        text_ddl: &'static str,
        ngram_name: &'static str,
        ngram_ddl: &'static str,
        drop_on_text: &'static [&'static str],
        drop_on_ngram: &'static [&'static str],
        legacy_ngram_names: &'static [&'static str],
    }
    let plans = [
        // NOTE: spans have NO full-text search index. The attribute-blob text index cost
        // ~66% of span storage for a path used ~2.5% of the time; spans free-text search
        // now matches span_name/service_name (cheap LowCardinality columns) in
        // query_builder, and trace/span-id lookups use bloom filters. Any pre-existing
        // spans search index is dropped below so deployments converge. Only logs keep a
        // full-text index (message search is a core logs feature).
        Plan {
            table: "logs",
            text_name: "idx_body_text",
            text_ddl: "ALTER TABLE observability.logs ADD INDEX IF NOT EXISTS \
                idx_body_text lower(Body) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1",
            ngram_name: LOG_BODY_NGRAM_INDEX_NAME,
            ngram_ddl: LOG_BODY_NGRAM_INDEX_DDL,
            // On the text path we keep BOTH indexes on lower(Body): the `text` token
            // index for whole-word search AND the ngrambf_v1 substring index for
            // partial-word wildcards (LIKE '%...%'), which the token index cannot serve.
            // Granularity 4 kept the same 19 ms rare-search p95 as granularity 1 while
            // reducing index storage by 87%, so it covers the whole retained table.
            // Drop only the legacy `idx_body` tokenbf at this stage.
            drop_on_text: &["idx_body"],
            // On the ngram-only path, keep the old ngram until its replacement has been
            // created and materialized. Drop only the unsupported text index here.
            drop_on_ngram: &["idx_body_text"],
            legacy_ngram_names: LEGACY_LOG_BODY_NGRAM_INDEXES,
        },
    ];

    for p in &plans {
        let mut wanted_index_materialized_now = false;
        let (want_name, want_ddl, drops): (&str, &str, &[&str]) = if text_supported {
            (p.text_name, p.text_ddl, p.drop_on_text)
        } else {
            (p.ngram_name, p.ngram_ddl, p.drop_on_ngram)
        };

        // 0. Self-heal a stale text index. If idx_body_text exists but with an outdated
        // definition (the old `ngrams(4)` tokenizer — ~9× the data in storage and
        // net-negative for common terms — or a coarse granularity that only pruned at
        // part level), drop it so the create step below rebuilds it with the current
        // `splitByNonAlpha` DDL. This briefly leaves lower(Body) without a text index,
        // which is unavoidable (a column may carry only ONE text index, so we cannot
        // create-before-drop) and acceptable during a migration: free-text queries stay
        // correct, just unaccelerated, until MATERIALIZE finishes in the background.
        if text_supported && index_exists(client, p.table, want_name).await {
            if let Some(tf) = index_type_full(client, p.table, want_name).await {
                if !tf.contains("splitByNonAlpha") {
                    tracing::info!(table = p.table, index = want_name, current = %tf,
                        "rebuilding stale search index with current tokenizer");
                    let drop_ddl = format!(
                        "ALTER TABLE observability.{} DROP INDEX IF EXISTS {}",
                        p.table, want_name
                    );
                    if let Err(e) = crate::clickhouse_ddl::execute(client, &drop_ddl).await {
                        tracing::warn!(table = p.table, index = want_name, error = %e,
                            "failed to drop stale search index — leaving it in place");
                    }
                }
            }
        }

        // 1. Ensure the desired index exists (create + materialize) BEFORE dropping anything.
        if !index_exists(client, p.table, want_name).await {
            tracing::info!(table = p.table, index = want_name, "creating search index");
            if let Err(e) = crate::clickhouse_ddl::execute(client, want_ddl).await {
                tracing::warn!(table = p.table, index = want_name, error = %e,
                    "failed to create search index — leaving existing indexes intact");
                continue; // do NOT drop anything if we couldn't create the replacement
            }
            let materialize = format!(
                "ALTER TABLE observability.{} MATERIALIZE INDEX {} SETTINGS mutations_sync = 2",
                p.table, want_name
            );
            if let Err(e) = crate::clickhouse_ddl::execute(client, &materialize).await {
                tracing::warn!(table = p.table, index = want_name, error = %e, "failed to materialize search index");
                continue;
            }
            wanted_index_materialized_now = true;
        }

        // 2. Desired index is present — now it's safe to drop superseded ones.
        for name in drops {
            if *name == want_name {
                continue;
            }
            if index_exists(client, p.table, name).await {
                tracing::info!(
                    table = p.table,
                    index = name,
                    "dropping superseded search index"
                );
                let drop_ddl = format!(
                    "ALTER TABLE observability.{} DROP INDEX IF EXISTS {}",
                    p.table, name
                );
                if let Err(e) = crate::clickhouse_ddl::execute(client, &drop_ddl).await {
                    tracing::warn!(table = p.table, index = name, error = %e, "failed to drop superseded index");
                }
            }
        }

        // 3. On the text path, ALSO ensure the ngrambf_v1 substring index exists alongside
        //    the `text` token index. Partial-word wildcards (LIKE '%foo%') can't use the
        //    token index and otherwise force a full Body scan; the bloom n-gram index prunes
        //    granules for substrings >= 4 chars. At granularity 4 it measured about
        //    0.5 GiB per billion comparable rows, so it covers all retained data.
        //    On the non-text path the loop above already created the n-gram index as `want`.
        if text_supported && !ngram_wanted {
            for name in std::iter::once(p.ngram_name).chain(p.legacy_ngram_names.iter().copied()) {
                if index_exists(client, p.table, name).await {
                    tracing::info!(
                        table = p.table,
                        index = name,
                        "dropping substring index ({NGRAM_INDEX_ENV}=off)"
                    );
                    let drop_ddl = format!(
                        "ALTER TABLE observability.{} DROP INDEX IF EXISTS {}",
                        p.table, name
                    );
                    if let Err(e) = crate::clickhouse_ddl::execute(client, &drop_ddl).await {
                        tracing::warn!(table = p.table, index = name, error = %e, "failed to drop substring index");
                    }
                }
            }
            continue;
        }
        let mut ngram_ready = index_exists(client, p.table, p.ngram_name).await;
        let mut ngram_materialized_now = want_name == p.ngram_name && wanted_index_materialized_now;
        if text_supported && !ngram_ready {
            tracing::info!(
                table = p.table,
                index = p.ngram_name,
                "creating substring index"
            );
            if let Err(e) = crate::clickhouse_ddl::execute(client, p.ngram_ddl).await {
                tracing::warn!(table = p.table, index = p.ngram_name, error = %e, "failed to create substring index");
            } else {
                let materialize = format!(
                    "ALTER TABLE observability.{} MATERIALIZE INDEX {} SETTINGS mutations_sync = 2",
                    p.table, p.ngram_name
                );
                match crate::clickhouse_ddl::execute(client, &materialize).await {
                    Ok(()) => {
                        ngram_ready = true;
                        ngram_materialized_now = true;
                    }
                    Err(e) => {
                        tracing::warn!(table = p.table, index = p.ngram_name, error = %e, "failed to materialize substring index")
                    }
                }
            }
        }

        let mut legacy_ngram_names = Vec::new();
        for name in p.legacy_ngram_names {
            if index_exists(client, p.table, name).await {
                legacy_ngram_names.push(*name);
            }
        }

        // A prior process may have created the new definition but stopped before
        // materialization completed. Re-run the idempotent materialization before
        // removing the only known-good legacy index.
        if ngram_ready && !legacy_ngram_names.is_empty() && !ngram_materialized_now {
            let materialize = format!(
                "ALTER TABLE observability.{} MATERIALIZE INDEX {} SETTINGS mutations_sync = 2",
                p.table, p.ngram_name
            );
            if let Err(e) = crate::clickhouse_ddl::execute(client, &materialize).await {
                tracing::warn!(table = p.table, index = p.ngram_name, error = %e, "could not verify substring index materialization");
                ngram_ready = false;
            }
        }

        // The versioned granularity-4 index is query-compatible with the old name.
        // Remove granularity 1 only after the replacement is available, avoiding an
        // unindexed window for wildcard searches during upgrades.
        if ngram_ready {
            for name in legacy_ngram_names {
                tracing::info!(
                    table = p.table,
                    index = name,
                    "dropping superseded substring index"
                );
                let drop_ddl = format!(
                    "ALTER TABLE observability.{} DROP INDEX IF EXISTS {}",
                    p.table, name
                );
                if let Err(e) = crate::clickhouse_ddl::execute(client, &drop_ddl).await {
                    tracing::warn!(table = p.table, index = name, error = %e, "failed to drop superseded substring index");
                }
            }
        }
    }

    // Spans no longer carry a full-text search index. Drop any pre-existing spans search
    // indexes so existing deployments reclaim the storage (the text index was ~66% of the
    // spans table); fresh installs never create them.
    for name in [
        "idx_search_text",
        "idx_search_blob",
        "idx_attributes_ngram",
        "idx_event_attributes_ngram",
    ] {
        if index_exists(client, "spans", name).await {
            tracing::info!(index = name, "dropping obsolete spans full-text index");
            let drop_ddl = format!("ALTER TABLE observability.spans DROP INDEX IF EXISTS {name}");
            if let Err(e) = crate::clickhouse_ddl::execute(client, &drop_ddl).await {
                tracing::warn!(index = name, error = %e, "failed to drop obsolete spans search index");
            }
        }
    }
}

/// Check if a table's TTL expression already contains the desired interval,
/// returning true if the ALTER can be skipped.
async fn ttl_matches(client: &Client, table: &str, days: u32) -> bool {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct EngineRow {
        engine_full: String,
    }
    let sql = format!(
        "SELECT engine_full FROM system.tables WHERE database = 'observability' AND name = '{table}'"
    );
    match client.query(&sql).fetch_one::<EngineRow>().await {
        Ok(row) => {
            // The engine_full string contains something like "INTERVAL 30 DAY DELETE"
            let needle = format!("INTERVAL {days} DAY");
            row.engine_full.contains(&needle)
        }
        Err(_) => false,
    }
}

/// Adjust table-level TTLs based on config. Uses the effective (max) TTL so
/// that part-level drops don't remove data that has longer per-rule retention.
///
/// Skips tables whose TTL already matches the desired interval to avoid
/// blocking on redundant ALTER TABLE mutations at every boot.
async fn apply_retention_ttl(client: &Client, config: &RushConfig) -> anyhow::Result<()> {
    let days = config.retention.defaults.profiles_days.clamp(1, 3650);
    if !ttl_matches(client, "profile_samples", days).await {
        crate::clickhouse_ddl::execute(client, &format!("ALTER TABLE observability.profile_samples MODIFY TTL toDateTime(timestamp) + INTERVAL {days} DAY DELETE SETTINGS materialize_ttl_after_modify = 0")).await?;
    }
    apply_retention_ttls(
        client,
        config.effective_logs_ttl_days(),
        config.effective_metrics_ttl_days(),
        config.effective_traces_ttl_days(),
    )
    .await
}

/// Apply table-level retention TTLs from explicit per-signal day counts. Used at
/// boot from rush.toml and periodically by the retention enforcer from the
/// UI-editable global-retention store. `apm` covers traces (spans) and RUM.
///
/// Safety: each value is floored to 1 day so a stray 0 can never produce an
/// `INTERVAL 0 DAY` (delete-everything-now) TTL.
pub async fn apply_retention_ttls(
    client: &Client,
    logs_days: u32,
    metrics_days: u32,
    apm_days: u32,
) -> anyhow::Result<()> {
    let logs_days = logs_days.max(1);
    let metrics_days = metrics_days.max(1);
    let apm_days = apm_days.max(1);

    tracing::info!(
        "applying retention TTLs: metrics={metrics_days}d, apm={apm_days}d (incl. RUM events), logs={logs_days}d"
    );

    // Rollup retention: 1m rollups live at least as long as raw so any window servable
    // from raw is also servable from the 1m rollup; 1h rollups live longest so coarse
    // history survives even after raw + 1m have been dropped.
    let rollup_1m_days = metrics_days;
    let rollup_1h_days = metrics_days.saturating_mul(2).max(metrics_days);

    // (table, timestamp expression, days)
    let specs: &[(&str, &str, u32)] = &[
        ("metrics_gauge", "toDateTime(TimeUnix)", metrics_days),
        ("metrics_sum", "toDateTime(TimeUnix)", metrics_days),
        ("metrics_histogram", "toDateTime(TimeUnix)", metrics_days),
        (
            "metrics_exp_histogram",
            "toDateTime(TimeUnix)",
            metrics_days,
        ),
        ("metrics_summary", "toDateTime(TimeUnix)", metrics_days),
        // Rollups keyed on `bucket` (a DateTime64), not TimeUnix.
        ("metrics_gauge_1m", "toDateTime(bucket)", rollup_1m_days),
        ("metrics_sum_1m", "toDateTime(bucket)", rollup_1m_days),
        ("metrics_gauge_1h", "toDateTime(bucket)", rollup_1h_days),
        ("metrics_sum_1h", "toDateTime(bucket)", rollup_1h_days),
        ("spans", "toDateTime(timestamp)", apm_days),
        ("rum", "toDateTime(Timestamp)", apm_days),
        // rum_replay has its own setting; see apply_replay_retention_ttl.
        ("logs", "toDateTime(Timestamp)", logs_days),
    ];

    // spans_by_trace and services are materialized views with inner storage; the TTL
    // has to go on the generated `.inner_id.<uuid>` table. Same window as spans, so a
    // trace-id lookup never finds index rows for spans that already expired.
    let mut targets: Vec<(String, &str, u32)> = specs
        .iter()
        .map(|(table, ts_expr, days)| ((*table).to_string(), *ts_expr, *days))
        .collect();
    for (view, ts_expr) in [
        ("spans_by_trace", "toDateTime(timestamp)"),
        ("services", "toDateTime(last_seen)"),
        ("rum_sessions_mv", "toDateTime(event_day)"),
    ] {
        match mv_inner_table(client, view).await {
            Some(inner) => targets.push((inner, ts_expr, apm_days)),
            None => tracing::warn!("no inner table found for {view}; TTL not applied"),
        }
    }

    for (table, ts_expr, days) in &targets {
        let table = table.as_str();
        if ttl_matches(client, table, *days).await {
            tracing::debug!("TTL on {table} already {days}d, skipping");
            continue;
        }
        // materialize_ttl_after_modify=0: change only the table's TTL metadata, do
        // NOT rewrite existing parts. Re-materializing TTL on large parts spawns a
        // mutation that needs ~the whole part in memory (hits max_server_memory_usage,
        // fails, and locks the part against MOVE). The background TTL task still
        // moves/drops parts lazily on merges using the new rule.
        let sql = match retention_ttl_sql(table, ts_expr, *days) {
            Ok(sql) => sql,
            Err(e) => {
                tracing::warn!("failed to set TTL on {table}: {e}");
                continue;
            }
        };
        if let Err(e) = crate::clickhouse_ddl::execute(client, &sql).await {
            tracing::warn!("failed to set TTL on {table}: {e}");
        }
    }

    Ok(())
}

/// Replay chunks follow `rum_replay_retention_days`, not the APM retention.
pub async fn apply_replay_retention_ttl(client: &Client, days: u32) -> anyhow::Result<()> {
    let days = days.max(1);
    if ttl_matches(client, "rum_replay", days).await {
        return Ok(());
    }
    let sql = retention_ttl_sql("rum_replay", "toDateTime(chunk_ts)", days)?;
    crate::clickhouse_ddl::execute(client, &sql).await?;
    Ok(())
}

fn retention_ttl_sql(table: &str, ts_expr: &str, days: u32) -> anyhow::Result<String> {
    let table = quote_table_identifier(table)?;
    Ok(format!(
        "ALTER TABLE observability.{table} MODIFY TTL {ts_expr} + INTERVAL {days} DAY DELETE \
         SETTINGS materialize_ttl_after_modify = 0"
    ))
}

/// Inner storage table of a materialized view created without `TO` (Atomic database).
/// Its name comes from ClickHouse (a uuid), not from user input.
pub(crate) async fn mv_inner_table(client: &Client, view: &str) -> Option<String> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct InnerRow {
        inner_name: String,
    }
    let sql = format!(
        "SELECT concat('.inner_id.', toString(uuid)) AS inner_name FROM system.tables \
         WHERE database = 'observability' AND name = '{view}' AND engine = 'MaterializedView'"
    );
    client
        .query(&sql)
        .fetch_optional::<InnerRow>()
        .await
        .ok()
        .flatten()
        .map(|row| row.inner_name)
}

/// Apply the tiered storage policy and per-signal TTL MOVE rules.
///
/// Each signal type (metrics, traces, logs) can independently control when
/// parts are moved from the local (hot) volume to S3 (cold) via
/// `*_move_after_days` in `[storage.tiering]`.  Set to 0 to disable tiering
/// for that signal type — the table keeps the `tiered` policy but no TTL MOVE
/// rule is added, so data stays on the hot volume.
///
/// Non-fatal — if ClickHouse doesn't have the s3_disk registered yet (e.g.
/// first boot before MinIO is ready), we just log and continue.
async fn apply_storage_policy(client: &Client, config: &RushConfig) {
    if config.storage.s3.is_none() {
        tracing::debug!("no S3 config, skipping storage policy");
        return;
    }

    let tiering = &config.storage.tiering;

    // (table, timestamp_expr, move_after_days)
    let specs: &[(&str, &str, u32)] = &[
        // Metrics
        (
            "metrics_gauge",
            "toDateTime(TimeUnix)",
            tiering.metrics_move_after_days,
        ),
        (
            "metrics_sum",
            "toDateTime(TimeUnix)",
            tiering.metrics_move_after_days,
        ),
        (
            "metrics_histogram",
            "toDateTime(TimeUnix)",
            tiering.metrics_move_after_days,
        ),
        (
            "metrics_exp_histogram",
            "toDateTime(TimeUnix)",
            tiering.metrics_move_after_days,
        ),
        (
            "metrics_summary",
            "toDateTime(TimeUnix)",
            tiering.metrics_move_after_days,
        ),
        // Traces / spans
        (
            "spans",
            "toDateTime(timestamp)",
            tiering.traces_move_after_days,
        ),
        // Logs
        (
            "logs",
            "toDateTime(Timestamp)",
            tiering.logs_move_after_days,
        ),
    ];

    for (table, ts_expr, move_days) in specs {
        // Always assign the tiered policy so the cold volume is available
        let policy_sql =
            format!("ALTER TABLE observability.{table} MODIFY SETTING storage_policy = 'tiered'");
        if let Err(e) = crate::clickhouse_ddl::execute(client, &policy_sql).await {
            tracing::warn!("could not set tiered storage on {table} (non-fatal): {e}");
            continue; // no point setting TTL MOVE if the policy didn't apply
        }

        if *move_days == 0 {
            tracing::info!("tiering disabled for {table} (move_after_days=0)");
            continue;
        }

        // Add TTL MOVE rule: parts older than N days move to the cold (S3) volume
        // We use MODIFY TTL which replaces any existing TTL expression, so we must
        // include the existing DELETE TTL alongside the new MOVE TTL.
        let delete_days = match *table {
            t if t.starts_with("metrics_") => config.effective_metrics_ttl_days(),
            "spans" => config.effective_traces_ttl_days(),
            "logs" => config.effective_logs_ttl_days(),
            _ => 30,
        };
        // materialize_ttl_after_modify=0: set the move/delete TTL as metadata only.
        // Re-materializing on large existing parts spawns a per-part mutation that
        // exceeds max_server_memory_usage and locks the part against MOVE; the
        // background mover relocates parts to the cold volume lazily instead.
        let sql = format!(
            "ALTER TABLE observability.{table} MODIFY TTL \
             {ts_expr} + INTERVAL {move_days} DAY TO VOLUME 'cold', \
             {ts_expr} + INTERVAL {delete_days} DAY DELETE \
             SETTINGS materialize_ttl_after_modify = 0"
        );
        if let Err(e) = crate::clickhouse_ddl::execute(client, &sql).await {
            tracing::warn!("could not set TTL MOVE on {table} (non-fatal): {e}");
        }
    }

    tracing::info!(
        "tiered storage policy applied (metrics={}d, traces={}d, logs={}d)",
        tiering.metrics_move_after_days,
        tiering.traces_move_after_days,
        tiering.logs_move_after_days,
    );
}

#[cfg(test)]
mod row_policy_tests {
    use super::*;

    #[test]
    fn log_column_upgrades_match_the_fresh_install_schema() {
        let fresh_schema = MIGRATIONS
            .iter()
            .find(|sql| sql.starts_with("CREATE TABLE IF NOT EXISTS observability.logs"))
            .expect("logs CREATE TABLE migration");

        for name in [
            "ResourceSchemaUrl",
            "ScopeSchemaUrl",
            "ScopeName",
            "ScopeVersion",
            "mat_k8s_namespace",
            "mat_k8s_container",
            "mat_k8s_deployment",
            "mat_environment",
        ] {
            let column = LOG_COLUMN_OPTIMIZATIONS
                .iter()
                .find(|column| column.name == name)
                .unwrap_or_else(|| panic!("missing logs optimization for {name}"));
            assert_eq!(column.expected_type, "LowCardinality(String)");
            assert!(column.definition.contains("LowCardinality(String)"));
            assert!(
                fresh_schema.contains(&format!("`{}` {}", column.name, column.expected_type)),
                "fresh logs schema does not match the {name} upgrade"
            );
        }

        let environment = LOG_COLUMN_OPTIMIZATIONS
            .iter()
            .find(|column| column.name == "mat_environment")
            .expect("mat_environment optimization");
        assert!(
            environment
                .definition
                .contains("deployment.environment.name")
        );
        assert!(environment.definition.contains("deployment.environment']"));

        let pod = LOG_COLUMN_OPTIMIZATIONS
            .iter()
            .find(|column| column.name == "mat_k8s_pod")
            .expect("mat_k8s_pod optimization");
        assert_eq!(pod.expected_type, "String");
        assert!(pod.definition.starts_with("String MATERIALIZED"));
        assert!(fresh_schema.contains("`mat_k8s_pod` String MATERIALIZED"));
    }

    #[test]
    fn log_block_columns_are_altered_only_when_a_setting_is_missing() {
        let fresh_schema = MIGRATIONS
            .iter()
            .find(|sql| sql.starts_with("CREATE TABLE IF NOT EXISTS observability.logs"))
            .expect("logs CREATE TABLE migration");
        assert!(log_block_columns_enabled(fresh_schema));

        let engine = "MergeTree PARTITION BY TimestampDate SETTINGS index_granularity = 8192";
        assert!(!log_block_columns_enabled(engine));
        assert!(!log_block_columns_enabled(&format!(
            "{engine}, enable_block_number_column = 1"
        )));
        assert!(!log_block_columns_enabled(&format!(
            "{engine}, enable_block_number_column = 1, enable_block_offset_column = 0"
        )));
        // Current ClickHouse patches reject the ALTER, so no install may run it blindly.
        assert!(!MIGRATIONS.contains(&LOG_BLOCK_COLUMNS_DDL));
    }

    #[test]
    fn fresh_logs_schema_has_the_lightweight_service_projection() {
        let fresh_schema = MIGRATIONS
            .iter()
            .find(|sql| sql.starts_with("CREATE TABLE IF NOT EXISTS observability.logs"))
            .expect("logs CREATE TABLE migration");

        assert!(fresh_schema.contains("PROJECTION idx_logs_by_service"));
        assert!(fresh_schema.contains("SELECT tenant_id, ServiceName, Timestamp, _part_offset"));
        assert!(fresh_schema.contains("ORDER BY (tenant_id, ServiceName, Timestamp)"));
        assert!(LOG_SERVICE_PROJECTION_DDL.contains(LOG_SERVICE_PROJECTION_NAME));
        assert!(LOG_SERVICE_PROJECTION_DDL.contains("_part_offset"));
    }

    #[test]
    fn logs_map_bloom_filters_use_granularity_4_on_fresh_and_upgraded_tables() {
        let fresh_schema = MIGRATIONS
            .iter()
            .find(|sql| sql.starts_with("CREATE TABLE IF NOT EXISTS observability.logs"))
            .expect("logs CREATE TABLE migration");
        assert_eq!(LOG_ATTR_INDEXES.len(), 4);
        for index in LOG_ATTR_INDEXES {
            assert!(index.name.ends_with("_g4"));
            assert!(index.ddl.contains("GRANULARITY 4"), "{}", index.ddl);
            // The upgrade adds exactly the index a fresh install creates.
            let definition = index
                .ddl
                .split("ADD INDEX IF NOT EXISTS ")
                .nth(1)
                .expect("ADD INDEX DDL");
            assert!(
                fresh_schema.contains(&format!("INDEX {definition}")),
                "{definition}"
            );
            assert!(!fresh_schema.contains(&format!("INDEX {} ", index.legacy)));
        }
        for map in ["ResourceAttributes", "LogAttributes"] {
            assert!(
                !fresh_schema.contains(&format!("({map}) TYPE bloom_filter(0.01) GRANULARITY 1"))
            );
        }
    }

    #[test]
    fn ngram_index_switch_defaults_on_and_reads_common_spellings() {
        assert_eq!(ngram_index_switch(None), Some(true));
        assert_eq!(ngram_index_switch(Some("")), Some(true));
        for off in ["off", "OFF", "false", "0", "no", " off "] {
            assert_eq!(ngram_index_switch(Some(off)), Some(false), "{off}");
        }
        for on in ["on", "true", "1", "yes", "TRUE"] {
            assert_eq!(ngram_index_switch(Some(on)), Some(true), "{on}");
        }
        assert_eq!(ngram_index_switch(Some("maybe")), None);
    }

    #[test]
    fn substring_index_uses_the_benchmarked_granularity() {
        assert_eq!(LOG_BODY_NGRAM_INDEX_NAME, "idx_body_ngram_g4");
        assert!(LOG_BODY_NGRAM_INDEX_DDL.contains("ngrambf_v1(4, 32768, 3, 0)"));
        assert!(LOG_BODY_NGRAM_INDEX_DDL.contains("GRANULARITY 4"));
        assert!(!LOG_BODY_NGRAM_INDEX_DDL.contains("GRANULARITY 1"));
        assert!(LEGACY_LOG_BODY_NGRAM_INDEXES.contains(&"idx_body_ngram"));
    }

    #[test]
    fn services_catalog_is_keyed_on_the_route_not_the_raw_url() {
        let create = MIGRATIONS
            .iter()
            .position(|sql| sql.contains("MATERIALIZED VIEW IF NOT EXISTS observability.services"));
        let modify = MIGRATIONS.iter().position(|sql| *sql == SERVICES_MV_QUERY);
        assert!(matches!((create, modify), (Some(c), Some(m)) if c < m));
        assert!(
            SERVICES_MV_QUERY.contains("JSONExtractString(attributes, 'http.route') AS http_path")
        );
    }

    #[test]
    fn retention_ttl_reaches_materialized_view_inner_tables() {
        let sql = retention_ttl_sql(
            ".inner_id.8ef9cf86-0ac6-484c-bede-c70a917a6c08",
            "toDateTime(timestamp)",
            30,
        )
        .unwrap();
        assert!(
            sql.starts_with(
                "ALTER TABLE observability.`.inner_id.8ef9cf86-0ac6-484c-bede-c70a917a6c08` MODIFY TTL toDateTime(timestamp) + INTERVAL 30 DAY DELETE"
            ),
            "{sql}"
        );
        assert!(retention_ttl_sql("spans` DELETE", "toDateTime(timestamp)", 30).is_err());
    }

    #[test]
    fn policy_table_set_covers_all_tenant_telemetry_stores() {
        for table in [
            "logs",
            "spans",
            "spans_by_trace",
            "services",
            "metrics_gauge",
            "metrics_sum",
            "metrics_histogram",
            "metrics_exp_histogram",
            "metrics_summary",
            "metrics_gauge_1m",
            "metrics_gauge_1h",
            "metrics_sum_1m",
            "metrics_sum_1h",
            "rum",
            "rum_replay",
            "signal_usage",
            "signal_query_stats",
            "tenant_usage",
        ] {
            assert!(ROW_POLICY_TABLES.contains(&table), "missing {table}");
        }
    }

    #[test]
    fn read_principal_must_be_a_plain_identifier() {
        assert!(validate_clickhouse_identifier("rush_query").is_ok());
        assert!(validate_clickhouse_identifier("rush-query").is_err());
        assert!(validate_clickhouse_identifier("rush_query TO ALL").is_err());
    }

    #[test]
    fn policy_sql_is_strict_and_targets_only_the_read_principal() {
        let sql = row_policy_sql("logs", "rushquery", true).unwrap();
        assert!(sql.starts_with("ALTER ROW POLICY tenant_isolation"));
        assert!(sql.contains("notEmpty(getSetting('rush_tenant_id'))"));
        assert!(sql.contains("tenant_id = getSetting('rush_tenant_id')"));
        assert!(sql.ends_with("TO rushquery"));
        assert!(!sql.contains(" OR "));
        assert!(!sql.contains("TO ALL"));
    }

    #[test]
    fn materialized_view_backing_tables_are_managed_and_safely_quoted() {
        let table = ".inner_id.12f631ec-c195-4164-becb-584e3bf96aca";
        assert!(is_managed_policy_table(table));

        let sql = row_policy_sql(table, "rushquery", false).unwrap();
        assert!(sql.contains("ON observability.`.inner_id.12f631ec-c195-4164-becb-584e3bf96aca`"));
    }

    #[test]
    fn tenant_filters_use_the_policy_rule_for_every_tenant_table() {
        let inner = ".inner_id.12f631ec-c195-4164-becb-584e3bf96aca";
        let filters = tenant_table_filters(&[inner.to_string(), "x':'1','y".to_string()].into());
        let rule = "notEmpty(getSetting(\\'rush_tenant_id\\')) \
            AND tenant_id = getSetting(\\'rush_tenant_id\\')";
        for table in ROW_POLICY_TABLES.iter().chain([&inner]) {
            let entry = format!("'observability.{table}':'{rule}'");
            assert!(filters.contains(&entry), "{table}: {filters}");
        }
        assert_eq!(filters.matches("':'").count(), ROW_POLICY_TABLES.len() + 1);
        assert!(filters.starts_with("{'") && filters.ends_with("'}"));
    }

    #[test]
    fn generated_table_identifier_rejects_sql_syntax() {
        assert!(quote_table_identifier(".inner_id.valid-uuid").is_ok());
        assert!(quote_table_identifier("logs` TO ALL").is_err());
        assert!(quote_table_identifier("logs; DROP TABLE logs").is_err());
    }
}
