//! ClickHouse owns its connections, schemas, tenant policies and query plans.
pub mod ch_writer;
pub mod clickhouse_client;
pub mod clickhouse_config;
pub mod clickhouse_ddl;
pub mod detection_query;
pub mod ingest_rate;
pub mod leader;
pub mod migrations;
pub mod monitor_engine;
pub mod monitor_forecast;
pub mod quality_engine;
pub mod queries;
pub mod query_builder;
mod reader;
mod reader_grants;
pub mod replica_guard;
pub mod replicated_write;
pub mod retention_enforcer;
pub mod rum_rollup;
pub mod slo_engine;
pub mod stats_engine;
pub mod usage_accumulator;
pub mod usage_tracker;
pub use reader::*;

use super::Role;
use crate::{config::RushConfig, self_metrics::SelfMetrics, spool::IngestBuffer};
use anyhow::Context;
use ch_writer::ChWriter;
use clickhouse_config::ConfigDb;
use std::sync::Arc;

pub type Reader = clickhouse::Client;
pub type Admin = clickhouse::Client;

pub struct Store {
    pub reader: Reader,
    pub admin: Admin,
    pub control: Arc<ConfigDb>,
    database: String,
    ingest_settings: Vec<(&'static str, String)>,
    /// The tenant read principal. `None` with the insecure development override.
    read_user: Option<String>,
}

fn clickhouse_boolean_option(name: &str, default: &str) -> anyhow::Result<String> {
    let value = std::env::var(name).unwrap_or_else(|_| default.to_string());
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok("1".to_string()),
        "0" | "false" | "no" | "off" => Ok("0".to_string()),
        _ => anyhow::bail!("{name} must be a boolean (0/1, true/false, yes/no, on/off)"),
    }
}

pub(super) async fn open(config: &RushConfig, role: Role) -> anyhow::Result<Store> {
    let clickhouse_url = std::env::var("CLICKHOUSE_URL")
        .unwrap_or_else(|_| clickhouse_client::DEFAULT_URL.to_string());
    let clickhouse_db =
        std::env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| "observability".to_string());

    let clickhouse_user =
        std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string());
    let clickhouse_password = std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();

    // Run schema migrations (CREATE TABLE etc.) — blocks until tables exist.
    migrations::run(
        &clickhouse_url,
        &clickhouse_user,
        &clickhouse_password,
        config,
    )
    .await?;

    if matches!(role, Role::Api { .. }) {
        // Spawn TTL + storage policy maintenance in the background so the API
        // starts serving immediately instead of blocking on ALTER TABLE mutations.
        migrations::spawn_maintenance(
            &clickhouse_url,
            &clickhouse_user,
            &clickhouse_password,
            config.clone(),
        )?;
    }
    let (admin_ch, ingest_async_settings) = if matches!(role, Role::Api { .. }) {
        let async_insert = clickhouse_boolean_option("RUSH_CLICKHOUSE_ASYNC_INSERT", "1")?;
        let wait_for_async_insert =
            clickhouse_boolean_option("RUSH_CLICKHOUSE_WAIT_FOR_ASYNC_INSERT", "0")?;
        // Larger server-side buffers for telemetry inserts only (see
        // async_insert_buffer_settings); config, audit and usage writes keep
        // ClickHouse's adaptive timeout.
        let ingest_async_settings = if async_insert == "1" {
            clickhouse_client::async_insert_buffer_settings(
                std::env::var("RUSH_CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS")
                    .ok()
                    .as_deref(),
                std::env::var("RUSH_CLICKHOUSE_ASYNC_INSERT_MAX_DATA_SIZE")
                    .ok()
                    .as_deref(),
            )?
        } else {
            Vec::new()
        };
        // clickhouse 0.14+ validates fetched rows against column types by default;
        // every client keeps the plain RowBinary reads this service was written for.
        let admin_ch = clickhouse_client::connect(&clickhouse_url)?
            .with_validation(false)
            .with_database(&clickhouse_db)
            .with_user(&clickhouse_user)
            .with_password(&clickhouse_password)
            .with_setting("max_execution_time", "30")
            // Server-side INSERT buffering: ClickHouse batches writes internally,
            // reducing part creation rate at high ingest volume.
            // These options are silently ignored for SELECT queries.
            //
            // DURABILITY TRADEOFF (deliberate): wait_for_async_insert=0 means an
            // insert is acked once buffered, BEFORE the server-side flush — a
            // flush-time error (e.g. disk full) silently drops those rows and the
            // disk spool never sees them, because the insert "succeeded". We accept
            // that window for ingest throughput; the spool covers the common case
            // (CH down/unreachable → insert errors → rows spooled). Operators can
            // select the durability/latency point without rebuilding the service.
            .with_setting("async_insert", &async_insert)
            .with_setting("wait_for_async_insert", &wait_for_async_insert)
            .with_compression(clickhouse::Compression::Lz4);

        (admin_ch, ingest_async_settings)
    } else {
        // The standalone worker only performs synchronous engine writes.
        (
            clickhouse_client::connect(&clickhouse_url)?
                .with_validation(false)
                .with_database(&clickhouse_db)
                .with_user(&clickhouse_user)
                .with_password(&clickhouse_password),
            Vec::new(),
        )
    };
    let admin_ch = replicated_write::unconfirmed_writes(admin_ch);
    let insecure_tenant_reads = matches!(
        role,
        Role::Api {
            insecure_tenant_reads: true
        }
    );

    // Tenant reads use a distinct SELECT-only principal. Startup is fail-closed:
    // custom-setting support, the tenant filter of each query, and
    // read-principal behavior must verify before HTTP traffic is accepted. So
    // must every strict policy, except on replicated ClickHouse, where one bad
    // replica must not stop Rush. Local development may opt in to the visibly
    // insecure compatibility mode explicitly.
    let mut read_user = std::env::var("CLICKHOUSE_READ_USER")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let read_password = std::env::var("CLICKHOUSE_READ_PASSWORD")
        .ok()
        .filter(|value| !value.is_empty());

    let mut ch = match (&read_user, &read_password) {
        (Some(user), Some(password)) => clickhouse_client::connect(&clickhouse_url)?
            .with_validation(false)
            .with_database(&clickhouse_db)
            .with_user(user)
            .with_password(password)
            .with_setting("max_execution_time", "30")
            .with_compression(clickhouse::Compression::Lz4),
        _ if insecure_tenant_reads => admin_ch.clone(),
        _ => anyhow::bail!(
            "CLICKHOUSE_READ_USER and CLICKHOUSE_READ_PASSWORD are required; \
             local development may explicitly set RUSH_ALLOW_INSECURE_TENANT_READS=true"
        ),
    };

    let isolation_result = async {
        let user = read_user
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("tenant read principal is not configured"))?;
        if user == clickhouse_user {
            anyhow::bail!("CLICKHOUSE_READ_USER must differ from CLICKHOUSE_USER");
        }
        probe_row_policy_support(&admin_ch).await?;
        let policies_verified = migrations::enforce_row_policies(&admin_ch, &ch, user).await?;
        verify_read_grants(&admin_ch, &ch, user).await?;
        anyhow::Ok(policies_verified)
    }
    .await;

    match isolation_result {
        Ok(policies_verified) => {
            mark_row_policy_enforced();
            tracing::info!(
                read_user = read_user.as_deref().unwrap_or(""),
                policies_verified,
                "ClickHouse tenant isolation verified and enforcing"
            );
        }
        Err(error) if insecure_tenant_reads => {
            ch = admin_ch.clone();
            read_user = None;
            mark_insecure_tenant_read_override();
            tracing::error!(
                error = %error,
                "INSECURE DEVELOPMENT OVERRIDE: tenant row policies are not enforced"
            );
        }
        Err(error) => return Err(error.context("ClickHouse tenant-isolation verification failed")),
    }

    let config_db =
        Arc::new(ConfigDb::open(&clickhouse_url, &clickhouse_user, &clickhouse_password).await?);
    Ok(Store {
        reader: ch,
        admin: admin_ch,
        control: config_db,
        database: clickhouse_db,
        ingest_settings: ingest_async_settings,
        read_user,
    })
}

impl Store {
    pub fn writer(&self, buffer: Arc<IngestBuffer>, metrics: Arc<SelfMetrics>) -> ChWriter {
        let client = self
            .ingest_settings
            .iter()
            .fold(self.admin.clone(), |ch, (name, value)| {
                ch.with_setting(*name, value.clone())
            });
        ChWriter::new(replicated_write::telemetry_ingest(client), buffer).with_metrics(metrics)
    }

    /// Check all ClickHouse replicas now and every minute. Does nothing when
    /// replication is off.
    pub fn watch_replicas(&self, metrics: &Arc<SelfMetrics>) {
        replica_guard::spawn(self.admin.clone(), self.read_user.clone(), metrics.clone());
    }

    pub async fn start_maintenance(
        &self,
        audit: &Arc<crate::audit::AuditLogger>,
    ) -> anyhow::Result<Arc<crate::rum_rollup::RumRollups>> {
        audit
            .log_required(
                crate::audit::AuditEvent::new("schema.migration_intent", "system")
                    .resource("table", format!("{}.profile_samples", self.database))
                    .outcome("attempt")
                    .changes(serde_json::json!({ "migration": "profile_sample_type" }).to_string()),
            )
            .await?;
        // Finish the profile upgrade before buffered inserts or profile queries run.
        // The audit logger must be ready before this persistent schema change.
        if migrations::upgrade_profile_sample_type(&self.admin, &self.database)
            .await
            .context("profile sample-type migration failed")?
        {
            audit
                .log(
                    crate::audit::AuditEvent::new("schema.migrate", "system")
                        .resource("table", format!("{}.profile_samples", self.database))
                        .outcome("success")
                        .changes(
                            serde_json::json!({
                                "migration": "profile_sample_type",
                                "added_column": "profile_type",
                                "legacy_default": "cpu"
                            })
                            .to_string(),
                        ),
                )
                .await;
        }
        migrations::spawn_span_service_projection_maintenance(
            self.admin.clone(),
            self.database.clone(),
            audit.clone(),
        );
        let rum_rollups = Arc::new(crate::rum_rollup::RumRollups::default());
        crate::rum_rollup::spawn_maintenance(
            self.admin.clone(),
            self.database.clone(),
            audit.clone(),
            rum_rollups.clone(),
        );
        Ok(rum_rollups)
    }
}
