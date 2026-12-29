// Use jemalloc as the global allocator (see src/main.rs / Cargo.toml). Declared
// per binary crate root, so this mirrors the decl in the main rush-api binary.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::sync::Arc;
use tracing_subscriber::EnvFilter;

use rush_api::alert_engine::SmtpConfig;
use rush_api::anomaly_engine;
use rush_api::clickhouse_client;
use rush_api::clickhouse_config::ConfigDb;
use rush_api::config::RushConfig;
use rush_api::migrations;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("rush_api=debug")),
        )
        .init();

    let clickhouse_url = std::env::var("CLICKHOUSE_URL")
        .unwrap_or_else(|_| clickhouse_client::DEFAULT_URL.to_string());
    let clickhouse_db =
        std::env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| "observability".to_string());
    let clickhouse_user =
        std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string());
    let clickhouse_password = std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();

    let wide_config_path =
        std::env::var("RUSH_CONFIG").unwrap_or_else(|_| "./rush.toml".to_string());
    let wide_config = RushConfig::load(&wide_config_path)?;

    migrations::run(
        &clickhouse_url,
        &clickhouse_user,
        &clickhouse_password,
        &wide_config,
    )
    .await?;

    let write_ch = clickhouse_client::connect(&clickhouse_url)?
        .with_validation(false)
        .with_database(&clickhouse_db)
        .with_user(&clickhouse_user)
        .with_password(&clickhouse_password);
    let write_ch = rush_api::replicated_write::unconfirmed_writes(write_ch);

    let read_user = std::env::var("CLICKHOUSE_READ_USER")?;
    let read_password = std::env::var("CLICKHOUSE_READ_PASSWORD")?;
    if read_user == clickhouse_user {
        anyhow::bail!("CLICKHOUSE_READ_USER must differ from CLICKHOUSE_USER");
    }
    let read_ch = clickhouse_client::connect(&clickhouse_url)?
        .with_validation(false)
        .with_database(&clickhouse_db)
        .with_user(&read_user)
        .with_password(&read_password);

    rush_api::probe_row_policy_support(&write_ch).await?;
    migrations::apply_row_policies(&write_ch, &read_user).await?;
    migrations::verify_row_policies(&write_ch, &read_ch, &read_user).await?;
    rush_api::mark_row_policy_enforced();

    let config_db =
        Arc::new(ConfigDb::open(&clickhouse_url, &clickhouse_user, &clickhouse_password).await?);
    tracing::info!("config db opened");

    let smtp_config = SmtpConfig::from_env();

    tracing::info!("wide-anomaly-engine starting");
    // The standalone worker exports the same bounded metrics as the API process.
    let self_metrics = Arc::new(rush_api::self_metrics::SelfMetrics::new());
    config_db.attach_metrics(self_metrics.clone());
    rush_api::replica_guard::spawn(
        write_ch.clone(),
        Some(read_user.clone()),
        self_metrics.clone(),
    );
    rush_api::process_metrics::spawn(self_metrics.clone());
    let query_limits = rush_api::query_governor::QueryGovernorConfig::at_startup(
        config_db
            .get_setting(rush_api::query_governor::QUERY_LIMITS_SETTING_KEY)
            .await?
            .as_deref(),
    );
    let query_governor = Arc::new(
        rush_api::query_governor::QueryGovernor::new(query_limits, self_metrics.clone())
            .map_err(anyhow::Error::msg)?,
    );
    rush_api::query_governor::install_global(query_governor.clone());
    rush_api::query_governor::spawn_limits_reload(query_governor, config_db.clone());

    // Takes the same lease as the in-process engine, so this deployment and any
    // API replica can never both evaluate rules.
    let shutdown = rush_api::shutdown::ShutdownController::new();
    let _metrics_server =
        rush_api::worker_metrics::spawn(self_metrics.clone(), shutdown.clone()).await?;
    let election = rush_api::leader::LeaderElection::from_env(
        config_db.client.raw().clone(),
        &rush_api::stats_engine::configured_instance_id(),
        self_metrics.clone(),
        Some(shutdown.clone()),
    )
    .await?;
    let engine = anomaly_engine::run_anomaly_engine(
        config_db,
        read_ch,
        write_ch,
        smtp_config,
        self_metrics,
        election.lease(rush_api::leader::ANOMALIES),
    );
    tokio::select! {
        _ = engine => {}
        _ = stop_signal() => {
            // Release the lease so another replica takes over without waiting
            // out its TTL.
            shutdown.request();
            rush_api::leader::wait_for_release(std::time::Duration::from_secs(3)).await;
        }
    }

    shutdown.finish();
    Ok(())
}

async fn stop_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
