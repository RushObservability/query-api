// Use jemalloc as the global allocator (see src/main.rs / Cargo.toml). Declared
// per binary crate root, so this mirrors the decl in the main rush-api binary.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::sync::Arc;
use tracing_subscriber::EnvFilter;

use rush_api::alert_engine::SmtpConfig;
use rush_api::anomaly_engine;
use rush_api::config::RushConfig;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("rush_api=debug")),
        )
        .init();

    let wide_config_path =
        std::env::var("RUSH_CONFIG").unwrap_or_else(|_| "./rush.toml".to_string());
    let config = RushConfig::load(&wide_config_path)?;
    let storage = rush_api::storage::open_worker(&config).await?;
    let config_db = storage.control.clone();
    tracing::info!("config db opened");

    let smtp_config = SmtpConfig::from_env();

    tracing::info!("wide-anomaly-engine starting");
    // The standalone worker exports the same bounded metrics as the API process.
    let self_metrics = Arc::new(rush_api::self_metrics::SelfMetrics::new());
    config_db.attach_metrics(self_metrics.clone());
    storage.watch_replicas(&self_metrics);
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
        storage.reader,
        storage.admin,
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
