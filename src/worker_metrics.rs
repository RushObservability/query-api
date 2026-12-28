//! A small scrape listener for worker processes that do not serve the API.
use crate::{listen, self_metrics::SelfMetrics, shutdown::ShutdownController};
use anyhow::Context;
use axum::{Router, extract::State, routing::get};
use std::net::SocketAddr;
use std::sync::Arc;

const ADDR_VARIABLE: &str = "RUSH_WORKER_METRICS_ADDR";

/// Loopback, because this listener has no authentication.
pub const DEFAULT_WORKER_METRICS_ADDR: &str = "127.0.0.1:9090";

/// An explicit empty address disables the listener. Bind errors are startup
/// errors, rather than silently running a worker without its configured metrics.
pub async fn spawn(
    metrics: Arc<SelfMetrics>,
    shutdown: ShutdownController,
) -> anyhow::Result<Option<tokio::task::JoinHandle<()>>> {
    let configured = listen::env_value(ADDR_VARIABLE).map_err(anyhow::Error::msg)?;
    let Some(address) = parse_address(configured.as_deref()).map_err(anyhow::Error::msg)? else {
        return Ok(None);
    };
    let listener = listen::bind(address)
        .await
        .context("worker metrics listener")?;
    tracing::info!(address = %listener.local_addr()?, "worker metrics listener started");
    Ok(Some(spawn_listener(listener, metrics, shutdown)))
}

fn parse_address(configured: Option<&str>) -> Result<Option<SocketAddr>, String> {
    let raw = configured.unwrap_or(DEFAULT_WORKER_METRICS_ADDR);
    if raw.trim().is_empty() {
        return Ok(None);
    }
    listen::parse_host_port(ADDR_VARIABLE, raw).map(Some)
}

fn spawn_listener(
    listener: tokio::net::TcpListener,
    metrics: Arc<SelfMetrics>,
    shutdown: ShutdownController,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router(metrics))
            .with_graceful_shutdown(async move { shutdown.wait_for_finish().await })
            .await
        {
            tracing::error!(%error, "worker metrics listener failed");
        }
    })
}

fn router(metrics: Arc<SelfMetrics>) -> Router {
    Router::new()
        .route(
            "/metrics",
            get(|State(metrics): State<Arc<SelfMetrics>>| async move {
                (
                    [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
                    metrics.render_prometheus(),
                )
            }),
        )
        .with_state(metrics)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn address_defaults_to_loopback_and_blank_disables_the_listener() {
        let parse = |raw| parse_address(raw).map(|address| address.map(|a| a.to_string()));
        assert_eq!(parse(None), Ok(Some("127.0.0.1:9090".to_string())));
        assert_eq!(parse(Some(" ")), Ok(None));
        assert_eq!(parse(Some("[::]:9100")), Ok(Some("[::]:9100".to_string())));
        assert!(parse(Some("worker:9090")).is_err());
    }

    #[tokio::test]
    async fn worker_exposes_metrics_without_serving_api_routes() {
        let metrics = Arc::new(SelfMetrics::new());
        metrics.inc_counter(
            "rush_ingest_replay_batches_total",
            &[("outcome", "committed")],
            1,
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shutdown = ShutdownController::new();
        let server = spawn_listener(listener, metrics, shutdown.clone());
        shutdown.request(); // metrics remain available while the worker drains

        let client = reqwest::Client::new();
        let response = client
            .get(format!("http://{address}/metrics"))
            .send()
            .await
            .unwrap();
        assert!(
            response.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("text/plain")
        );
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("rush_ingest_replay_batches_total")
        );
        assert_eq!(
            client
                .get(format!("http://{address}/api/v1/tenants"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        shutdown.finish();
        tokio::time::timeout(std::time::Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
}
