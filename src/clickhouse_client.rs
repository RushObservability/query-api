use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, ensure};
use clickhouse::Client;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{client::legacy::connect::HttpConnector, rt::TokioExecutor};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer, pki_types::pem::PemObject};

pub const DEFAULT_URL: &str = "https://localhost:8443";

/// Use the standard public roots unless the operator supplies a private CA bundle.
pub fn connect(url: &str) -> anyhow::Result<Client> {
    let Some(ca_file) = std::env::var_os("CLICKHOUSE_CA_FILE").filter(|path| !path.is_empty())
    else {
        return Ok(Client::default().with_url(url));
    };
    ensure!(
        url.starts_with("https://"),
        "CLICKHOUSE_CA_FILE requires an https:// CLICKHOUSE_URL"
    );

    let path = Path::new(&ca_file);
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(path)
        .with_context(|| format!("opening ClickHouse CA bundle {}", path.display()))?
    {
        roots
            .add(cert.context("reading PEM certificate from CLICKHOUSE_CA_FILE")?)
            .context("invalid certificate in CLICKHOUSE_CA_FILE")?;
    }
    ensure!(
        !roots.is_empty(),
        "CLICKHOUSE_CA_FILE contains no certificates"
    );

    let tls = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_root_certificates(roots)
    .with_no_client_auth();

    let mut tcp = HttpConnector::new();
    tcp.enforce_http(false);
    tcp.set_keepalive(Some(Duration::from_secs(60)));
    let connector = HttpsConnectorBuilder::new()
        .with_tls_config(tls)
        .https_only()
        .enable_http1()
        .wrap_connector(tcp);
    // Match clickhouse-rs's keepalive and pool settings.
    let http = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(2))
        .build(connector);
    Ok(Client::with_http_client(http).with_url(url))
}
