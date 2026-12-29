use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, ensure};
use clickhouse::Client;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{client::legacy::connect::HttpConnector, rt::TokioExecutor};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer, pki_types::pem::PemObject};

pub const DEFAULT_URL: &str = "https://localhost:8443";

/// Use the system trust store unless the operator supplies a private CA bundle.
pub fn connect(url: &str) -> anyhow::Result<Client> {
    crate::service_transport::check(
        "CLICKHOUSE_URL",
        url,
        crate::api_key_auth::production_mode(),
    )?;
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

/// The ClickHouse error code of a rejected statement, if the server sent one.
///
/// An `ON CLUSTER` statement can answer with the rows of the servers that
/// succeeded first, and with the error after them.
pub(crate) fn error_code(error: &clickhouse::error::Error) -> Option<u32> {
    let clickhouse::error::Error::BadResponse(reason) = error else {
        return None;
    };
    reason
        .lines()
        .find_map(|line| line.strip_prefix("Code: "))?
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// ClickHouse async-insert buffer settings for ingest inserts, from
/// `RUSH_CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS` (default 500) and
/// `RUSH_CLICKHOUSE_ASYNC_INSERT_MAX_DATA_SIZE` (default 64 MiB); 0 keeps
/// ClickHouse's own default. A fixed timeout lets ClickHouse write fewer,
/// larger parts: on the bench, 500 ms and 64 MiB cut ClickHouse CPU per log
/// row by about 28% and parts written by 83% against the adaptive default,
/// for up to about 300 ms more before rows are searchable.
pub fn async_insert_buffer_settings(
    busy_timeout_ms: Option<&str>,
    max_data_size: Option<&str>,
) -> anyhow::Result<Vec<(&'static str, String)>> {
    let number = |name: &str, value: Option<&str>, default: u64| -> anyhow::Result<u64> {
        match value.map(str::trim).filter(|v| !v.is_empty()) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| anyhow::anyhow!("{name} must be a whole number, got {v:?}")),
        }
    };
    let timeout = number(
        "RUSH_CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS",
        busy_timeout_ms,
        500,
    )?;
    let size = number(
        "RUSH_CLICKHOUSE_ASYNC_INSERT_MAX_DATA_SIZE",
        max_data_size,
        64 * 1024 * 1024,
    )?;
    let mut settings = Vec::new();
    if timeout > 0 {
        settings.push(("async_insert_use_adaptive_busy_timeout", "0".to_string()));
        settings.push(("async_insert_busy_timeout_max_ms", timeout.to_string()));
    }
    if size > 0 {
        settings.push(("async_insert_max_data_size", size.to_string()));
    }
    Ok(settings)
}

#[cfg(test)]
mod async_insert_tests {
    use super::async_insert_buffer_settings;

    fn settings(timeout: Option<&str>, size: Option<&str>) -> Vec<(&'static str, String)> {
        async_insert_buffer_settings(timeout, size).unwrap()
    }

    #[test]
    fn defaults_are_a_fixed_500_ms_timeout_and_a_64_mib_buffer() {
        assert_eq!(
            settings(None, None),
            vec![
                ("async_insert_use_adaptive_busy_timeout", "0".to_string()),
                ("async_insert_busy_timeout_max_ms", "500".to_string()),
                ("async_insert_max_data_size", "67108864".to_string()),
            ]
        );
    }

    #[test]
    fn zero_keeps_clickhouse_defaults() {
        assert!(settings(Some("0"), Some("0")).is_empty());
        assert_eq!(
            settings(Some("250"), Some("0")),
            vec![
                ("async_insert_use_adaptive_busy_timeout", "0".to_string()),
                ("async_insert_busy_timeout_max_ms", "250".to_string()),
            ]
        );
    }

    #[test]
    fn non_numbers_are_rejected() {
        assert!(async_insert_buffer_settings(Some("fast"), None).is_err());
        assert!(async_insert_buffer_settings(None, Some("-1")).is_err());
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::error_code;

    #[test]
    fn the_code_is_found_after_the_rows_of_other_servers() {
        let code =
            |reason: &str| error_code(&clickhouse::error::Error::BadResponse(reason.to_string()));
        assert_eq!(code("Code: 285. DB::Exception: Too few"), Some(285));
        assert_eq!(
            code("rr1\t9000\t0\t\t1\t0\nCode: 514. DB::Exception: error on [rr2:9000]"),
            Some(514)
        );
        assert_eq!(code("upstream says Code: 1"), None);
        assert_eq!(code(""), None);
    }
}
