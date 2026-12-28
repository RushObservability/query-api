//! Listen addresses for the API and the worker metrics endpoint.
//!
//! The default is loopback, so a process outside a container is not reachable
//! from the network until an operator selects an address. Addresses are never
//! resolved through DNS: the socket that opens is the one that was configured.
use axum::{
    extract::{ConnectInfo, Request},
    middleware::Next,
    response::Response,
};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tokio::net::{TcpListener, TcpSocket};

pub const DEFAULT_LISTEN_ADDR: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
pub const DEFAULT_PORT: u16 = 8080;

/// Same value as `TcpListener::bind`, so `::` queues connections like any
/// other address.
const LISTEN_BACKLOG: u32 = 128;

/// The API listen address from `RUSH_LISTEN_ADDR` and `RUSH_PORT`.
pub fn api_address_from_env() -> Result<SocketAddr, String> {
    parse_api_address(
        env_value("RUSH_LISTEN_ADDR")?.as_deref(),
        env_value("RUSH_PORT")?.as_deref(),
    )
}

/// Read a variable, and report a value that is not UTF-8 instead of ignoring it.
pub(crate) fn env_value(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must contain valid UTF-8")),
    }
}

fn parse_api_address(address: Option<&str>, port: Option<&str>) -> Result<SocketAddr, String> {
    let set = |value: Option<&str>| {
        value
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let ip = match set(address) {
        None => DEFAULT_LISTEN_ADDR,
        Some(raw) => parse_ip(&raw).ok_or_else(|| {
            format!(
                "RUSH_LISTEN_ADDR must be one IP address without a port, or localhost \
                 (examples: 127.0.0.1, ::1, 0.0.0.0, ::), got {raw:?}"
            )
        })?,
    };
    let port = match set(port) {
        None => DEFAULT_PORT,
        Some(raw) => raw.parse::<u16>().map_err(|_| port_error(&raw))?,
    };
    Ok(SocketAddr::new(ip, port))
}

fn port_error(raw: &str) -> String {
    let mut error = format!("RUSH_PORT must be a port number from 0 to 65535, got {raw:?}");
    // Kubernetes injects `<SERVICE>_PORT=tcp://ip:port` into every pod in the
    // namespace, so a Service named `rush` collides with this variable.
    if raw.starts_with("tcp://") {
        error.push_str(
            "; Kubernetes sets this value for a Service named \"rush\": set RUSH_PORT in the \
             pod spec, or set enableServiceLinks to false",
        );
    }
    error
}

/// `localhost` always means `127.0.0.1`. An IPv4-mapped address becomes the
/// IPv4 address that it contains.
fn parse_ip(raw: &str) -> Option<IpAddr> {
    if raw.eq_ignore_ascii_case("localhost") {
        return Some(DEFAULT_LISTEN_ADDR);
    }
    raw.parse::<IpAddr>().ok().map(|ip| ip.to_canonical())
}

/// Parse `host:port` with the same address rules as `RUSH_LISTEN_ADDR`.
pub fn parse_host_port(name: &str, raw: &str) -> Result<SocketAddr, String> {
    let raw = raw.trim();
    let localhost = raw
        .rsplit_once(':')
        .filter(|(host, _)| host.eq_ignore_ascii_case("localhost"))
        .and_then(|(_, port)| port.parse::<u16>().ok())
        .map(|port| SocketAddr::new(DEFAULT_LISTEN_ADDR, port));
    localhost
        .or_else(|| raw.parse::<SocketAddr>().ok().map(canonical_address))
        .ok_or_else(|| {
            format!(
                "{name} must be an IP address or localhost, with a port \
                 (examples: 127.0.0.1:9090, [::1]:9090, 0.0.0.0:9090, [::]:9090), got {raw:?}"
            )
        })
}

/// Change an IPv4-mapped address (`::ffff:a.b.c.d`) to IPv4. Other IPv6
/// addresses keep their flow label and scope ID.
fn canonical_address(address: SocketAddr) -> SocketAddr {
    match address.ip().to_canonical() {
        ip @ IpAddr::V4(_) => SocketAddr::new(ip, address.port()),
        IpAddr::V6(_) => address,
    }
}

/// Open a listener on exactly one address.
///
/// `::` accepts IPv6 and IPv4 clients on every system. If the host has no IPv6
/// support, `::` becomes `0.0.0.0`: this is the IPv4 part of the same request,
/// so it exposes nothing that the operator did not select.
pub async fn bind(address: SocketAddr) -> anyhow::Result<TcpListener> {
    let result = if is_ipv6_wildcard(address) {
        bind_dual_stack(address)
    } else {
        TcpListener::bind(address).await
    };
    let error = match result {
        Ok(listener) => return Ok(listener),
        Err(error) => error,
    };
    let Some(fallback) = ipv4_fallback(address, &error) else {
        return Err(anyhow::Error::new(error).context(format!("could not listen on {address}")));
    };
    tracing::warn!(
        %address,
        %fallback,
        "this host does not support IPv6; listening on IPv4 only"
    );
    TcpListener::bind(fallback).await.map_err(|error| {
        anyhow::Error::new(error).context(format!("could not listen on {fallback}"))
    })
}

fn is_ipv6_wildcard(address: SocketAddr) -> bool {
    address.is_ipv6() && address.ip().is_unspecified()
}

/// `TcpListener::bind` leaves `IPV6_V6ONLY` at the system default, which can
/// refuse IPv4 clients (for example `net.ipv6.bindv6only=1`).
fn bind_dual_stack(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = TcpSocket::new_v6()?;
    socket2::SockRef::from(&socket).set_only_v6(false)?;
    // As in `TcpListener::bind`: on Unix this permits a fast restart. On
    // Windows it would permit another process to take the port.
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(LISTEN_BACKLOG)
}

fn ipv4_fallback(address: SocketAddr, error: &io::Error) -> Option<SocketAddr> {
    // `ErrorKind` has no stable value for this error.
    (is_ipv6_wildcard(address) && error.raw_os_error() == Some(libc::EAFNOSUPPORT))
        .then(|| SocketAddr::from((Ipv4Addr::UNSPECIFIED, address.port())))
}

/// Give every later layer and handler the real address of an IPv4 client.
///
/// A dual-stack socket reports IPv4 clients as `::ffff:a.b.c.d`. That form does
/// not match IPv4 CIDRs (API-key sources, trusted proxies) and is not loopback
/// (`/shutdown`). This must be the outermost layer.
pub async fn canonical_peer_middleware(mut req: Request, next: Next) -> Response {
    if let Some(ConnectInfo(peer)) = req.extensions_mut().get_mut::<ConnectInfo<SocketAddr>>() {
        *peer = canonical_address(*peer);
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api_key_auth::source_allowed;
    use axum::{Router, routing::get};

    fn api(address: Option<&str>, port: Option<&str>) -> Result<String, String> {
        parse_api_address(address, port).map(|address| address.to_string())
    }

    #[test]
    fn api_address_defaults_to_ipv4_loopback() {
        for blank in [None, Some(""), Some("  ")] {
            assert_eq!(api(blank, blank).unwrap(), "127.0.0.1:8080");
        }
    }

    #[test]
    fn api_address_accepts_one_ip_address_or_localhost() {
        for (raw, expected) in [
            ("127.0.0.1", "127.0.0.1:9000"),
            (" 10.0.0.5 ", "10.0.0.5:9000"),
            ("0.0.0.0", "0.0.0.0:9000"),
            ("::", "[::]:9000"),
            ("::1", "[::1]:9000"),
            ("2001:db8::5", "[2001:db8::5]:9000"),
            ("localhost", "127.0.0.1:9000"),
            ("LocalHost", "127.0.0.1:9000"),
            ("::ffff:10.0.0.5", "10.0.0.5:9000"),
        ] {
            assert_eq!(api(Some(raw), Some("9000")).unwrap(), expected, "{raw}");
        }
    }

    #[test]
    fn api_address_rejects_everything_else() {
        for raw in [
            "rush.example.com",
            "127.0.0.1,::1",
            "127.0.0.1:8080",
            "[::]",
            "[::]:8080",
            "10.0.0.0/8",
            "*",
        ] {
            let error = api(Some(raw), None).unwrap_err();
            assert!(error.starts_with("RUSH_LISTEN_ADDR "), "{error}");
            assert!(error.contains(raw), "{error}");
        }
    }

    #[test]
    fn invalid_ports_are_errors() {
        for raw in ["abc", "-1", "65536", "80 80", "8080/tcp"] {
            let error = api(None, Some(raw)).unwrap_err();
            assert!(error.starts_with("RUSH_PORT "), "{error}");
            assert!(!error.contains("Kubernetes"), "{error}");
        }
        assert_eq!(api(None, Some("0")).unwrap(), "127.0.0.1:0");
        assert_eq!(api(None, Some(" 65535 ")).unwrap(), "127.0.0.1:65535");
    }

    #[test]
    fn kubernetes_service_link_port_names_the_cause() {
        let error = api(None, Some("tcp://10.96.0.12:8080")).unwrap_err();
        assert!(error.contains("enableServiceLinks"), "{error}");
    }

    #[test]
    fn host_port_uses_the_same_address_rules() {
        for (raw, expected) in [
            ("127.0.0.1:9090", "127.0.0.1:9090"),
            (" [::]:9090 ", "[::]:9090"),
            ("[::1]:9090", "[::1]:9090"),
            ("localhost:9090", "127.0.0.1:9090"),
            ("[::ffff:10.0.0.5]:9090", "10.0.0.5:9090"),
            ("[fe80::1%3]:9090", "[fe80::1%3]:9090"),
        ] {
            assert_eq!(
                parse_host_port("X", raw).unwrap().to_string(),
                expected,
                "{raw}"
            );
        }
        for raw in [
            "metrics.example.com:9090",
            ":9090",
            "9090",
            "127.0.0.1",
            "::1",
            "localhost",
            "localhost:abc",
            "127.0.0.1:70000",
        ] {
            let error = parse_host_port("RUSH_WORKER_METRICS_ADDR", raw).unwrap_err();
            assert!(error.starts_with("RUSH_WORKER_METRICS_ADDR "), "{error}");
        }
    }

    #[test]
    fn only_the_ipv6_wildcard_without_ipv6_support_falls_back() {
        let unsupported = io::Error::from_raw_os_error(libc::EAFNOSUPPORT);
        let in_use = io::Error::from_raw_os_error(libc::EADDRINUSE);
        let address = |raw: &str| raw.parse::<SocketAddr>().unwrap();
        assert_eq!(
            ipv4_fallback(address("[::]:8080"), &unsupported),
            Some(address("0.0.0.0:8080"))
        );
        assert_eq!(ipv4_fallback(address("[::]:8080"), &in_use), None);
        for raw in ["[::1]:8080", "[2001:db8::5]:8080", "0.0.0.0:8080"] {
            assert_eq!(ipv4_fallback(address(raw), &unsupported), None, "{raw}");
        }
    }

    #[test]
    fn mapped_peers_follow_the_ipv4_rules() {
        let peer = |raw: &str| canonical_address(raw.parse().unwrap());
        let mapped = peer("[::ffff:10.1.2.3]:5000");
        assert_eq!(mapped.to_string(), "10.1.2.3:5000");
        assert!(source_allowed(mapped.ip(), &["10.0.0.0/8".to_string()]));
        assert!(!source_allowed(mapped.ip(), &["::/0".to_string()]));
        assert!(peer("[::ffff:127.0.0.1]:5000").ip().is_loopback());
        assert!(!peer("[::ffff:10.1.2.3]:5000").ip().is_loopback());
        assert_eq!(peer("[fe80::1%3]:5000").to_string(), "[fe80::1%3]:5000");
    }

    /// Serve the middleware on `listen` and return the peer address that a
    /// handler sees for a client that connects to `client`.
    async fn seen_peer(listen: &str, client: &str) -> anyhow::Result<String> {
        let listener = bind(SocketAddr::new(listen.parse()?, 0)).await?;
        let port = listener.local_addr()?.port();
        let app =
            Router::new()
                .route(
                    "/",
                    get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                        peer.ip().to_string()
                    }),
                )
                .layer(axum::middleware::from_fn(canonical_peer_middleware));
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
        });
        let url = format!("http://{}/", SocketAddr::new(client.parse()?, port));
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let response = client.get(url).send().await;
        server.abort();
        Ok(response?.text().await?)
    }

    fn host_has_ipv6_loopback() -> bool {
        let available = std::net::TcpListener::bind("[::1]:0").is_ok();
        if !available {
            eprintln!("this host has no ::1 address; the IPv6 client checks do not run");
        }
        available
    }

    #[tokio::test]
    async fn ipv4_address_serves_ipv4_clients_only() {
        assert_eq!(
            seen_peer("127.0.0.1", "127.0.0.1").await.unwrap(),
            "127.0.0.1"
        );
        assert!(seen_peer("127.0.0.1", "::1").await.is_err());
    }

    #[tokio::test]
    async fn ipv6_address_serves_ipv6_clients_only() {
        if host_has_ipv6_loopback() {
            assert_eq!(seen_peer("::1", "::1").await.unwrap(), "::1");
            assert!(seen_peer("::1", "127.0.0.1").await.is_err());
        }
    }

    #[tokio::test]
    async fn ipv6_wildcard_serves_both_families_with_real_peer_addresses() {
        assert_eq!(seen_peer("::", "127.0.0.1").await.unwrap(), "127.0.0.1");
        if host_has_ipv6_loopback() {
            assert_eq!(seen_peer("::", "::1").await.unwrap(), "::1");
        }
    }

    #[tokio::test]
    async fn bind_errors_name_the_address() {
        for listen in ["127.0.0.1:0", "[::]:0"] {
            let first = bind(listen.parse().unwrap()).await.unwrap();
            let address = first.local_addr().unwrap();
            let error = bind(address).await.unwrap_err();
            assert!(format!("{error:#}").contains(&address.to_string()));
        }
    }
}
