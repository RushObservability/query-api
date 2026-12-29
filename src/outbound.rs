//! Guarded outbound HTTP for user-configured notification endpoints.
//!
//! Notification URLs are administrator-controlled but must not become a path
//! into cluster-local services. We resolve and pin the destination addresses
//! before sending so redirects and DNS rebinding cannot bypass the checks.

use reqwest::{Method, RequestBuilder};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;
use url::Url;

const DNS_TIMEOUT: Duration = Duration::from_secs(5);

/// Shown for every name-resolution or address-policy refusal so the response
/// cannot be used to map internal DNS. The reason goes to the server log.
const DESTINATION_REFUSED: &str = "notification endpoint is unreachable or not allowed";

fn refused(host: &str, reason: &str) -> String {
    tracing::warn!(host, reason, "notification destination refused");
    DESTINATION_REFUSED.to_string()
}

async fn resolve_with_timeout(
    lookup: impl std::future::Future<Output = std::io::Result<Vec<std::net::SocketAddr>>>,
    timeout: Duration,
) -> Result<Vec<std::net::SocketAddr>, String> {
    let addresses = tokio::time::timeout(timeout, lookup)
        .await
        .map_err(|_| "notification host resolution timed out".to_string())?
        .map_err(|_| "notification host could not be resolved".to_string())?;
    if addresses.is_empty() {
        return Err("notification host could not be resolved".to_string());
    }
    Ok(addresses)
}

fn pinned_client(
    host: &str,
    addresses: &[std::net::SocketAddr],
) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        // A proxy would resolve the target independently of these checked IPs.
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .resolve_to_addrs(host, addresses)
        .build()
        .map_err(|_| "failed to prepare notification request".to_string())
}

pub(crate) fn blocked_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_unspecified()
                || ip.is_multicast()
                || ip.octets()[0] == 0
                || ip.octets()[0] >= 224
                || (ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1]))
        }
        IpAddr::V6(ip) => {
            if let Some(embedded) = embedded_ipv4(ip) {
                return blocked_address(IpAddr::V4(embedded));
            }
            let segments = ip.segments();
            // Local-use NAT64 (RFC 8215): the IPv4 offset is site-defined.
            (segments[..3] == [0x64, 0xff9b, 1])
                || ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
        }
    }
}

/// Private networks: RFC 1918, shared (RFC 6598) and unique-local addresses.
/// Loopback, unspecified, multicast and reserved addresses are not included.
pub(crate) fn private_network_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private() || (ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1]))
        }
        IpAddr::V6(ip) => match embedded_ipv4(ip) {
            Some(embedded) => private_network_address(IpAddr::V4(embedded)),
            None => ip.is_unique_local(),
        },
    }
}

/// Unique-local addresses that cloud vendors use for metadata and credentials.
const METADATA_V6: [Ipv6Addr; 6] = [
    // AWS instance metadata, then EKS Pod Identity.
    Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254),
    Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x23),
    // Google Cloud.
    Ipv6Addr::new(0xfd20, 0xce, 0, 0, 0, 0, 0, 0x254),
    // Oracle Cloud.
    Ipv6Addr::new(0xfd00, 0xc1, 0, 0, 0, 0, 0xa9fe, 0xa9fe),
    // Akamai (Linode).
    Ipv6Addr::new(0xfd00, 0xa9fe, 0xa9fe, 0, 0, 0, 0, 1),
    // Scaleway.
    Ipv6Addr::new(0xfd00, 0x42, 0, 0, 0, 0, 0, 0x42),
];

/// Link-local and cloud metadata endpoints. These stay refused even when
/// private notification or LLM targets are allowed.
pub(crate) fn metadata_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_link_local() || ip == Ipv4Addr::new(100, 100, 100, 200),
        IpAddr::V6(ip) => {
            let o = ip.octets();
            // Local-use NAT64 (RFC 8215) in its usual /96 form.
            let local_nat64 = ip.segments()[..3] == [0x64, 0xff9b, 1]
                && metadata_address(IpAddr::V4(Ipv4Addr::new(o[12], o[13], o[14], o[15])));
            local_nat64
                || embedded_ipv4(ip).is_some_and(|v4| metadata_address(IpAddr::V4(v4)))
                || ip.is_unicast_link_local()
                || METADATA_V6.contains(&ip)
        }
    }
}

/// IPv4 address that an IPv6 destination may be translated or tunnelled to:
/// NAT64 well-known prefix, 6to4, and IPv4-mapped/compatible addresses.
fn embedded_ipv4(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let o = ip.octets();
    match ip.segments() {
        [0x64, 0xff9b, 0, 0, 0, 0, _, _] => Some(Ipv4Addr::new(o[12], o[13], o[14], o[15])),
        [0x2002, ..] => Some(Ipv4Addr::new(o[2], o[3], o[4], o[5])),
        _ => ip.to_ipv4(),
    }
}

fn allow_private_notification_urls() -> bool {
    private_notification_flag(
        |name| std::env::var(name).ok(),
        crate::api_key_auth::production_mode(),
    )
}

/// The blanket private-target flag lets every tenant reach internal services,
/// so it only applies outside production; production uses the allowlist.
fn private_notification_flag(env: impl Fn(&str) -> Option<String>, production: bool) -> bool {
    let requested = [
        "RUSH_ALLOW_PRIVATE_NOTIFICATION_URLS",
        // Keep the original local-dev flag as a compatibility alias.
        "RUSH_ALLOW_INSECURE_LOCAL_NOTIFICATIONS",
    ]
    .iter()
    .any(|name| env(name).is_some_and(|value| value.eq_ignore_ascii_case("true")));
    if requested && production {
        static LOGGED: std::sync::Once = std::sync::Once::new();
        LOGGED.call_once(|| {
            tracing::error!(
                "RUSH_ALLOW_PRIVATE_NOTIFICATION_URLS is ignored in production; list in-cluster notification targets in RUSH_PRIVATE_NOTIFICATION_ALLOWLIST"
            )
        });
        return false;
    }
    requested
}

/// Hostnames and IP/CIDR networks from `RUSH_PRIVATE_NOTIFICATION_ALLOWLIST`
/// that notifications may reach on private addresses, in production too.
#[derive(Default)]
struct PrivateAllowlist {
    hosts: Vec<String>,
    networks: Vec<String>,
}

impl PrivateAllowlist {
    fn from_env() -> &'static Self {
        static ALLOWLIST: std::sync::OnceLock<PrivateAllowlist> = std::sync::OnceLock::new();
        ALLOWLIST.get_or_init(|| {
            Self::parse(&std::env::var("RUSH_PRIVATE_NOTIFICATION_ALLOWLIST").unwrap_or_default())
        })
    }

    fn parse(raw: &str) -> Self {
        let mut allowlist = Self::default();
        for entry in raw
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
        {
            if crate::api_key_auth::normalize_source_cidrs(&[entry.to_string()]).is_ok() {
                allowlist.networks.push(entry.to_string());
            } else if entry.contains('/') {
                tracing::error!(
                    entry,
                    "ignoring invalid network in RUSH_PRIVATE_NOTIFICATION_ALLOWLIST"
                );
            } else {
                allowlist
                    .hosts
                    .push(entry.trim_end_matches('.').to_ascii_lowercase());
            }
        }
        allowlist
    }

    /// A listed hostname, or a destination whose every address is in a listed network.
    fn permits(&self, host: &str, addresses: &[std::net::SocketAddr]) -> bool {
        self.hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
            || (!self.networks.is_empty()
                && addresses.iter().all(|address| {
                    crate::api_key_auth::source_allowed(address.ip().to_canonical(), &self.networks)
                }))
    }
}

/// Validate a configured notification endpoint without contacting it.
///
/// Reachability and DNS pinning belong to the send path. Keeping this check
/// side-effect free lets users save a channel before its endpoint is online.
/// HTTP is accepted for internal endpoints; the send path still requires an
/// explicit private-endpoint flag or allowlist entry before it will connect to
/// private or loopback addresses.
pub fn validate_notification_url(raw_url: &str) -> Result<(), String> {
    let url = Url::parse(raw_url).map_err(|_| "notification URL is invalid".to_string())?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("notification URL must not include user credentials".to_string());
    }
    url.host_str()
        .ok_or_else(|| "notification URL must include a host".to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("notification URL must use HTTP or HTTPS".to_string());
    }
    Ok(())
}

/// Create a guarded request to a notification endpoint. The returned client
/// has no redirects, bounded connect/total timeouts, and pinned DNS
/// resolution. Private/internal targets require explicit configuration.
pub async fn public_https_request(method: Method, raw_url: &str) -> Result<RequestBuilder, String> {
    // A background engine that lost its leader lease must not notify anyone;
    // the replica that holds the lease now will.
    crate::leader::ensure_leader().map_err(|error| error.to_string())?;
    guarded_request(
        method,
        raw_url,
        allow_private_notification_urls(),
        PrivateAllowlist::from_env(),
    )
    .await
}

/// Strict public-HTTPS request path for identity-provider metadata and other
/// security-sensitive server-side fetches. Unlike notification delivery this
/// has no private-network compatibility override.
pub async fn strict_public_https_request(
    method: Method,
    raw_url: &str,
) -> Result<RequestBuilder, String> {
    guarded_request(method, raw_url, false, &PrivateAllowlist::default()).await
}

async fn guarded_request(
    method: Method,
    raw_url: &str,
    allow_private: bool,
    allowlist: &PrivateAllowlist,
) -> Result<RequestBuilder, String> {
    validate_notification_url(raw_url)?;
    let url = Url::parse(raw_url).map_err(|_| "notification URL is invalid".to_string())?;
    let host = url
        .host_str()
        .ok_or_else(|| "notification URL must include a host".to_string())?
        .to_string();
    let port = url.port_or_known_default().unwrap_or(443);

    let addresses = resolve_with_timeout(
        async {
            tokio::net::lookup_host((host.as_str(), port))
                .await
                .map(Iterator::collect)
        },
        DNS_TIMEOUT,
    )
    .await
    .map_err(|reason| refused(&host, &reason))?;
    if addresses
        .iter()
        .any(|address| metadata_address(address.ip()))
    {
        return Err(refused(
            &host,
            "resolves to a link-local or metadata address",
        ));
    }
    let allow_private = allow_private || allowlist.permits(&host, &addresses);
    if url.scheme() == "http" && !allow_private {
        return Err("endpoint must use HTTPS".to_string());
    }
    if !allow_private
        && addresses
            .iter()
            .any(|address| blocked_address(address.ip()))
    {
        return Err(refused(&host, "resolves to a private address"));
    }

    let client = pinned_client(&host, &addresses)?;
    Ok(client.request(method, url))
}

/// Send a JSON notification through the guarded request path.
pub async fn post_json(raw_url: &str, payload: &serde_json::Value) -> Result<(), String> {
    public_https_request(Method::POST, raw_url)
        .await?
        .json(payload)
        .send()
        .await
        .map_err(|e| format!("notification request failed: {e}"))?
        .error_for_status()
        .map_err(|e| format!("notification endpoint returned an error: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::blocked_address;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    #[tokio::test]
    async fn dns_resolution_has_a_deadline_and_rejects_empty_results() {
        let result = super::resolve_with_timeout(
            std::future::pending(),
            std::time::Duration::from_millis(20),
        )
        .await;
        assert!(result.unwrap_err().contains("timed out"));
        assert!(
            super::resolve_with_timeout(async { Ok(vec![]) }, std::time::Duration::from_secs(1))
                .await
                .is_err()
        );
        // Private and unresolvable hosts get the same answer.
        let private =
            super::strict_public_https_request(reqwest::Method::GET, "https://127.0.0.1/")
                .await
                .unwrap_err();
        assert_eq!(private, super::DESTINATION_REFUSED);
        assert_eq!(
            super::strict_public_https_request(reqwest::Method::GET, "https://rush-test.invalid/")
                .await
                .unwrap_err(),
            private
        );
        assert!(
            super::strict_public_https_request(reqwest::Method::GET, "http://127.0.0.1/")
                .await
                .unwrap_err()
                .contains("HTTPS")
        );
    }

    #[tokio::test]
    async fn pinned_client_ignores_environment_proxies_and_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        if let Ok(address) = std::env::var("RUSH_TEST_PINNED_ADDRESS") {
            let address: std::net::SocketAddr = address.parse().unwrap();
            let client = super::pinned_client("pinned.invalid", &[address]).unwrap();
            let response = client
                .get(format!("http://pinned.invalid:{}/", address.port()))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::FOUND);
            return;
        }
        let destination = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = destination.local_addr().unwrap();
        let target = tokio::spawn(async move {
            let (mut stream, _) = destination.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream.write_all(b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:9/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        });
        let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
        let proxy_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = proxy_seen.clone();
        let proxy_task = tokio::spawn(async move {
            let (mut stream, _) = proxy.accept().await.unwrap();
            seen.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
        });
        // Isolate proxy variables in a child; mutating process environment
        // would race other tests and is unsafe in Rust 2024.
        let output = tokio::task::spawn_blocking(move || {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "outbound::tests::pinned_client_ignores_environment_proxies_and_redirects",
                    "--nocapture",
                ])
                .env("RUSH_TEST_PINNED_ADDRESS", address.to_string())
                .env("NO_PROXY", "")
                .env("no_proxy", "");
            for variable in [
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy",
            ] {
                child.env(variable, &proxy_url);
            }
            child.output().unwrap()
        })
        .await
        .unwrap();
        proxy_task.abort();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!proxy_seen.load(std::sync::atomic::Ordering::SeqCst));
        target.await.unwrap();
    }

    #[tokio::test]
    async fn private_flag_still_refuses_cloud_metadata() {
        let everything = super::PrivateAllowlist::parse("0.0.0.0/0, ::/0");
        for raw in [
            "http://169.254.169.254/latest/meta-data/",
            "http://169.254.170.2/v2/credentials",
            "http://100.100.100.200/",
        ] {
            let error = super::guarded_request(reqwest::Method::GET, raw, true, &everything)
                .await
                .unwrap_err();
            assert_eq!(error, super::DESTINATION_REFUSED, "{raw}");
        }
        for v6 in [
            "fd00:ec2::254",
            "fd00:ec2::23",
            "fd20:ce::254",
            "fd00:c1::a9fe:a9fe",
            "fd00:a9fe:a9fe::1",
            "fd00:42::42",
            "64:ff9b:1::a9fe:a9fe",
            "::ffff:169.254.169.254",
            "fe80::1",
        ] {
            assert!(super::metadata_address(v6.parse().unwrap()), "{v6}");
        }
        assert!(
            super::guarded_request(
                reqwest::Method::GET,
                "http://10.0.0.1/",
                true,
                &Default::default()
            )
            .await
            .is_ok()
        );
    }

    #[test]
    fn private_flag_is_ignored_in_production() {
        let alias =
            |name: &str| (name == "RUSH_ALLOW_INSECURE_LOCAL_NOTIFICATIONS").then(|| "true".into());
        assert!(super::private_notification_flag(alias, false));
        assert!(!super::private_notification_flag(alias, true));
        assert!(!super::private_notification_flag(|_| None, false));
    }

    #[tokio::test]
    async fn allowlist_reaches_listed_private_targets_only() {
        let allowlist =
            super::PrivateAllowlist::parse("Alertmanager.Monitoring.svc., 127.0.0.0/8, bad/99");
        assert_eq!(allowlist.hosts, ["alertmanager.monitoring.svc"]);
        let private = ["10.0.0.9:9093".parse().unwrap()];
        assert!(allowlist.permits("alertmanager.monitoring.svc", &private));
        assert!(!allowlist.permits("clickhouse.default.svc", &private));
        let get = |raw: &'static str| {
            super::guarded_request(reqwest::Method::GET, raw, false, &allowlist)
        };
        assert!(get("http://127.0.0.1:9093/").await.is_ok());
        assert_eq!(
            get("http://10.0.0.1/").await.unwrap_err(),
            "endpoint must use HTTPS"
        );
        assert_eq!(
            get("https://10.0.0.1/").await.unwrap_err(),
            super::DESTINATION_REFUSED
        );
        let link_local = super::PrivateAllowlist::parse("169.254.0.0/16");
        assert!(
            super::guarded_request(
                reqwest::Method::GET,
                "http://169.254.169.254/",
                false,
                &link_local
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn rejects_private_and_loopback_addresses() {
        assert!(blocked_address(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(blocked_address(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(blocked_address(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(!blocked_address(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
    }

    #[test]
    fn checks_ipv4_embedded_in_ipv6_forms() {
        let v6 = |s: &str| blocked_address(IpAddr::V6(s.parse::<Ipv6Addr>().unwrap()));
        for internal in [
            "::ffff:10.0.0.1",
            "::10.0.0.1",
            "::127.0.0.1",
            "64:ff9b::10.0.0.1",
            "64:ff9b::169.254.169.254",
            "2002:a00:1::1",
            "2002:7f00:1::",
            "64:ff9b:1::1",
        ] {
            assert!(v6(internal), "{internal} must be blocked");
        }
        for public in [
            "64:ff9b::8.8.8.8",
            "2002:808:808::1",
            "2001:4860:4860::8888",
        ] {
            assert!(!v6(public), "{public} must be allowed");
        }
    }
}
