# Query API probes and private diagnostics

Keep liveness checks on `GET /healthz` and readiness checks on `GET /readyz`.
Each returns just `status`. A missing, failed or stale policy check makes
readiness return 503. Query API checks tenant policies every 10 seconds, with
a 5-second timeout and a maximum snapshot age of 30 seconds. Shutdown, audit
health and tenant isolation are checked on every readiness request.

Sign in as an administrator and open `/api/v1/system/diagnostics` on the same
origin to see authentication, audit and engine state. The response lists up to
100 enabled tenants with anonymous access and reports when it truncates the list.
With `RUSH_CLICKHOUSE_REPLICATION=true`, `clickhouse_replication` shows for each
ClickHouse replica which Rush databases and tenant row policies are missing.
The Capacity page still uses the admin session at `/api/v1/system/metrics`.

## Before upgrading production

- Give the scraper and Query API a dedicated random secret of at least 32
  printable ASCII characters without spaces. Inject it into the API as
  `RUSH_QUERY_API_METRICS_TOKEN` and configure the scraper to send it as
  a bearer token on `GET /metrics`. Use a TLS endpoint or an encrypted
  service mesh. Do not reuse an ingest, SRE or admin credential.
- Without the token, production returns 401 on every scrape. Explicit
  development and test environments keep anonymous scraping until a token
  is set. Restrict access to those listeners.
- Use HTTPS for `CLICKHOUSE_URL` (default `https://localhost:8443`),
  `SRE_AGENT_URL` when enabled, and custom S3 or STS endpoints, including
  `RUSH_BUFFER_S3_ENDPOINT` and `RUSH_EXPORT_S3_ENDPOINT`.
  For a private ClickHouse CA, mount the PEM bundle and set `CLICKHOUSE_CA_FILE`.
  Use certificates trusted by the workload and matching the configured hostnames.
  For an HTTP-only agent, supply a TLS-terminating service endpoint and protect
  the return path to Query API too. The proxy refuses redirects.
- Query API now listens on `127.0.0.1` by default instead of `0.0.0.0`. The
  container image sets `RUSH_LISTEN_ADDR=::`, so containers still accept IPv4
  traffic and now also accept IPv6 traffic. If you run the binary outside a
  container and other machines connect to it, set `RUSH_LISTEN_ADDR` before the
  upgrade.
- In a network with IPv4 and IPv6, clients and proxies that used IPv4 can now
  connect to the container over IPv6. IPv4 ranges do not match them: API keys
  with only IPv4 source networks refuse them, and `X-Forwarded-For` from a proxy
  outside `RUSH_TRUSTED_PROXY_CIDRS` is ignored. Add the IPv6 ranges to both
  settings, or set `RUSH_LISTEN_ADDR=0.0.0.0` to accept IPv4 only. With host
  networking or routed IPv6 addresses, also check that the firewall has IPv6
  rules for the API port.
- The worker metrics listener now uses `127.0.0.1:9090` by default, also in the
  container image. If you run workers without the Helm chart and scrape them
  from another machine, set `RUSH_WORKER_METRICS_ADDR`, for example to
  `[::]:9090`. `0.0.0.0:9090` accepts IPv4 only. Host names are no longer valid
  in this variable.
- An invalid `RUSH_PORT` now stops startup. Earlier versions used `8080`
  without a message. Kubernetes sets `RUSH_PORT=tcp://...` in each pod of a
  namespace that has a Service named `rush`. In that case, set `RUSH_PORT` in
  the pod spec, or set `enableServiceLinks: false`.
- Use `RUSH_ENVIRONMENT=development` only for local, isolated HTTP services.
  Leaving it unset selects production.

For audit disk limits, Prometheus rules and recovery steps, see [Audit outbox monitoring and recovery](audit-recovery.md).
