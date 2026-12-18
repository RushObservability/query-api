# Query API probes and private diagnostics

Keep liveness checks on `GET /healthz` and readiness checks on `GET /readyz`.
Each returns just `status`. A missing, failed or stale policy check makes
readiness return 503. Query API checks tenant policies every 10 seconds, with
a 5-second timeout and a maximum snapshot age of 30 seconds. Shutdown, audit
health and tenant isolation are checked on every readiness request.

Sign in as an administrator and open `/api/v1/system/diagnostics` on the same
origin to see authentication, audit and engine state. The response lists up to
100 enabled tenants with anonymous access and reports when it truncates the list.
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
- Use `RUSH_ENVIRONMENT=development` only for local, isolated HTTP services.
  Leaving it unset selects production.

For audit disk limits, Prometheus rules and recovery steps, see [Audit outbox monitoring and recovery](audit-recovery.md).
