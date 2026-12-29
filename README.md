<div align="center">

# query-api

**The read and write path for [Rush](https://github.com/RushObservability).**

[![release](https://github.com/RushObservability/query-api/actions/workflows/release.yml/badge.svg)](https://github.com/RushObservability/query-api/actions/workflows/release.yml)
![license](https://img.shields.io/badge/license-BUSL--1.1-blue)

</div>

query-api is the Rust service between Rush components and ClickHouse. Collectors
and agents send telemetry to it, while the UI and SRE agent query through it.
Keeping direct database access inside this service lets deployments isolate
ClickHouse and enforce tenancy, authentication, retention, and backpressure in
one place.

The service does not need a separate ingester, message queue, or second
datastore. It uses axum for HTTP and the `clickhouse` crate for database access.
Its configuration plane also lives in ClickHouse in the `config_*` tables.

## What it does

### Ingest

- OpenTelemetry over OTLP/HTTP: `/v1/traces`, `/v1/logs`, `/v1/metrics`
- Datadog agent and `dd-trace` libraries: `/datadog/...` for msgpack traces and JSON logs and metrics
- Prometheus `remote_write`
- Vector log shipping and RUM beacons

Every write goes through the same path. If ClickHouse is down or overloaded, batches spill to a durable on-disk spool and replay on recovery; when the spool fills, callers get a `429` instead of silent data loss. If ClickHouse rejects a shared batch because of its rows, replay retries it per tenant so other tenants' rows still land. Rows timestamped more than a day in the future are dropped before batching and counted in `rush_ingest_rows_dropped_total`. An optional object-store (S3/MinIO) buffer makes that backlog survive a pod restart and be shared by replicas. In HA, API replicas produce into the shared prefix while exactly one dedicated drain worker replays it; running multiple replayers is rejected because the queue is at-least-once and has no distributed claim protocol. A metric firewall can drop or relabel series at ingest before they're ever stored.

### Query

Explore search, trace waterfalls, service maps, log filters, and the
Prometheus-compatible metrics API compile requests into ClickHouse SQL. Spans
land in `spans`, with raw OTLP in `spans_raw` and a materialized view flattening
it. Logs use `logs`, and metrics use the `metrics_*` tables.

### Control plane

The API manages tenants, users, SSO through SAML or OIDC, API keys, RBAC groups,
dashboards, alerts, SLOs, anomaly and SIEM detection rules, deploy markers, and
retention caps. It stores this state in ClickHouse `config_*` tables.

### Saved log views

`GET /api/v1/settings/log-views` returns shared views for the active tenant plus
the signed-in user's personal views in that tenant. Each returned view includes
`scope: "tenant" | "personal"`; the response also includes `tenant_id`.
Anonymous requests to deliberately public tenants receive only shared views.

`PUT /api/v1/settings/log-views?scope=tenant` replaces the shared collection and
requires an admin session. `?scope=personal` replaces only the signed-in user's
personal collection in that tenant, including for users with the viewer role.
Omitting `scope` preserves the existing shared-write behavior. Send only the
views from the chosen scope; never send the combined GET collection to PUT.

The tenant comes from the authorized `X-Rush-Tenant` context. Personal ownership
comes from the session, never a supplied user ID. A rejected explicit tenant
selection fails instead of silently saving under the session's default tenant.
Personal views are not included in another user's list, even for admins.
Existing stored views stay shared. Saves and deletions emit `log_view.update`
events with scope, IDs, and counts, without filter values. No new environment
variables or database migrations are needed.

```json
{
  "views": [{
    "id": "33333333-3333-4333-8333-333333333333",
    "name": "Flights",
    "filters": [{ "field": "type", "op": "=", "value": "event_data" }],
    "columns": [
      { "field": "timestamp", "label": "Time" },
      { "field": "log.airline", "label": "Airline" },
      { "field": "log.flight_number", "label": "Flight number" },
      { "field": "log.status", "label": "Status" }
    ]
  }]
}
```

Limits: 50 shared views per tenant and 50 personal views per user per tenant,
20 columns and 20 base filters per view. Base
filters accept string values with `=`, `!=`, `LIKE`, and `NOT LIKE`; all must
match. View IDs must be unique UUIDs within a collection. Names are unique within
each collection, so a personal copy can have the same name as a shared view.

The frontend combines base filters with the user's filters for every log
search. Views do not restrict access to the underlying logs. Log queries accept
`display_fields` on `/api/v1/explore/search` (signal `logs`) and
`/api/v1/logs` with `slim: true`. These return a `DisplayValues` map with
only the requested fields alongside the standard slim row. Fields support
builtins, `log.*`, `resource.*`, and scalar JSON paths such as
`body.flight.number`. Unprefixed attributes check log attributes first, then
resource attributes. The full record remains available through log detail.

## Quick start

ClickHouse in Docker, the API on your host with reload:

```bash
make dev      # ClickHouse in Docker + query-api on :8080
make watch    # same, but reloads on change
```

Or run everything in Docker, or just the database:

```bash
make up-full  # ClickHouse + query-api
make up       # ClickHouse only, then: make run
```

The bundled Compose file is local-development only. Its published ports are
bound to `127.0.0.1`, images use explicit versions, and ClickHouse uses a
nonempty but well-known development credential. Never expose that stack to
another machine. Use the Rush Helm chart with digest-pinned images and
orchestrator-managed secrets for production.

Migrations run on startup, creating any missing schema objects and materialized
views. Send collector traffic to port `8080` to start ingesting data.

### Listen address

The program listens on `127.0.0.1:8080` by default, so other machines cannot
connect to it. Set `RUSH_LISTEN_ADDR` to accept network traffic:

| `RUSH_LISTEN_ADDR` | Accepts |
|---|---|
| `127.0.0.1` or `localhost` | IPv4 clients on the same machine (default) |
| `::1` | IPv6 clients on the same machine |
| `0.0.0.0` | IPv4 clients on all interfaces |
| `::` | IPv6 and IPv4 clients on all interfaces |
| one interface address, such as `10.0.0.5` | clients that can reach that address |

The container image sets `RUSH_LISTEN_ADDR=::`, because published ports and
Kubernetes probes cannot reach loopback in a container. If the host has no IPv6
support, `::` accepts IPv4 clients only and the API logs a warning. With
`--network host`, the container listens on all IPv4 and IPv6 interfaces of the
host, so set a narrower address or check the firewall rules for both families.

IPv4 clients of a `::` listener keep their IPv4 address in API-key source
networks, `RUSH_TRUSTED_PROXY_CIDRS`, login limits, and the audit log. Clients
and proxies that connect over IPv6 match only IPv6 ranges, so add those ranges
to API-key source networks and `RUSH_TRUSTED_PROXY_CIDRS`.

## Configuration

| Variable | Default | |
|---|---|---|
| `RUSH_LISTEN_ADDR` | `127.0.0.1` (`::` in the container image) | one IP address without a port, or `localhost`; host names and lists stop startup. See [Listen address](#listen-address) |
| `RUSH_PORT` | `8080` | API port; an invalid value stops startup |
| `RUSH_WORKER_METRICS_ADDR` | `127.0.0.1:9090` | `address:port` of the unauthenticated `/metrics` listener in drain workers and the anomaly engine, such as `[::]:9090`; follows the same address rules, and an empty value disables it |
| `CLICKHOUSE_URL` | `http://localhost:8123` | database endpoint. An HTTP proxy in front of ClickHouse must accept request lines of 8 KB, because each tenant query carries its tenant rule |
| `CLICKHOUSE_DATABASE` | `observability` | created on first run |
| `RUSH_CLICKHOUSE_REPLICATION` | `false` | create all tables as replicated tables, for a ClickHouse cluster with more than one replica. Decide before the first start. See [Replicated ClickHouse](#replicated-clickhouse) |
| `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` | `default` / empty | migration, configuration, and write identity |
| `CLICKHOUSE_READ_USER` / `CLICKHOUSE_READ_PASSWORD` | _(required)_ | distinct identity protected by tenant row policies; grant it SELECT on the telemetry tables only, startup fails if it can read `audit_events` |
| `RUSH_ALLOW_INSECURE_TENANT_READS` | `false` | explicit single-tenant development override; never enable in production |
| `RUSH_ENVIRONMENT` | `production` | use `development`, `local`, or `test` only for deliberate non-production compatibility |
| `RUSH_BASE_URL` | _(required in production)_ | canonical HTTPS public origin used for OIDC/SAML callbacks and production CSRF target-origin validation; paths, credentials, queries, and fragments are rejected |
| `RUSH_TRUST_PROXY_HEADERS` | `false` | development-only opt-in for deriving a fallback CSRF/SSO origin from forwarded headers; honored only when the direct peer is in `RUSH_TRUSTED_PROXY_CIDRS`, while production always uses `RUSH_BASE_URL` |
| `RUSH_ALLOW_ANONYMOUS_DEFAULT` | `false` | insecure development-only override for anonymous access to the default tenant |
| `RUSH_API_KEY_SECRET` | _(empty)_ | HMAC key for API-key hashes; set it in production |
| `RUSH_BOOTSTRAP_INGEST_API_KEY` | _(unset)_ | optional 32+ byte ingest key registered idempotently for the default tenant at startup; intended for Helm-managed bootstrap |
| `RUSH_SESSION_HMAC_SECRET` | falls back to API-key, then audit HMAC secret | stable 32+ byte HMAC key for one-way browser-session token storage; changing it signs every user out |
| `RUSH_SSO_TRANSACTION_SECRET` | _(required in production; falls back to `RUSH_API_KEY_SECRET` outside production)_ | stable 32+ byte HMAC key for browser-bound OIDC/SAML login transactions |
| `RUSH_AUDIT_HMAC_SECRET` | _(required in production)_ | current 32+ byte audit-chain signing key |
| `RUSH_AUDIT_HMAC_KEY_ID` | `primary` | non-secret identifier written to new audit rows; change it with a planned signing-key rotation |
| `RUSH_AUDIT_HMAC_PREVIOUS_KEYS` | _(empty)_ | JSON object of prior key IDs to 32+ byte secrets, required to verify historical segments after rotation; use `legacy` for rows predating key IDs |
| `RUSH_AUDIT_RETENTION_DAYS` | `730` | audit table TTL, applied when the table is created; chain verification accepts chains whose oldest rows aged out under it, so keep it equal to the table's TTL |
| `RUSH_AUDIT_SPOOL_DIR` | `./data/audit-spool` | fsynced ordered audit outbox; use persistent storage in production |
| `RUSH_AUDIT_SPOOL_MAX_BYTES` | `268435456` | maximum audit outbox bytes before readiness remains degraded and new audit events follow the documented fail-open policy |
| `RUSH_QUERY_API_REPLICAS` | `1` | positive replica count; values above one require a shared SSO replay store |
| `RUSH_SSO_REPLAY_STORE` | `auto` | `auto`, `local`, or `keeper`; `auto` selects KeeperMap for multiple replicas and refuses an unsafe local override |
| `RUSH_CONFIG_ENCRYPTION_KEY` | _(required when SSO, LLM provider or notification channel secrets exist)_ | stable 32+ byte key for AES-256-GCM encryption of SSO and LLM provider secrets and of notification channel URLs, tokens and headers; channels with any of those are refused while it is unset, and channels saved in plaintext before are encrypted at the next startup with the key set; rotating it requires re-encrypting stored values |
| `RUSH_ALLOW_PRIVATE_NOTIFICATION_URLS` | `false` | development-only: lets notification channels use HTTP and reach private or loopback addresses (alias `RUSH_ALLOW_INSECURE_LOCAL_NOTIFICATIONS`); ignored with an error log in production. Link-local and cloud metadata addresses are always refused |
| `RUSH_PRIVATE_NOTIFICATION_ALLOWLIST` | _(empty)_ | comma-separated hostnames and IP/CIDR networks that notification channels may reach over HTTP or on private addresses, also in production, e.g. `alertmanager.monitoring.svc,10.20.0.0/16`; a hostname matches exactly, a network must contain every address the host resolves to. Link-local and cloud metadata addresses stay refused |
| `RUSH_LLM_PRIVATE_ALLOWLIST` | _(empty)_ | comma-separated hostnames of LLM providers that may resolve to private network addresses in production, e.g. `llm.corp.internal,vllm.models.svc`; a hostname matches exactly, and IP addresses, networks, ports, URLs and wildcards are ignored with an error log that gives the position of the entry. HTTPS stays required, with a certificate that is valid for the hostname and signed by a CA in the system trust store. Loopback, link-local, multicast and cloud metadata addresses stay refused. Anyone who can save an LLM provider can reach every HTTPS port of a listed host, so list only LLM hosts. It applies to saved providers and to `OPENAI_BASE_URL`, whose origin must also be in `RUSH_LLM_ALLOWED_ORIGINS`. Ignored outside production, where `RUSH_LLM_ALLOW_INSECURE_PRIVATE` allows private targets |
| `RUSH_LOGIN_RATE_LIMIT_SECRET` | falls back to SSO/API-key secret | stable 32+ byte HMAC key for privacy-preserving distributed login-limit identifiers |
| `RUSH_LOGIN_ACCOUNT_LIMIT_PER_MINUTE` | `10` | maximum failed logins against one normalized account per minute across replicas; once reached, further attempts get 429 until the minute ends, even with the right password |
| `RUSH_LOGIN_IP_LIMIT_PER_MINUTE` | `50` | maximum login attempts from one resolved client address (an IPv6 client counts per /64) per minute across replicas |
| `RUSH_SESSION_IDLE_TIMEOUT_SECS` | `7200` | initial inactivity window for browser sessions; Settings → Users → Idle logout overrides it; must be at least 60 seconds and no longer than the absolute lifetime |
| `RUSH_SESSION_ABSOLUTE_TIMEOUT_SECS` | `86400` | hard browser-session lifetime; must be at least the idle timeout and no more than 31 days |
| `RUSH_SESSION_RENEWAL_INTERVAL_SECS` | `300` | minimum activity interval before the HttpOnly bearer is rotated; must be 30 seconds or more and less than the idle timeout |
| `RUSH_TRUSTED_PROXY_CIDRS` | _(empty)_ | comma-separated proxy networks allowed to supply `X-Forwarded-For`/`X-Real-IP`; other peers' forwarding headers are ignored |
| `RUSH_SSO_ONLY` | `false` | when `true` and an SSO provider is active, reject local sign-in except for the configured admin break-glass account |
| `RUSH_BREAK_GLASS_USERNAME` | `admin` | canonical username of the local admin retained for emergency access in SSO-only mode; other admins cannot reset its password |
| `INITIAL_ADMIN_PASSWORD` | _(required for a new database)_ | initial administrator seed supplied through a secret; it is never generated or written to application logs |
| `RUSH_ALLOWED_ORIGINS` | _(empty; cross-origin disabled)_ | Comma-separated exact HTTP(S) browser origins. Invalid, `null`, wildcard, credential-bearing, or path-bearing entries stop startup; production browser mutations must still match `RUSH_BASE_URL` |
| `RUSH_INGEST_MAX_COMPRESSED_BYTES` | `8388608` | maximum wire body accepted by an ingest endpoint before decoding |
| `RUSH_INGEST_MAX_DECOMPRESSED_BYTES` | `33554432` | maximum inflated bytes per ingest request, including cumulative nested CloudWatch records; also caps the bytes of shared values (service name, tags, labels) copied into every row |
| `RUSH_INGEST_MAX_ENTITIES` | `200000` | maximum combined decoded records, points, attributes, labels, and container entities |
| `RUSH_INGEST_MAX_SERIES` / `RUSH_INGEST_MAX_SAMPLES` | `20000` / `200000` | Prometheus and Datadog series/point limits |
| `RUSH_INGEST_MAX_METADATA` | `10000` | Prometheus remote-write metadata-record limit |
| `RUSH_INGEST_MAX_LABELS_PER_SERIES` | `128` | maximum labels on one Prometheus series, OTLP metric data point or Datadog series |
| `RUSH_INGEST_MAX_LABEL_NAME_BYTES` / `RUSH_INGEST_MAX_LABEL_VALUE_BYTES` | `256` / `4096` | UTF-8 byte limits for Prometheus, OTLP metric and Datadog metric label names and values |
| `RUSH_INGEST_BATCH_ROWS` / `RUSH_INGEST_BATCH_MS` | `5000` / `500` | flush an in-memory table batch when either limit is reached; set rows to `1` or milliseconds to `0` for synchronous writes |
| `RUSH_INGEST_INSERT_CONCURRENCY` | `4` | ClickHouse inserts that may run at once for one table (1 to 64); a request that needs a flush waits up to 1 second for a free insert, then receives a retryable 429 |
| `RUSH_INGEST_BUFFER_BYTES` | `67108864` | estimated bytes of accepted rows not yet in ClickHouse or the spool, across all tables; within it a request never waits for an insert, past it a request waits up to 1 second for room, then receives a retryable 429. `0` makes the request that fills a batch wait for that batch's insert |
| `RUSH_LOGS_NGRAM_INDEX` | `on` | `off` drops the logs `*substring*` (n-gram) index on ClickHouse 26.2+, about 30% of the logs part-write cost; whole-word search keeps the `text` index, but substring searches scan unpruned |
| `RUSH_CLICKHOUSE_ASYNC_INSERT` | `true` | let ClickHouse buffer inserts server-side |
| `RUSH_CLICKHOUSE_WAIT_FOR_ASYNC_INSERT` | `false` | wait for the ClickHouse async-insert flush; enable for stronger delivery confirmation at higher latency |
| `RUSH_CLICKHOUSE_ASYNC_INSERT_BUSY_TIMEOUT_MS` | `500` | fixed ClickHouse async-insert flush interval for telemetry inserts, so it writes fewer, larger parts; `0` keeps ClickHouse's adaptive timeout (up to 200 ms) |
| `RUSH_CLICKHOUSE_ASYNC_INSERT_MAX_DATA_SIZE` | `67108864` | bytes ClickHouse buffers per async insert before it flushes early; `0` keeps ClickHouse's default (10 MiB) |
| `RUSH_INGEST_DECODE_CONCURRENCY` | number of CPU cores | process-wide CPU-heavy ingest decode slots; a request waits up to 2 seconds for a free slot, then receives a retryable 429 |
| `RUSH_EXPORT_SYNC_MAX_ROWS` | `50000` | synchronous streaming ceiling; larger allowed exports become expiring jobs |
| `RUSH_EXPORT_MAX_BYTES` | `268435456` | hard byte cap for synchronous downloads and asynchronous export objects |
| `RUSH_EXPORT_JOB_TTL_SECONDS` | `3600` | lifetime for protected asynchronous export jobs and objects |
| `RUSH_EXPORT_DIR` | OS temp `rush-exports` directory | private export-object directory; never expose it directly |
| `RUSH_SPOOL_DIR` · `RUSH_SPOOL_MAX_BYTES` | `./data/spool` · 2 GiB | durable ingest spool |
| `RUSH_BUFFER_BACKEND` | `disk` | `disk` or shared `object_store` |
| `RUSH_BUFFER_REQUIRE_OBJECT_STORE` | `false` | refuse unsafe fallback to disk |
| `RUSH_BUFFER_S3_BUCKET` | _(required for `object_store`)_ | bucket for the shared buffer |
| `RUSH_BUFFER_S3_PREFIX` | `ingest/` | object prefix for the shared buffer |
| `RUSH_BUFFER_S3_ENDPOINT` | `AWS_ENDPOINT_URL_S3`, then `AWS_ENDPOINT_URL`, then AWS S3 | endpoint of MinIO or another S3-compatible store; the `AWS_*` values apply only without static `RUSH_BUFFER_S3_*` keys; production requires HTTPS |
| `RUSH_BUFFER_S3_REGION` | `AWS_REGION`, then `us-east-1` | bucket region; `AWS_REGION` applies only without static `RUSH_BUFFER_S3_*` keys |
| `RUSH_BUFFER_S3_ACCESS_KEY` / `RUSH_BUFFER_S3_SECRET_KEY` | _(unset)_ | static keys; set both, or neither to use AWS credentials from the environment. One key alone stops startup. See [Buffer credentials](#buffer-credentials) |
| `RUSH_EXPECTED_QUERY_API_REPLICAS` | `1` | deployment contract for HA buffering |
| `RUSH_RUN_REPLAYER` | `true` | set `false` on HA API replicas |
| `RUSH_DRAIN_WORKER_ONLY` | `false` | run one shared-buffer drain worker |
| `RUSH_LEADER_ELECTION` | `auto` | `auto`, `local`, or `keeper`; `auto` uses Keeper leases for production or more than one replica, and `local` refuses to start in either |
| `RUSH_LEADER_LEASE_TTL_SECS` | `15` | background-engine lease lifetime, 6 to 300 seconds; renewed every third of it |
| `RUSH_SHUTDOWN_TOKEN` | _(empty)_ | when set, every `POST /shutdown` caller, loopback included, must send it in `X-Rush-Shutdown-Token`; set it when a same-pod proxy forwards outside traffic from loopback |
| `RUSH_RUNTIME_METRICS_INTERVAL_SECS` | `15` | process/runtime metric sampling interval |
| `RUST_LOG` | _(unset)_ | tracing filter, for example `rush_api=info` |

### Buffer credentials

With `RUSH_BUFFER_BACKEND=object_store`, the buffer uses the first credential
source in this list that is configured:

1. Static keys: `RUSH_BUFFER_S3_ACCESS_KEY` and `RUSH_BUFFER_S3_SECRET_KEY`. Use
   these for MinIO. The buffer then ignores all `AWS_*` variables.
2. AWS keys: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with an optional
   `AWS_SESSION_TOKEN`.
3. IAM Roles for Service Accounts (IRSA): `AWS_WEB_IDENTITY_TOKEN_FILE` and
   `AWS_ROLE_ARN`.
4. ECS task role: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`.
5. EKS Pod Identity: `AWS_CONTAINER_CREDENTIALS_FULL_URI` and
   `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`.
6. EC2 instance metadata.

EKS sets the variables for IRSA and Pod Identity in the pod. Do not set static
keys there, because they come first. The role needs `s3:ListBucket` on the bucket
and `s3:GetObject`, `s3:PutObject`, and `s3:DeleteObject` on the prefix.

- An empty key counts as unset. A key without its partner stops startup, and a
  `RUSH_BUFFER_S3_*` key does not combine with an `AWS_*` key.
- If no source gives credentials within 30 seconds, the buffer does not start. A
  single replica then uses the disk spool, unless
  `RUSH_BUFFER_REQUIRE_OBJECT_STORE=true`. Other deployments stop.
- IRSA and Pod Identity each need both of their variables. If one is missing, the
  API logs a warning at startup and the buffer uses the next source. That source
  can be the role of the EC2 node.
- Without static keys, the buffer also obeys other `AWS_*` settings, for example
  `AWS_ENDPOINT_URL` and `AWS_PROXY_URL`. The `RUSH_BUFFER_S3_*` bucket, endpoint,
  and region come first.
- Sources 4 to 6 use plain HTTP. If `HTTP_PROXY` or `ALL_PROXY` is set, these
  requests go through the proxy, which can then read the tokens and the temporary
  keys. Add the address of the source to `NO_PROXY`:
  - ECS: `169.254.170.2`
  - EKS Pod Identity: `169.254.170.23`, or `fd00:ec2::23` in an IPv6 cluster. Do
    not put brackets around the IPv6 address.
  - EC2 instance metadata: `169.254.169.254`
- If you set `AWS_PROXY_URL`, `NO_PROXY` has no effect on the buffer. Put the
  addresses in `AWS_PROXY_EXCLUDES`.
- Export jobs also read the `RUSH_BUFFER_S3_*` variables, but they do not ignore
  empty keys. To use a role for exports, remove the key variables.

## Replicated ClickHouse

By default, Rush creates its tables on one ClickHouse server. If `CLICKHOUSE_URL`
points to a load balancer in front of several replicas, set
`RUSH_CLICKHOUSE_REPLICATION=true` for the API, the drain workers and the
anomaly engine. Rush then creates `Replicated` databases and
`Replicated*MergeTree` tables, and keeps its `config_*` tables in the database
`rush_config` instead of `default`.

Rush does not convert existing tables. Set the option before the first start,
on an empty cluster. Startup stops with an error that names the problem if it
finds plain Rush tables on any replica, or if the option is off and
`rush_config` exists.

### Requirements

- ClickHouse 26.8 or later. The startup check of `CLICKHOUSE_READ_USER` needs
  `system.grants.is_wildcard`, which 26.3 and 26.6 do not have.
- One shard, ClickHouse Keeper, and the macros `{cluster}`, `{shard}` and
  `{replica}` on every replica. `{cluster}` names a cluster in `remote_servers`
  that lists all replicas.
- `distributed_ddl` and `keeper_map_path_prefix` are configured.
- If several ClickHouse clusters share one Keeper, each one has its own `<root>`
  in the `<zookeeper>` section. Otherwise they can share databases, users and
  leases. A different `{cluster}` value separates only the databases.
- `CLICKHOUSE_DATABASE` is `observability`.
- If the user `default` has a password, the cluster in `remote_servers` has a
  `<secret>`, or a `<user>` and `<password>` for each replica. Without them, no
  replica can read the state of the others, and startup stops.
- `CLICKHOUSE_USER` and `CLICKHOUSE_READ_USER` exist on every replica with the
  same grants.

Store users and row policies in Keeper, so that a new replica has them at once:

```xml
<user_directories replace="replace">
    <users_xml><path>users.xml</path></users_xml>
    <replicated><zookeeper_path>/clickhouse/access</zookeeper_path></replicated>
</user_directories>
```

### When a replica is down

Rush starts and keeps working. Config and audit writes normally wait until every
replica has the row, so a login or a revoked key counts on the next request to
any replica. While a replica is down, writes do not wait:

- After a crash, ClickHouse needs about 30 seconds to notice. In that time one
  config write in 10 seconds takes 3 seconds longer, and a Rush start takes up
  to 30 seconds longer.
- A replica that returns can answer with old config data until it has the
  missed rows. A session or key that was revoked in the meantime can work on
  that replica for this short time.
- With three or more replicas, the same applies between the replicas that are
  still up.

Telemetry writes never wait for other replicas.

At startup, Rush writes missing defaults, such as the initial administrator, and
updates old SSO and secret formats. It does so only if every replica that
answers has all config rows, because the config can exist on another replica.
Otherwise it waits up to 15 seconds, logs a warning and starts without these
writes. On a new installation, restart Rush when all replicas are ready. The
retention settings also wait until every replica has the config.

With `RUSH_SSO_ONLY`, startup still stops if the server that Rush reaches does
not have the break-glass user yet.

### Checks and metrics

Rush limits tenant reads in two ways. Each query carries the tenant rule as the
ClickHouse setting `additional_table_filters`, so the rule holds on every
replica. Row policies on the server enforce the same rule for every other use of
`CLICKHOUSE_READ_USER`, such as a direct login.

A replica without row policies therefore does not stop Rush, at startup or
later. It returns only the rows of the tenant to Rush, but a direct login as the
read user sees all tenants there. A replica without the read user does not stop
Rush either, but tenant reads that reach it fail. At startup, the API still stops
if the read user has an unsafe grant on a replica that answers. Rush does not
check the grants again later, so use the same ones on a new replica.

Every minute Rush checks all replicas that answer, and creates missing databases
and row policies again. If it cannot repair a replica, it logs an error.
`/api/v1/system/diagnostics` then lists the problem in `clickhouse_replication`,
and shows `"secure": false` while row policies are missing or not strict, or if
the check fails for three minutes. It does not see a policy that the read user
has through a role. Alert on these metrics:

| Metric | Healthy value |
|---|---|
| `rush_clickhouse_replicas_without_row_policies` | `0` |
| `rush_clickhouse_replicas_without_databases` | `0` |
| `rush_clickhouse_plain_tables` | `0` |
| `rush_clickhouse_replicas_active` | equal to `rush_clickhouse_replicas_registered` |
| `rush_clickhouse_replica_check_failures_total` | does not increase |
| `rush_clickhouse_quorum_fallbacks_total` | does not increase |

### Replace or remove a replica

A replica that is gone stays registered, and Rush waits for it in vain. After
the server is stopped for good, or before you start it again with an empty
disk, run these statements on another replica. Use the values of its
`{replica}` and `{shard}` macros:

```sql
SYSTEM DROP DATABASE REPLICA 'replica-2' FROM SHARD '1' FROM DATABASE observability;
SYSTEM DROP DATABASE REPLICA 'replica-2' FROM SHARD '1' FROM DATABASE rush_config;
SYSTEM DROP REPLICA 'replica-2';
```

Then start the empty server and create `CLICKHOUSE_READ_USER` on it, unless
users are in Keeper. Rush creates its databases and row policies there within a
minute, and ClickHouse copies the data. If the server is killed during this
copy, start again with an empty disk.

Keep a new or rebuilt server out of the load balancer until it has the data.
Until then it answers with missing data, and a config edit that reaches it can
write old values back. Compare it with the other replicas:

```sql
SELECT database, hostName() AS host, count() AS tables, sum(is_readonly) AS read_only,
       sum(queue_size) AS queue
FROM clusterAllReplicas('{cluster}', system.replicas)
WHERE database IN ('rush_config', 'observability')
GROUP BY database, host ORDER BY database, host;
```

The server is ready when it has the same number of `tables` as the others,
`read_only` is `0`, and its `queue` is `0` for `rush_config` and as short as on
the others for `observability`.

## Part of Rush

query-api requires ClickHouse and is normally deployed with these Rush
components:

- [frontend](https://github.com/RushObservability/frontend), the web UI
- [sre-agent](https://github.com/RushObservability/sre-agent), the AI investigator
- [helm-charts](https://github.com/RushObservability/helm-charts), the deployment charts

## Building from source

```bash
git clone https://github.com/RushObservability/query-api
cd query-api
cargo build --release   # or: make build-release
cargo test              # or: make test
```

## License

[Business Source License 1.1](LICENSE).
# CPU profiling

Free, built-in CPU profiling is available under **Observe → Profiles**.
See [profiling setup](docs/profiling.md) for the collector configuration, synthetic
demo, supported alpha protocol, tenant controls, and retention.
