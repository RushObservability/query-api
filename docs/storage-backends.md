# Query API storage

The API and the standalone anomaly worker both read `RUSH_CONFIG` (default
`./rush.toml`). Existing configurations select ClickHouse. To set it explicitly,
add the following to the existing storage section or create one.

```toml
[storage]
backend = "clickhouse"
```

ClickHouse is the only supported value. An unknown value stops startup before
migrations. Changing the backend requires a restart. This change introduces no
data copy, schema conversion, or PostgreSQL dependency.

Keep the existing ClickHouse URL, writer and read-only credentials, Keeper
configuration, S3 disk and tiering policy. The API checks the read principal,
grants and tenant policies before serving requests. The worker always requires
a separate read principal. The API's explicit insecure-read override is
restricted to development and test environments.

## Where to make changes

- `src/storage/mod.rs` selects the backend for both processes and defines typed
  reads for traces, span counts and groups, and profiles.
- `src/storage/ingest.rs` owns batching, backpressure, spooling and replay.
  Implement `IngestSink` for typed inserts and permanent error classification.
- `src/storage/clickhouse/` owns the clients, migrations, isolation checks,
  configuration store, insert format and background storage work.
- `src/storage/clickhouse/clickhouse_ddl.rs` sends every schema statement and
  writes its replicated form when `RUSH_CLICKHOUSE_REPLICATION` is on. Config and
  audit writes go through `replicated_write.rs`, so that they wait for all
  replicas.
- `src/storage/clickhouse/queries/` owns ClickHouse query implementations,
  including the PromQL selector and SQL builders. Shared handlers keep the
  request checks for typed reads. The SQL-heavy route modules are provided
  directly by the backend through `src/handlers/mod.rs`.

New production SQL belongs in the backend. Use the tenant reader for telemetry
and the privileged client only for authorized maintenance and writes. Keep
authorization and audit events on the caller's successful mutation path.

The Rust exports used by the licensed overlay and integration tests remain
available. The current reader, control store, engines and SQL-heavy routes are
bound to ClickHouse at compile time. A second backend needs implementations
for those operations and dispatch in the storage module. Adding a configuration
value alone does not implement a backend.
