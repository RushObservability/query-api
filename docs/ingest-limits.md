# Ingest capacity

Each ingest API key has one request budget per UTC minute across Query API
replicas. Production and multi-replica installations use the existing shared
ClickHouse Keeper service. Point every replica at the same configuration
database and Keeper namespace. Allow Query API to create and clean up
`config_ingest_rate_blocks`. Only single-instance development can use a
process-local counter.

The limit covers authorized attempts, including requests that later fail to
decode. Each replica reserves at most one active block per key. A block holds
the per-minute limit divided by 128, rounded up, with a smaller final block
when needed. Unused reservations on a quiet or stopped replica expire at the
minute boundary. They can reduce throughput but cannot increase the limit.
Finish rolling out all API replicas before relying on the shared limit.

## Request memory per replica

- `RUSH_INGEST_MAX_COMPRESSED_BYTES` caps one request at 8 MiB by default.
- `RUSH_INGEST_MAX_BUFFERED_BYTES` defaults to the larger of 128 MiB and
  twice the request cap. Set it between twice the request cap and 1 GiB.
  One tenant can reserve up to half. Unknown lengths reserve the full
  route limit. Small requests reserve at least 16 KiB.
- `RUSH_INGEST_BODY_TIMEOUT_SECS` limits the total time to receive a body.
  It defaults to 15 seconds and accepts 1 through 120.

The buffer budget covers incoming bytes, including requests waiting to
decode. Leave memory for decoded data, workers and other application state.
A slow upload returns 408 and an oversized one returns 413. Honor
`Retry-After` on 429 (budget exhausted) and 503 (coordination unavailable).
