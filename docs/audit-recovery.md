# Audit outbox monitoring and recovery

Query API writes signed audit rows to a local outbox before delivering them to ClickHouse. An outage can leave a backlog that the API replays automatically. A failure to store a new row can leave a permanent gap even when the remaining chain verifies successfully.

## Configure each replica

Give the outbox a persistent volume that survives pod replacement. Keep it separate from busy telemetry queues when possible. Set these values on the Query API process and restart it to apply changes.

| Setting | Default | What it controls |
| --- | --- | --- |
| `RUSH_AUDIT_SPOOL_DIR` | `./data/audit-spool` | Directory holding signed rows, locks and the usage checkpoint |
| `RUSH_AUDIT_SPOOL_MAX_BYTES` | 268435456 (256 MiB) | Limit on serialized pending rows, with a minimum of 1 MiB |
| `RUSH_AUDIT_SPOOL_RESERVE_BYTES` | 16777216 (16 MiB) | Free space to leave on the filesystem when appending a row |

Size the volume for the longest outage you expect, including filesystem block overhead, metadata and other writers. The API checks available blocks before each append and allows for a temporary checkpoint. The reserve is a threshold. Other processes can still consume it. Zero disables the extra headroom. Existing rows can drain below the threshold.

The API reports degraded readiness when the outbox cannot accept writes or delivery fails. Liveness stays independent. Audit errors do not reject telemetry in the request handler, but a load balancer may remove unready replicas. Monitor every replica, including unready pods, and keep the monitoring system independent of the affected ClickHouse cluster.

## Install alerts

Follow the [private metrics setup](diagnostics.md) to scrape each replica over an encrypted connection. Copy [alerts.yml](../examples/audit/alerts.yml) into your Prometheus rules directory, add its path to `rule_files`, reload Prometheus and route critical alerts to the on-call operator. Keep a separate alert for missing scrape targets. To validate the rules, run `promtool check rules alerts.yml` and `promtool test rules alerts.test.yml` from the example directory.

| Alert | Response |
| --- | --- |
| RushAuditBacklogGrowing | Check ClickHouse write latency and connectivity. Compare incoming volume with replay throughput. |
| RushAuditOutboxNearCapacity | At 80% of the payload limit, estimate time to exhaustion. Raise the limit only if the volume has enough space. |
| RushAuditDiskLow | At 16 MiB above the reserve, expand the volume or move unrelated data. Check quotas and free inodes too. |
| RushAuditWriteFailure | Inspect permissions, mount state, checkpoint errors, signing keys and ClickHouse availability. A durable row can still be retried. |
| RushAuditEventUnconfirmed | Treat any increase as a possible audit gap. Preserve evidence before restarting. |

## Respond to a possible gap

1. Record the replica, time window, API error logs and admin snapshot from `/api/v1/system/diagnostics`. The `audit` section includes pending rows and bytes, available disk space, reserve, failures and unconfirmed events. Preserve a protected snapshot of the outbox. Never edit or delete signed rows or the usage files to clear an alert.
2. Compare `rush_audit_unconfirmed_events_total` with `rush_audit_write_failures_total`. The first counts writes whose local durability could not be confirmed. The second also counts failed retries and checkpoint errors. Both reset on process restart. Retain logs externally in case a process exits between scrapes.
3. Restore storage and database access. Preserve the original directory and signing keys across restarts, including any previous keys needed for queued rows. If verification fails, stop manual changes and investigate the reported chain and sequence.
4. Watch the backlog drain, confirm `rush_audit_degraded` returns to zero and check that new audit activity arrives. Verify the chain. Reconcile the affected window against independent change records and request logs. Document any missing actions separately. Replay cannot reconstruct events that never reached durable storage.
