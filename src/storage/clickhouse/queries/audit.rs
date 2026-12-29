use crate::{
    audit::AuditRow,
    handlers::audit::{AuditQuery, ChainVerifier, ttl_horizon_nanos},
    query_builder::escape_string_literal,
};
// Filter before pagination, not in the UI. Historical ingestion failures and
// system activity remain in the append-only chain but are not user activity.
pub(crate) const USER_ACTIVITY_FILTER: &str = "actor_type != 'system' \
    AND NOT startsWith(action, 'ingest.') \
    AND NOT (action IN ('apikey.scope_denied', 'sre_agent.scope_denied') \
        AND JSONExtractString(metadata, 'signal') NOT IN ('', 'collector'))";

pub(crate) async fn list(
    client: &clickhouse::Client,
    params: &AuditQuery,
    limit: u64,
    offset: u64,
) -> clickhouse::error::Result<Vec<AuditRow>> {
    let where_clause = audit_where_clause(params);
    // Convert the DateTime64 `timestamp` to Int64 nanos for the driver, via a
    // subquery so the alias never collides with the source column of the same
    // name (ClickHouse 26.1 rejects `toUnixTimestamp64Nano(timestamp) AS timestamp`
    // with an AMBIGUOUS_COLUMN_NAME / block-structure-mismatch error).
    let sql = format!(
        "SELECT id, seq, chain_id, ts AS timestamp, tenant_id, \
         actor_id, actor_name, actor_type, action, resource_type, resource_id, outcome, \
         ip_address, user_agent, request_id, changes, description, metadata, key_id, segment_id, prev_hash, hash \
         FROM (SELECT *, toUnixTimestamp64Nano(timestamp) AS ts FROM audit_events {where_clause}) \
         ORDER BY ts DESC, id DESC LIMIT {limit} OFFSET {offset}"
    );

    client.query(&sql).fetch_all::<AuditRow>().await
}

pub(crate) fn audit_where_clause(params: &AuditQuery) -> String {
    let mut conds: Vec<String> = vec![USER_ACTIVITY_FILTER.to_string()];

    if let Some(from) = params.from.as_deref().filter(|s| !s.is_empty()) {
        conds.push(format!(
            "timestamp >= parseDateTime64BestEffort('{}')",
            escape_string_literal(from)
        ));
    }
    if let Some(to) = params.to.as_deref().filter(|s| !s.is_empty()) {
        conds.push(format!(
            "timestamp <= parseDateTime64BestEffort('{}')",
            escape_string_literal(to)
        ));
    }
    if let Some(actor) = params.actor.as_deref().filter(|s| !s.is_empty()) {
        let e = escape_string_literal(actor);
        conds.push(format!("(actor_id = '{e}' OR actor_name = '{e}')"));
    }
    if let Some(action) = params.action.as_deref().filter(|s| !s.is_empty()) {
        // Treat a trailing '.' or '*' as a prefix match; otherwise exact.
        if let Some(prefix) = action.strip_suffix('*').or_else(|| {
            if action.ends_with('.') {
                Some(action)
            } else {
                None
            }
        }) {
            conds.push(format!(
                "startsWith(action, '{}')",
                escape_string_literal(prefix)
            ));
        } else {
            conds.push(format!("action = '{}'", escape_string_literal(action)));
        }
    }
    if let Some(rt) = params.resource_type.as_deref().filter(|s| !s.is_empty()) {
        conds.push(format!("resource_type = '{}'", escape_string_literal(rt)));
    }
    if let Some(outcome) = params.outcome.as_deref().filter(|s| !s.is_empty()) {
        conds.push(format!("outcome = '{}'", escape_string_literal(outcome)));
    }
    if let Some(tid) = params.tenant_id.as_deref().filter(|s| !s.is_empty()) {
        conds.push(format!("tenant_id = '{}'", escape_string_literal(tid)));
    }
    if let Some(q) = params.q.as_deref().filter(|s| !s.is_empty()) {
        let e = escape_string_literal(&q.to_lowercase());
        conds.push(format!(
            "(positionCaseInsensitive(action, '{e}') > 0 \
              OR positionCaseInsensitive(description, '{e}') > 0 \
              OR positionCaseInsensitive(actor_name, '{e}') > 0)"
        ));
    }

    format!("WHERE {}", conds.join(" AND "))
}

/// Stream every row through [`ChainVerifier`] so memory stays bounded by the
/// number of chains, not the size of the audit table.
pub(crate) async fn verify_table<'a>(
    ch: &clickhouse::Client,
    live: (String, u64),
    secret_for_key: impl Fn(&str) -> Option<&'a [u8]>,
) -> clickhouse::error::Result<serde_json::Value> {
    let sql = "SELECT id, seq, chain_id, ts AS timestamp, tenant_id, \
         actor_id, actor_name, actor_type, action, resource_type, resource_id, outcome, \
         ip_address, user_agent, request_id, changes, description, metadata, key_id, segment_id, prev_hash, hash \
         FROM (SELECT *, toUnixTimestamp64Nano(timestamp) AS ts FROM audit_events) ORDER BY chain_id ASC, seq ASC";
    let mut cursor = ch.query(sql).fetch::<AuditRow>()?;
    let mut verifier = ChainVerifier::new(ttl_horizon_nanos());
    // This writer's own chain has no later start row; its live tail anchors it.
    verifier.anchor(live.0, live.1, i64::MAX);
    while let Some(row) = cursor.next().await? {
        verifier.push(&row, &secret_for_key);
    }
    Ok(verifier.result())
}

pub(crate) const CHAIN_TAILS: &str = "SELECT chain_id, s AS seq, h AS hash, t AS timestamp FROM (\
                 SELECT chain_id, max(seq) AS s, argMax(hash, seq) AS h, \
                 argMax(toUnixTimestamp64Nano(timestamp), seq) AS t \
                 FROM audit_events WHERE chain_id != ? GROUP BY chain_id) ORDER BY chain_id";

pub(crate) const ANCHOR_CHANGES: &str = "SELECT changes FROM audit_events WHERE action = ?";

pub(crate) const CHAIN_TAIL: &str = "SELECT seq, hash, key_id, segment_id FROM audit_events WHERE chain_id = ? ORDER BY seq DESC LIMIT 1";

pub(crate) const REQUIRED_KEYS: &str = "SELECT DISTINCT key_id FROM audit_events";

pub(crate) const ROW_BY_KEY: &str = "SELECT id, seq, chain_id, ts AS timestamp, tenant_id, actor_id, actor_name, actor_type, action, resource_type, resource_id, outcome, ip_address, user_agent, request_id, changes, description, metadata, key_id, segment_id, prev_hash, hash FROM (SELECT *, toUnixTimestamp64Nano(timestamp) AS ts FROM audit_events WHERE key_id = ?) ORDER BY seq DESC LIMIT 1";

pub(crate) const CONTAINS_ROW: &str =
    "SELECT count() FROM audit_events WHERE chain_id = ? AND seq = ? AND hash = ?";

pub(crate) const LEGACY_CHAIN: &str =
    "SELECT chain_id, seq FROM audit_events WHERE id = ? AND chain_id != '' LIMIT 1";

pub(crate) const HASH_AT_SEQ: &str =
    "SELECT hash FROM audit_events WHERE chain_id = ? AND seq = ? LIMIT 1";
