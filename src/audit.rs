//! Tamper-evident audit log.
//!
//! Audit events are written to the append-only `observability.audit_events`
//! table as hash-chained sequences: each process owns a unique `chain_id`.
//! Within that chain each row carries a monotonic `seq`, the
//! `prev_hash` of the row before it, and its own `hash`, where
//! `hash = HMAC_SHA256(secret, canonical(seq, prev_hash, fields))`.
//!
//! Because each `hash` covers the previous row's `hash`, any insertion,
//! deletion, reordering, or field mutation anywhere in the chain breaks every
//! `hash` from that point forward — making tampering detectable by
//! [`AuditLogger`]-side verification (see `verify` in `handlers::audit`).
//!
//! Writes within a process are serialized through an async mutex. An advisory
//! file lock also coordinates processes sharing an outbox directory. Before
//! delivery, every row is fsynced to
//! a local ordered outbox. ClickHouse outages therefore retain events for later
//! replay while readiness and metrics expose the degraded state.

mod storage;

use crate::storage::queries::audit as audit_sql;
use crate::timestamps::TimestampExt;
use clickhouse::Client;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::{Mutex, Notify, Semaphore};

use axum::http::{HeaderMap, HeaderValue};
use std::net::IpAddr;

use crate::self_metrics::SelfMetrics;

type HmacSha256 = Hmac<Sha256>;

/// The reserved tenant id/name that owns audit rows. Locked down everywhere
/// (see `resolve_tenant_from_headers` and `ensure_audit_tenant`): it can never
/// be selected as an ingest/query target via the public API.
pub const AUDIT_TENANT: &str = "_audit";

/// In-memory tail of the hash chain, guarded by a mutex so each `log` call
/// reads + advances it atomically.
#[derive(Default)]
struct ChainState {
    last_seq: u64,
    last_hash: String,
    key_id: String,
    segment_id: String,
}

/// Serialized, hash-chaining audit writer. Construct once at startup and share
/// via `Arc` (it lives on `AppState`).
#[derive(Clone)]
pub struct AuditLogger {
    ch: Client,
    /// Unique per process lifetime. Restarts replay old chains before writing
    /// a new one; no two replicas allocate sequences in the same chain.
    chain_id: String,
    current_key_id: String,
    keys: Arc<HashMap<String, Vec<u8>>>,
    spool_dir: PathBuf,
    spool_max_bytes: u64,
    storage: Arc<storage::Storage>,
    degraded: Arc<AtomicBool>,
    pending_events: Arc<AtomicU64>,
    pending_bytes: Arc<AtomicU64>,
    write_failures: Arc<AtomicU64>,
    metrics: Arc<SelfMetrics>,
    persist_slots: Arc<Semaphore>,
    replay_slots: Arc<Semaphore>,
    replay_wakeup: Arc<Notify>,
    state: Arc<Mutex<ChainState>>,
    failures: Arc<FailureAggregator>,
}

/// Unauthenticated failures (no actor id) can be triggered by anyone, and each
/// row costs several fsyncs on a serialized writer. Repeats of the same action
/// from the same client inside one window are counted in memory and written as
/// a single summary row when the window closes. Credential denials in
/// [`THROTTLED_DENIALS`] are counted per actor (API key id) the same way.
struct FailureAggregator {
    window: Duration,
    max_clients: usize,
    buckets: std::sync::Mutex<HashMap<(String, String), FailureBucket>>,
}

struct FailureBucket {
    first: AuditEvent,
    repeats: u64,
    /// Distinct non-empty actor names seen in the window, capped.
    names: Vec<String>,
}

/// Cap on distinct actor names listed in one summary row.
const MAX_SUMMARY_NAMES: usize = 100;

/// Client key shared by every new client once `max_clients` are tracked.
const OVERFLOW_CLIENT: &str = "*";

/// Per-request denials of a valid credential. A key holder can repeat these
/// at request rate, so they are throttled per actor like anonymous failures.
const THROTTLED_DENIALS: &[&str] = &["apikey.scope_denied", "llm.auth_denied"];

impl Default for FailureAggregator {
    fn default() -> Self {
        Self::new(Duration::from_secs(60), 1024)
    }
}

impl FailureAggregator {
    fn new(window: Duration, max_clients: usize) -> Self {
        Self {
            window,
            max_clients,
            buckets: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn applies_to(ev: &AuditEvent) -> bool {
        ev.outcome == "failure"
            && (ev.actor_id.is_empty() || THROTTLED_DENIALS.contains(&ev.action.as_str()))
    }

    /// Returns the bucket key when `ev` opens a new window and must be written
    /// now, or `None` when it was counted into an open window.
    fn admit(&self, ev: &AuditEvent) -> Option<(String, String)> {
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        let client = if !ev.actor_id.is_empty() {
            format!("actor:{}", ev.actor_id)
        } else if ev.action.starts_with("auth.login.") {
            // The attempted username is the target. Never merge two accounts'
            // failures or lockouts into one row.
            format!("{}\nname:{}", ev.ip_address, ev.actor_name)
        } else {
            ev.ip_address.clone()
        };
        let mut key = (ev.action.clone(), client);
        // Past the bound, new clients share one bucket per action. Actions are
        // code literals, so the map holds at most max_clients + actions entries.
        if !buckets.contains_key(&key) && buckets.len() >= self.max_clients {
            key.1 = OVERFLOW_CLIENT.to_string();
        }
        if let Some(bucket) = buckets.get_mut(&key) {
            bucket.repeats += 1;
            if !ev.actor_name.is_empty()
                && bucket.names.len() < MAX_SUMMARY_NAMES
                && !bucket.names.contains(&ev.actor_name)
            {
                bucket.names.push(ev.actor_name.clone());
            }
            return None;
        }
        buckets.insert(
            key.clone(),
            FailureBucket {
                first: ev.clone(),
                repeats: 0,
                names: Some(ev.actor_name.clone())
                    .filter(|name| !name.is_empty())
                    .into_iter()
                    .collect(),
            },
        );
        Some(key)
    }

    /// Close a window, returning the summary row to write if it had repeats.
    fn close(&self, key: &(String, String)) -> Option<AuditEvent> {
        let bucket = self
            .buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key)?;
        if bucket.repeats == 0 {
            return None;
        }
        let overflow = key.1 == OVERFLOW_CLIENT;
        let mut summary = bucket.first;
        if overflow {
            // The bucket mixes several clients and actors; don't attribute it
            // to the first one. Its distinct names go into the metadata.
            summary.ip_address.clear();
            summary.user_agent.clear();
            summary.actor_id.clear();
            summary.actor_name.clear();
            summary.resource_id.clear();
        }
        summary.request_id.clear();
        Some(
            summary
                .description(format!(
                    "{} more '{}' failures within {}s were aggregated into this row",
                    bucket.repeats,
                    key.0,
                    self.window.as_secs()
                ))
                .metadata(
                    serde_json::json!({
                        "aggregated_repeats": bucket.repeats,
                        "window_seconds": self.window.as_secs_f64(),
                        "multiple_clients": overflow,
                        "actor_names": bucket.names,
                    })
                    .to_string(),
                ),
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AuditHealth {
    pub ready: bool,
    pub pending_events: u64,
    pub pending_bytes: u64,
    pub max_bytes: u64,
    pub write_failures: u64,
    pub unconfirmed_events: u64,
    pub disk_available_bytes: u64,
    pub disk_reserve_bytes: u64,
}

/// Actor-id prefix for API keys acting as principals (`apikey:<key id>`).
/// [`AuditEvent::actor`] records such actors as `api_key`, so handlers that
/// build events with `"user"` stay correct when a service account calls them.
pub const API_KEY_ACTOR_PREFIX: &str = "apikey:";

/// One audit event to record. All fields are `String`; use `Default` +
/// struct-update syntax or [`AuditEvent::new`] + setters to build one.
///
/// `tenant_id` is the AFFECTED tenant (e.g. the user's tenant on login), not
/// where the row is stored — every row lives in `observability.audit_events`.
#[derive(Debug, Clone, Default)]
pub struct AuditEvent {
    pub tenant_id: String,
    pub actor_id: String,
    pub actor_name: String,
    /// One of: `user` | `system` | `api_key` | `anonymous`.
    pub actor_type: String,
    /// Dotted action name, e.g. `auth.login.failure`, `user.create`.
    pub action: String,
    pub resource_type: String,
    pub resource_id: String,
    /// `success` | `failure`.
    pub outcome: String,
    pub ip_address: String,
    pub user_agent: String,
    pub request_id: String,
    /// JSON before/after diff (secrets MUST be redacted before this point).
    pub changes: String,
    pub description: String,
    /// Free-form JSON metadata.
    pub metadata: String,
}

impl AuditEvent {
    /// Attribute a request to the principal already selected by tenant
    /// middleware. Credential values never enter the audit event.
    pub fn for_request(action: impl Into<String>, identity: &crate::RequestIdentity) -> Self {
        let event = if identity.authenticated
            && !identity.actor_id.is_empty()
            && matches!(identity.actor_type.as_str(), "user" | "api_key")
        {
            Self::new(action, &identity.actor_type).actor(&identity.actor_id, &identity.actor_name)
        } else {
            Self::new(action, "anonymous")
        };
        event.tenant(&identity.tenant_id)
    }

    /// Start a new event with the required `action` + `actor_type`. Defaults
    /// `tenant_id` to the reserved audit tenant and `outcome` to `success`.
    pub fn new(action: impl Into<String>, actor_type: impl Into<String>) -> Self {
        AuditEvent {
            action: action.into(),
            actor_type: actor_type.into(),
            tenant_id: AUDIT_TENANT.to_string(),
            outcome: "success".to_string(),
            ..Default::default()
        }
    }

    pub fn tenant(mut self, v: impl Into<String>) -> Self {
        self.tenant_id = v.into();
        self
    }
    pub fn actor(mut self, id: impl Into<String>, name: impl Into<String>) -> Self {
        self.actor_id = id.into();
        self.actor_name = name.into();
        if self.actor_type == "user" && self.actor_id.starts_with(API_KEY_ACTOR_PREFIX) {
            self.actor_type = "api_key".to_string();
        }
        self
    }
    pub fn actor_name(mut self, v: impl Into<String>) -> Self {
        self.actor_name = v.into();
        self
    }
    pub fn resource(mut self, rtype: impl Into<String>, rid: impl Into<String>) -> Self {
        self.resource_type = rtype.into();
        self.resource_id = rid.into();
        self
    }
    pub fn outcome(mut self, v: impl Into<String>) -> Self {
        self.outcome = v.into();
        self
    }
    pub fn description(mut self, v: impl Into<String>) -> Self {
        self.description = v.into();
        self
    }
    pub fn changes(mut self, v: impl Into<String>) -> Self {
        self.changes = v.into();
        self
    }
    pub fn metadata(mut self, v: impl Into<String>) -> Self {
        self.metadata = v.into();
        self
    }
    /// Apply ip / user-agent / request-id extracted from request headers.
    pub fn context(mut self, ctx: (String, String, String)) -> Self {
        self.ip_address = ctx.0;
        self.user_agent = ctx.1;
        self.request_id = ctx.2;
        self
    }
}

/// A fully materialized audit row, ready to hash + insert. Built once so the
/// `id`/`timestamp` that go into the canonical string are the SAME values
/// written to the table (otherwise verification would never reproduce them).
#[derive(Debug, Clone, clickhouse::Row, serde::Serialize, serde::Deserialize)]
pub struct AuditRow {
    pub id: String,
    pub seq: u64,
    /// Empty for the historical global chain. Default also reads old outboxes.
    #[serde(default)]
    pub chain_id: String,
    /// Nanosecond unix timestamp (DateTime64(9) is encoded as i64 ns by the driver).
    pub timestamp: i64,
    pub tenant_id: String,
    pub actor_id: String,
    pub actor_name: String,
    pub actor_type: String,
    pub action: String,
    pub resource_type: String,
    pub resource_id: String,
    pub outcome: String,
    pub ip_address: String,
    pub user_agent: String,
    pub request_id: String,
    pub changes: String,
    pub description: String,
    pub metadata: String,
    /// Selects the HMAC verification key without exposing key material.
    pub key_id: String,
    /// Stable for one signing-key segment; changes on planned key rotation.
    pub segment_id: String,
    pub prev_hash: String,
    pub hash: String,
}

/// Canonical, deterministic serialization of an audit row for hashing.
///
/// FORMAT (stable — do not change without a chain migration): newline-joined
/// `key=value` pairs in this FIXED order, each value percent-style escaped so a
/// literal newline or backslash in a field cannot forge a field boundary:
///
/// ```text
/// seq=<u64>\n
/// prev_hash=<hex>\n
/// id=<uuid>\n
/// timestamp=<i64 ns>\n
/// tenant_id=<v>\n
/// actor_id=<v>\n
/// actor_name=<v>\n
/// actor_type=<v>\n
/// action=<v>\n
/// resource_type=<v>\n
/// resource_id=<v>\n
/// outcome=<v>\n
/// ip_address=<v>\n
/// user_agent=<v>\n
/// request_id=<v>\n
/// changes=<v>\n
/// description=<v>\n
/// metadata=<v>
/// ```
///
/// The trailing field has no newline. `hash` and `prev_hash`-as-its-own-field
/// are excluded from `<v>` escaping concerns because `prev_hash` is hex and
/// `hash` is the output, never an input.
fn canonical(row: &AuditRow) -> String {
    fn esc(s: &str) -> String {
        // Escape backslash first, then newline, so the inverse is unambiguous.
        s.replace('\\', "\\\\").replace('\n', "\\n")
    }
    let mut out = String::with_capacity(512);
    out.push_str(&format!("seq={}\n", row.seq));
    out.push_str(&format!("prev_hash={}\n", row.prev_hash));
    out.push_str(&format!("id={}\n", esc(&row.id)));
    out.push_str(&format!("timestamp={}\n", row.timestamp));
    out.push_str(&format!("tenant_id={}\n", esc(&row.tenant_id)));
    out.push_str(&format!("actor_id={}\n", esc(&row.actor_id)));
    out.push_str(&format!("actor_name={}\n", esc(&row.actor_name)));
    out.push_str(&format!("actor_type={}\n", esc(&row.actor_type)));
    out.push_str(&format!("action={}\n", esc(&row.action)));
    out.push_str(&format!("resource_type={}\n", esc(&row.resource_type)));
    out.push_str(&format!("resource_id={}\n", esc(&row.resource_id)));
    out.push_str(&format!("outcome={}\n", esc(&row.outcome)));
    out.push_str(&format!("ip_address={}\n", esc(&row.ip_address)));
    out.push_str(&format!("user_agent={}\n", esc(&row.user_agent)));
    out.push_str(&format!("request_id={}\n", esc(&row.request_id)));
    out.push_str(&format!("changes={}\n", esc(&row.changes)));
    out.push_str(&format!("description={}\n", esc(&row.description)));
    out.push_str(&format!("metadata={}", esc(&row.metadata)));
    // Rows written before QAPI-SEC-11 have empty key/segment columns after the
    // additive schema migration. Preserve their original canonical format so
    // verification remains valid. New segments bind both identifiers.
    if !row.key_id.is_empty() || !row.segment_id.is_empty() {
        out.push_str(&format!("\nkey_id={}", esc(&row.key_id)));
        out.push_str(&format!("\nsegment_id={}", esc(&row.segment_id)));
    }
    // Keep legacy hashes byte-for-byte stable. New rows bind their writer's
    // identity so they cannot be moved between chains without detection.
    if !row.chain_id.is_empty() {
        out.push_str(&format!("\nchain_id={}", esc(&row.chain_id)));
    }
    out
}

/// Compute the chain hash for a row given the secret. Pure function shared by
/// the writer ([`AuditLogger::log`]) and the verifier (`handlers::audit::verify_audit`).
pub fn compute_hash(secret: &[u8], row: &AuditRow) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(canonical(row).as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Action of the row a writer adds at startup to record the tails of the other
/// chains. Verification then reports rows deleted from the end of those chains,
/// or a whole chain deleted, even though no later row of theirs links to them.
pub const CHAIN_START_ACTION: &str = "audit.chain_start";

/// The newest row of one chain, as recorded in a [`CHAIN_START_ACTION`] row.
#[derive(Debug, Clone, PartialEq, clickhouse::Row, serde::Serialize, serde::Deserialize)]
pub struct ChainTail {
    pub chain_id: String,
    pub seq: u64,
    pub hash: String,
    /// Nanosecond unix timestamp of that row.
    pub timestamp: i64,
}

/// Tails recorded by one [`CHAIN_START_ACTION`] row's `changes`.
pub fn chain_start_tails(changes: &str) -> Vec<ChainTail> {
    #[derive(serde::Deserialize)]
    struct Changes {
        previous_chains: Vec<ChainTail>,
    }
    serde_json::from_str::<Changes>(changes)
        .map(|changes| changes.previous_chains)
        .unwrap_or_default()
}

/// Keep only tails that grew past what earlier chain-start rows recorded, so
/// each start row lists the chains that changed since, not every chain ever.
fn unanchored_tails(tails: Vec<ChainTail>, chain_starts: &[String]) -> Vec<ChainTail> {
    let mut anchored = HashMap::<String, u64>::new();
    for tail in chain_starts
        .iter()
        .flat_map(|changes| chain_start_tails(changes))
    {
        let seq = anchored.entry(tail.chain_id).or_default();
        *seq = (*seq).max(tail.seq);
    }
    tails
        .into_iter()
        .filter(|tail| {
            anchored
                .get(&tail.chain_id)
                .is_none_or(|seq| tail.seq > *seq)
        })
        .collect()
}

fn is_production_environment(value: Option<&str>) -> bool {
    !matches!(
        value
            .map(|item| item.trim().to_ascii_lowercase())
            .as_deref(),
        Some("development" | "dev" | "local" | "test")
    )
}

fn validate_current_secret(secret: &str, production: bool) -> anyhow::Result<()> {
    if secret.len() < 32 && production {
        anyhow::bail!("RUSH_AUDIT_HMAC_SECRET must contain at least 32 bytes in production");
    }
    Ok(())
}

fn valid_key_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn load_key_config() -> anyhow::Result<(String, HashMap<String, Vec<u8>>)> {
    let environment = std::env::var("RUSH_ENVIRONMENT").ok();
    let production = is_production_environment(environment.as_deref());
    let current_key_id =
        std::env::var("RUSH_AUDIT_HMAC_KEY_ID").unwrap_or_else(|_| "primary".to_string());
    if !valid_key_id(&current_key_id) || current_key_id == "legacy" {
        anyhow::bail!(
            "RUSH_AUDIT_HMAC_KEY_ID must be 1-64 ASCII letters, digits, '.', '_' or '-' and may not be 'legacy'"
        );
    }

    let current_secret = std::env::var("RUSH_AUDIT_HMAC_SECRET").unwrap_or_default();
    validate_current_secret(&current_secret, production)?;
    if current_secret.len() < 32 {
        tracing::warn!(
            "RUSH_AUDIT_HMAC_SECRET is absent or weak; audit integrity is development-only"
        );
    }

    let mut keys: HashMap<String, Vec<u8>> = match std::env::var("RUSH_AUDIT_HMAC_PREVIOUS_KEYS") {
        Ok(value) if !value.trim().is_empty() => {
            let parsed: HashMap<String, String> = serde_json::from_str(&value).map_err(|_| {
                anyhow::anyhow!(
                    "RUSH_AUDIT_HMAC_PREVIOUS_KEYS must be a JSON object of key-id to secret"
                )
            })?;
            let mut result = HashMap::new();
            for (key_id, secret) in parsed {
                if !valid_key_id(&key_id) {
                    anyhow::bail!("invalid previous audit HMAC key id '{key_id}'");
                }
                if secret.len() < 32 {
                    anyhow::bail!("previous audit HMAC key '{key_id}' is shorter than 32 bytes");
                }
                result.insert(key_id, secret.into_bytes());
            }
            result
        }
        _ => HashMap::new(),
    };
    if keys.contains_key(&current_key_id) {
        anyhow::bail!("current audit key id must not also appear in previous keys");
    }
    keys.insert(current_key_id.clone(), current_secret.into_bytes());
    Ok((current_key_id, keys))
}

fn key_for_id<'a>(
    keys: &'a HashMap<String, Vec<u8>>,
    current_key_id: &str,
    row_key_id: &str,
) -> Option<&'a [u8]> {
    if row_key_id.is_empty() {
        keys.get("legacy")
            .or_else(|| keys.get(current_key_id))
            .map(Vec::as_slice)
    } else {
        keys.get(row_key_id).map(Vec::as_slice)
    }
}

fn create_private_directory(path: &Path) -> anyhow::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                anyhow::bail!("audit spool path must be a regular directory");
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => fs::create_dir_all(path)?,
        Err(error) => return Err(error.into()),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn pending_files(path: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let candidate = entry.path();
        if candidate.extension().and_then(|ext| ext.to_str()) == Some("json") {
            let file_type = entry.file_type()?;
            if file_type.is_symlink() || !file_type.is_file() {
                anyhow::bail!("audit spool entry must be a regular file");
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&candidate, fs::Permissions::from_mode(0o600))?;
            }
            files.push(candidate);
        }
    }
    files.sort();
    Ok(files)
}

fn read_spool_row(path: &Path) -> anyhow::Result<(AuditRow, u64)> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        anyhow::bail!("audit spool entry must be a regular file");
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let mut payload = Vec::with_capacity(metadata.len() as usize);
    options.open(path)?.read_to_end(&mut payload)?;
    let row = serde_json::from_slice::<AuditRow>(&payload).map_err(|error| {
        anyhow::anyhow!("invalid audit outbox file {}: {error}", path.display())
    })?;
    Ok((row, payload.len() as u64))
}

#[cfg(test)]
thread_local! { static USAGE_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

fn spool_usage(path: &Path) -> anyhow::Result<(u64, u64)> {
    #[cfg(test)]
    USAGE_SCANS.with(|count| count.set(count.get() + 1));
    let files = pending_files(path)?;
    let mut bytes = 0_u64;
    for file in &files {
        bytes = bytes.saturating_add(fs::metadata(file)?.len());
    }
    Ok((files.len() as u64, bytes))
}

#[derive(serde::Serialize, serde::Deserialize)]
struct OutboxUsage {
    events: u64,
    bytes: u64,
}

fn private_file(path: &Path, truncate: bool) -> anyhow::Result<fs::File> {
    let mut options = OpenOptions::new();
    options.create(true).write(true).truncate(truncate);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    Ok(options.open(path)?)
}

// All index operations run under the cross-process outbox lock. A durable
// dirty marker precedes every file mutation, so a crash cannot make a stale
// checkpoint authoritative. The next holder rebuilds it from actual files.
fn mark_usage_dirty(path: &Path) -> anyhow::Result<()> {
    private_file(&path.join(".usage.dirty"), false)?.sync_all()?;
    sync_directory(path)
}

fn write_usage(path: &Path, usage: &OutboxUsage) -> anyhow::Result<()> {
    let mut file = private_file(&path.join(".usage.tmp"), true)?;
    file.write_all(&serde_json::to_vec(usage)?)?;
    file.sync_all()?;
    fs::rename(path.join(".usage.tmp"), path.join(".usage"))?;
    sync_directory(path)?;
    match fs::remove_file(path.join(".usage.dirty")) {
        Ok(()) => sync_directory(path)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn read_usage(path: &Path) -> anyhow::Result<OutboxUsage> {
    if !path.join(".usage.dirty").try_exists()? {
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW);
        }
        match options.open(path.join(".usage")) {
            Ok(file) => {
                if !file.metadata()?.is_file() {
                    anyhow::bail!("audit usage checkpoint must be a regular file");
                }
                if let Ok(usage) = serde_json::from_reader(file.take(4096)) {
                    return Ok(usage);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    let (events, bytes) = spool_usage(path)?;
    let usage = OutboxUsage { events, bytes };
    write_usage(path, &usage)?;
    Ok(usage)
}

fn sync_directory(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

/// Each call opens a separate descriptor, so flock also excludes other logger
/// instances in this process. Closing the descriptor releases it on error or
/// cancellation. Never unlink the lock file, which would create a second lock.
async fn lock_spool_directory(path: &Path) -> anyhow::Result<fs::File> {
    lock_named_directory(path, ".lock").await
}

async fn lock_named_directory(path: &Path, name: &str) -> anyhow::Result<fs::File> {
    let mut options = OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::{fs::OpenOptionsExt, io::AsRawFd};
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        let file = options.open(path.join(name))?;
        loop {
            // SAFETY: file owns a live descriptor for the duration of the call.
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                return Ok(file);
            }
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::WouldBlock {
                return Err(error.into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    #[cfg(not(unix))]
    anyhow::bail!("audit outbox locking requires a Unix platform")
}

impl AuditLogger {
    /// Validate existing signing keys and recover the durable outbox before
    /// starting this process's independent chain. Recovery errors fail startup;
    /// an unreadable previous tail is never treated as an empty chain.
    pub async fn new(ch: Client, metrics: Arc<SelfMetrics>) -> anyhow::Result<Self> {
        let (current_key_id, keys) = load_key_config()?;
        let spool_dir = PathBuf::from(
            std::env::var("RUSH_AUDIT_SPOOL_DIR")
                .unwrap_or_else(|_| "./data/audit-spool".to_string()),
        );
        let spool_max_bytes = std::env::var("RUSH_AUDIT_SPOOL_MAX_BYTES")
            .ok()
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|_| anyhow::anyhow!("RUSH_AUDIT_SPOOL_MAX_BYTES must be an integer"))?
            .unwrap_or(256 * 1024 * 1024);
        if spool_max_bytes < 1024 * 1024 {
            anyhow::bail!("RUSH_AUDIT_SPOOL_MAX_BYTES must be at least 1048576");
        }
        let reserve = match std::env::var("RUSH_AUDIT_SPOOL_RESERVE_BYTES") {
            Ok(value) => value.parse::<u64>().map_err(|_| {
                anyhow::anyhow!("RUSH_AUDIT_SPOOL_RESERVE_BYTES must be a non-negative integer")
            })?,
            Err(std::env::VarError::NotPresent) => storage::DEFAULT_RESERVE,
            Err(error) => return Err(error.into()),
        };
        Self::open(
            ch,
            metrics,
            current_key_id,
            keys,
            spool_dir,
            spool_max_bytes,
            reserve,
        )
        .await
    }

    async fn open(
        ch: Client,
        metrics: Arc<SelfMetrics>,
        current_key_id: String,
        keys: HashMap<String, Vec<u8>>,
        spool_dir: PathBuf,
        spool_max_bytes: u64,
        reserve: u64,
    ) -> anyhow::Result<Self> {
        create_private_directory(&spool_dir)?;
        let replay_lock = lock_named_directory(&spool_dir, ".delivery.lock").await?;
        let _spool_lock = lock_spool_directory(&spool_dir).await?;
        let migrated = crate::migrations::upgrade_audit_writer_chains(&ch).await?;
        let required_key_ids = Self::load_required_key_ids(&ch).await?;
        for key_id in &required_key_ids {
            if key_for_id(&keys, &current_key_id, key_id).is_none() {
                anyhow::bail!(
                    "audit verification key '{}' is unavailable; add it to RUSH_AUDIT_HMAC_PREVIOUS_KEYS before rotating keys",
                    if key_id.is_empty() { "legacy" } else { &key_id }
                );
            }
        }
        Self::validate_configured_keys(&ch, &keys, &current_key_id, &required_key_ids).await?;

        let (pending_events, pending_bytes) = spool_usage(&spool_dir)?;
        write_usage(
            &spool_dir,
            &OutboxUsage {
                events: pending_events,
                bytes: pending_bytes,
            },
        )?;
        let logger = AuditLogger {
            ch,
            chain_id: uuid::Uuid::new_v4().to_string(),
            current_key_id,
            keys: Arc::new(keys),
            spool_dir,
            spool_max_bytes,
            storage: Arc::new(storage::Storage::new(reserve)),
            degraded: Arc::new(AtomicBool::new(pending_events > 0)),
            pending_events: Arc::new(AtomicU64::new(pending_events)),
            pending_bytes: Arc::new(AtomicU64::new(pending_bytes)),
            write_failures: Arc::new(AtomicU64::new(0)),
            metrics,
            persist_slots: Arc::new(Semaphore::new(1)),
            replay_slots: Arc::new(Semaphore::new(1)),
            replay_wakeup: Arc::new(Notify::new()),
            state: Arc::new(Mutex::new(ChainState::default())),
            failures: Arc::default(),
        };
        logger
            .metrics
            .inc_counter("rush_audit_write_failures_total", &[], 0);
        logger
            .metrics
            .inc_counter("rush_audit_unconfirmed_events_total", &[], 0);
        logger.publish_metrics();
        let rechained = logger.recover_spool().await?;
        drop(_spool_lock);
        drop(replay_lock);
        if !rechained.is_empty() {
            tracing::warn!(
                rows = rechained.len(),
                "moved legacy audit outbox rows from a forked pre-0.1.8 chain onto this writer's chain"
            );
            logger
                .log(
                    AuditEvent::new("audit.outbox_rechain", "system")
                        .resource("table", "audit_events")
                        .outcome("success")
                        .changes(serde_json::json!({ "rows": rechained }).to_string()),
                )
                .await;
        }
        if migrated {
            logger
                .log(
                    AuditEvent::new("schema.migrate", "system")
                        .resource("table", "audit_events")
                        .changes(
                            serde_json::json!({
                                "migration": "audit_writer_chains",
                                "added_column": "chain_id",
                                "legacy_default": ""
                            })
                            .to_string(),
                        ),
                )
                .await;
        }
        if let Err(error) = logger.anchor_previous_chains().await {
            // The next writer start records these tails instead.
            tracing::error!(%error, "audit chain tails were not recorded at startup");
        }
        if let Err(error) = logger.retry_pending().await {
            tracing::error!(%error, "audit outbox replay deferred; readiness is degraded");
        }
        Ok(logger)
    }

    /// Record the tail of every other chain that grew since it was last recorded.
    async fn anchor_previous_chains(&self) -> anyhow::Result<()> {
        let tails = self
            .ch
            .query(audit_sql::CHAIN_TAILS)
            .bind(&self.chain_id)
            .fetch_all::<ChainTail>()
            .await?;
        let chain_starts = self
            .ch
            .query(audit_sql::ANCHOR_CHANGES)
            .bind(CHAIN_START_ACTION)
            .fetch_all::<String>()
            .await?;
        let previous = unanchored_tails(tails, &chain_starts);
        if !previous.is_empty() {
            self.log(
                AuditEvent::new(CHAIN_START_ACTION, "system")
                    .resource("table", "audit_events")
                    .changes(serde_json::json!({ "previous_chains": previous }).to_string()),
            )
            .await;
        }
        Ok(())
    }

    /// This writer's chain and a seq that ClickHouse must already hold. Rows
    /// persisted up to `last_seq` and not yet delivered are still counted in
    /// the outbox, so read `last_seq` first and subtract the pending count.
    pub async fn delivered_floor(&self) -> (String, u64) {
        let last_seq = self.state.lock().await.last_seq;
        let pending = self.pending_events.load(Ordering::Relaxed);
        (self.chain_id.clone(), last_seq.saturating_sub(pending))
    }

    async fn load_chain_tail(ch: &Client, chain_id: &str) -> anyhow::Result<ChainState> {
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct Tail {
            seq: u64,
            hash: String,
            key_id: String,
            segment_id: String,
        }
        match ch
            .query(audit_sql::CHAIN_TAIL)
            .bind(chain_id)
            .fetch_one::<Tail>()
            .await
        {
            Ok(t) => Ok(ChainState {
                last_seq: t.seq,
                last_hash: t.hash,
                key_id: t.key_id,
                segment_id: t.segment_id,
            }),
            Err(clickhouse::error::Error::RowNotFound) => Ok(ChainState {
                last_seq: 0,
                last_hash: String::new(),
                key_id: String::new(),
                segment_id: String::new(),
            }),
            Err(error) => Err(anyhow::anyhow!(
                "audit chain tail could not be read; refusing to restart the chain: {error}"
            )),
        }
    }

    async fn load_required_key_ids(ch: &Client) -> anyhow::Result<Vec<String>> {
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct KeyRow {
            key_id: String,
        }
        ch.query(audit_sql::REQUIRED_KEYS)
            .fetch_all::<KeyRow>()
            .await
            .map(|rows| rows.into_iter().map(|row| row.key_id).collect())
            .map_err(|error| {
                anyhow::anyhow!(
                    "audit verification key inventory could not be read; refusing startup: {error}"
                )
            })
    }

    async fn validate_configured_keys(
        ch: &Client,
        keys: &HashMap<String, Vec<u8>>,
        current_key_id: &str,
        required_key_ids: &[String],
    ) -> anyhow::Result<()> {
        for key_id in required_key_ids {
            let row = ch
                .query(audit_sql::ROW_BY_KEY)
                .bind(key_id)
                .fetch_one::<AuditRow>()
                .await
                .map_err(|error| {
                    anyhow::anyhow!("audit key validation row could not be read: {error}")
                })?;
            let secret = key_for_id(keys, current_key_id, key_id)
                .expect("required audit keys were checked before validation");
            if compute_hash(secret, &row) != row.hash {
                anyhow::bail!(
                    "audit HMAC key '{}' does not verify existing rows",
                    if key_id.is_empty() { "legacy" } else { key_id }
                );
            }
        }
        Ok(())
    }

    /// Returns a summary of legacy rows moved onto this process's chain, for
    /// the caller to record once the outbox lock is released.
    async fn recover_spool(&self) -> anyhow::Result<Vec<serde_json::Value>> {
        let files = pending_files(&self.spool_dir)?;
        let mut tails = HashMap::<String, ChainState>::new();
        let mut rechained = Vec::new();
        for path in files {
            let (row, bytes) = read_spool_row(&path)?;
            if !tails.contains_key(&row.chain_id) {
                tails.insert(
                    row.chain_id.clone(),
                    Self::load_chain_tail(&self.ch, &row.chain_id).await?,
                );
            }
            // Match the hash too: a legacy chain forked by pre-0.1.8 replicas
            // holds several rows per sequence.
            let delivered = self
                .ch
                .query(audit_sql::CONTAINS_ROW)
                .bind(&row.chain_id)
                .bind(row.seq)
                .bind(&row.hash)
                .fetch_one::<u64>()
                .await?
                > 0;
            if delivered {
                self.remove_spool_file(&path, bytes)?;
                continue;
            }
            let state = tails.get_mut(&row.chain_id).expect("chain tail loaded");
            let links = row.seq == state.last_seq + 1 && row.prev_hash == state.last_hash;
            if !links && !row.chain_id.is_empty() {
                if row.seq <= state.last_seq {
                    anyhow::bail!(
                        "audit outbox row {} conflicts with the persisted chain",
                        row.seq
                    );
                }
                anyhow::bail!("audit outbox ordering/link failure at sequence {}", row.seq);
            }
            let secret = self
                .secret_for_key(&row.key_id)
                .ok_or_else(|| anyhow::anyhow!("missing audit key '{}'", row.key_id))?;
            if compute_hash(secret, &row) != row.hash {
                anyhow::bail!("audit outbox integrity failure at sequence {}", row.seq);
            }
            if !links {
                // Pre-0.1.8 replicas shared the legacy chain, so its outboxes
                // can hold rows from a losing fork. Writer chains cannot fork.
                rechained.push(self.rechain_legacy_row(row).await?);
                self.remove_spool_file(&path, bytes)?;
                continue;
            }
            state.last_seq = row.seq;
            state.last_hash = row.hash;
            state.key_id = row.key_id;
            state.segment_id = row.segment_id;
        }
        Ok(rechained)
    }

    /// Re-sign a verified legacy outbox row as the next entry of this process's
    /// chain, keeping its id, time, and event fields, and insert it before the
    /// caller deletes the outbox file. A retry after a crash finds the id.
    async fn rechain_legacy_row(&self, legacy: AuditRow) -> anyhow::Result<serde_json::Value> {
        let mut summary = serde_json::json!({
            "id": legacy.id,
            "action": legacy.action,
            "legacy_seq": legacy.seq,
            "legacy_prev_hash": legacy.prev_hash,
            "legacy_hash": legacy.hash,
        });
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct Moved {
            chain_id: String,
            seq: u64,
        }
        if let Some(moved) = self
            .ch
            .query(audit_sql::LEGACY_CHAIN)
            .bind(&legacy.id)
            .fetch_optional::<Moved>()
            .await?
        {
            summary["chain_id"] = moved.chain_id.into();
            summary["seq"] = moved.seq.into();
            return Ok(summary);
        }
        let mut state = self.state.lock().await;
        if state.segment_id.is_empty() || state.key_id != self.current_key_id {
            state.segment_id = uuid::Uuid::new_v4().to_string();
        }
        let mut row = AuditRow {
            seq: state.last_seq + 1,
            chain_id: self.chain_id.clone(),
            key_id: self.current_key_id.clone(),
            segment_id: state.segment_id.clone(),
            prev_hash: state.last_hash.clone(),
            hash: String::new(),
            ..legacy
        };
        let secret = self
            .secret_for_key(&self.current_key_id)
            .expect("current audit key is always configured");
        row.hash = compute_hash(secret, &row);
        self.insert_durable(&row).await?;
        state.last_seq = row.seq;
        state.last_hash = row.hash.clone();
        state.key_id = row.key_id.clone();
        summary["chain_id"] = row.chain_id.into();
        summary["seq"] = row.seq.into();
        Ok(summary)
    }

    // Never inherit fire-and-forget ingestion settings. end() must mean
    // durable storage before we remove the only local copy.
    async fn insert_durable(&self, row: &AuditRow) -> anyhow::Result<()> {
        let durable = self
            .ch
            .clone()
            .with_setting("async_insert", "0")
            .with_setting("wait_for_async_insert", "1");
        // The outbox repeats a row until it is confirmed. The hash names the row,
        // so replicated ClickHouse stores a repeat once.
        crate::replicated_write::insert_rows::<AuditRow>(
            &durable,
            "audit_events",
            Some(&row.hash),
            std::slice::from_ref(row),
        )
        .await?;
        Ok(())
    }

    /// Record an audit event. Serialized via the chain mutex.
    ///
    /// NON-BLOCKING CONTRACT: returns `()`. On any DB/serialization error it
    /// logs at `error` level and does NOT propagate — callers must never fail
    /// their operation because the audit write failed.
    ///
    /// Unauthenticated failures are aggregated (see `FailureAggregator`):
    /// a repeat inside an open window returns without touching the outbox.
    pub async fn log(&self, ev: AuditEvent) {
        if FailureAggregator::applies_to(&ev) {
            let Some(key) = self.failures.admit(&ev) else {
                return;
            };
            let logger = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(logger.failures.window).await;
                if let Some(summary) = logger.failures.close(&key) {
                    logger.persist(summary).await;
                }
            });
        }
        self.persist(ev).await;
    }

    /// Persist an admission event before a privileged mutation begins.
    /// The caller must reject the mutation if the local outbox cannot confirm it.
    pub async fn log_required(&self, ev: AuditEvent) -> anyhow::Result<()> {
        self.persist_required(ev).await
    }

    async fn persist(&self, ev: AuditEvent) {
        let _ = self.persist_required(ev).await;
    }

    async fn persist_required(&self, ev: AuditEvent) -> anyhow::Result<()> {
        let Ok(permit) = self.persist_slots.clone().acquire_owned().await else {
            self.mark_unconfirmed();
            tracing::error!("audit persistence queue closed before write");
            anyhow::bail!("audit persistence queue closed before write");
        };
        let logger = self.clone();
        let runtime = tokio::runtime::Handle::current();
        // One blocking persistence job per logger. Once accepted it retains
        // its permit and finishes the fsync + chain advance if the caller is
        // cancelled. No synchronous filesystem work runs on a runtime worker.
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            runtime.block_on(logger.log_locally(ev))
        })
        .await
        {
            Ok(result) => result,
            Err(error) => {
                self.mark_unconfirmed();
                tracing::error!(%error, "audit persistence worker failed");
                Err(error.into())
            }
        }
    }

    async fn log_locally(&self, ev: AuditEvent) -> anyhow::Result<()> {
        let mut state = self.state.lock().await;
        let _spool_lock = match lock_spool_directory(&self.spool_dir).await {
            Ok(lock) => lock,
            Err(error) => {
                self.mark_unconfirmed();
                tracing::error!(%error, "audit outbox lock failed");
                return Err(error);
            }
        };
        let seq = state.last_seq + 1;
        let prev_hash = state.last_hash.clone();
        if state.segment_id.is_empty() || state.key_id != self.current_key_id {
            state.segment_id = uuid::Uuid::new_v4().to_string();
        }

        // Build the row first (id + timestamp fixed) so the canonical string and
        // the inserted row use identical values — required for verification.
        let mut row = AuditRow {
            id: uuid::Uuid::new_v4().to_string(),
            seq,
            chain_id: self.chain_id.clone(),
            timestamp: time::OffsetDateTime::now_utc().unix_nanos().unwrap_or(0),
            tenant_id: ev.tenant_id,
            actor_id: ev.actor_id,
            actor_name: ev.actor_name,
            actor_type: ev.actor_type,
            action: ev.action,
            resource_type: ev.resource_type,
            resource_id: ev.resource_id,
            outcome: ev.outcome,
            ip_address: ev.ip_address,
            user_agent: ev.user_agent,
            request_id: ev.request_id,
            changes: ev.changes,
            description: ev.description,
            metadata: ev.metadata,
            key_id: self.current_key_id.clone(),
            segment_id: state.segment_id.clone(),
            prev_hash,
            hash: String::new(),
        };
        let secret = self
            .secret_for_key(&self.current_key_id)
            .expect("current audit key is always configured");
        row.hash = compute_hash(secret, &row);

        if let Err(error) = self.persist_spool_row(&row) {
            self.mark_unconfirmed();
            tracing::error!(%error, seq, "audit outbox persistence failed; event durability unconfirmed");
            return Err(error);
        }
        // The chain advances after durable local persistence, not after remote
        // delivery. Every later event therefore remains ordered during a CH outage.
        state.last_seq = seq;
        state.last_hash = row.hash.clone();
        state.key_id = self.current_key_id.clone();

        self.replay_wakeup.notify_one();
        Ok(())
    }

    fn persist_spool_row(&self, row: &AuditRow) -> anyhow::Result<()> {
        let payload = serde_json::to_vec(row)?;
        // A different process may have delivered files in a shared directory.
        let mut usage = read_usage(&self.spool_dir)?;
        let projected = usage.bytes.saturating_add(payload.len() as u64);
        let fits = self.storage.fits(&self.spool_dir, payload.len() as u64)?;
        if !fits || projected > self.spool_max_bytes {
            self.storage
                .rejected_bytes
                .store(payload.len() as u64, Ordering::Relaxed);
            if !fits {
                anyhow::bail!("audit outbox disk reserve would be breached");
            }
            anyhow::bail!(
                "audit outbox capacity exhausted ({projected} > {})",
                self.spool_max_bytes
            );
        }
        let name = format!("{:020}-{}.json", row.seq, row.id);
        let final_path = self.spool_dir.join(&name);
        let temp_path = self.spool_dir.join(format!(".{name}.tmp"));
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = options.open(&temp_path)?;
        if let Err(error) = (|| -> anyhow::Result<()> {
            file.write_all(&payload)?;
            file.sync_all()?;
            mark_usage_dirty(&self.spool_dir)?;
            fs::rename(&temp_path, &final_path)?;
            Ok(())
        })() {
            // Only remove the temporary file we created, never a committed row.
            let _ = fs::remove_file(&temp_path);
            return Err(error);
        }
        sync_directory(&self.spool_dir)?;
        self.storage.rejected_bytes.store(0, Ordering::Relaxed);
        usage.events += 1;
        usage.bytes = projected;
        self.pending_events.store(usage.events, Ordering::Relaxed);
        self.pending_bytes.store(projected, Ordering::Relaxed);
        // The row is already durable: a failed checkpoint must not prevent
        // the chain from advancing. Its dirty marker forces reconstruction.
        if let Err(error) = write_usage(&self.spool_dir, &usage) {
            self.mark_failure();
            tracing::error!(%error, "audit usage checkpoint failed; durable row retained");
        }
        self.publish_metrics();
        Ok(())
    }

    async fn flush_spool(&self) -> anyhow::Result<()> {
        let files = {
            let _spool_lock = lock_spool_directory(&self.spool_dir).await?;
            let files = pending_files(&self.spool_dir)?;
            if !files.is_empty() {
                // Sample even during a ClickHouse outage. Low space must
                // never prevent the replayer from freeing existing rows.
                let _ = self.storage.fits(&self.spool_dir, 1);
            }
            files
        };
        for path in files {
            let (row, bytes) = read_spool_row(&path)?;
            let secret = self
                .secret_for_key(&row.key_id)
                .ok_or_else(|| anyhow::anyhow!("missing audit key '{}'", row.key_id))?;
            if compute_hash(secret, &row) != row.hash {
                anyhow::bail!("audit outbox integrity failure at sequence {}", row.seq);
            }
            // The delivery lock serializes replayers across processes. Local
            // writers use a different lock and can fsync new events while a
            // database request is pending. Retried inserts verify the hash.
            let deliver = async {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Existing {
                    hash: String,
                }
                if let Some(existing) = self
                    .ch
                    .query(audit_sql::HASH_AT_SEQ)
                    .bind(&row.chain_id)
                    .bind(row.seq)
                    .fetch_optional::<Existing>()
                    .await?
                {
                    if existing.hash != row.hash {
                        anyhow::bail!("audit sequence {} already has a different hash", row.seq);
                    }
                } else {
                    self.insert_durable(&row).await?;
                }
                Ok::<_, anyhow::Error>(())
            };
            tokio::time::timeout(Duration::from_secs(15), deliver)
                .await
                .map_err(|_| anyhow::anyhow!("audit delivery timed out"))??;
            let _spool_lock = lock_spool_directory(&self.spool_dir).await?;
            self.remove_spool_file(&path, bytes)?;
        }
        let _spool_lock = lock_spool_directory(&self.spool_dir).await?;
        let usage = read_usage(&self.spool_dir)?;
        self.pending_events.store(usage.events, Ordering::Relaxed);
        self.pending_bytes.store(usage.bytes, Ordering::Relaxed);
        // An empty replay alone does not demonstrate that writes recovered.
        let needed = self.storage.rejected_bytes.load(Ordering::Relaxed).max(1);
        let writable = self.storage.fits(&self.spool_dir, needed)?
            && self.spool_max_bytes.saturating_sub(usage.bytes) >= needed;
        if writable && self.degraded.load(Ordering::Relaxed) {
            write_usage(&self.spool_dir, &usage)?;
            self.storage.rejected_bytes.store(0, Ordering::Relaxed);
        }
        self.degraded.store(!writable, Ordering::Relaxed);
        self.publish_metrics();
        Ok(())
    }

    fn remove_spool_file(&self, path: &Path, bytes: u64) -> anyhow::Result<()> {
        let mut usage = read_usage(&self.spool_dir)?;
        mark_usage_dirty(&self.spool_dir)?;
        fs::remove_file(path)?;
        sync_directory(&self.spool_dir)?;
        usage.events = usage.events.saturating_sub(1);
        usage.bytes = usage.bytes.saturating_sub(bytes);
        self.pending_events.store(usage.events, Ordering::Relaxed);
        self.pending_bytes.store(usage.bytes, Ordering::Relaxed);
        self.publish_metrics();
        write_usage(&self.spool_dir, &usage)
    }

    async fn retry_pending(&self) -> anyhow::Result<()> {
        let permit = self.replay_slots.clone().acquire_owned().await?;
        let logger = self.clone();
        let runtime = tokio::runtime::Handle::current();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            runtime.block_on(async {
                let _delivery_lock =
                    lock_named_directory(&logger.spool_dir, ".delivery.lock").await?;
                logger.flush_spool().await
            })
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result);
        if result.is_err() {
            self.mark_failure();
        }
        result
    }

    // A failed replay has a durable row to retry. Failure before local
    // durability is confirmed can leave a gap even after readiness recovers.
    fn mark_unconfirmed(&self) {
        self.storage.unconfirmed.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .inc_counter("rush_audit_unconfirmed_events_total", &[], 1);
        self.mark_failure();
    }

    fn mark_failure(&self) {
        self.degraded.store(true, Ordering::Relaxed);
        self.write_failures.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .inc_counter("rush_audit_write_failures_total", &[], 1);
        self.publish_metrics();
    }

    pub(crate) fn publish_metrics(&self) {
        let health = self.health();
        self.metrics.set_gauge(
            "rush_audit_degraded",
            &[],
            if health.ready { 0.0 } else { 1.0 },
        );
        self.metrics.set_gauge(
            "rush_audit_outbox_events",
            &[],
            health.pending_events as f64,
        );
        self.metrics
            .set_gauge("rush_audit_outbox_bytes", &[], health.pending_bytes as f64);
        self.metrics
            .set_gauge("rush_audit_outbox_max_bytes", &[], health.max_bytes as f64);
        self.metrics.set_gauge(
            "rush_audit_disk_available_bytes",
            &[],
            health.disk_available_bytes as f64,
        );
        self.metrics.set_gauge(
            "rush_audit_disk_reserve_bytes",
            &[],
            health.disk_reserve_bytes as f64,
        );
    }

    pub fn health(&self) -> AuditHealth {
        AuditHealth {
            ready: !self.degraded.load(Ordering::Relaxed),
            pending_events: self.pending_events.load(Ordering::Relaxed),
            pending_bytes: self.pending_bytes.load(Ordering::Relaxed),
            max_bytes: self.spool_max_bytes,
            write_failures: self.write_failures.load(Ordering::Relaxed),
            unconfirmed_events: self.storage.unconfirmed.load(Ordering::Relaxed),
            disk_available_bytes: self.storage.available.load(Ordering::Relaxed),
            disk_reserve_bytes: self.storage.reserve,
        }
    }

    pub fn spawn_replayer(self: &Arc<Self>) {
        let logger = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {},
                    _ = logger.replay_wakeup.notified() => {},
                }
                if let Err(error) = logger.retry_pending().await {
                    tracing::warn!(%error, "audit outbox replay remains degraded");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        });
    }

    /// Spawn `log` on the tokio runtime so hot call sites don't await the write.
    /// Prefer awaiting `log` directly for low-volume paths; use this only where
    /// the request path is latency-sensitive.
    pub fn log_detached(self: &Arc<Self>, ev: AuditEvent) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            me.log(ev).await;
        });
    }

    pub fn secret_for_key(&self, key_id: &str) -> Option<&[u8]> {
        key_for_id(&self.keys, &self.current_key_id, key_id)
    }
}

/// Replace the client-supplied forwarding headers with the single client IP
/// resolved from the TCP peer and `RUSH_TRUSTED_PROXY_CIDRS`, so
/// [`actor_context_from_headers`] records an address the client cannot
/// choose. main.rs runs this once per request before any other layer.
pub fn pin_client_ip(
    headers: &mut HeaderMap,
    peer: Option<IpAddr>,
    trusted_proxy_cidrs: &[String],
) {
    let client = peer.map(|peer| {
        crate::handlers::auth::resolve_login_client_ip(peer, headers, trusted_proxy_cidrs)
    });
    headers.remove("x-forwarded-for");
    headers.remove("x-real-ip");
    if let Some(value) = client.and_then(|ip| HeaderValue::from_str(&ip.to_string()).ok()) {
        headers.insert("x-forwarded-for", value);
    }
}

/// Extract `(ip, user_agent, request_id)` from request headers for audit
/// context. Reusable across all instrumented call sites (phase 2).
///
/// - ip: `X-Forwarded-For` as rewritten by [`pin_client_ip`], else `""`.
/// - user_agent: `User-Agent`, else `""`.
/// - request_id: `X-Request-Id`, else `""`.
pub fn actor_context_from_headers(headers: &HeaderMap) -> (String, String, String) {
    let ip = headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(',').next().unwrap_or(s).trim().to_string())
        .unwrap_or_default();
    let user_agent = headers
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let request_id = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    (ip, user_agent, request_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_ip_comes_from_the_peer_unless_a_trusted_proxy_forwards_it() {
        let ip = |forwarded: &str, peer: Option<&str>, trusted: &[String]| {
            let mut headers = HeaderMap::new();
            headers.insert("x-forwarded-for", HeaderValue::from_str(forwarded).unwrap());
            headers.insert("x-real-ip", HeaderValue::from_static("198.51.100.2"));
            pin_client_ip(&mut headers, peer.map(|p| p.parse().unwrap()), trusted);
            actor_context_from_headers(&headers).0
        };
        let proxies = vec!["10.0.0.0/8".to_string()];
        assert_eq!(ip("198.51.100.1", Some("203.0.113.7"), &[]), "203.0.113.7");
        assert_eq!(
            ip("198.51.100.1", Some("203.0.113.7"), &proxies),
            "203.0.113.7"
        );
        assert_eq!(
            ip(
                "198.51.100.1, 198.51.100.9, 10.0.0.2",
                Some("10.0.0.1"),
                &proxies
            ),
            "198.51.100.9"
        );
        assert_eq!(ip("198.51.100.1", None, &proxies), "");
    }

    #[test]
    fn api_key_principals_are_recorded_as_api_key_actors() {
        let event = AuditEvent::new("monitor.mute", "user").actor("apikey:k1", "MCP server");
        assert_eq!(event.actor_type, "api_key");
        assert_eq!(event.actor_id, "apikey:k1");
        let user = AuditEvent::new("monitor.mute", "user").actor("u1", "alice");
        assert_eq!(user.actor_type, "user");
        // Explicit non-user actor types are never rewritten.
        let system = AuditEvent::new("x", "system").actor("apikey:k1", "n");
        assert_eq!(system.actor_type, "system");
    }

    fn sample_row(seq: u64, prev: &str) -> AuditRow {
        AuditRow {
            id: "id-1".into(),
            seq,
            chain_id: String::new(),
            timestamp: 1_700_000_000_000_000_000,
            tenant_id: "default".into(),
            actor_id: "u1".into(),
            actor_name: "alice".into(),
            actor_type: "user".into(),
            action: "auth.login.success".into(),
            resource_type: String::new(),
            resource_id: String::new(),
            outcome: "success".into(),
            ip_address: "1.2.3.4".into(),
            user_agent: "curl".into(),
            request_id: String::new(),
            changes: String::new(),
            description: String::new(),
            metadata: String::new(),
            key_id: "primary".into(),
            segment_id: "segment-1".into(),
            prev_hash: prev.into(),
            hash: String::new(),
        }
    }

    #[test]
    fn hash_is_deterministic() {
        let secret = b"0123456789012345678901234567890123456789";
        let row = sample_row(1, "");
        assert_eq!(compute_hash(secret, &row), compute_hash(secret, &row));
    }

    #[test]
    fn hash_changes_when_any_field_changes() {
        let secret = b"0123456789012345678901234567890123456789";
        let row = sample_row(1, "");
        let base = compute_hash(secret, &row);

        let mut r2 = row.clone();
        r2.action = "auth.login.failure".into();
        assert_ne!(base, compute_hash(secret, &r2));

        let mut r3 = row.clone();
        r3.seq = 2;
        assert_ne!(base, compute_hash(secret, &r3));

        let mut r4 = row.clone();
        r4.prev_hash = "deadbeef".into();
        assert_ne!(base, compute_hash(secret, &r4));
    }

    #[test]
    fn chain_links_via_prev_hash() {
        let secret = b"0123456789012345678901234567890123456789";
        let mut r1 = sample_row(1, "");
        r1.hash = compute_hash(secret, &r1);
        let mut r2 = sample_row(2, &r1.hash);
        r2.id = "id-2".into();
        r2.hash = compute_hash(secret, &r2);
        // r2's hash depends on r1's hash; mutating r1 would break r2's link.
        let mut r1_tampered = r1.clone();
        r1_tampered.actor_name = "mallory".into();
        let new_r1_hash = compute_hash(secret, &r1_tampered);
        assert_ne!(new_r1_hash, r1.hash);
        // The verifier would recompute r1's hash (mismatch) -> first_broken=1.
    }

    #[test]
    fn field_boundary_escaping_prevents_forgery() {
        let secret = b"0123456789012345678901234567890123456789";
        let mut a = sample_row(1, "");
        a.actor_name = "alice".into();
        a.actor_type = "user".into();
        let mut b = sample_row(1, "");
        // Without escaping, an injected newline could shift the value across the
        // key=value boundary and collide. Escaping must keep these distinct.
        b.actor_name = "alice\nactor_type=user".into();
        b.actor_type = String::new();
        assert_ne!(compute_hash(secret, &a), compute_hash(secret, &b));
    }

    #[test]
    fn key_and_segment_identifiers_are_bound_for_new_rows() {
        let secret = b"0123456789012345678901234567890123456789";
        let row = sample_row(1, "");
        let base = compute_hash(secret, &row);

        let mut changed_key = row.clone();
        changed_key.key_id = "rotated".into();
        assert_ne!(base, compute_hash(secret, &changed_key));

        let mut changed_segment = row;
        changed_segment.segment_id = "segment-2".into();
        assert_ne!(base, compute_hash(secret, &changed_segment));
    }

    #[test]
    fn legacy_rows_keep_the_pre_rotation_canonical_format() {
        let secret = b"0123456789012345678901234567890123456789";
        let mut row = sample_row(1, "");
        row.key_id.clear();
        row.segment_id.clear();
        let legacy = compute_hash(secret, &row);
        row.key_id = "primary".into();
        row.segment_id = "segment-1".into();
        assert_ne!(legacy, compute_hash(secret, &row));
    }

    #[test]
    fn audit_outbox_is_fsynced_before_delivery() {
        let path = std::env::temp_dir().join(format!("rush-audit-test-{}", uuid::Uuid::new_v4()));
        create_private_directory(&path).unwrap();
        let secret = b"0123456789012345678901234567890123456789".to_vec();
        let mut keys = HashMap::new();
        keys.insert("primary".to_string(), secret.clone());
        let logger = AuditLogger {
            chain_id: uuid::Uuid::new_v4().to_string(),
            ch: Client::default(),
            current_key_id: "primary".into(),
            keys: Arc::new(keys),
            spool_dir: path.clone(),
            spool_max_bytes: 1024 * 1024,
            storage: Arc::new(storage::Storage::new(storage::DEFAULT_RESERVE)),
            degraded: Arc::new(AtomicBool::new(false)),
            pending_events: Arc::new(AtomicU64::new(0)),
            pending_bytes: Arc::new(AtomicU64::new(0)),
            write_failures: Arc::new(AtomicU64::new(0)),
            metrics: Arc::new(SelfMetrics::new()),
            persist_slots: Arc::new(Semaphore::new(1)),
            replay_slots: Arc::new(Semaphore::new(1)),
            replay_wakeup: Arc::new(Notify::new()),
            state: Arc::new(Mutex::new(ChainState {
                last_seq: 0,
                last_hash: String::new(),
                key_id: String::new(),
                segment_id: String::new(),
            })),
            failures: Arc::default(),
        };
        let mut row = sample_row(1, "");
        row.hash = compute_hash(&secret, &row);

        logger.persist_spool_row(&row).unwrap();
        let files = pending_files(&path).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(read_spool_row(&files[0]).unwrap().0.hash, row.hash);
        assert_eq!(logger.health().pending_events, 1);
        assert!(
            logger.health().ready,
            "healthy queued persistence is not a delivery failure"
        );

        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn audit_spool_rejects_symlink_directories_and_entries() {
        use std::os::unix::fs::symlink;

        let root =
            std::env::temp_dir().join(format!("rush-audit-symlink-test-{}", uuid::Uuid::new_v4()));
        let real = root.join("real");
        fs::create_dir_all(&real).unwrap();
        let linked = root.join("linked");
        symlink(&real, &linked).unwrap();
        assert!(create_private_directory(&linked).is_err());

        let target = root.join("target");
        fs::write(&target, b"{}").unwrap();
        symlink(&target, real.join("00000000000000000001-test.json")).unwrap();
        assert!(pending_files(&real).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn clickhouse_outage_retains_ordered_event_and_degrades_readiness() {
        let path = std::env::temp_dir().join(format!("rush-audit-test-{}", uuid::Uuid::new_v4()));
        create_private_directory(&path).unwrap();
        let secret = b"0123456789012345678901234567890123456789".to_vec();
        let mut keys = HashMap::new();
        keys.insert("primary".to_string(), secret);
        let logger = AuditLogger {
            chain_id: uuid::Uuid::new_v4().to_string(),
            ch: Client::default().with_url("http://127.0.0.1:9"),
            current_key_id: "primary".into(),
            keys: Arc::new(keys),
            spool_dir: path.clone(),
            spool_max_bytes: 1024 * 1024,
            storage: Arc::new(storage::Storage::new(storage::DEFAULT_RESERVE)),
            degraded: Arc::new(AtomicBool::new(false)),
            pending_events: Arc::new(AtomicU64::new(0)),
            pending_bytes: Arc::new(AtomicU64::new(0)),
            write_failures: Arc::new(AtomicU64::new(0)),
            metrics: Arc::new(SelfMetrics::new()),
            persist_slots: Arc::new(Semaphore::new(1)),
            replay_slots: Arc::new(Semaphore::new(1)),
            replay_wakeup: Arc::new(Notify::new()),
            state: Arc::new(Mutex::new(ChainState {
                last_seq: 0,
                last_hash: String::new(),
                key_id: String::new(),
                segment_id: String::new(),
            })),
            failures: Arc::default(),
        };

        logger.log(AuditEvent::new("test.mutation", "system")).await;
        assert!(logger.retry_pending().await.is_err());

        let files = pending_files(&path).unwrap();
        assert_eq!(files.len(), 1);
        let row = read_spool_row(&files[0]).unwrap().0;
        assert_eq!(row.seq, 1);
        assert_eq!(row.action, "test.mutation");
        assert_eq!(logger.health().pending_events, 1);
        assert!(!logger.health().ready);
        assert_eq!(logger.health().write_failures, 1);
        assert_eq!(
            logger.health().unconfirmed_events,
            0,
            "durable row is retryable"
        );

        logger
            .log_required(AuditEvent::new("test.intent", "system"))
            .await
            .unwrap();
        let files = pending_files(&path).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(read_spool_row(&files[1]).unwrap().0.action, "test.intent");

        fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn exhausted_outbox_is_fail_open_but_visible() {
        let path = std::env::temp_dir().join(format!("rush-audit-test-{}", uuid::Uuid::new_v4()));
        create_private_directory(&path).unwrap();
        let secret = b"0123456789012345678901234567890123456789".to_vec();
        let mut keys = HashMap::new();
        keys.insert("primary".to_string(), secret);
        let logger = AuditLogger {
            chain_id: uuid::Uuid::new_v4().to_string(),
            ch: Client::default(),
            current_key_id: "primary".into(),
            keys: Arc::new(keys),
            spool_dir: path.clone(),
            spool_max_bytes: 1,
            storage: Arc::new(storage::Storage::new(storage::DEFAULT_RESERVE)),
            degraded: Arc::new(AtomicBool::new(false)),
            pending_events: Arc::new(AtomicU64::new(0)),
            pending_bytes: Arc::new(AtomicU64::new(0)),
            write_failures: Arc::new(AtomicU64::new(0)),
            metrics: Arc::new(SelfMetrics::new()),
            persist_slots: Arc::new(Semaphore::new(1)),
            replay_slots: Arc::new(Semaphore::new(1)),
            replay_wakeup: Arc::new(Notify::new()),
            state: Arc::new(Mutex::new(ChainState {
                last_seq: 0,
                last_hash: String::new(),
                key_id: String::new(),
                segment_id: String::new(),
            })),
            failures: Arc::default(),
        };

        logger.log(AuditEvent::new("test.mutation", "system")).await;

        assert!(pending_files(&path).unwrap().is_empty());
        assert!(!logger.health().ready);
        assert_eq!(logger.health().write_failures, 1);
        assert_eq!(logger.health().unconfirmed_events, 1);
        assert!(
            logger
                .log_required(AuditEvent::new("test.intent", "system"))
                .await
                .is_err()
        );
        assert!(pending_files(&path).unwrap().is_empty());
        logger.retry_pending().await.unwrap();
        assert!(
            !logger.health().ready,
            "empty replay cannot restore capacity"
        );
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn production_is_secure_by_default_and_rejects_weak_audit_keys() {
        assert!(is_production_environment(None));
        assert!(is_production_environment(Some("production")));
        assert!(!is_production_environment(Some("development")));
        assert!(validate_current_secret("short", true).is_err());
        assert!(validate_current_secret("short", false).is_ok());
        assert!(validate_current_secret("01234567890123456789012345678901", true).is_ok());
    }
    const TEST_SECRET: &[u8] = b"0123456789012345678901234567890123456789";

    struct TestDirectory(PathBuf);
    impl TestDirectory {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .join(format!("rush-audit-regression-{}", uuid::Uuid::new_v4()));
            create_private_directory(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn test_logger(ch: Client, spool_dir: PathBuf) -> AuditLogger {
        create_private_directory(&spool_dir).unwrap();
        AuditLogger {
            ch,
            chain_id: uuid::Uuid::new_v4().to_string(),
            current_key_id: "primary".into(),
            keys: Arc::new(HashMap::from([("primary".into(), TEST_SECRET.to_vec())])),
            spool_dir,
            spool_max_bytes: 1024 * 1024,
            storage: Arc::new(storage::Storage::new(storage::DEFAULT_RESERVE)),
            degraded: Arc::new(AtomicBool::new(false)),
            pending_events: Arc::new(AtomicU64::new(0)),
            pending_bytes: Arc::new(AtomicU64::new(0)),
            write_failures: Arc::new(AtomicU64::new(0)),
            metrics: Arc::new(SelfMetrics::new()),
            persist_slots: Arc::new(Semaphore::new(1)),
            replay_slots: Arc::new(Semaphore::new(1)),
            replay_wakeup: Arc::new(Notify::new()),
            state: Arc::new(Mutex::new(ChainState::default())),
            failures: Arc::default(),
        }
    }

    async fn open_test_logger(ch: Client, path: PathBuf) -> anyhow::Result<AuditLogger> {
        AuditLogger::open(
            ch,
            Arc::new(SelfMetrics::new()),
            "primary".into(),
            HashMap::from([("primary".into(), TEST_SECRET.to_vec())]),
            path,
            1024 * 1024,
            storage::DEFAULT_RESERVE,
        )
        .await
    }

    #[tokio::test]
    async fn disk_reserve_rejects_before_chain_advance_and_reports_the_gap_after_recovery() {
        let dir = TestDirectory::new();
        let mut logger = test_logger(Client::default(), dir.0.clone());
        Arc::get_mut(&mut logger.storage).unwrap().reserve = u64::MAX;
        logger.log(AuditEvent::new("test.first", "user")).await;
        assert!(pending_files(&dir.0).unwrap().is_empty());
        assert_eq!(logger.state.lock().await.last_seq, 0);
        logger.retry_pending().await.unwrap();
        let health = logger.health();
        assert!(!health.ready);
        assert!(health.disk_available_bytes > 0);
        assert_eq!(health.disk_reserve_bytes, u64::MAX);
        assert_eq!(health.unconfirmed_events, 1);

        Arc::get_mut(&mut logger.storage).unwrap().reserve = 0;
        logger.retry_pending().await.unwrap();
        assert!(logger.health().ready);
        logger.log(AuditEvent::new("test.second", "user")).await;
        let files = pending_files(&dir.0).unwrap();
        assert_eq!(files.len(), 1);
        let row = read_spool_row(&files[0]).unwrap().0;
        assert_eq!(row.seq, 1);
        assert_eq!(row.action, "test.second");
        let metrics = logger.metrics.render_prometheus();
        assert!(metrics.contains("# TYPE rush_audit_unconfirmed_events_total counter"));
        assert!(metrics.contains("rush_audit_unconfirmed_events_total 1\n"));
        assert!(metrics.contains("rush_audit_write_failures_total 1\n"));
        assert!(metrics.contains("rush_audit_disk_reserve_bytes 0\n"));
    }

    #[tokio::test]
    async fn checkpoint_failure_after_fsync_does_not_report_a_lost_row() {
        let dir = TestDirectory::new();
        let logger = test_logger(Client::default(), dir.0.clone());
        read_usage(&dir.0).unwrap();
        fs::create_dir(dir.0.join(".usage.tmp")).unwrap();
        logger.log(AuditEvent::new("user.update", "user")).await;
        assert_eq!(logger.health().write_failures, 1);
        assert_eq!(logger.health().unconfirmed_events, 0);
        assert_eq!(logger.state.lock().await.last_seq, 1);
        assert_eq!(pending_files(&dir.0).unwrap().len(), 1);
        fs::remove_dir(dir.0.join(".usage.tmp")).unwrap();
        assert_eq!(read_usage(&dir.0).unwrap().events, 1);
    }

    #[tokio::test]
    async fn accepted_persistence_finishes_after_caller_cancellation() {
        let dir = TestDirectory::new();
        let logger = test_logger(
            Client::default().with_url("http://127.0.0.1:9"),
            dir.0.clone(),
        );
        let held = lock_spool_directory(&dir.0).await.unwrap();
        let writer = logger.clone();
        let call = tokio::spawn(async move {
            writer.log(AuditEvent::new("first.update", "system")).await;
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while logger.persist_slots.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        call.abort();
        let _ = call.await;
        drop(held);
        tokio::time::timeout(Duration::from_secs(2), async {
            while logger.persist_slots.available_permits() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        logger.log(AuditEvent::new("second.update", "system")).await;
        let rows: Vec<_> = pending_files(&dir.0)
            .unwrap()
            .into_iter()
            .map(|path| read_spool_row(&path).unwrap().0)
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].action, "first.update");
        assert_eq!(rows[1].prev_hash, rows[0].hash);
        assert_eq!(
            crate::handlers::audit::verify_rows(&rows, |_| Some(TEST_SECRET))["intact"],
            true
        );
    }

    #[tokio::test]
    async fn stalled_database_delivery_does_not_block_new_durable_events() {
        use axum::{Router, body::Bytes, extract::State, routing::any};
        #[derive(Default)]
        struct Fixture {
            entered: Notify,
            release: Notify,
            pause: AtomicBool,
        }
        // Consume streamed INSERT bodies before replying. An early response can
        // close the client's upload channel before insert.end() finishes.
        async fn respond(State(f): State<Arc<Fixture>>, _body: Bytes) -> &'static str {
            if f.pause.swap(false, Ordering::SeqCst) {
                f.entered.notify_one();
                f.release.notified().await;
            }
            ""
        }
        let fixture = Arc::new(Fixture::default());
        fixture.pause.store(true, Ordering::SeqCst);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::default()
            .with_validation(false)
            .with_url(format!("http://{}", listener.local_addr().unwrap()));
        let router = Router::new()
            .route("/", any(respond))
            .with_state(fixture.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let dir = TestDirectory::new();
        let logger = test_logger(client, dir.0.clone());
        tokio::time::timeout(
            Duration::from_secs(2),
            logger.log(AuditEvent::new("first.update", "system")),
        )
        .await
        .unwrap();
        let delivery = logger.clone();
        let replay = tokio::spawn(async move { delivery.retry_pending().await });
        tokio::time::timeout(Duration::from_secs(2), fixture.entered.notified())
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            logger.log(AuditEvent::new("second.update", "system")),
        )
        .await
        .expect("database delivery must not hold the persistence lock");
        assert_eq!(pending_files(&dir.0).unwrap().len(), 2);
        fixture.release.notify_one();
        replay.await.unwrap().unwrap();
        logger.retry_pending().await.unwrap();
        assert!(pending_files(&dir.0).unwrap().is_empty());
        server.abort();
    }

    #[test]
    fn dirty_usage_checkpoint_recovers_both_sides_of_a_crash() {
        let dir = TestDirectory::new();
        let logger = test_logger(Client::default(), dir.0.clone());
        let row = sample_row(1, "");
        logger.persist_spool_row(&row).unwrap();
        let file = pending_files(&dir.0).unwrap().pop().unwrap();
        let bytes = fs::metadata(&file).unwrap().len();
        mark_usage_dirty(&dir.0).unwrap();
        // Simulate a crash after deletion but before the checkpoint update.
        fs::remove_file(&file).unwrap();
        assert_eq!(read_usage(&dir.0).unwrap().events, 0);
        // Simulate a durable event rename before the checkpoint update.
        mark_usage_dirty(&dir.0).unwrap();
        fs::write(&file, serde_json::to_vec(&row).unwrap()).unwrap();
        let usage = read_usage(&dir.0).unwrap();
        assert_eq!((usage.events, usage.bytes), (1, bytes));
        assert!(!dir.0.join(".usage.dirty").exists());
    }

    #[tokio::test]
    async fn shared_outbox_checkpoints_preserve_cross_writer_capacity() {
        let dir = TestDirectory::new();
        let a = test_logger(Client::default(), dir.0.clone());
        let b = test_logger(Client::default(), dir.0.clone());
        for _ in 0..8 {
            tokio::join!(
                a.log(AuditEvent::new("a.update", "system")),
                b.log(AuditEvent::new("b.update", "system"))
            );
        }
        let held = lock_spool_directory(&dir.0).await.unwrap();
        let actual = spool_usage(&dir.0).unwrap();
        let usage = read_usage(&dir.0).unwrap();
        assert_eq!((usage.events, usage.bytes), actual);
        assert_eq!(usage.events, 16);
        drop(held);
    }

    #[test]
    #[ignore = "manual durable outbox filesystem benchmark"]
    fn benchmark_audit_outbox_checkpoint() {
        for count in [100, 1_000] {
            let dir = TestDirectory::new();
            let logger = test_logger(Client::default(), dir.0.clone());
            USAGE_SCANS.with(|count| count.set(0));
            let start = std::time::Instant::now();
            for seq in 1..=count {
                logger.persist_spool_row(&sample_row(seq, "")).unwrap();
            }
            for path in pending_files(&dir.0).unwrap() {
                let bytes = fs::metadata(&path).unwrap().len();
                logger.remove_spool_file(&path, bytes).unwrap();
            }
            assert_eq!(read_usage(&dir.0).unwrap().events, 0);
            let scans = USAGE_SCANS.with(std::cell::Cell::get);
            assert_eq!(
                scans, 1,
                "only the missing startup checkpoint needs a usage scan"
            );
            eprintln!(
                "audit_events={count} usage_scans={scans} elapsed_ms={}",
                start.elapsed().as_millis()
            );
        }
    }

    #[test]
    fn request_events_keep_api_key_user_and_anonymous_actors_distinct() {
        for action in ["data.export", "export_job.create", "export_job.cancel"] {
            for (authenticated, actor_type, id, name, expected) in [
                (true, "api_key", "key-17", "Grafana exporter", "api_key"),
                (true, "user", "user-1", "alice", "user"),
                (false, "anonymous", "", "", "anonymous"),
                (false, "api_key", "untrusted", "untrusted", "anonymous"),
            ] {
                let identity = crate::RequestIdentity {
                    tenant_id: "tenant-a".into(),
                    authenticated,
                    actor_id: id.into(),
                    actor_name: name.into(),
                    actor_type: actor_type.into(),
                    credential_type: "not-a-credential-value".into(),
                };
                let event = AuditEvent::for_request(action, &identity);
                assert_eq!(event.action, action);
                assert_eq!(event.tenant_id, "tenant-a");
                assert_eq!(event.actor_type, expected);
                assert_eq!(event.actor_id, if authenticated { id } else { "" });
                assert_eq!(event.actor_name, if authenticated { name } else { "" });
                assert!(event.changes.is_empty());
                assert!(event.metadata.is_empty());
            }
        }
    }

    #[test]
    fn writer_identity_is_signed_and_old_outboxes_still_deserialize() {
        let mut row = sample_row(1, "");
        let legacy_hash = compute_hash(TEST_SECRET, &row);
        let mut json = serde_json::to_value(&row).unwrap();
        json.as_object_mut().unwrap().remove("chain_id");
        let old: AuditRow = serde_json::from_value(json).unwrap();
        assert_eq!(compute_hash(TEST_SECRET, &old), legacy_hash);
        row.chain_id = "writer-a".into();
        let first = compute_hash(TEST_SECRET, &row);
        assert_ne!(first, legacy_hash);
        row.chain_id = "writer-b".into();
        assert_ne!(first, compute_hash(TEST_SECRET, &row));
    }

    #[tokio::test]
    async fn concurrent_writers_use_independent_verifiable_chains() {
        let dir = TestDirectory::new();
        let client = Client::default().with_url("http://127.0.0.1:9");
        let a = test_logger(client.clone(), dir.0.join("a"));
        let b = test_logger(client, dir.0.join("b"));
        for _ in 0..3 {
            tokio::join!(
                a.log(AuditEvent::new("a.update", "system")),
                b.log(AuditEvent::new("b.update", "system"))
            );
        }
        let mut rows = Vec::new();
        for path in [&a.spool_dir, &b.spool_dir] {
            rows.extend(
                pending_files(path)
                    .unwrap()
                    .into_iter()
                    .map(|file| read_spool_row(&file).unwrap().0),
            );
        }
        assert_ne!(a.chain_id, b.chain_id);
        let result = crate::handlers::audit::verify_rows(&rows, |_| Some(TEST_SECRET));
        assert_eq!(result["intact"], true);
        assert_eq!(result["checked"], 6);
        rows[1].actor_name = "changed".into();
        let result = crate::handlers::audit::verify_rows(&rows, |_| Some(TEST_SECRET));
        assert_eq!(result["intact"], false);
        assert_eq!(result["first_broken_chain_id"], a.chain_id);
    }

    #[tokio::test]
    async fn durable_insert_failure_keeps_outbox_until_success() {
        use axum::{
            Router,
            extract::State,
            http::{StatusCode, Uri},
            routing::any,
        };
        #[derive(Default)]
        struct Fixture {
            queries: Mutex<Vec<String>>,
            fail_insert: AtomicBool,
        }
        // Drain the streamed insert before replying. An early response can
        // close the request channel before the client finishes sending it.
        async fn respond(
            State(f): State<Arc<Fixture>>,
            uri: Uri,
            _body: axum::body::Bytes,
        ) -> (StatusCode, &'static str) {
            let query = uri.query().unwrap_or_default().to_string();
            let is_insert = query.contains("INSERT");
            f.queries.lock().await.push(query);
            if is_insert && f.fail_insert.load(Ordering::Relaxed) {
                (StatusCode::SERVICE_UNAVAILABLE, "disk unavailable")
            } else {
                (StatusCode::OK, "")
            }
        }
        let fixture = Arc::new(Fixture::default());
        fixture.fail_insert.store(true, Ordering::Relaxed);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/", any(respond))
            .with_state(fixture.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let dir = TestDirectory::new();
        let logger = test_logger(
            Client::default()
                .with_validation(false)
                .with_url(url)
                .with_setting("async_insert", "1")
                .with_setting("wait_for_async_insert", "0"),
            dir.0.clone(),
        );
        logger.log(AuditEvent::new("settings.update", "user")).await;
        assert!(logger.retry_pending().await.is_err());
        assert_eq!(pending_files(&dir.0).unwrap().len(), 1);
        assert!(!logger.health().ready);
        fixture.fail_insert.store(false, Ordering::Relaxed);
        logger.retry_pending().await.unwrap();
        assert!(pending_files(&dir.0).unwrap().is_empty());
        assert!(logger.health().ready);
        let queries = fixture.queries.lock().await;
        let inserts: Vec<_> = queries.iter().filter(|q| q.contains("INSERT")).collect();
        assert_eq!(inserts.len(), 2);
        for insert in inserts {
            let params: HashMap<_, _> = url::form_urlencoded::parse(insert.as_bytes())
                .into_owned()
                .collect();
            assert_eq!(params.get("async_insert").map(String::as_str), Some("0"));
            assert_eq!(
                params.get("wait_for_async_insert").map(String::as_str),
                Some("1")
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn shared_outbox_lock_excludes_other_writers_and_releases_on_drop() {
        let dir = TestDirectory::new();
        let first = lock_spool_directory(&dir.0).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), lock_spool_directory(&dir.0))
                .await
                .is_err()
        );
        drop(first);
        tokio::time::timeout(Duration::from_secs(1), lock_spool_directory(&dir.0))
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at RUSH_TEST_CLICKHOUSE_URL"]
    async fn audit_migration_concurrency_and_restart_recovery() -> anyhow::Result<()> {
        let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
        let admin = Client::default().with_url(&url);
        let database = format!("audit_test_{}", uuid::Uuid::new_v4().simple());
        admin
            .query(&format!("CREATE DATABASE {database}"))
            .execute()
            .await?;
        let ch = admin
            .clone()
            .with_database(&database)
            .with_setting("async_insert", "1")
            .with_setting("wait_for_async_insert", "0");
        let result: anyhow::Result<()> = async {
            crate::migrations::create_audit_table(&ch).await?;
            let mut legacy = sample_row(1, "");
            legacy.timestamp = time::OffsetDateTime::now_utc().unix_nanos().unwrap();
            legacy.hash = compute_hash(TEST_SECRET, &legacy);
            let durable = ch.clone().with_setting("async_insert", "0");
            let mut insert = durable.insert::<AuditRow>("audit_events").await?;
            insert.write(&legacy).await?;
            insert.end().await?;
            ch.query("ALTER TABLE audit_events DROP COLUMN chain_id").execute().await?;
            // Migration upgrades an existing table without rewriting its hashes.
            crate::migrations::create_audit_table(&ch).await?;
            crate::migrations::create_audit_table(&ch).await?;
            let root = TestDirectory::new();
            let a = open_test_logger(ch.clone(), root.0.join("a")).await?;
            let b = open_test_logger(ch.clone(), root.0.join("b")).await?;
            for _ in 0..5 {
                tokio::join!(a.log(AuditEvent::new("a.update", "user")), b.log(AuditEvent::new("b.update", "user")));
            }
            a.retry_pending().await?;
            b.retry_pending().await?;
            assert!(a.health().ready && b.health().ready);
            // Exercise the shared-volume overlap used by rolling deployments.
            let shared = root.0.join("shared");
            let c = open_test_logger(ch.clone(), shared.clone()).await?;
            let d = open_test_logger(ch.clone(), shared).await?;
            for _ in 0..3 {
                tokio::join!(c.log(AuditEvent::new("c.update", "user")), d.log(AuditEvent::new("d.update", "user")));
            }
            c.retry_pending().await?;
            assert!(c.health().ready && d.health().ready);
            // Replay a chain left by a process that could not reach ClickHouse.
            let offline = test_logger(Client::default().with_url("http://127.0.0.1:9"), root.0.join("offline"));
            offline.log(AuditEvent::new("offline.update", "user")).await;
            offline.log(AuditEvent::new("offline.update", "user")).await;
            assert!(offline.retry_pending().await.is_err());
            assert_eq!(offline.health().pending_events, 2);
            assert_eq!(offline.health().unconfirmed_events, 0);
            let old_chain = offline.chain_id.clone();
            let spool = offline.spool_dir.clone();
            drop(offline);
            let mut restarted = open_test_logger(ch.clone(), spool.clone()).await?;
            assert_ne!(old_chain, restarted.chain_id);
            assert!(restarted.health().ready);
            assert!(pending_files(&spool)?.is_empty());
            restarted.log(AuditEvent::new("restarted.update", "user")).await;
            // Existing rows can drain even when the disk reserve blocks new writes.
            Arc::get_mut(&mut restarted.storage).unwrap().reserve = u64::MAX;
            restarted.retry_pending().await?;
            assert!(pending_files(&spool)?.is_empty());
            assert!(!restarted.health().ready);
            Arc::get_mut(&mut restarted.storage).unwrap().reserve = 0;
            restarted.retry_pending().await?;
            assert!(restarted.health().ready);
            let rows = ch.query("SELECT id, seq, chain_id, ts AS timestamp, tenant_id, actor_id, actor_name, actor_type, action, resource_type, resource_id, outcome, ip_address, user_agent, request_id, changes, description, metadata, key_id, segment_id, prev_hash, hash FROM (SELECT *, toUnixTimestamp64Nano(timestamp) AS ts FROM audit_events) ORDER BY chain_id, seq")
                .fetch_all::<AuditRow>().await?;
            // 21 event rows plus one chain-start row from each writer opened here.
            assert_eq!(rows.len(), 26);
            assert_eq!(rows.iter().filter(|row| row.action == "offline.update" && row.chain_id == old_chain).count(), 2);
            assert_eq!(rows.iter().filter(|row| row.action == "schema.migrate").count(), 1);
            assert_eq!(crate::handlers::audit::verify_rows(&rows, |_| Some(TEST_SECRET))["intact"], true);
            // Match the list endpoint's cross-chain chronological order SQL.
            let newest = ch.query("SELECT id, seq, chain_id, ts AS timestamp, tenant_id, actor_id, actor_name, actor_type, action, resource_type, resource_id, outcome, ip_address, user_agent, request_id, changes, description, metadata, key_id, segment_id, prev_hash, hash FROM (SELECT *, toUnixTimestamp64Nano(timestamp) AS ts FROM audit_events) ORDER BY ts DESC, id DESC LIMIT 1")
                .fetch_one::<AuditRow>().await?;
            assert_eq!(newest.action, "restarted.update");
            Ok(())
        }.await;
        admin
            .query(&format!("DROP DATABASE {database}"))
            .execute()
            .await?;
        result
    }

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at RUSH_TEST_CLICKHOUSE_URL"]
    async fn forked_legacy_outbox_rows_move_to_the_writer_chain() -> anyhow::Result<()> {
        let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
        let admin = Client::default().with_url(&url);
        let database = format!("audit_test_{}", uuid::Uuid::new_v4().simple());
        admin
            .query(&format!("CREATE DATABASE {database}"))
            .execute()
            .await?;
        let ch = admin.clone().with_database(&database);
        let result: anyhow::Result<()> = async {
            crate::migrations::create_audit_table(&ch).await?;
            // Two pre-0.1.8 replicas forked the legacy chain at sequence 1.
            let legacy = |id: &str, seq: u64, prev: &str| {
                let mut row = sample_row(seq, prev);
                row.id = id.into();
                row.timestamp = time::OffsetDateTime::now_utc().unix_nanos().unwrap();
                row.hash = compute_hash(TEST_SECRET, &row);
                row
            };
            let a1 = legacy("a1", 1, "");
            let b1 = legacy("b1", 1, "");
            let a2 = legacy("a2", 2, &a1.hash);
            let b2 = legacy("b2", 2, &b1.hash);
            let b3 = legacy("b3", 3, &b2.hash);
            let durable = ch.clone().with_setting("async_insert", "0");
            let mut insert = durable.insert::<AuditRow>("audit_events").await?;
            for row in [&a1, &b1, &a2] {
                insert.write(row).await?;
            }
            insert.end().await?;
            // Replica B's outbox: a delivered row, a losing-fork row, its successor.
            let root = TestDirectory::new();
            let spool = root.0.join("b");
            create_private_directory(&spool)?;
            let stage = |row: &AuditRow| {
                fs::write(
                    spool.join(format!("{:020}-{}.json", row.seq, row.id)),
                    serde_json::to_vec(row).unwrap(),
                )
            };
            for row in [&b1, &b2, &b3] {
                stage(row)?;
            }
            let logger = open_test_logger(ch.clone(), spool.clone()).await?;
            assert!(pending_files(&spool)?.is_empty());
            assert!(logger.health().ready);
            let select = "SELECT id, seq, chain_id, ts AS timestamp, tenant_id, actor_id, actor_name, actor_type, action, resource_type, resource_id, outcome, ip_address, user_agent, request_id, changes, description, metadata, key_id, segment_id, prev_hash, hash FROM (SELECT *, toUnixTimestamp64Nano(timestamp) AS ts FROM audit_events) WHERE chain_id != '' ORDER BY chain_id, seq";
            let moved = ch.query(select).fetch_all::<AuditRow>().await?;
            let summary: Vec<_> = moved.iter().map(|row| (row.seq, row.id.as_str())).collect();
            assert_eq!(&summary[..2], &[(1, "b2"), (2, "b3")]);
            assert_eq!(moved[1].timestamp, b3.timestamp);
            assert_eq!(moved[2].action, "audit.outbox_rechain");
            assert!(moved[2].changes.contains(&b2.hash));
            // The new writer signs a chain-start record referencing the earlier
            // legacy tail. Verify it with the intact history it actually anchors.
            assert!(moved.iter().any(|r| r.action == CHAIN_START_ACTION
                && chain_start_tails(&r.changes).iter().any(|t| t.chain_id.is_empty() && t.seq == 2)));
            let verify = |rows: &[AuditRow]| crate::handlers::audit::verify_rows(rows, |_| Some(TEST_SECRET));
            assert_eq!(verify(&moved)["intact"], false, "missing anchored history must be detected");
            let mut history = vec![a1, a2];
            history.extend_from_slice(&moved);
            assert_eq!(verify(&history)["intact"], true);
            // Recovery must not hide the original fork in a full verification.
            let all = ch.query(&select.replace(" WHERE chain_id != ''", ""))
                .fetch_all::<AuditRow>().await?;
            let report = verify(&all);
            assert_eq!(report["intact"], false);
            assert_eq!(report["first_broken_chain_id"], "");
            assert_eq!(report["first_broken_seq"], 1);
            // A crash after the insert but before the delete must not duplicate.
            stage(&b2)?;
            open_test_logger(ch.clone(), spool.clone()).await?;
            assert!(pending_files(&spool)?.is_empty());
            let copies = ch
                .query("SELECT count() FROM audit_events WHERE id = 'b2'")
                .fetch_one::<u64>()
                .await?;
            assert_eq!(copies, 1);
            // Writer chains cannot fork, so a conflict there still stops startup.
            let mut forged = moved[0].clone();
            forged.id = "forged".into();
            forged.hash = compute_hash(TEST_SECRET, &forged);
            stage(&forged)?;
            let error = open_test_logger(ch.clone(), spool.clone()).await.err().unwrap();
            assert!(error.to_string().contains("conflicts with the persisted chain"));
            Ok(())
        }
        .await;
        admin
            .query(&format!("DROP DATABASE {database}"))
            .execute()
            .await?;
        result
    }

    fn spooled_rows(dir: &Path) -> Vec<AuditRow> {
        pending_files(dir)
            .unwrap()
            .into_iter()
            .map(|path| read_spool_row(&path).unwrap().0)
            .collect()
    }

    fn denied_from(ip: &str) -> AuditEvent {
        AuditEvent::new("tenant.auth_denied", "anonymous")
            .outcome("failure")
            .context((ip.to_string(), "ua".to_string(), "req".to_string()))
    }

    #[tokio::test]
    async fn repeated_unauthenticated_failures_are_written_as_one_summary() {
        let dir = TestDirectory::new();
        let mut logger = test_logger(
            Client::default().with_url("http://127.0.0.1:9"),
            dir.0.clone(),
        );
        logger.failures = Arc::new(FailureAggregator::new(Duration::from_secs(2), 64));

        logger.log(denied_from("10.0.0.1")).await;
        logger.log(denied_from("10.0.0.2")).await;
        // Repeats must not wait on the outbox, even when it is stalled.
        let held = lock_spool_directory(&dir.0).await.unwrap();
        for _ in 0..4 {
            tokio::time::timeout(
                Duration::from_millis(100),
                logger.log(denied_from("10.0.0.1")),
            )
            .await
            .expect("an aggregated repeat must not wait for persistence");
        }
        drop(held);
        // Authenticated failures and successes are never aggregated.
        for _ in 0..2 {
            logger
                .log(
                    AuditEvent::new("tenant.auth_denied", "user")
                        .actor("u1", "alice")
                        .outcome("failure"),
                )
                .await;
        }
        assert_eq!(spooled_rows(&dir.0).len(), 4);

        tokio::time::timeout(Duration::from_secs(10), async {
            while spooled_rows(&dir.0).len() < 5 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("summary row is written when the window closes");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let rows = spooled_rows(&dir.0);
        assert_eq!(rows.len(), 5, "10.0.0.2 had no repeats, so no summary");
        let summary = &rows[4];
        assert_eq!(summary.action, "tenant.auth_denied");
        assert_eq!(summary.ip_address, "10.0.0.1");
        let metadata: serde_json::Value = serde_json::from_str(&summary.metadata).unwrap();
        assert_eq!(metadata["aggregated_repeats"], 4);
        assert_eq!(
            crate::handlers::audit::verify_rows(&rows, |_| Some(TEST_SECRET))["intact"],
            true
        );

        // A closed window starts over with a full row.
        logger.log(denied_from("10.0.0.1")).await;
        assert_eq!(spooled_rows(&dir.0).len(), 6);
    }

    #[test]
    fn chain_start_rows_record_only_chains_that_grew() {
        let tail = |chain: &str, seq: u64| ChainTail {
            chain_id: chain.into(),
            seq,
            hash: format!("{chain}{seq}"),
            timestamp: 1,
        };
        let earlier =
            serde_json::json!({ "previous_chains": [tail("a", 4), tail("b", 2)] }).to_string();
        let left = unanchored_tails(
            vec![tail("a", 4), tail("b", 3), tail("c", 1)],
            &[earlier, "not json".into()],
        );
        assert_eq!(left, [tail("b", 3), tail("c", 1)]);
        let row = serde_json::json!({ "previous_chains": left }).to_string();
        assert_eq!(chain_start_tails(&row), [tail("b", 3), tail("c", 1)]);
    }

    #[tokio::test]
    async fn api_key_denials_are_throttled_per_key() {
        let dir = TestDirectory::new();
        let mut logger = test_logger(
            Client::default().with_url("http://127.0.0.1:9"),
            dir.0.clone(),
        );
        logger.failures = Arc::new(FailureAggregator::new(Duration::from_secs(2), 64));
        let denied = |key: &str, ip: &str| {
            AuditEvent::new("apikey.scope_denied", "api_key")
                .actor(key, key)
                .resource("api_key", key)
                .outcome("failure")
                .context((ip.to_string(), "ua".to_string(), "req".to_string()))
        };

        logger.log(denied("key-a", "10.0.0.1")).await;
        logger.log(denied("key-b", "10.0.0.1")).await;
        // A flood from one key, even across addresses, must not queue on the
        // single outbox writer that every audited action shares.
        let held = lock_spool_directory(&dir.0).await.unwrap();
        for i in 0..200 {
            tokio::time::timeout(
                Duration::from_millis(100),
                logger.log(denied("key-a", &format!("10.0.2.{}", i % 250))),
            )
            .await
            .expect("a repeated denial must not wait for persistence");
        }
        drop(held);
        assert_eq!(spooled_rows(&dir.0).len(), 2);

        tokio::time::timeout(Duration::from_secs(10), async {
            while spooled_rows(&dir.0).len() < 3 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("repeats are summarized, never dropped");
        let rows = spooled_rows(&dir.0);
        assert_eq!(rows[2].actor_id, "key-a");
        let metadata: serde_json::Value = serde_json::from_str(&rows[2].metadata).unwrap();
        assert_eq!(metadata["aggregated_repeats"], 200);
    }

    #[tokio::test]
    async fn login_failures_and_lockouts_keep_every_targeted_account() {
        let dir = TestDirectory::new();
        let mut logger = test_logger(
            Client::default().with_url("http://127.0.0.1:9"),
            dir.0.clone(),
        );
        logger.failures = Arc::new(FailureAggregator::new(Duration::from_secs(2), 64));
        let attempt = |action: &str, user: &str| {
            AuditEvent::new(action, "anonymous")
                .actor_name(user)
                .outcome("failure")
                .context(("203.0.113.7".into(), "ua".into(), String::new()))
        };
        // A decoy opens the window, then real accounts are sprayed.
        for user in ["decoy", "admin", "root", "admin"] {
            logger.log(attempt("auth.login.failure", user)).await;
        }
        for user in ["ops1", "ops2", "ops3"] {
            logger.log(attempt("auth.login.lockout", user)).await;
        }
        let names: Vec<String> = spooled_rows(&dir.0)
            .into_iter()
            .map(|row| row.actor_name)
            .collect();
        assert_eq!(names, ["decoy", "admin", "root", "ops1", "ops2", "ops3"]);
    }

    #[tokio::test]
    async fn overflow_summary_lists_distinct_targets() {
        let dir = TestDirectory::new();
        let mut logger = test_logger(
            Client::default().with_url("http://127.0.0.1:9"),
            dir.0.clone(),
        );
        logger.failures = Arc::new(FailureAggregator::new(Duration::from_secs(1), 1));
        for user in ["first", "a", "b", "a"] {
            logger
                .log(
                    AuditEvent::new("auth.login.failure", "anonymous")
                        .actor_name(user)
                        .outcome("failure"),
                )
                .await;
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while spooled_rows(&dir.0).len() < 3 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("overflow summary is written when the window closes");
        let rows = spooled_rows(&dir.0);
        let summary = rows
            .iter()
            .find(|row| row.metadata.contains("aggregated_repeats"))
            .unwrap();
        assert!(summary.actor_name.is_empty());
        let metadata: serde_json::Value = serde_json::from_str(&summary.metadata).unwrap();
        assert_eq!(metadata["actor_names"], serde_json::json!(["a", "b"]));
        assert_eq!(metadata["aggregated_repeats"], 2);
    }

    #[tokio::test]
    async fn failure_aggregation_memory_is_bounded() {
        let dir = TestDirectory::new();
        let mut logger = test_logger(
            Client::default().with_url("http://127.0.0.1:9"),
            dir.0.clone(),
        );
        logger.failures = Arc::new(FailureAggregator::new(Duration::from_secs(2), 2));

        for i in 0..50 {
            logger.log(denied_from(&format!("10.0.1.{i}"))).await;
        }
        // Two tracked clients, then one shared overflow bucket.
        assert_eq!(logger.failures.buckets.lock().unwrap().len(), 3);
        assert_eq!(spooled_rows(&dir.0).len(), 3);

        tokio::time::timeout(Duration::from_secs(10), async {
            while spooled_rows(&dir.0).len() < 4 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("overflow summary is written when the window closes");
        let rows = spooled_rows(&dir.0);
        let metadata: serde_json::Value = serde_json::from_str(&rows[3].metadata).unwrap();
        assert_eq!(metadata["aggregated_repeats"], 47);
        assert_eq!(metadata["multiple_clients"], true);
        assert!(rows[3].ip_address.is_empty());
        assert!(logger.failures.buckets.lock().unwrap().is_empty());
    }
}
