//! Object-store backend for the durable ingest buffer.
//!
//! The design is deliberately simple:
//! one object per spilled batch under a prefix, keyed by a sortable
//! `{unix_millis:013}-{seq:08}.batch` so listing yields oldest-first. Drain =
//! list → get oldest → (caller inserts) → delete. No shared manifest, no CAS:
//! at-least-once is the target (ClickHouse async inserts aren't transactional),
//! and a single drain worker removes the only concurrent-duplicate window.
//!
//! Object body = `{table}\n{payload}` (table names have no newline; the payload
//! is the same serde_json batch bytes the disk spool stores).

use crate::self_metrics::SelfMetrics;
use crate::spool::{record_spool_discard, record_spool_error};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::StreamExt;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredentialProvider};
use object_store::path::Path as OsPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::spool::SpoolFull;

const INDEX_BATCH_SIZE: usize = 4096;
const INDEX_REFRESH_INTERVAL: Duration = Duration::from_secs(15);
/// Limit for the first ambient credential request at startup.
const CREDENTIAL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Default)]
struct BacklogIndex {
    oldest: BTreeMap<OsPath, u64>,
    complete: bool,
    refreshed_at: Option<Instant>,
}

impl BacklogIndex {
    fn remember(&mut self, key: OsPath, size: u64) {
        if self.complete
            || self
                .oldest
                .last_key_value()
                .is_some_and(|(last, _)| &key < last)
        {
            self.oldest.insert(key, size);
            if self.oldest.len() > INDEX_BATCH_SIZE {
                self.oldest.pop_last();
                self.complete = false;
            }
        }
    }
}

struct AppendReservation<'a> {
    bytes: &'a AtomicU64,
    size: u64,
    committed: bool,
}

impl Drop for AppendReservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.bytes.fetch_sub(self.size, Ordering::Relaxed);
        }
    }
}

/// Credentials for the S3/MinIO buffer. `from_env` refuses a key without its
/// partner, so a value of this type is always a complete configuration.
///
/// No `Debug`: both variants can hold secret keys.
pub enum BufferCredentials {
    /// Both `RUSH_BUFFER_S3_*` keys are set. Ambient `AWS_*` settings are ignored.
    Static {
        access_key: String,
        secret_key: String,
    },
    /// The `AWS_*` settings of the process. `object_store` selects the provider:
    /// static keys, IRSA, ECS, EKS Pod Identity, then instance metadata.
    Ambient(Vec<(AmazonS3ConfigKey, String)>),
}

impl BufferCredentials {
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_vars(std::env::vars_os().filter_map(|(name, value)| {
            Some((name.into_string().ok()?, value.into_string().ok()?))
        }))
    }

    /// Blank values count as absent. `AmazonS3Builder::from_env()` keeps them, so
    /// `AWS_ACCESS_KEY_ID=""` would select empty static keys instead of a role.
    fn from_vars(vars: impl IntoIterator<Item = (String, String)>) -> anyhow::Result<Self> {
        let mut vars: BTreeMap<String, String> = vars
            .into_iter()
            .filter(|(_, value)| !value.trim().is_empty())
            .collect();
        if let Some((access_key, secret_key)) = key_pair(
            &mut vars,
            "RUSH_BUFFER_S3_ACCESS_KEY",
            "RUSH_BUFFER_S3_SECRET_KEY",
        )? {
            return Ok(Self::Static {
                access_key,
                secret_key,
            });
        }
        let mut settings = Vec::new();
        if let Some((access_key, secret_key)) =
            key_pair(&mut vars, "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")?
        {
            settings.push((AmazonS3ConfigKey::AccessKeyId, access_key));
            settings.push((AmazonS3ConfigKey::SecretAccessKey, secret_key));
        }
        settings.extend(
            vars.into_iter()
                .filter(|(name, _)| name.starts_with("AWS_"))
                .filter_map(|(name, value)| Some((name.to_ascii_lowercase().parse().ok()?, value))),
        );
        Ok(Self::Ambient(settings))
    }

    /// Name of the mode for logs.
    pub fn mode(&self) -> &'static str {
        match self {
            Self::Static { .. } => "static",
            Self::Ambient(_) => "ambient",
        }
    }

    /// Workload identities with only one of their two variables, as the names
    /// `(set, missing)`. `object_store` skips such an identity without an error and
    /// can then use the role of the EC2 node.
    pub fn incomplete_identities(&self) -> Vec<(String, String)> {
        use AmazonS3ConfigKey as Key;
        let Self::Ambient(settings) = self else {
            return Vec::new();
        };
        let has = |key: Key| settings.iter().any(|(set, _)| *set == key);
        let env_name = |key: Key| key.as_ref().to_ascii_uppercase();
        let mut incomplete = Vec::new();
        // The order of `AmazonS3Builder::build()`. A complete source is the one in
        // use, so the sources after it do not matter.
        for (first, second) in [
            (Key::AccessKeyId, Key::SecretAccessKey),
            (Key::WebIdentityTokenFile, Key::RoleArn),
            // The ECS task role has one variable only.
            (
                Key::ContainerCredentialsRelativeUri,
                Key::ContainerCredentialsRelativeUri,
            ),
            (
                Key::ContainerCredentialsFullUri,
                Key::ContainerAuthorizationTokenFile,
            ),
        ] {
            match (has(first), has(second)) {
                (true, true) => break,
                (false, false) => {}
                (true, false) => incomplete.push((env_name(first), env_name(second))),
                (false, true) => incomplete.push((env_name(second), env_name(first))),
            }
        }
        incomplete
    }
}

/// Remove a key pair from `vars`. One key without the other is an error that
/// names the variables but not their values.
fn key_pair(
    vars: &mut BTreeMap<String, String>,
    access_name: &str,
    secret_name: &str,
) -> anyhow::Result<Option<(String, String)>> {
    let (set, missing) = match (vars.remove(access_name), vars.remove(secret_name)) {
        (Some(access_key), Some(secret_key)) => return Ok(Some((access_key, secret_key))),
        (None, None) => return Ok(None),
        (Some(_), None) => (access_name, secret_name),
        (None, Some(_)) => (secret_name, access_name),
    };
    anyhow::bail!(
        "{set} is set but {missing} is missing or empty. Set both, or remove both to use the next AWS credential source"
    )
}

fn s3_builder(
    endpoint: &str,
    bucket: &str,
    region: Option<&str>,
    credentials: &BufferCredentials,
    production: bool,
) -> anyhow::Result<AmazonS3Builder> {
    let mut builder = AmazonS3Builder::new();
    let mut ambient_region = None;
    match credentials {
        BufferCredentials::Static {
            access_key,
            secret_key,
        } => {
            builder = builder
                .with_access_key_id(access_key)
                .with_secret_access_key(secret_key);
        }
        BufferCredentials::Ambient(settings) => {
            for (key, value) in settings {
                if *key == AmazonS3ConfigKey::Region {
                    ambient_region = Some(value.as_str());
                }
                builder = builder.with_config(*key, value);
            }
        }
    }
    builder = builder
        .with_bucket_name(bucket)
        .with_region(region.or(ambient_region).unwrap_or("us-east-1"))
        // Path-style addressing for MinIO/S3-compatibles.
        .with_virtual_hosted_style_request(false);
    if !endpoint.is_empty() {
        builder = builder
            .with_endpoint(endpoint)
            // AWS_ENDPOINT_URL_S3 would replace the endpoint supplied by Rush.
            .with_config(AmazonS3ConfigKey::S3Endpoint, endpoint)
            .with_allow_http(endpoint.starts_with("http://"));
    }
    crate::service_transport::secure_store(builder, production)
}

/// Get the first ambient credential, which the provider then caches. Without a
/// limit, an instance metadata service that accepts the connection but does not
/// answer (EKS pods with a hop limit of 1) blocks startup for three minutes.
async fn check_credentials(
    provider: &AwsCredentialProvider,
    limit: Duration,
) -> anyhow::Result<()> {
    match tokio::time::timeout(limit, provider.get_credential()).await {
        Ok(Ok(_)) => Ok(()),
        // `main` logs only the outermost message, so include the cause.
        Ok(Err(error)) => {
            anyhow::bail!("no AWS credentials for the object-store buffer: {error}")
        }
        Err(_) => anyhow::bail!(
            "no AWS credentials for the object-store buffer after {limit:?}. Give the workload an IAM role, or set RUSH_BUFFER_S3_ACCESS_KEY and RUSH_BUFFER_S3_SECRET_KEY"
        ),
    }
}

pub struct ObjectStoreSpool {
    metrics: OnceLock<Arc<SelfMetrics>>,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    max_bytes: u64,
    bytes: AtomicU64,
    count: AtomicUsize,
    seq: AtomicU64,
    committed: AtomicU64,
    index: Mutex<BacklogIndex>,
    transactions: RwLock<()>,
    reconciliations: AtomicU64,
    #[cfg(test)]
    metadata_visited: AtomicUsize,
}

impl ObjectStoreSpool {
    pub fn attach_metrics(&self, metrics: Arc<SelfMetrics>) {
        let _ = self.metrics.set(metrics);
    }
    fn record_error(&self, operation: &'static str) {
        if let Some(metrics) = self.metrics.get() {
            record_spool_error(metrics, "object_store", operation);
        }
    }

    /// Build an S3/MinIO-backed buffer and seed counters from any objects left
    /// over from a previous run (durable across restarts/pods).
    pub async fn open_s3(
        endpoint: &str,
        bucket: &str,
        prefix: &str,
        region: Option<&str>,
        credentials: &BufferCredentials,
        max_bytes: u64,
    ) -> anyhow::Result<Self> {
        let builder = s3_builder(
            endpoint,
            bucket,
            region,
            credentials,
            crate::api_key_auth::production_mode(),
        )?;
        let store = builder.build()?;
        if matches!(credentials, BufferCredentials::Ambient(_)) {
            check_credentials(store.credentials(), CREDENTIAL_TIMEOUT).await?;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        Self::open(store, prefix, max_bytes).await
    }

    /// Construct over any `ObjectStore` (S3/MinIO in prod, `InMemory` in tests).
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        max_bytes: u64,
    ) -> anyhow::Result<Self> {
        let prefix = if prefix.is_empty() {
            "ingest/".to_string()
        } else if prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        let s = ObjectStoreSpool {
            metrics: OnceLock::new(),
            store,
            prefix,
            max_bytes,
            bytes: AtomicU64::new(0),
            count: AtomicUsize::new(0),
            seq: AtomicU64::new(0),
            committed: AtomicU64::new(0),
            index: Mutex::new(BacklogIndex::default()),
            transactions: RwLock::new(()),
            reconciliations: AtomicU64::new(0),
            #[cfg(test)]
            metadata_visited: AtomicUsize::new(0),
        };
        // Seed counters from existing objects so the cap + metrics survive restarts.
        s.refresh_counts().await?;
        Ok(s)
    }

    /// Reconcile local gauges with the shared object-store prefix.
    ///
    /// Appends and commits update local atomics immediately, but another
    /// replica can append or drain objects without touching this process. A
    /// periodic reconciliation keeps capacity/backlog metrics useful on every
    /// replica and corrects counters after cross-pod recovery.
    pub async fn refresh_counts(&self) -> anyhow::Result<()> {
        let _transaction = self.transactions.write().await;
        let mut index = self.index.lock().await;
        self.scan(&mut index).await
    }

    /// Count in one streaming pass and retain the oldest bounded batch.
    /// ObjectStore does not guarantee listing order.
    async fn scan(&self, index: &mut BacklogIndex) -> anyhow::Result<()> {
        let pfx = OsPath::from(self.prefix.trim_end_matches('/'));
        let mut oldest = BTreeMap::new();
        let mut count = 0_usize;
        let mut total = 0_u64;
        let mut stream = self.store.list(Some(&pfx));
        while let Some(meta) = stream.next().await {
            let meta = meta?;
            #[cfg(test)]
            self.metadata_visited.fetch_add(1, Ordering::Relaxed);
            count += 1;
            total = total.saturating_add(meta.size);
            oldest.insert(meta.location, meta.size);
            if oldest.len() > INDEX_BATCH_SIZE {
                oldest.pop_last();
            }
        }
        index.oldest = oldest;
        index.complete = count <= INDEX_BATCH_SIZE;
        index.refreshed_at = Some(Instant::now());
        self.bytes.store(total, Ordering::Relaxed);
        self.count.store(count, Ordering::Relaxed);
        self.reconciliations.fetch_add(1, Ordering::Release);
        Ok(())
    }

    async fn ensure_index(&self, index: &mut BacklogIndex) -> anyhow::Result<()> {
        if index
            .refreshed_at
            .is_none_or(|at| at.elapsed() >= INDEX_REFRESH_INTERVAL)
            || index.oldest.is_empty() && self.segment_count() > 0
        {
            self.scan(index).await?;
        }
        Ok(())
    }

    /// Spill one batch as a new object. Returns `SpoolFull` if over the cap or
    /// the put fails (so the caller applies 429 backpressure rather than dropping).
    pub async fn append(&self, table: &str, payload: &[u8]) -> Result<(), SpoolFull> {
        // Enforce the cap from local counters only. Listing the prefix here
        // would hold the transaction lock for many LIST pages exactly when a
        // ClickHouse outage grows the backlog; objects written or drained by
        // other replicas are folded in by the periodic `refresh_counts`.
        // Concurrent PUTs share a read lock. A reconciliation takes the write
        // lock, so it cannot count a PUT before its local reservation commits.
        let transaction = self.transactions.read().await;
        let rec_len = (table.len() + 1 + payload.len()) as u64;
        if self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |bytes| {
                bytes
                    .checked_add(rec_len)
                    .filter(|total| *total <= self.max_bytes)
            })
            .is_err()
        {
            return Err(SpoolFull);
        }
        let mut reservation = AppendReservation {
            bytes: &self.bytes,
            size: rec_len,
            committed: false,
        };
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        // The UUID prevents two replicas that start with the same local seq and
        // spill in the same millisecond from overwriting one another.
        let key = OsPath::from(format!(
            "{}{:013}-{:08}-{}.batch",
            self.prefix,
            millis,
            seq,
            Uuid::new_v4()
        ));

        let mut body = Vec::with_capacity(rec_len as usize);
        body.extend_from_slice(table.as_bytes());
        body.push(b'\n');
        body.extend_from_slice(payload);

        match self
            .store
            .put(&key, PutPayload::from_bytes(Bytes::from(body)))
            .await
        {
            Ok(_) => {
                self.count.fetch_add(1, Ordering::Relaxed);
                reservation.committed = true;
                drop(reservation);
                drop(transaction);
                let mut index = self.index.lock().await;
                index.remember(key, rec_len);
                Ok(())
            }
            Err(e) => {
                tracing::warn!(error = %e, "object-store buffer: put failed — applying backpressure");
                Err(SpoolFull)
            }
        }
    }

    /// Oldest spilled batch + its object key (handle), or None if empty.
    /// Corrupt objects are deleted and skipped.
    pub async fn next_batch(&self) -> Option<(OsPath, u64, Vec<(String, Vec<u8>)>)> {
        loop {
            let selected = {
                let _transaction = self.transactions.write().await;
                let mut index = self.index.lock().await;
                match self.ensure_index(&mut index).await {
                    Ok(()) => index
                        .oldest
                        .first_key_value()
                        .map(|(key, size)| (key.clone(), *size)),
                    Err(e) => {
                        self.record_error("list");
                        tracing::warn!(error = %e, "object-store buffer: list failed");
                        return None;
                    }
                }
            };
            let (key, size) = selected?;
            let data = match self.store.get(&key).await {
                Ok(r) => match r.bytes().await {
                    Ok(b) => b,
                    Err(e) => {
                        self.record_error("read");
                        tracing::warn!(error = %e, key = %key, "buffer: get bytes failed");
                        return None;
                    }
                },
                Err(object_store::Error::NotFound { .. }) => {
                    let _transaction = self.transactions.read().await;
                    let mut index = self.index.lock().await;
                    self.forget(&mut index, &key, size);
                    continue;
                }
                Err(e) => {
                    self.record_error("get");
                    tracing::warn!(error = %e, key = %key, "buffer: get failed");
                    return None;
                }
            };
            match split_record(&data) {
                Some((table, payload)) => return Some((key, size, vec![(table, payload)])),
                None => {
                    tracing::error!(key = %key, "object-store buffer: corrupt object — discarding");
                    if !self.delete_batch(&key, size).await {
                        return None;
                    }
                    if let Some(metrics) = self.metrics.get() {
                        record_spool_discard(
                            metrics,
                            "object_store",
                            "frame_decode",
                            "object",
                            size,
                        );
                    }
                    continue; // try the next object
                }
            }
        }
    }

    /// Delete a successfully-drained object.
    pub async fn commit(&self, key: &OsPath, size: u64) -> bool {
        if self.delete_batch(key, size).await {
            self.committed.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    async fn delete_batch(&self, key: &OsPath, size: u64) -> bool {
        let _transaction = self.transactions.read().await;
        let mut index = self.index.lock().await;
        if let Err(e) = self.store.delete(key).await {
            self.record_error("delete");
            tracing::warn!(error = %e, key = %key, "object-store buffer: delete failed");
            return false;
        }
        self.forget(&mut index, key, size);
        true
    }

    fn forget(&self, index: &mut BacklogIndex, key: &OsPath, size: u64) {
        if index.oldest.remove(key).is_some() {
            self.bytes
                .fetch_sub(size.min(self.total_bytes()), Ordering::Relaxed);
            self.count
                .fetch_sub(self.segment_count().min(1), Ordering::Relaxed);
        } else {
            index.refreshed_at = None;
        }
    }

    pub fn total_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
    pub fn segment_count(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }
    pub fn committed_total(&self) -> u64 {
        self.committed.load(Ordering::Relaxed)
    }

    /// Age (seconds) of the oldest pending object, parsed from its `{millis}-{seq}.batch` key.
    pub async fn oldest_age_secs(&self) -> Option<u64> {
        let _transaction = self.transactions.write().await;
        let mut index = self.index.lock().await;
        self.ensure_index(&mut index).await.ok()?;
        let (key, _) = index.oldest.first_key_value()?;
        let fname = key.as_ref().rsplit('/').next().unwrap_or("");
        let ms = fname
            .split('-')
            .next()
            .and_then(|s| s.parse::<u64>().ok())?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        Some(now.saturating_sub(ms) / 1000)
    }
}

/// Split an object body `{table}\n{payload}` into (table, payload).
fn split_record(data: &[u8]) -> Option<(String, Vec<u8>)> {
    let nl = data.iter().position(|&b| b == b'\n')?;
    let table = std::str::from_utf8(&data[..nl]).ok()?.to_string();
    Some((table, data[nl + 1..].to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
    use object_store::ClientConfigKey;
    use object_store::memory::InMemory;
    use tokio::io::AsyncReadExt;

    const RUSH_KEYS: [(&str, &str); 2] = [
        ("RUSH_BUFFER_S3_ACCESS_KEY", "rush-access"),
        ("RUSH_BUFFER_S3_SECRET_KEY", "rush-private"),
    ];
    const AWS_KEYS: [(&str, &str); 2] = [
        ("AWS_ACCESS_KEY_ID", "aws-access"),
        ("AWS_SECRET_ACCESS_KEY", "aws-private"),
    ];

    /// An explicit proxy turns off `HTTP_PROXY` and `HTTPS_PROXY` of the host, and
    /// the exclusion sends requests to the local test servers directly.
    const DIRECT: [(&str, &str); 2] = [
        ("AWS_PROXY_URL", "http://127.0.0.1:9"),
        ("AWS_PROXY_EXCLUDES", "127.0.0.1"),
    ];

    fn credentials(vars: &[(&str, &str)]) -> anyhow::Result<BufferCredentials> {
        BufferCredentials::from_vars(
            vars.iter()
                .map(|(name, value)| (name.to_string(), value.to_string())),
        )
    }

    fn setting(builder: &AmazonS3Builder, key: AmazonS3ConfigKey) -> Option<String> {
        builder.get_config_value(&key)
    }

    /// A file with a workload token, removed on drop.
    struct TokenFile(std::path::PathBuf);

    impl TokenFile {
        fn new(token: &str) -> Self {
            let path = std::env::temp_dir().join(format!("rush-token-{}", Uuid::new_v4()));
            std::fs::write(&path, token).unwrap();
            Self(path)
        }
        fn path(&self) -> &str {
            self.0.to_str().unwrap()
        }
    }

    impl Drop for TokenFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn a_key_without_its_partner_is_refused_without_its_value() {
        let [rush_access, rush_secret] = RUSH_KEYS;
        let [aws_access, aws_secret] = AWS_KEYS;
        for (vars, set, missing) in [
            (vec![rush_access], rush_access.0, rush_secret.0),
            (vec![rush_secret], rush_secret.0, rush_access.0),
            (vec![aws_access], aws_access.0, aws_secret.0),
            (vec![aws_secret], aws_secret.0, aws_access.0),
            // One key from each pair does not make a pair.
            (vec![rush_access, aws_secret], rush_access.0, rush_secret.0),
            (vec![rush_secret, aws_access], rush_secret.0, rush_access.0),
            // A complete AWS_* pair does not complete a RUSH_* pair.
            (
                vec![rush_access, aws_access, aws_secret],
                rush_access.0,
                rush_secret.0,
            ),
            // A blank value is the same as an absent value.
            (
                vec![rush_access, (rush_secret.0, " ")],
                rush_access.0,
                rush_secret.0,
            ),
        ] {
            let error = credentials(&vars).err().expect("must fail").to_string();
            assert!(
                error.starts_with(&format!("{set} is set but {missing} is missing or empty")),
                "{error}"
            );
            for (_, value) in RUSH_KEYS.iter().chain(&AWS_KEYS) {
                assert!(!error.contains(value), "{error}");
            }
        }
    }

    #[test]
    fn incomplete_identities_are_reported_until_a_complete_source() {
        const TOKEN: (&str, &str) = ("AWS_WEB_IDENTITY_TOKEN_FILE", "/token");
        const ROLE: (&str, &str) = ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/rush");
        const ECS: (&str, &str) = ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/id");
        const POD_URI: (&str, &str) = ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://agent/");
        const POD_TOKEN: (&str, &str) = ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/pod");
        let no_token = (ROLE.0, TOKEN.0);
        let no_role = (TOKEN.0, ROLE.0);
        let no_pod_token = (POD_URI.0, POD_TOKEN.0);
        let no_pod_uri = (POD_TOKEN.0, POD_URI.0);
        for (vars, expected) in [
            (vec![], vec![]),
            (vec![TOKEN], vec![no_role]),
            (vec![ROLE], vec![no_token]),
            (vec![ROLE, (TOKEN.0, " ")], vec![no_token]),
            (vec![POD_URI], vec![no_pod_token]),
            (vec![POD_TOKEN], vec![no_pod_uri]),
            (vec![ROLE, POD_URI], vec![no_token, no_pod_token]),
            // Pod Identity is in use, but the operator possibly wanted IRSA.
            (vec![ROLE, POD_URI, POD_TOKEN], vec![no_token]),
            // A complete source comes first, so the incomplete one has no effect.
            (vec![TOKEN, ROLE, POD_URI], vec![]),
            (vec![ECS, POD_URI], vec![]),
            (vec![AWS_KEYS[0], AWS_KEYS[1], ROLE], vec![]),
            (vec![RUSH_KEYS[0], RUSH_KEYS[1], ROLE], vec![]),
        ] {
            let incomplete = credentials(&vars).unwrap().incomplete_identities();
            let names: Vec<_> = incomplete
                .iter()
                .map(|(set, missing)| (set.as_str(), missing.as_str()))
                .collect();
            assert_eq!(names, expected, "{vars:?}");
        }
    }

    #[tokio::test]
    async fn static_keys_ignore_ambient_aws_settings() {
        let mut vars = RUSH_KEYS.to_vec();
        // An incomplete AWS_* pair is not used, so it is not an error here.
        vars.extend([
            AWS_KEYS[0],
            ("AWS_SESSION_TOKEN", "ambient-token"),
            ("AWS_REGION", "eu-west-1"),
            ("AWS_ENDPOINT_URL_S3", "https://ambient.example"),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:9/"),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/nonexistent"),
        ]);
        let credentials = credentials(&vars).unwrap();
        assert_eq!(credentials.mode(), "static");
        let builder = s3_builder("http://minio:9000", "b", None, &credentials, false).unwrap();
        assert_eq!(
            setting(&builder, AmazonS3ConfigKey::Region).as_deref(),
            Some("us-east-1")
        );
        assert_eq!(
            setting(&builder, AmazonS3ConfigKey::S3Endpoint).as_deref(),
            Some("http://minio:9000")
        );
        let store = builder.build().unwrap();
        let credential = store.credentials().get_credential().await.unwrap();
        assert_eq!(credential.key_id, "rush-access");
        assert_eq!(credential.secret_key, "rush-private");
        assert_eq!(credential.token, None);
    }

    #[tokio::test]
    async fn ambient_aws_keys_keep_their_session_token() {
        let mut vars = AWS_KEYS.to_vec();
        vars.push(("AWS_SESSION_TOKEN", "ambient-token"));
        let credentials = credentials(&vars).unwrap();
        assert_eq!(credentials.mode(), "ambient");
        let store = s3_builder("", "b", None, &credentials, true)
            .unwrap()
            .build()
            .unwrap();
        let credential = store.credentials().get_credential().await.unwrap();
        assert_eq!(credential.key_id, "aws-access");
        assert_eq!(credential.secret_key, "aws-private");
        assert_eq!(credential.token.as_deref(), Some("ambient-token"));
    }

    #[test]
    fn ambient_region_and_endpoint_yield_to_rush_settings() {
        let ambient = credentials(&[
            ("AWS_REGION", "eu-west-1"),
            ("AWS_ENDPOINT_URL_S3", "https://ambient.example"),
        ])
        .unwrap();
        for (region, expected) in [(None, "eu-west-1"), (Some("ap-south-1"), "ap-south-1")] {
            let builder = s3_builder("https://rush.example", "b", region, &ambient, true).unwrap();
            assert_eq!(
                setting(&builder, AmazonS3ConfigKey::Region).as_deref(),
                Some(expected)
            );
            assert_eq!(
                setting(&builder, AmazonS3ConfigKey::S3Endpoint).as_deref(),
                Some("https://rush.example")
            );
        }
        let empty = credentials(&[("AWS_REGION", "")]).unwrap();
        let builder = s3_builder("", "b", None, &empty, true).unwrap();
        assert_eq!(
            setting(&builder, AmazonS3ConfigKey::Region).as_deref(),
            Some("us-east-1")
        );
        assert!(s3_builder("http://minio:9000", "b", None, &empty, true).is_err());
    }

    #[test]
    fn ambient_settings_cannot_downgrade_tls_in_production() {
        let ambient = credentials(&[
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ])
        .unwrap();
        for (production, expected) in [(true, "false"), (false, "true")] {
            let builder = s3_builder("", "b", None, &ambient, production).unwrap();
            let settings = [
                ClientConfigKey::AllowHttp,
                ClientConfigKey::AllowInvalidCertificates,
            ]
            .map(|key| setting(&builder, AmazonS3ConfigKey::Client(key)));
            assert_eq!(settings, [Some(expected.into()), Some(expected.into())]);
        }
        for name in [
            "AWS_ENDPOINT_URL",
            "AWS_ENDPOINT_URL_S3",
            "AWS_ENDPOINT_URL_STS",
        ] {
            let ambient = credentials(&[(name, "http://plain.example")]).unwrap();
            assert!(
                s3_builder("", "b", None, &ambient, true).is_err(),
                "{name} must require HTTPS"
            );
        }
    }

    /// The EKS Pod Identity agent serves plain HTTP on a link-local address. The
    /// HTTPS-only rule for S3 in production must not block it.
    #[tokio::test]
    async fn pod_identity_works_over_http_while_s3_stays_https_only() {
        let app = axum::Router::new().route(
            "/v1/credentials",
            axum::routing::get(|headers: HeaderMap| async move {
                if headers.get(AUTHORIZATION).is_none_or(|v| v != "pod-token") {
                    return (StatusCode::UNAUTHORIZED, String::new());
                }
                let body = serde_json::json!({
                    "AccessKeyId": "pod-access",
                    "SecretAccessKey": "pod-private",
                    "Token": "pod-session",
                    "Expiration": "2100-01-01T00:00:00Z",
                });
                (StatusCode::OK, body.to_string())
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/v1/credentials", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let token = TokenFile::new("pod-token");
        let credentials = credentials(&[
            // Blank keys, as a chart can set them, must not select static keys.
            ("RUSH_BUFFER_S3_ACCESS_KEY", ""),
            ("RUSH_BUFFER_S3_SECRET_KEY", ""),
            ("AWS_ACCESS_KEY_ID", ""),
            ("AWS_SECRET_ACCESS_KEY", ""),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", &uri),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", token.path()),
            DIRECT[0],
            DIRECT[1],
        ])
        .unwrap();
        let builder = s3_builder("", "b", None, &credentials, true).unwrap();
        assert_eq!(
            setting(
                &builder,
                AmazonS3ConfigKey::Client(ClientConfigKey::AllowHttp)
            )
            .as_deref(),
            Some("false")
        );
        let store = builder.build().unwrap();
        let credential = store.credentials().get_credential().await.unwrap();
        assert_eq!(credential.key_id, "pod-access");
        assert_eq!(credential.secret_key, "pod-private");
        assert_eq!(credential.token.as_deref(), Some("pod-session"));
    }

    #[tokio::test]
    async fn a_silent_metadata_service_does_not_block_startup() {
        // The kernel accepts the connection, but nothing answers the request.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let metadata = format!("http://{}", listener.local_addr().unwrap());
        let credentials =
            credentials(&[("AWS_METADATA_ENDPOINT", &metadata), DIRECT[0], DIRECT[1]]).unwrap();
        let store = s3_builder("", "b", None, &credentials, true)
            .unwrap()
            .build()
            .unwrap();
        let error = check_credentials(store.credentials(), Duration::from_millis(50))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("after 50ms"), "{error}");
    }

    #[tokio::test]
    async fn open_s3_checks_credentials_first_and_names_the_cause() {
        let credentials = credentials(&[
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/nonexistent/token"),
            ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/rush"),
        ])
        .unwrap();
        let error = ObjectStoreSpool::open_s3("", "b", "", None, &credentials, 1)
            .await
            .err()
            .expect("must fail")
            .to_string();
        assert!(
            error.starts_with("no AWS credentials for the object-store buffer: "),
            "{error}"
        );
        assert!(error.contains("/nonexistent/token"), "{error}");
    }

    /// `object_store` accepts only HTTPS for STS, so the test checks that the
    /// provider starts a TLS handshake with the STS endpoint.
    #[tokio::test]
    async fn web_identity_requests_credentials_from_sts_over_tls() {
        const TLS_HANDSHAKE: u8 = 0x16;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sts = format!("https://{}", listener.local_addr().unwrap());
        let token = TokenFile::new("web-identity-token");
        let credentials = credentials(&[
            ("AWS_WEB_IDENTITY_TOKEN_FILE", token.path()),
            ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/rush"),
            ("AWS_ENDPOINT_URL_STS", &sts),
            DIRECT[0],
            DIRECT[1],
        ])
        .unwrap();
        let store = s3_builder("", "b", None, &credentials, true)
            .unwrap()
            .build()
            .unwrap();
        let provider = store.credentials().clone();
        let request = tokio::spawn(async move { provider.get_credential().await.map(drop) });
        let first_byte = tokio::time::timeout(Duration::from_secs(10), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.read_u8().await.unwrap()
        })
        .await
        .expect("the provider must connect to STS");
        request.abort();
        assert_eq!(first_byte, TLS_HANDSHAKE);
    }

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    async fn seed(store: &Arc<dyn ObjectStore>, count: usize) {
        for i in (0..count).rev() {
            store
                .put(
                    &OsPath::from(format!("ingest/{i:013}-00000000.batch")),
                    Bytes::from_static(b"logs\nx").into(),
                )
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn corrupt_objects_are_discarded_without_inflating_committed_batches() {
        let store = store();
        store
            .put(
                &OsPath::from("ingest/0000000000000-00000000.batch"),
                Bytes::from_static(b"broken").into(),
            )
            .await
            .unwrap();
        let spool = ObjectStoreSpool::open(store, "ingest", 1024).await.unwrap();
        let metrics = Arc::new(SelfMetrics::new());
        spool.attach_metrics(metrics.clone());
        assert!(spool.next_batch().await.is_none());
        assert!(spool.next_batch().await.is_none());
        assert_eq!(spool.committed_total(), 0);
        assert_eq!(spool.total_bytes(), 0);
        assert!(metrics.render_prometheus().contains("rush_ingest_spool_discarded_total{backend=\"object_store\",reason=\"frame_decode\",unit=\"object\"} 1"));
    }

    #[tokio::test]
    async fn drain_batches_keep_a_bounded_oldest_index_and_reuse_age_lookups() {
        let st = store();
        let count = INDEX_BATCH_SIZE * 2 + 17;
        seed(&st, count).await;
        let spool = ObjectStoreSpool::open(st, "ingest", u64::MAX)
            .await
            .unwrap();
        for i in 0..count {
            assert!(spool.index.lock().await.oldest.len() <= INDEX_BATCH_SIZE);
            spool.oldest_age_secs().await.unwrap();
            let (key, size, _) = spool.next_batch().await.unwrap();
            assert_eq!(key, OsPath::from(format!("ingest/{i:013}-00000000.batch")));
            spool.commit(&key, size).await;
        }
        assert!(spool.next_batch().await.is_none());
        assert_eq!(spool.total_bytes(), 0);
        assert_eq!(spool.segment_count(), 0);
        assert_eq!(spool.reconciliations.load(Ordering::Relaxed), 3);
        assert!(spool.metadata_visited.load(Ordering::Relaxed) < count * 3);
    }

    #[tokio::test]
    async fn append_enforces_cap_without_listing_the_backlog() {
        let st = store();
        seed(&st, 50).await;
        let spool = ObjectStoreSpool::open(st, "ingest", 300 + 24)
            .await
            .unwrap();
        let visited = spool.metadata_visited.load(Ordering::Relaxed);
        spool.append("m", &[0; 10]).await.unwrap();
        spool.append("m", &[0; 10]).await.unwrap();
        assert!(spool.append("m", &[0; 10]).await.is_err());
        assert_eq!(spool.metadata_visited.load(Ordering::Relaxed), visited);
        assert_eq!(spool.total_bytes(), 324);
        assert_eq!(spool.segment_count(), 52);
    }

    #[tokio::test]
    async fn stale_index_skips_external_deletes_and_corrupt_records() {
        let st = store();
        seed(&st, 3).await;
        let spool = ObjectStoreSpool::open(st.clone(), "ingest", 1_000_000)
            .await
            .unwrap();
        st.delete(&OsPath::from("ingest/0000000000000-00000000.batch"))
            .await
            .unwrap();
        st.put(
            &OsPath::from("ingest/0000000000001-00000000.batch"),
            Bytes::from_static(b"corrupt").into(),
        )
        .await
        .unwrap();
        let (key, size, rows) = spool.next_batch().await.unwrap();
        assert_eq!(key, OsPath::from("ingest/0000000000002-00000000.batch"));
        assert_eq!(rows[0].1, b"x");
        spool.commit(&key, size).await;
        spool.refresh_counts().await.unwrap();
        assert_eq!(spool.segment_count(), 0);
        assert_eq!(spool.total_bytes(), 0);
    }

    #[tokio::test]
    #[ignore = "manual object-store recovery benchmark"]
    async fn benchmark_backlog_recovery() {
        for count in [1_000, 10_000, 100_000] {
            let st = store();
            seed(&st, count).await;
            let start = Instant::now();
            let spool = ObjectStoreSpool::open(st, "ingest", u64::MAX)
                .await
                .unwrap();
            while let Some((key, size, _)) = spool.next_batch().await {
                spool.commit(&key, size).await;
            }
            assert_eq!(spool.segment_count(), 0);
            eprintln!(
                "objects={count} prefix_scans={} metadata_visits={} index_limit={INDEX_BATCH_SIZE} elapsed_ms={}",
                spool.reconciliations.load(Ordering::Relaxed),
                spool.metadata_visited.load(Ordering::Relaxed),
                start.elapsed().as_millis()
            );
        }
    }

    #[tokio::test]
    async fn append_drain_commit_roundtrip() {
        let s = ObjectStoreSpool::open(store(), "ingest", 1_000_000)
            .await
            .unwrap();
        s.append("logs", b"alpha").await.unwrap();
        s.append("spans", b"beta").await.unwrap();
        assert_eq!(s.segment_count(), 2);

        // oldest first
        let (k1, size1, recs1) = s.next_batch().await.unwrap();
        assert_eq!(recs1, vec![("logs".to_string(), b"alpha".to_vec())]);
        s.commit(&k1, size1).await;

        let (k2, size2, recs2) = s.next_batch().await.unwrap();
        assert_eq!(recs2, vec![("spans".to_string(), b"beta".to_vec())]);
        s.commit(&k2, size2).await;

        assert!(s.next_batch().await.is_none());
        assert_eq!(s.total_bytes(), 0);
    }

    #[tokio::test]
    async fn cap_triggers_spoolfull() {
        let s = ObjectStoreSpool::open(store(), "ingest", 30).await.unwrap();
        // rec_len = table+1+payload; "m"+1+10 = 12
        s.append("m", &[0u8; 10]).await.unwrap();
        s.append("m", &[0u8; 10]).await.unwrap(); // 24
        let full = s.append("m", &[0u8; 10]).await; // 36 > 30
        assert!(full.is_err());
    }

    #[tokio::test]
    async fn open_seeds_from_existing() {
        let st = store();
        {
            let s = ObjectStoreSpool::open(st.clone(), "ingest", 1_000_000)
                .await
                .unwrap();
            s.append("logs", b"x").await.unwrap();
        }
        // Re-open over the same store → must see the leftover object.
        let s2 = ObjectStoreSpool::open(st, "ingest", 1_000_000)
            .await
            .unwrap();
        assert_eq!(s2.segment_count(), 1);
        assert!(s2.next_batch().await.is_some());
    }

    #[tokio::test]
    async fn uncommitted_batch_remains_available_for_retry() {
        let s = ObjectStoreSpool::open(store(), "ingest", 1_000_000)
            .await
            .unwrap();
        s.append("logs", b"retry-me").await.unwrap();

        let (_, _, first) = s.next_batch().await.unwrap();
        // A failed ClickHouse insert must not delete the object. The replayer
        // can safely read the same batch again on its next pass (at-least-once).
        let (_, _, retry) = s.next_batch().await.unwrap();
        assert_eq!(first, retry);
        assert_eq!(s.segment_count(), 1);
    }

    #[tokio::test]
    async fn shared_reopen_preserves_order_and_reconciles_external_drain() {
        let st = store();
        let writer = ObjectStoreSpool::open(st.clone(), "ingest", 1_000_000)
            .await
            .unwrap();
        writer.append("logs", b"first").await.unwrap();
        writer.append("logs", b"second").await.unwrap();
        let expected_bytes = writer.total_bytes();

        let reader = ObjectStoreSpool::open(st, "ingest", 1_000_000)
            .await
            .unwrap();
        assert_eq!(reader.total_bytes(), expected_bytes);
        // A different process can commit a key; refresh makes this reader's
        // gauges converge instead of reporting a phantom backlog forever.
        let (key, size, records) = reader.next_batch().await.unwrap();
        assert_eq!(records[0].1, b"first");
        writer.commit(&key, size).await;
        reader.refresh_counts().await.unwrap();
        assert_eq!(reader.segment_count(), 1);
        assert_eq!(reader.total_bytes(), expected_bytes - size);

        let (key, size, records) = reader.next_batch().await.unwrap();
        assert_eq!(records[0].1, b"second");
        reader.commit(&key, size).await;
        reader.refresh_counts().await.unwrap();
        assert_eq!(reader.segment_count(), 0);
        assert_eq!(reader.total_bytes(), 0);
    }

    #[tokio::test]
    async fn concurrent_replicas_get_unique_keys_for_same_millisecond() {
        let st = store();
        let left = ObjectStoreSpool::open(st.clone(), "ingest", 1_000_000)
            .await
            .unwrap();
        let right = ObjectStoreSpool::open(st, "ingest", 1_000_000)
            .await
            .unwrap();
        let (left_result, right_result) =
            tokio::join!(left.append("logs", b"left"), right.append("logs", b"right"));
        left_result.unwrap();
        right_result.unwrap();

        left.refresh_counts().await.unwrap();
        let index = left.index.lock().await;
        assert_eq!(index.oldest.len(), 2);
    }
}
