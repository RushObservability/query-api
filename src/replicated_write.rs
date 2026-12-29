//! Writes to config and audit tables on replicated ClickHouse.
//!
//! Rush reads its own config writes back at once, often through another
//! replica: a login must be valid on the next request, and a revoked key must
//! stop working. So a write waits until every registered replica has it. When a
//! replica is down, the write is accepted without that wait, because Rush must
//! stay available. The replica gets the data when it returns.
//!
//! With replication off, everything here forwards the call unchanged.

use std::fmt::Display;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use clickhouse::error::{Error, Result};
use clickhouse::query::Query;
use clickhouse::sql::Bind;
use clickhouse::{Client, Row, RowOwned, RowRead, RowWrite};
use tracing::Instrument;

use crate::clickhouse_ddl::{CONFIG_DATABASE, ONLY_REPLICATED_TABLES, replicated};
use crate::self_metrics::SelfMetrics;

/// ClickHouse knows that too few replicas are up. It stored nothing.
const TOO_FEW_LIVE_REPLICAS: u32 = 285;
/// The other replicas did not confirm in time. ClickHouse stored the rows on
/// one replica, but did not pass them on to materialized views.
const UNKNOWN_STATUS_OF_INSERT: u32 = 319;

const QUORUM_TIMEOUT_MS: &str = "3000";
/// After a failed quorum, skip it for this long so that only one write in the
/// interval pays for the timeout.
const FALLBACK: Duration = Duration::from_secs(10);

static REGISTERED: AtomicU64 = AtomicU64::new(0);
static FALLBACK_UNTIL: Mutex<Option<Instant>> = Mutex::new(None);
static METRICS: OnceLock<Arc<SelfMetrics>> = OnceLock::new();

pub(crate) fn install_metrics(metrics: Arc<SelfMetrics>) {
    metrics.inc_counter("rush_clickhouse_quorum_fallbacks_total", &[], 0);
    let _ = METRICS.set(metrics);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplicaCount {
    pub registered: u64,
    pub active: u64,
}

/// Read how many replicas a config write must reach. A replica that is down
/// stays registered.
pub(crate) async fn refresh_replicas(client: &Client) -> Result<ReplicaCount> {
    let (registered, active) = client
        .query("SELECT count(), countIf(is_active = 1) FROM system.clusters WHERE cluster = ?")
        .bind(CONFIG_DATABASE)
        .fetch_one::<(u64, u64)>()
        .await?;
    REGISTERED.store(registered, Ordering::Relaxed);
    Ok(ReplicaCount { registered, active })
}

fn in_fallback() -> bool {
    FALLBACK_UNTIL
        .lock()
        .unwrap()
        .is_some_and(|until| Instant::now() < until)
}

fn start_fallback(error: &Error) {
    *FALLBACK_UNTIL.lock().unwrap() = Some(Instant::now() + FALLBACK);
    if let Some(metrics) = METRICS.get() {
        metrics.inc_counter("rush_clickhouse_quorum_fallbacks_total", &[], 1);
    }
    tracing::warn!(
        %error,
        "a ClickHouse replica did not confirm a config write; accepting writes without it"
    );
}

/// Send an insert that waits for all replicas, then repeat it without the wait
/// if one is down.
///
/// Both attempts carry the same token. ClickHouse then skips every part that
/// the first attempt stored, and completes the materialized views that it
/// missed. The token must be unique for each insert: without one, ClickHouse
/// also drops a separate insert that has equal rows, such as a second failed
/// login in the same second.
async fn insert_with_quorum<F, Fut>(token: &str, send: F) -> Result<()>
where
    F: Fn(Vec<(&'static str, String)>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let settings = |quorum: u64| {
        vec![
            ("async_insert", "0".to_string()),
            ("deduplicate_insert", "enable".to_string()),
            ("insert_deduplication_token", token.to_string()),
            ("insert_quorum", quorum.to_string()),
            ("insert_quorum_timeout", QUORUM_TIMEOUT_MS.to_string()),
        ]
    };
    let replicas = REGISTERED.load(Ordering::Relaxed);
    if replicas > 1 && !in_fallback() {
        match send(settings(replicas)).await {
            Err(error)
                if matches!(
                    crate::clickhouse_client::error_code(&error),
                    Some(TOO_FEW_LIVE_REPLICAS | UNKNOWN_STATUS_OF_INSERT)
                ) =>
            {
                start_fallback(&error);
            }
            result => return result,
        }
    }
    send(settings(0)).await
}

/// Insert typed rows into a config or audit table. `token` identifies this
/// insert if the caller can repeat it later; `None` makes a new one.
pub(crate) async fn insert_rows<T: Row + RowWrite>(
    client: &Client,
    table: &str,
    token: Option<&str>,
    rows: &[T::Value<'_>],
) -> Result<()> {
    let send = |settings: Vec<(&'static str, String)>| async move {
        let client = settings
            .into_iter()
            .fold(client.clone(), |client, (name, value)| {
                client.with_setting(name, value)
            });
        let mut insert = client.insert::<T>(table).await?;
        for row in rows {
            insert.write(row).await?;
        }
        insert.end().await
    };
    if !replicated() {
        return send(Vec::new()).await;
    }
    let token = token.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string);
    insert_with_quorum(&token, send).await
}

/// Settings for writes that do not wait for other replicas: usage counts,
/// engine metrics, and retention. Equal rows are separate events there, so
/// ClickHouse must not drop them as repeated inserts.
pub fn unconfirmed_writes(client: Client) -> Client {
    if !replicated() {
        return client;
    }
    client
        .with_setting(ONLY_REPLICATED_TABLES.0, ONLY_REPLICATED_TABLES.1)
        .with_setting("deduplicate_insert", "disable")
        .with_setting("lightweight_deletes_sync", "3")
}

/// Settings for telemetry ingest. The spool repeats a batch when the answer to
/// an insert is lost, so ClickHouse must drop a batch that it already has.
pub fn telemetry_ingest(client: Client) -> Client {
    if !replicated() {
        return client;
    }
    client.with_setting("deduplicate_insert", "enable")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Statement {
    Insert,
    Delete,
    Other,
}

impl Statement {
    fn of(sql: &str) -> Self {
        let sql = sql.trim_start();
        if sql.starts_with("INSERT INTO ") {
            Self::Insert
        } else if sql.starts_with("DELETE FROM ")
            || (sql.starts_with("ALTER TABLE ") && sql.contains(" DELETE WHERE "))
        {
            Self::Delete
        } else {
            Self::Other
        }
    }
}

/// ClickHouse client for the `config_*` tables. It has the same query methods
/// as [`Client`], and applies the replicated write rules in
/// [`ConfigQuery::execute`].
#[derive(Clone)]
pub struct ConfigClient {
    client: Client,
}

impl ConfigClient {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// The plain client, for KeeperMap tables and schema statements. KeeperMap
    /// writes are already visible on every replica.
    pub fn raw(&self) -> &Client {
        &self.client
    }

    pub fn query(&self, sql: &str) -> ConfigQuery {
        ConfigQuery {
            query: self.client.query(sql),
            statement: Statement::of(sql),
        }
    }

    pub fn with_url(self, url: impl Into<String>) -> Self {
        Self::new(self.client.with_url(url))
    }

    pub fn with_database(self, database: impl Into<String>) -> Self {
        Self::new(self.client.with_database(database))
    }

    pub fn with_setting(self, name: impl Into<String>, value: impl Into<String>) -> Self {
        Self::new(self.client.with_setting(name, value))
    }
}

#[must_use]
#[derive(Clone)]
pub struct ConfigQuery {
    query: Query,
    statement: Statement,
}

impl ConfigQuery {
    #[track_caller]
    pub fn bind(mut self, value: impl Bind) -> Self {
        self.query = self.query.bind(value);
        self
    }

    pub fn with_setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.query = self.query.with_setting(name, value);
        self
    }

    pub fn sql_display(&self) -> &impl Display {
        self.query.sql_display()
    }

    pub async fn execute(self) -> Result<()> {
        let query = self.query;
        if !replicated() {
            return query.execute().await;
        }
        match self.statement {
            Statement::Other => query.execute().await,
            Statement::Insert => {
                // A request handler stops when its client disconnects. The
                // second attempt must still run then, or a revoked key could
                // stay in the lookup table.
                let token = uuid::Uuid::new_v4().to_string();
                let write = async move {
                    insert_with_quorum(&token, |settings| {
                        settings
                            .into_iter()
                            .fold(query.clone(), |query, (name, value)| {
                                query.with_setting(name, value)
                            })
                            .execute()
                    })
                    .await
                };
                tokio::spawn(write.in_current_span())
                    .await
                    .map_err(|error| Error::Other(Box::new(error)))?
            }
            Statement::Delete => {
                // 3 waits for all active replicas. ClickHouse counts a crashed
                // replica as active for up to 30 seconds, so do not wait if the
                // write before this one already found it down.
                let sync = if in_fallback() { "1" } else { "3" };
                query
                    .with_setting("lightweight_deletes_sync", sync)
                    .with_setting("mutations_sync", sync)
                    .execute()
                    .await
            }
        }
    }

    pub async fn fetch_one<T: RowOwned + RowRead>(self) -> Result<T> {
        self.query.fetch_one().await
    }

    pub async fn fetch_optional<T: RowOwned + RowRead>(self) -> Result<Option<T>> {
        self.query.fetch_optional().await
    }

    pub async fn fetch_all<T: RowOwned + RowRead>(self) -> Result<Vec<T>> {
        self.query.fetch_all().await
    }
}
