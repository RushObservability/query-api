//! Cluster-wide, fixed UTC minute budgets for immutable ingest-key grants.
//! Keeper owns each block exactly once. A cancelled request or a lost pod can
//! waste the remainder of its block, but it can never create extra requests.
use crate::clickhouse_config::ConfigDb;
use clickhouse::Client;
use dashmap::DashMap;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

const BLOCKS: u64 = 128;
const CLAIM_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, PartialEq)]
pub enum Rejection {
    Limited(u64),
    Unavailable,
}

#[derive(Default)]
struct Window {
    minute: i64,
    until: Option<Instant>,
    remaining: u64,
    next: u64,
}

#[derive(Default)]
pub struct IngestRate {
    store: Option<Client>,
    windows: DashMap<String, Arc<Mutex<Window>>>,
}

impl IngestRate {
    pub async fn open(db: &ConfigDb) -> anyhow::Result<Self> {
        if !db.uses_keeper() {
            // ConfigDb permits local coordination only in single-replica development.
            return Ok(Self::default());
        }
        let store = db.client.clone();
        store
            .query(
                "CREATE TABLE IF NOT EXISTS config_ingest_rate_blocks (
                slot String, minute Int64
             ) ENGINE = KeeperMap('ingest_rate_blocks') PRIMARY KEY slot",
            )
            .execute()
            .await?;
        let engine = store.query("SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'config_ingest_rate_blocks'")
            .fetch_one::<String>().await?;
        anyhow::ensure!(
            engine == "KeeperMap",
            "config_ingest_rate_blocks must use KeeperMap"
        );
        Ok(Self {
            store: Some(store),
            windows: DashMap::new(),
        })
    }

    pub fn remove(&self, id: &str) {
        self.windows.remove(id);
    }

    pub async fn cleanup(&self) {
        self.windows.retain(|_, window| {
            Arc::strong_count(window) > 1
                || window
                    .try_lock()
                    .is_ok_and(|w| w.until.is_some_and(|t| t > Instant::now()))
        });
        if let Some(store) = &self.store {
            // Leave a grace period for requests near a window boundary.
            let cleanup = store.query("DELETE FROM config_ingest_rate_blocks WHERE minute < intDiv(toInt64(toUnixTimestamp(now())), 60) - 2").execute();
            if !matches!(
                tokio::time::timeout(CLAIM_TIMEOUT, cleanup).await,
                Ok(Ok(()))
            ) {
                tracing::warn!("could not prune expired ingest rate blocks");
            }
        }
    }

    pub async fn consume(&self, id: &str, limit: u64) -> Result<(), Rejection> {
        if limit == 0 {
            return Err(Rejection::Limited(60));
        }
        let window = self.windows.entry(id.to_owned()).or_default().clone();
        let attempt = async {
            let mut w = window.lock().await;
            if w.until.is_none_or(|t| t <= Instant::now()) {
                let start = Instant::now();
                // Use ClickHouse time across replicas. Start the monotonic timer
                // before the round trip so network latency cannot extend a lease.
                let now_ms = match &self.store {
                    Some(store) => {
                        store
                            .query("SELECT toUnixTimestamp64Milli(now64(3))")
                            .with_setting("use_query_cache", "0")
                            .fetch_one::<i64>()
                            .await?
                    }
                    None => {
                        (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
                    }
                };
                *w = Window {
                    minute: now_ms / 60_000,
                    until: Some(start + Duration::from_millis((60_000 - now_ms % 60_000) as u64)),
                    remaining: if self.store.is_none() { limit } else { 0 },
                    next: if self.store.is_none() { limit } else { 0 },
                };
            }
            if w.remaining == 0
                && w.next < limit
                && let Some(store) = &self.store
            {
                w.reserve(store, id, limit).await?;
            }
            let remaining = w.until.unwrap().saturating_duration_since(Instant::now());
            if w.remaining == 0 || remaining.is_zero() {
                return anyhow::Ok(Err(Rejection::Limited(
                    remaining.as_millis().div_ceil(1000).max(1) as u64,
                )));
            }
            w.remaining -= 1;
            Ok(Ok(()))
        };
        match tokio::time::timeout(CLAIM_TIMEOUT, attempt).await {
            Ok(Ok(result)) => result,
            _ => Err(Rejection::Unavailable),
        }
    }
}

impl Window {
    async fn reserve(&mut self, store: &Client, id: &str, limit: u64) -> anyhow::Result<()> {
        // At most 128 keys per active ingest grant per minute. Small budgets
        // use one request per block so even a one-request limit works across pods.
        let size = limit.div_ceil(BLOCKS);
        let slot = |offset: u64| format!("{id}:{}:{offset}", self.minute);
        while self.next < limit {
            let key = slot(self.next);
            let claim = store
                .query("INSERT INTO config_ingest_rate_blocks (slot, minute) VALUES (?, ?)")
                .with_setting("keeper_map_strict_mode", "1")
                .with_setting("async_insert", "0")
                .bind(&key)
                .bind(self.minute)
                .execute()
                .await;
            if claim.is_ok() {
                self.remaining = size.min(limit - self.next);
                self.next += self.remaining;
                return Ok(());
            }
            // A race or a lost acknowledgement cannot grant capacity. Read only
            // this key's possible remaining slots and skip any occupied blocks.
            let slots = (self.next..limit)
                .step_by(size as usize)
                .map(slot)
                .collect::<Vec<_>>();
            let taken = store
                .query("SELECT slot FROM config_ingest_rate_blocks WHERE slot IN ?")
                .with_setting("use_query_cache", "0")
                .bind(&slots)
                .fetch_all::<String>()
                .await?;
            if !taken.contains(&key) {
                claim?;
            }
            for candidate in &slots {
                if !taken.contains(candidate) {
                    break;
                }
                self.next += size;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unavailable_coordinator_does_not_issue_local_capacity() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let rate = IngestRate {
            store: Some(Client::default().with_url(url)),
            windows: DashMap::new(),
        };
        assert_eq!(rate.consume("a", 1).await, Err(Rejection::Unavailable));
    }

    #[tokio::test]
    async fn local_budget_is_isolated_expires_and_prunes() {
        let limiter = IngestRate::default();
        limiter.consume("a", 1).await.unwrap();
        assert!(matches!(
            limiter.consume("a", 1).await,
            Err(Rejection::Limited(_))
        ));
        limiter.consume("b", 1).await.unwrap();
        let a = limiter.windows.get("a").unwrap().clone();
        a.lock().await.until = Some(Instant::now());
        drop(a);
        limiter.cleanup().await;
        assert!(!limiter.windows.contains_key("a"));
        limiter.consume("a", 1).await.unwrap();
    }
}
