//! Optional single-replica outage buffer authorization. Healthy requests always
//! check the shared store. Only a completed, scoped telemetry authorization can
//! be reused, for the same key and signal and only after a backend error.
use crate::clickhouse_config::{ApiKeyGrant, IngestPolicy};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

const MAX_ENTRIES: usize = 8_192;
const TELEMETRY: [&str; 5] = ["logs", "metrics", "traces", "rum", "profiles"];
const GRACE_ENV: &str = "RUSH_INGEST_AUTH_GRACE_SECS";

#[derive(Default)]
struct Inner {
    entries: HashMap<(String, &'static str), Entry>,
    generation: u64,
}

struct Entry {
    grant: ApiKeyGrant,
    policy: IngestPolicy,
    checked_at: Instant,
}

/// Kept in the current request until all scope, source and rate checks pass.
pub struct PendingGrant {
    hash: String,
    generation: u64,
    started: Instant,
}

#[derive(Default)]
pub struct ApiKeyCache {
    inner: Mutex<Inner>,
    grace: Duration,
}

fn grace_period(raw: Option<&str>, replicas: usize) -> anyhow::Result<Duration> {
    let secs = raw
        .unwrap_or("0")
        .parse::<u64>()
        .ok()
        .filter(|n| *n <= 300)
        .ok_or_else(|| anyhow::anyhow!("{GRACE_ENV} must be an integer from 0 through 300"))?;
    anyhow::ensure!(
        secs == 0 || replicas == 1,
        "{GRACE_ENV} requires a single API replica"
    );
    Ok(Duration::from_secs(secs))
}

impl ApiKeyCache {
    pub(crate) fn from_env(replicas: usize) -> anyhow::Result<Self> {
        let grace = grace_period(std::env::var(GRACE_ENV).ok().as_deref(), replicas)?;
        if !grace.is_zero() {
            tracing::warn!(
                grace_secs = grace.as_secs(),
                "Single-replica ingest authorization fallback enabled"
            );
        }
        Ok(Self {
            grace,
            ..Self::default()
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn begin(&self, hash: &str) -> Option<PendingGrant> {
        (!self.grace.is_zero()).then(|| PendingGrant {
            hash: hash.to_owned(),
            generation: self.lock().generation,
            started: Instant::now(),
        })
    }

    pub fn remember(
        &self,
        pending: PendingGrant,
        grant: &ApiKeyGrant,
        policy: &IngestPolicy,
        signal: &'static str,
    ) {
        if grant.key_type != "ingest"
            || !policy.matches(&grant.tenant_id)
            || !TELEMETRY.contains(&signal)
            || !grant.signals.iter().any(|s| s == signal)
            || !policy.allows(if signal == "traces" { "apm" } else { signal })
        {
            return;
        }
        let mut inner = self.lock();
        if inner.generation != pending.generation || pending.started.elapsed() >= self.grace {
            return;
        }
        let key = (pending.hash, signal);
        if inner.entries.len() >= MAX_ENTRIES && !inner.entries.contains_key(&key) {
            inner
                .entries
                .retain(|_, e| e.checked_at.elapsed() < self.grace);
            if inner.entries.len() >= MAX_ENTRIES {
                return;
            }
        }
        inner.entries.insert(
            key,
            Entry {
                grant: grant.clone(),
                policy: policy.clone(),
                checked_at: pending.started,
            },
        );
    }

    pub fn fallback(
        &self,
        hash: &str,
        signal: &'static str,
    ) -> Option<(ApiKeyGrant, IngestPolicy, Duration)> {
        if self.grace.is_zero() {
            return None;
        }
        let inner = self.lock();
        let e = inner.entries.get(&(hash.to_owned(), signal))?;
        let age = e.checked_at.elapsed();
        (age < self.grace).then(|| (e.grant.clone(), e.policy.clone(), age))
    }

    pub fn remove(&self, hash: &str) {
        if self.grace.is_zero() {
            return;
        }
        let mut inner = self.lock();
        let before = inner.entries.len();
        for signal in TELEMETRY {
            inner.entries.remove(&(hash.to_owned(), signal));
        }
        if inner.entries.len() != before {
            inner.generation = inner.generation.wrapping_add(1);
        }
    }

    pub fn evict_key_id(&self, id: &str) {
        let mut inner = self.lock();
        inner.generation = inner.generation.wrapping_add(1);
        inner.entries.retain(|_, entry| entry.grant.id != id);
    }

    pub fn clear(&self) {
        let mut inner = self.lock();
        inner.generation = inner.generation.wrapping_add(1);
        inner.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (ApiKeyCache, ApiKeyGrant, IngestPolicy) {
        let cache = ApiKeyCache {
            grace: Duration::from_secs(60),
            ..Default::default()
        };
        let grant = ApiKeyGrant {
            id: "key1".into(),
            name: String::new(),
            tenant_id: "default".into(),
            key_type: "ingest".into(),
            role: String::new(),
            agent: false,
            signals: vec!["logs".into(), "collector".into()],
            rate_limit_per_minute: 25,
            source_cidrs: vec!["127.0.0.1/32".into()],
            allowed_origins: Vec::new(),
        };
        let policy = IngestPolicy {
            id: "tenant1".into(),
            name: "default".into(),
            enabled: true,
            auth_required: true,
            ingest_auth_required: true,
            disabled_signals: vec![],
        };
        (cache, grant, policy)
    }

    #[test]
    fn grace_is_opt_in_bounded_and_single_replica_only() {
        assert!(ApiKeyCache::default().begin("hash").is_none());
        assert_eq!(grace_period(None, 2).unwrap(), Duration::ZERO);
        assert_eq!(
            grace_period(Some("300"), 1).unwrap(),
            Duration::from_secs(300)
        );
        for value in ["-1", "301", "bad"] {
            assert!(grace_period(Some(value), 1).is_err());
        }
        assert!(grace_period(Some("1"), 2).is_err());
    }

    #[test]
    fn fallback_cannot_expand_scope_or_renew_itself() {
        let (cache, grant, policy) = fixture();
        cache.remember(cache.begin("h").unwrap(), &grant, &policy, "logs");
        assert_eq!(cache.fallback("h", "logs").unwrap().0, grant);
        assert!(cache.fallback("unknown", "logs").is_none());
        assert!(cache.fallback("h", "metrics").is_none());
        assert!(cache.fallback("h", "collector").is_none());
        cache
            .lock()
            .entries
            .get_mut(&("h".into(), "logs"))
            .unwrap()
            .checked_at -= cache.grace;
        assert!(cache.fallback("h", "logs").is_none());
    }

    #[test]
    fn revoked_or_disabled_permissions_cannot_be_reinserted() {
        let (cache, grant, policy) = fixture();
        for change in 0..3 {
            cache.remember(cache.begin("h").unwrap(), &grant, &policy, "logs");
            let pending = cache.begin("h").unwrap();
            match change {
                0 => cache.evict_key_id(&grant.id),
                1 => cache.remove("h"),
                _ => cache.clear(),
            }
            cache.remember(pending, &grant, &policy, "logs");
            assert!(cache.fallback("h", "logs").is_none());
        }
    }

    #[test]
    fn each_signal_needs_its_own_prior_grant_and_revocation_clears_them_together() {
        let (cache, mut grant, policy) = fixture();
        grant.signals.push("metrics".into());
        cache.remember(cache.begin("h").unwrap(), &grant, &policy, "logs");
        assert!(cache.fallback("h", "metrics").is_none());
        cache.remember(cache.begin("h").unwrap(), &grant, &policy, "metrics");
        assert!(cache.fallback("h", "logs").is_some());
        assert!(cache.fallback("h", "metrics").is_some());
        cache.remove("h");
        assert!(cache.lock().entries.is_empty());
    }

    #[test]
    fn fallback_storage_has_a_hard_cap_and_reclaims_expired_entries() {
        let (cache, grant, policy) = fixture();
        for i in 0..=MAX_ENTRIES {
            cache.remember(
                cache.begin(&i.to_string()).unwrap(),
                &grant,
                &policy,
                "logs",
            );
        }
        assert_eq!(cache.lock().entries.len(), MAX_ENTRIES);
        cache.lock().entries.values_mut().next().unwrap().checked_at -= cache.grace;
        cache.remember(cache.begin("new").unwrap(), &grant, &policy, "logs");
        assert!(cache.fallback("new", "logs").is_some());
        assert_eq!(cache.lock().entries.len(), MAX_ENTRIES);
    }

    #[test]
    fn no_grace_for_read_keys_control_routes_or_disabled_signals() {
        let (cache, mut grant, mut policy) = fixture();
        for key_type in ["query", "legacy"] {
            grant.key_type = key_type.into();
            cache.remember(cache.begin("h").unwrap(), &grant, &policy, "logs");
        }
        grant.key_type = "ingest".into();
        cache.remember(cache.begin("h").unwrap(), &grant, &policy, "collector");
        cache.remember(cache.begin("h").unwrap(), &grant, &policy, "metrics");
        policy.disabled_signals.push("logs".into());
        cache.remember(cache.begin("h").unwrap(), &grant, &policy, "logs");
        assert!(cache.lock().entries.is_empty());
    }
}
