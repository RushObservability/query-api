use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

/// Top-level config loaded from `rush.toml`.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct RushConfig {
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub retention: RetentionConfig,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct StorageConfig {
    #[serde(default)]
    pub backend: crate::storage::Backend,
    pub s3: Option<S3Config>,
    #[serde(default)]
    pub tiering: TieringConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default = "default_region")]
    pub region: String,
}

fn default_region() -> String {
    "us-east-1".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct TieringConfig {
    /// Move metric parts to S3 after N days. 0 = keep on local disk only.
    #[serde(default = "default_tiering_days")]
    pub metrics_move_after_days: u32,
    /// Move trace/span parts to S3 after N days. 0 = keep on local disk only.
    #[serde(default = "default_tiering_days")]
    pub traces_move_after_days: u32,
    /// Move log parts to S3 after N days. 0 = keep on local disk only.
    #[serde(default = "default_tiering_days")]
    pub logs_move_after_days: u32,
}

impl Default for TieringConfig {
    fn default() -> Self {
        Self {
            metrics_move_after_days: default_tiering_days(),
            traces_move_after_days: default_tiering_days(),
            logs_move_after_days: default_tiering_days(),
        }
    }
}

fn default_tiering_days() -> u32 {
    3
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct RetentionConfig {
    #[serde(default)]
    pub defaults: RetentionDefaults,
    #[serde(default)]
    pub metrics: Vec<MetricRetentionRule>,
    #[serde(default)]
    pub traces: Vec<TraceRetentionRule>,
    #[serde(default)]
    pub enforcer: EnforcerConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetentionDefaults {
    #[serde(default = "default_profile_days")]
    pub profiles_days: u32,
    #[serde(default = "default_30")]
    pub metrics_days: u32,
    #[serde(default = "default_30")]
    pub traces_days: u32,
    #[serde(default = "default_30")]
    pub logs_days: u32,
}

impl Default for RetentionDefaults {
    fn default() -> Self {
        Self {
            metrics_days: 30,
            profiles_days: 7,
            traces_days: 30,
            logs_days: 30,
        }
    }
}

fn default_30() -> u32 {
    30
}

fn default_profile_days() -> u32 {
    7
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct MetricRetentionRule {
    /// Glob pattern on MetricName (e.g. `http_*`)
    pub name: Option<String>,
    /// Regex on MetricName
    pub name_regex: Option<String>,
    /// Key=value matches on the Attributes map
    #[serde(default)]
    pub labels: HashMap<String, String>,
    pub retain_days: u32,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct TraceRetentionRule {
    pub service_name: Option<String>,
    pub attribute: Option<AttributeMatch>,
    pub retain_days: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AttributeMatch {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EnforcerConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_3600")]
    pub interval_secs: u64,
    #[serde(default)]
    pub dry_run: bool,
}

impl Default for EnforcerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_secs: 3600,
            dry_run: false,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_3600() -> u64 {
    3600
}

impl RushConfig {
    /// Load config from a TOML file. Returns defaults if the file doesn't exist.
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            tracing::info!(
                "config file not found at {}, using defaults",
                path.display()
            );
            return Ok(Self::default());
        }
        let contents = std::fs::read_to_string(path)?;
        let config = Self::parse(&contents)?;
        tracing::info!("loaded config from {}", path.display());
        Ok(config)
    }

    fn parse(contents: &str) -> anyhow::Result<Self> {
        let config: RushConfig = toml::from_str(contents)?;
        // A bad pattern would otherwise fail every combined retention mutation at runtime.
        for re in config
            .retention
            .metrics
            .iter()
            .filter_map(|r| r.name_regex.as_deref())
        {
            regex::Regex::new(re)
                .map_err(|e| anyhow::anyhow!("invalid retention name_regex {re:?}: {e}"))?;
        }
        Ok(config)
    }

    /// The table-level TTL for metrics must be >= all per-rule retain_days so that
    /// ClickHouse's part-level TTL doesn't prematurely drop parts containing rows
    /// that have longer per-rule retention. The enforcer handles finer-grained
    /// deletion via `ALTER TABLE DELETE WHERE ...`.
    pub fn effective_metrics_ttl_days(&self) -> u32 {
        let base = self.retention.defaults.metrics_days;
        self.retention
            .metrics
            .iter()
            .map(|r| r.retain_days)
            .fold(base, u32::max)
    }

    /// Same logic for traces — table TTL = max(default, all overrides).
    pub fn effective_traces_ttl_days(&self) -> u32 {
        let base = self.retention.defaults.traces_days;
        self.retention
            .traces
            .iter()
            .map(|r| r.retain_days)
            .fold(base, u32::max)
    }

    pub fn effective_logs_ttl_days(&self) -> u32 {
        self.retention.defaults.logs_days
    }
}

#[cfg(test)]
mod tests {
    use super::RushConfig;

    #[test]
    fn storage_backend_defaults_to_clickhouse_and_preserves_tiering() {
        use crate::storage::Backend;
        assert_eq!(RushConfig::default().storage.backend, Backend::ClickHouse);
        for source in ["", "[storage]", "[storage]\nbackend = 'clickhouse'"] {
            let config = RushConfig::parse(&format!(
                "{source}\n[storage.tiering]\nlogs_move_after_days=9"
            ))
            .unwrap();
            assert_eq!(config.storage.backend, Backend::ClickHouse);
            assert_eq!(config.storage.tiering.logs_move_after_days, 9);
        }
    }

    #[test]
    fn unknown_backends_fail_closed() {
        for name in ["", "stridedb", "postgres", "clickhous"] {
            let err = RushConfig::parse(&format!("[storage]\nbackend='{name}'")).unwrap_err();
            assert!(err.to_string().contains("clickhouse"));
        }
    }

    #[test]
    fn invalid_retention_regex_is_rejected_at_load() {
        let rule =
            |re: &str| format!("[[retention.metrics]]\nname_regex = '{re}'\nretain_days = 1\n");
        assert!(RushConfig::parse(&rule(r"^http_\d+?$")).is_ok());
        let err = RushConfig::parse(&rule("http_(")).unwrap_err().to_string();
        assert!(err.contains("name_regex"), "{err}");
    }
}
