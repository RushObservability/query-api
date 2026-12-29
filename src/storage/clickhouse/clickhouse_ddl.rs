//! The one place that sends schema statements to ClickHouse.
//!
//! Rush writes its DDL for a single server. With `RUSH_CLICKHOUSE_REPLICATION`
//! on, [`execute`] turns each statement into its replicated form. With the
//! option off, it sends the text unchanged.

use std::borrow::Cow;
use std::sync::{LazyLock, OnceLock};

use clickhouse::Client;
use regex::Regex;

pub const REPLICATION_ENV: &str = "RUSH_CLICKHOUSE_REPLICATION";

/// Database of the `config_*` tables in replicated mode. ClickHouse cannot
/// change the engine of its `default` database, which holds them otherwise.
pub const CONFIG_DATABASE: &str = "rush_config";

/// Makes ClickHouse reject a table that would exist on one replica only.
pub(crate) const ONLY_REPLICATED_TABLES: (&str, &str) =
    ("database_replicated_allow_only_replicated_engine", "1");

static REPLICATED: OnceLock<bool> = OnceLock::new();

fn replication_option(value: Option<&str>) -> anyhow::Result<bool> {
    match value.unwrap_or("").trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "" | "0" | "false" | "no" | "off" => Ok(false),
        _ => anyhow::bail!("{REPLICATION_ENV} must be a boolean (0/1, true/false, yes/no, on/off)"),
    }
}

/// Read the option once for the whole process. Schema setup calls this before
/// its first statement, so an invalid value stops startup.
pub fn init_from_env() -> anyhow::Result<bool> {
    let replicated = replication_option(std::env::var(REPLICATION_ENV).ok().as_deref())?;
    Ok(*REPLICATED.get_or_init(|| replicated))
}

/// Whether Rush runs on replicated tables. False until [`init_from_env`] ran.
pub fn replicated() -> bool {
    REPLICATED.get().copied().unwrap_or(false)
}

/// Send one schema statement.
///
/// In a `Replicated` database ClickHouse runs it on every active replica before
/// it answers. A replica that is down runs it when it returns; waiting for that
/// one would stop every Rush startup while a replica is down.
pub(crate) async fn execute(client: &Client, sql: &str) -> clickhouse::error::Result<()> {
    if !replicated() {
        return client.query(sql).execute().await;
    }
    client
        .query(&prepare(true, sql))
        .with_setting(ONLY_REPLICATED_TABLES.0, ONLY_REPLICATED_TABLES.1)
        .with_setting("distributed_ddl_output_mode", "throw_only_active")
        .execute()
        .await
}

fn prepare(replicated: bool, sql: &str) -> Cow<'_, str> {
    static MERGE_TREE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"ENGINE\s*=\s*((?:[A-Z][a-z]+)*MergeTree)\b").unwrap());

    if !replicated {
        return Cow::Borrowed(sql);
    }
    if let Some(name) = sql.strip_prefix("CREATE DATABASE IF NOT EXISTS ") {
        return Cow::Owned(create_database(name));
    }
    // Row policies are access entities, not tables, so the database engine does
    // not copy them to the other replicas.
    if sql.starts_with("CREATE ROW POLICY") || sql.starts_with("ALTER ROW POLICY") {
        return Cow::Owned(sql.replacen(" ON ", " ON CLUSTER '{cluster}' ON ", 1));
    }
    if let Some(engine) = MERGE_TREE.captures(sql).and_then(|found| found.get(1))
        && !engine.as_str().starts_with("Replicated")
    {
        let (before, after) = sql.split_at(engine.start());
        return Cow::Owned(format!("{before}Replicated{after}"));
    }
    // 2 waits for all replicas and fails while one is down; 3 waits for the
    // active ones.
    if sql.contains("mutations_sync = 2") {
        return Cow::Owned(sql.replace("mutations_sync = 2", "mutations_sync = 3"));
    }
    Cow::Borrowed(sql)
}

/// The path has the cluster name, so that two clusters that share one Keeper do
/// not join the same database.
fn create_database(name: &str) -> String {
    format!(
        "CREATE DATABASE IF NOT EXISTS {name} ON CLUSTER '{{cluster}}' \
         ENGINE = Replicated('/clickhouse/databases/{{cluster}}/{name}', '{{shard}}', '{{replica}}')"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse_config::ConfigDb;

    #[test]
    fn option_is_off_by_default_and_rejects_unknown_values() {
        for off in [None, Some(""), Some("false"), Some(" OFF "), Some("0")] {
            assert!(!replication_option(off).unwrap(), "{off:?}");
        }
        for on in ["true", "1", "Yes", "on"] {
            assert!(replication_option(Some(on)).unwrap(), "{on}");
        }
        assert!(replication_option(Some("maybe")).is_err());
    }

    fn schema() -> Vec<String> {
        crate::migrations::MIGRATIONS
            .iter()
            .map(|sql| sql.to_string())
            .chain(ConfigDb::ddls().into_iter().map(str::to_owned))
            .collect()
    }

    #[test]
    fn statements_do_not_change_when_replication_is_off() {
        for sql in schema() {
            assert!(matches!(prepare(false, &sql), Cow::Borrowed(same) if same == sql));
        }
    }

    #[test]
    fn every_stored_table_is_replicated_when_replication_is_on() {
        let mut tables = 0;
        for sql in schema() {
            let prepared = prepare(true, &sql);
            assert!(!prepared.contains("mutations_sync = 2"), "{prepared}");
            if sql.starts_with("CREATE TABLE") || sql.starts_with("CREATE MATERIALIZED VIEW") {
                // A view with a TO target stores no rows of its own.
                if sql.contains("ENGINE") {
                    assert_eq!(prepared.matches("ENGINE = Replicated").count(), 1, "{sql}");
                    assert_eq!(prepared.replacen("Replicated", "", 1), sql);
                    tables += 1;
                } else {
                    assert!(sql.split_whitespace().any(|word| word == "TO"), "{sql}");
                }
            }
        }
        assert!(tables > 70, "only {tables} tables checked");
    }

    #[test]
    fn databases_policies_and_keeper_tables() {
        assert_eq!(
            prepare(true, "CREATE DATABASE IF NOT EXISTS observability"),
            "CREATE DATABASE IF NOT EXISTS observability ON CLUSTER '{cluster}' \
             ENGINE = Replicated('/clickhouse/databases/{cluster}/observability', '{shard}', '{replica}')"
        );
        assert_eq!(
            prepare(
                true,
                "ALTER ROW POLICY tenant_isolation ON observability.`logs` FOR SELECT USING 1 TO reader"
            ),
            "ALTER ROW POLICY tenant_isolation ON CLUSTER '{cluster}' ON observability.`logs` \
             FOR SELECT USING 1 TO reader"
        );
        // KeeperMap already keeps one copy for all replicas.
        for unchanged in [
            "CREATE TABLE IF NOT EXISTS t (k String) ENGINE = KeeperMap('t') PRIMARY KEY k",
            "CREATE TABLE t (k String) ENGINE = ReplicatedMergeTree ORDER BY k",
            "ALTER TABLE observability.logs ADD COLUMN IF NOT EXISTS a String",
        ] {
            assert_eq!(prepare(true, unchanged), unchanged);
        }
    }

    /// A schema statement that skips [`execute`] would create a table on one
    /// replica only, or fail while a replica is down.
    #[test]
    fn production_code_sends_ddl_only_through_this_module() {
        let ddl = Regex::new(
            r"(?:CREATE (?:TABLE|DATABASE|MATERIALIZED VIEW|VIEW|ROW POLICY)|DROP (?:TABLE|VIEW|DATABASE)|ALTER ROW POLICY|ALTER TABLE [^;]{0,120}?\b(?:ADD|DROP|MODIFY|RENAME|CLEAR|MATERIALIZE) )",
        )
        .unwrap();
        let mut found = Vec::new();
        let mut directories = vec![std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src"
        ))];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    if !path.ends_with("tests") {
                        directories.push(path);
                    }
                    continue;
                }
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                if !name.ends_with(".rs") || name.ends_with("tests.rs") {
                    continue;
                }
                let source = production_source(&std::fs::read_to_string(&path).unwrap());
                // ConfigDb::ddls holds the quality engine's tables.
                if ["clickhouse_ddl.rs", "quality_engine.rs"].contains(&name.as_str()) {
                    continue;
                }
                if ddl.is_match(&source) {
                    assert!(
                        source.contains("clickhouse_ddl::execute("),
                        "{} has schema statements but does not use clickhouse_ddl::execute",
                        path.display()
                    );
                    found.push(name);
                }
            }
        }
        found.sort();
        assert_eq!(
            found,
            [
                "clickhouse_config.rs",
                "ingest_rate.rs",
                "leader.rs",
                "migrations.rs",
                "replica_guard.rs",
                "span_service_projection.rs",
                "storage.rs",
            ],
            "send each new schema statement through clickhouse_ddl::execute, then list its file here"
        );
    }

    /// Drop comments and `#[cfg(test)]` modules, wherever they are in the file.
    fn production_source(source: &str) -> String {
        let mut kept = String::new();
        let mut lines = source.lines().peekable();
        while let Some(line) = lines.next() {
            if line == "#[cfg(test)]" && lines.peek().is_some_and(|next| next.ends_with('{')) {
                lines.by_ref().find(|line| *line == "}");
            } else if !line.trim_start().starts_with("//") {
                kept.push_str(line);
                kept.push('\n');
            }
        }
        kept
    }
}
