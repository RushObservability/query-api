//! Checks that every ClickHouse replica is set up the way Rush needs it.
//!
//! ClickHouse does not create databases or row policies on a replica that was
//! rebuilt with an empty disk. A plain table exists on one replica only, so a
//! request that reaches another replica misses its rows. Startup stops when it
//! finds a setup that cannot work. After startup, [`spawn`] checks again each
//! minute, creates missing databases and row policies, and reports what it
//! cannot repair. It never blocks requests.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use clickhouse::Client;
use clickhouse::query::Query;

use crate::clickhouse_ddl::{self, CONFIG_DATABASE, REPLICATION_ENV};
use crate::migrations;
use crate::replicated_write::{self, ReplicaCount};
use crate::self_metrics::SelfMetrics;

/// The migrations use this fixed name.
const TELEMETRY_DATABASE: &str = "observability";
/// `reader_grants` needs `system.grants.is_wildcard`, which 26.3 and 26.6 lack.
const MIN_VERSION: (u32, u32) = (26, 8);
const AUTHENTICATION_FAILED: u32 = 516;
const UNKNOWN_TABLE: u32 = 60;
const UNKNOWN_DATABASE: u32 = 81;
const REGISTRATION_TIMEOUT: Duration = Duration::from_secs(30);
const CHECK_INTERVAL: Duration = Duration::from_secs(60);
const CONFIG_COPY_TIMEOUT: Duration = Duration::from_secs(15);

/// Stop startup if the server setup and the replication option do not match.
pub(crate) async fn preflight(client: &Client, replicated: bool) -> anyhow::Result<()> {
    if !replicated {
        let found = client
            .query("SELECT count() FROM system.databases WHERE name = ?")
            .bind(CONFIG_DATABASE)
            .fetch_one::<u64>()
            .await?;
        ensure!(
            found == 0,
            "{REPLICATION_ENV} is off, but the database {CONFIG_DATABASE} exists. Rush would \
             start with empty configuration. Set {REPLICATION_ENV}=true"
        );
        return Ok(());
    }

    let database =
        std::env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| TELEMETRY_DATABASE.to_string());
    ensure!(
        database == TELEMETRY_DATABASE,
        "{REPLICATION_ENV} needs CLICKHOUSE_DATABASE={TELEMETRY_DATABASE}, got {database:?}"
    );

    let version = client
        .query("SELECT version()")
        .fetch_one::<String>()
        .await?;
    ensure!(
        is_supported_version(&version),
        "{REPLICATION_ENV} needs ClickHouse {}.{} or later, got {version}",
        MIN_VERSION.0,
        MIN_VERSION.1
    );

    let macros = client
        .query("SELECT macro FROM system.macros")
        .fetch_all::<String>()
        .await?;
    for name in ["cluster", "shard", "replica"] {
        ensure!(
            macros.iter().any(|found| found == name),
            "{REPLICATION_ENV} needs the ClickHouse macro {{{name}}} on every replica"
        );
    }

    let shards = client
        .query(
            "SELECT uniqExact(shard_num) FROM system.clusters WHERE cluster = getMacro('cluster')",
        )
        .fetch_one::<u64>()
        .await?;
    ensure!(
        shards == 1,
        "{REPLICATION_ENV} needs one shard in the ClickHouse cluster that the macro {{cluster}} \
         names, found {shards}"
    );

    let databases = on_all_replicas(
        client,
        "SELECT DISTINCT concat(hostName(), ': ', name, ' (', engine, ')') \
         FROM clusterAllReplicas('{cluster}', system.databases) \
         WHERE name IN (?, ?) AND engine != 'Replicated' ORDER BY 1",
    )
    .bind(TELEMETRY_DATABASE)
    .bind(CONFIG_DATABASE)
    .fetch_all::<String>()
    .await
    .map_err(explain_replica_error)?;
    let tables: Vec<_> = plain_tables(client)
        .await?
        .into_iter()
        .map(|(host, table)| format!("{host}: {table}"))
        .collect();
    // An existing installation has both. Report them together, so that the
    // operator sees all the data that is in the way.
    let mut found = Vec::new();
    if !databases.is_empty() {
        found.push(format!(
            "these databases are not Replicated: {}",
            databases.join(", ")
        ));
    }
    if !tables.is_empty() {
        found.push(format!(
            "these tables are not replicated: {}",
            tables.join(", ")
        ));
    }
    ensure!(
        found.is_empty(),
        "{REPLICATION_ENV} is on, but {}. Rush does not convert existing data. Use an empty \
         ClickHouse cluster",
        found.join("; and ")
    );
    Ok(())
}

fn is_supported_version(version: &str) -> bool {
    let mut parts = version.split('.').map(str::parse::<u32>);
    matches!(
        (parts.next(), parts.next()),
        (Some(Ok(major)), Some(Ok(minor))) if (major, minor) >= MIN_VERSION
    )
}

/// Read from every replica that answers. A replica that is down is left out.
fn on_all_replicas(client: &Client, sql: &str) -> Query {
    client
        .query(sql)
        .with_setting("skip_unavailable_shards", "1")
        .with_setting("max_execution_time", "10")
}

/// Read a table of the `system` database: from every replica that answers when
/// replication is on, else from the server. `sql` gets a function that turns
/// the table name into its source.
pub(crate) fn on_every_server(
    client: &Client,
    sql: impl FnOnce(&dyn Fn(&str) -> String) -> String,
) -> Query {
    if clickhouse_ddl::replicated() {
        on_all_replicas(
            client,
            &sql(&|table| format!("clusterAllReplicas('{{cluster}}', system.{table})")),
        )
    } else {
        client.query(&sql(&|table| format!("system.{table}")))
    }
}

/// Whether a statement failed because a replica does not have the tables yet.
/// It has no rows to return then. Always false when replication is off.
pub(crate) fn lacks_tables(error: &clickhouse::error::Error) -> bool {
    clickhouse_ddl::replicated()
        && matches!(
            crate::clickhouse_client::error_code(error),
            Some(UNKNOWN_TABLE | UNKNOWN_DATABASE)
        )
}

fn explain_replica_error(error: clickhouse::error::Error) -> anyhow::Error {
    if crate::clickhouse_client::error_code(&error) == Some(AUTHENTICATION_FAILED) {
        return anyhow::Error::new(error).context(
            "a ClickHouse replica rejected the login of another replica. Set <secret> for the \
             cluster in remote_servers, or a <user> and <password> for each replica",
        );
    }
    error.into()
}

/// Rush tables that exist on one replica only, as (host, table).
async fn plain_tables(client: &Client) -> anyhow::Result<Vec<(String, String)>> {
    on_all_replicas(
        client,
        "SELECT DISTINCT hostName() AS host, concat(database, '.', name) AS table \
         FROM clusterAllReplicas('{cluster}', system.tables) \
         WHERE (database IN (?, ?) OR (database = 'default' AND startsWith(name, 'config_'))) \
           AND endsWith(engine, 'MergeTree') AND NOT startsWith(engine, 'Replicated') \
         ORDER BY host, table",
    )
    .bind(TELEMETRY_DATABASE)
    .bind(CONFIG_DATABASE)
    .fetch_all::<(String, String)>()
    .await
    .map_err(explain_replica_error)
}

/// Whether a read failed only because the server that Rush reached lacks the
/// read user, while another replica has it. A rebuilt replica is in this state
/// until the user is created on it. If no replica has the user, or if all have
/// it, the configuration of Rush is wrong. A wrong password is found only when
/// all replicas have the user; tenant reads fail until then.
pub(crate) async fn lacks_read_user(
    client: &Client,
    read_user: &str,
    error: &clickhouse::error::Error,
) -> bool {
    if !clickhouse_ddl::replicated()
        || crate::clickhouse_client::error_code(error) != Some(AUTHENTICATION_FAILED)
    {
        return false;
    }
    let replicas: clickhouse::error::Result<(u64, u64)> = async {
        let all = on_all_replicas(
            client,
            "SELECT uniqExact(hostName()) FROM clusterAllReplicas('{cluster}', system.one)",
        )
        .fetch_one::<u64>()
        .await?;
        let with_user = on_all_replicas(
            client,
            "SELECT uniqExact(hostName()) FROM clusterAllReplicas('{cluster}', system.users) \
             WHERE name = ?",
        )
        .bind(read_user)
        .fetch_one::<u64>()
        .await?;
        Ok((all, with_user))
    }
    .await;
    match replicas {
        Ok((all, with_user)) if 0 < with_user && with_user < all => {
            tracing::error!(
                read_user,
                "CLICKHOUSE_READ_USER does not exist on every ClickHouse replica; tenant reads \
                 fail on the ones without it"
            );
            true
        }
        Ok(_) => false,
        Err(error) => {
            tracing::warn!(%error, "the ClickHouse replicas could not be asked for the read user");
            false
        }
    }
}

const DATABASES: [&str; 2] = [TELEMETRY_DATABASE, CONFIG_DATABASE];

/// Create both databases, then wait until every replica has them. ClickHouse
/// answers before a slower replica is ready, and the next statement would fail.
/// A replica that is down does not stop startup.
pub(crate) async fn create_databases(client: &Client) -> anyhow::Result<()> {
    for database in DATABASES {
        clickhouse_ddl::execute(client, &format!("CREATE DATABASE IF NOT EXISTS {database}"))
            .await
            .with_context(|| format!("creating the Replicated database {database} failed"))?;
    }

    let expected = client
        .query("SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster')")
        .fetch_one::<u64>()
        .await?;
    let started = Instant::now();
    loop {
        let mut registered = u64::MAX;
        for database in DATABASES {
            let count = client
                .query("SELECT count() FROM system.clusters WHERE cluster = ?")
                .bind(database)
                .fetch_one::<u64>()
                .await?;
            registered = registered.min(count);
        }
        if registered >= expected {
            return Ok(());
        }
        if started.elapsed() > REGISTRATION_TIMEOUT {
            tracing::warn!(
                registered,
                expected,
                "not every ClickHouse replica has the Rush databases yet; continuing without it"
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Wait until every replica that answers has all rows of the config tables.
///
/// A rebuilt replica has the tables before it has the rows. Startup would read
/// them as empty there and write the first-run defaults, for example the
/// initial administrator password, over the real configuration. The retention
/// engine would delete data by the default limits. False means that a replica
/// still lacks rows, also if the replica that has them is down.
pub(crate) async fn wait_for_complete_config(client: &Client) -> anyhow::Result<bool> {
    let started = Instant::now();
    // Other Rush processes keep writing, so the tables are seldom all idle at
    // the same time. One that was complete once has every row from before.
    let mut complete = BTreeSet::new();
    loop {
        let timed_out = started.elapsed() > CONFIG_COPY_TIMEOUT;
        match incomplete_config_tables(client, &mut complete).await {
            Ok(missing) if missing.is_empty() => return Ok(true),
            Ok(missing) if timed_out => {
                tracing::warn!(
                    tables = missing.join(", "),
                    "a ClickHouse replica does not have all config rows yet"
                );
                return Ok(false);
            }
            // A replica that stops during the query makes it fail once.
            Err(error) if timed_out => return Err(error),
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Config tables that were not complete yet, as `host: table`. Adds the ones
/// that are complete now to `complete`.
async fn incomplete_config_tables(
    client: &Client,
    complete: &mut BTreeSet<(String, String)>,
) -> anyhow::Result<Vec<String>> {
    let hosts = on_all_replicas(
        client,
        "SELECT hostName() FROM clusterAllReplicas('{cluster}', system.one)",
    )
    .fetch_all::<String>()
    .await
    .map_err(explain_replica_error)?;
    // An empty log and a log with one entry both have the index 0. They differ
    // in the rows that some replica has.
    let tables = on_all_replicas(
        client,
        "SELECT hostName() AS host, table, \
                NOT is_readonly AND queue_size = 0 AND (log_pointer > log_max_index \
                    OR (log_max_index = 0 AND table GLOBAL NOT IN ( \
                        SELECT table FROM clusterAllReplicas('{cluster}', system.parts) \
                        WHERE database = ? AND active))) AS complete \
         FROM clusterAllReplicas('{cluster}', system.replicas) WHERE database = ?",
    )
    .bind(CONFIG_DATABASE)
    .bind(CONFIG_DATABASE)
    .fetch_all::<(String, String, bool)>()
    .await
    .map_err(explain_replica_error)?;

    let names: BTreeSet<_> = tables.iter().map(|(_, table, _)| table.clone()).collect();
    ensure!(!names.is_empty(), "no replica has the config tables");
    complete.extend(
        tables
            .into_iter()
            .filter(|(_, _, complete)| *complete)
            .map(|(host, table, _)| (host, table)),
    );
    let mut missing = Vec::new();
    for host in hosts {
        for name in &names {
            if !complete.contains(&(host.clone(), name.clone())) {
                missing.push(format!("{host}: {name}"));
            }
        }
    }
    Ok(missing)
}

/// What the last check found on one replica. All lists are empty on a healthy
/// replica.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReplicaHealth {
    pub host: String,
    pub missing_databases: Vec<String>,
    pub tables_without_policy: Vec<String>,
    pub plain_tables: Vec<String>,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct PolicyRow {
    host: String,
    table: String,
    managed: bool,
    filter: String,
    applies: bool,
}

async fn check(client: &Client, read_user: Option<&str>) -> anyhow::Result<Vec<ReplicaHealth>> {
    let hosts = on_all_replicas(
        client,
        "SELECT hostName() FROM clusterAllReplicas('{cluster}', system.one)",
    )
    .fetch_all::<String>()
    .await
    .map_err(explain_replica_error)?;

    let databases = on_all_replicas(
        client,
        "SELECT hostName() AS host, name FROM clusterAllReplicas('{cluster}', system.databases) \
         WHERE name IN (?, ?)",
    )
    .bind(TELEMETRY_DATABASE)
    .bind(CONFIG_DATABASE)
    .fetch_all::<(String, String)>()
    .await
    .map_err(explain_replica_error)?;

    let mut protected = BTreeMap::<String, BTreeSet<String>>::new();
    let mut expected = Vec::new();
    if let Some(read_user) = read_user {
        expected = migrations::tenant_policy_tables(client).await?;
        super::add_tenant_tables(&expected);
        let policies = on_all_replicas(
            client,
            "SELECT hostName() AS host, table, short_name = 'tenant_isolation' AS managed, \
                    ifNull(select_filter, '') AS filter, \
                    has(apply_to_list, ?) OR (apply_to_all AND NOT has(apply_to_except, ?)) \
                        AS applies \
             FROM clusterAllReplicas('{cluster}', system.row_policies) \
             WHERE database = ? AND NOT is_restrictive",
        )
        .bind(read_user)
        .bind(read_user)
        .bind(TELEMETRY_DATABASE)
        .fetch_all::<PolicyRow>()
        .await
        .map_err(explain_replica_error)?;
        // ClickHouse returns a row that any of the policies allows. So one more
        // policy for the read user removes the protection. Its table is empty
        // if it applies to the whole database.
        let (strict, other): (Vec<_>, Vec<_>) = policies
            .into_iter()
            .filter(|policy| policy.applies)
            .partition(|policy| policy.managed && migrations::is_strict_policy(&policy.filter));
        for policy in strict {
            protected
                .entry(policy.host)
                .or_default()
                .insert(policy.table);
        }
        for policy in other {
            if let Some(tables) = protected.get_mut(&policy.host) {
                tables.retain(|table| !policy.table.is_empty() && *table != policy.table);
            }
        }
    }

    let plain = plain_tables(client).await?;
    Ok(hosts
        .into_iter()
        .map(|host| ReplicaHealth {
            missing_databases: DATABASES
                .iter()
                .filter(|name| {
                    !databases
                        .iter()
                        .any(|(found_on, found)| *found_on == host && found == *name)
                })
                .map(|name| name.to_string())
                .collect(),
            tables_without_policy: expected
                .iter()
                .filter(|table| {
                    !protected
                        .get(&host)
                        .is_some_and(|tables| tables.contains(*table))
                })
                .cloned()
                .collect(),
            plain_tables: plain
                .iter()
                .filter(|(found_on, _)| *found_on == host)
                .map(|(_, table)| table.clone())
                .collect(),
            host,
        })
        .collect())
}

/// Check every replica that answers. Create the databases again if one is
/// missing, and the row policies if one is missing or differs.
pub async fn check_and_repair(
    client: &Client,
    read_user: Option<&str>,
) -> anyhow::Result<Vec<ReplicaHealth>> {
    let mut replicas = check(client, read_user).await?;
    if replicas
        .iter()
        .any(|replica| !replica.missing_databases.is_empty())
    {
        tracing::warn!("a ClickHouse replica lacks the Rush databases; creating them again");
        if let Err(error) = create_databases(client).await {
            tracing::error!(%error, "the Rush databases could not be created on every replica");
        }
        replicas = check(client, read_user).await?;
    }
    let Some(read_user) = read_user else {
        return Ok(replicas);
    };
    if replicas
        .iter()
        .all(|replica| replica.tables_without_policy.is_empty())
    {
        return Ok(replicas);
    }
    tracing::warn!("a ClickHouse replica lacks tenant row policies; creating them again");
    if let Err(error) = migrations::apply_row_policies(client, read_user).await {
        tracing::error!(%error, "tenant row policies could not be created on every replica");
    }
    check(client, Some(read_user)).await
}

struct Status {
    checked: Instant,
    count: ReplicaCount,
    replicas: Vec<ReplicaHealth>,
}

/// Result of the last check that finished.
static STATUS: Mutex<Option<Status>> = Mutex::new(None);

/// Replica state for `/diagnostics`, or `None` when replication is off.
pub fn status() -> Option<serde_json::Value> {
    if !clickhouse_ddl::replicated() {
        return None;
    }
    let status = STATUS.lock().unwrap();
    Some(match status.as_ref() {
        Some(status) => serde_json::json!({
            "age_seconds": status.checked.elapsed().as_secs(),
            "registered_replicas": status.count.registered,
            "active_replicas": status.count.active,
            "replicas": status.replicas,
        }),
        None => serde_json::json!({ "age_seconds": null }),
    })
}

/// Whether a recent check found every row policy on every replica that answered.
/// Always true when replication is off, because startup checks the policies then.
pub(crate) fn row_policies_are_complete() -> bool {
    !clickhouse_ddl::replicated()
        || STATUS.lock().unwrap().as_ref().is_some_and(|status| {
            status.checked.elapsed() < 3 * CHECK_INTERVAL
                && status
                    .replicas
                    .iter()
                    .all(|replica| replica.tables_without_policy.is_empty())
        })
}

/// Check all replicas now and then every minute. Does nothing when replication
/// is off.
pub fn spawn(client: Client, read_user: Option<String>, metrics: Arc<SelfMetrics>) {
    if !clickhouse_ddl::replicated() {
        return;
    }
    replicated_write::install_metrics(metrics.clone());
    metrics.inc_counter("rush_clickhouse_replica_check_failures_total", &[], 0);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(CHECK_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(error) = cycle(&client, read_user.as_deref(), &metrics).await {
                metrics.inc_counter("rush_clickhouse_replica_check_failures_total", &[], 1);
                tracing::warn!(%error, "the ClickHouse replica check failed; trying again in a minute");
            }
        }
    });
}

async fn cycle(
    client: &Client,
    read_user: Option<&str>,
    metrics: &SelfMetrics,
) -> anyhow::Result<()> {
    let replicas = check_and_repair(client, read_user).await?;
    let count = replicated_write::refresh_replicas(client).await?;
    metrics.set_gauge(
        "rush_clickhouse_replicas_registered",
        &[],
        count.registered as f64,
    );
    metrics.set_gauge("rush_clickhouse_replicas_active", &[], count.active as f64);
    if count.active < count.registered {
        tracing::warn!(
            registered = count.registered,
            active = count.active,
            "a ClickHouse replica is down; config writes do not wait for it. If it was removed \
             for good, drop it with SYSTEM DROP DATABASE REPLICA"
        );
    }

    let without_databases = replicas
        .iter()
        .filter(|replica| !replica.missing_databases.is_empty())
        .count();
    metrics.set_gauge(
        "rush_clickhouse_replicas_without_databases",
        &[],
        without_databases as f64,
    );
    let unprotected = replicas
        .iter()
        .filter(|replica| !replica.tables_without_policy.is_empty())
        .count();
    let plain: usize = replicas
        .iter()
        .map(|replica| replica.plain_tables.len())
        .sum();
    metrics.set_gauge(
        "rush_clickhouse_replicas_without_row_policies",
        &[],
        unprotected as f64,
    );
    metrics.set_gauge("rush_clickhouse_plain_tables", &[], plain as f64);
    for replica in &replicas {
        if !replica.missing_databases.is_empty() {
            tracing::error!(
                replica = replica.host,
                databases = replica.missing_databases.join(", "),
                "Rush databases are missing on a ClickHouse replica"
            );
        }
        if !replica.tables_without_policy.is_empty() {
            tracing::error!(
                replica = replica.host,
                tables = replica.tables_without_policy.join(", "),
                "tenant row policies are missing or not strict on a ClickHouse replica"
            );
        }
        if !replica.plain_tables.is_empty() {
            tracing::error!(
                replica = replica.host,
                tables = replica.plain_tables.join(", "),
                "Rush tables on a ClickHouse replica are not replicated"
            );
        }
    }
    *STATUS.lock().unwrap() = Some(Status {
        checked: Instant::now(),
        count,
        replicas,
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supported_versions_start_at_the_first_with_wildcard_grants() {
        for version in ["26.8.79.8", "26.10.4.207", "27.1.1.1"] {
            assert!(is_supported_version(version), "{version}");
        }
        for version in ["26.3.86.10", "26.6.1.1193", "25.8.1.1", "", "head"] {
            assert!(!is_supported_version(version), "{version}");
        }
    }

    #[test]
    fn a_rejected_replica_login_explains_the_cluster_secret() {
        let error = |text: &str| {
            format!(
                "{:#}",
                explain_replica_error(clickhouse::error::Error::BadResponse(text.into()))
            )
        };
        let rejected =
            error("Code: 516. DB::Exception: Received from r2:9000. (AUTHENTICATION_FAILED)");
        assert!(rejected.contains("<secret>") && rejected.contains("r2:9000"));
        assert!(!error("Code: 60. DB::Exception: no table").contains("<secret>"));
    }
}
