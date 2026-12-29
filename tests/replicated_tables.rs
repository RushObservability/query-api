//! Rush on two ClickHouse replicas, with the second one stopped and killed.
//!
//! Run through `tests/run-release-security.sh`, which starts both servers. The
//! test creates users, drops policies, and kills a container, so never point it
//! at a server that has data.

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use clickhouse::Client;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use rush_api::ch_writer::{SpoolBatch, try_insert};
use rush_api::clickhouse_config::ConfigDb;
use rush_api::models::profile::ProfileRow;
use rush_api::replicated_write::{telemetry_ingest, unconfirmed_writes};
use rush_api::{migrations, replica_guard};

const READER: &str = "rush_replica_reader";
const PASSWORD: &str = "a-long-test-only-passphrase";

struct Cluster {
    urls: [String; 2],
    second_container: String,
}

impl Cluster {
    fn from_env() -> anyhow::Result<Self> {
        anyhow::ensure!(std::env::var("RUSH_CLICKHOUSE_REPLICATION")? == "true");
        Ok(Self {
            urls: [
                std::env::var("RUSH_TEST_CLICKHOUSE_URL")?,
                std::env::var("RUSH_TEST_CLICKHOUSE_URL_2")?,
            ],
            second_container: std::env::var("RUSH_TEST_CLICKHOUSE_CONTAINER_2")?,
        })
    }

    fn server(&self, number: usize) -> Client {
        Client::default()
            .with_validation(false)
            .with_url(&self.urls[number - 1])
            .with_user("default")
    }

    async fn run(&self, number: usize, sql: &str) -> anyhow::Result<()> {
        Ok(self.server(number).query(sql).execute().await?)
    }

    async fn count(&self, number: usize, sql: &str) -> anyhow::Result<u64> {
        Ok(self.server(number).query(sql).fetch_one::<u64>().await?)
    }

    async fn migrate(&self) -> anyhow::Result<()> {
        migrations::run(&self.urls[0], "default", "", &Default::default()).await
    }

    async fn open(&self, number: usize) -> anyhow::Result<ConfigDb> {
        ConfigDb::open(&self.urls[number - 1], "default", "").await
    }

    fn docker(&self, action: &str) -> anyhow::Result<()> {
        let output = Command::new("docker")
            .args([action, &self.second_container])
            .output()?;
        anyhow::ensure!(
            output.status.success(),
            "docker {action}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    async fn wait_for_active(&self, replicas: u64) -> anyhow::Result<()> {
        let sql =
            "SELECT countIf(is_active = 1) FROM system.clusters WHERE cluster = 'rush_config'";
        eventually(&format!("{replicas} active replicas"), || async {
            Ok(self.count(1, sql).await? == replicas)
        })
        .await
    }
}

/// A load balancer that sends each request to the other server, also requests
/// of the same client. Returns its URL, and the count that selects the server.
async fn load_balancer(servers: &[String; 2]) -> anyhow::Result<(String, Arc<AtomicUsize>)> {
    let servers = servers
        .clone()
        .map(|url| url.trim_start_matches("http://").to_string());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let next = Arc::new(AtomicUsize::new(0));
    let count = next.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let server = servers[count.fetch_add(1, Ordering::SeqCst) % 2].clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(client.read_u8().await?);
                }
                // The server then ends the connection after one answer.
                head.truncate(head.len() - 2);
                head.extend(b"connection: close\r\n\r\n");
                let mut server = TcpStream::connect(server).await?;
                server.write_all(&head).await?;
                tokio::io::copy_bidirectional(&mut client, &mut server).await
            });
        }
    });
    Ok((url, next))
}

async fn eventually<F, Fut>(what: &str, check: F) -> anyhow::Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<bool>>,
{
    let started = Instant::now();
    loop {
        if matches!(check().await, Ok(true)) {
            return Ok(());
        }
        anyhow::ensure!(
            started.elapsed() < Duration::from_secs(90),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test]
#[ignore = "requires two disposable ClickHouse replicas and docker"]
async fn rush_works_on_two_replicas_and_survives_the_loss_of_one() -> anyhow::Result<()> {
    let cluster = Cluster::from_env()?;
    startup_rejects_data_that_is_not_replicated(&cluster).await?;
    schema_is_equal_on_both_replicas(&cluster).await?;
    startup_without_the_option_is_rejected(&cluster)?;
    let first = cluster.open(1).await?;
    let second = cluster.open(2).await?;
    config_writes_are_visible_on_the_other_replica(&first, &second).await?;
    equal_rows_are_kept_except_repeated_telemetry(&cluster, &first).await?;
    missing_policies_are_created_again(&cluster, &first).await?;
    startup_continues_while_a_replica_lacks_the_read_user(&cluster).await?;
    a_replica_without_databases_gets_them_back(&cluster).await?;
    defaults_do_not_replace_config_that_a_replica_lacks(&cluster, &first).await?;
    writes_continue_while_a_replica_is_down(&cluster, &first).await
}

async fn startup_rejects_data_that_is_not_replicated(cluster: &Cluster) -> anyhow::Result<()> {
    // Only the replica that Rush does not connect to has the plain table.
    cluster
        .run(
            2,
            "CREATE TABLE default.config_tenants (id String) ENGINE = MergeTree ORDER BY id",
        )
        .await?;
    let error = format!("{:#}", cluster.migrate().await.unwrap_err());
    assert!(
        error.contains("replica-2: default.config_tenants"),
        "{error}"
    );

    // An installation that ran without the option has all of these. One error
    // names everything.
    cluster
        .run(1, "CREATE DATABASE observability ENGINE = Atomic")
        .await?;
    cluster
        .run(
            1,
            "CREATE TABLE observability.logs (id String) ENGINE = MergeTree ORDER BY id",
        )
        .await?;
    let error = format!("{:#}", cluster.migrate().await.unwrap_err());
    for expected in [
        "replica-1: observability (Atomic)",
        "replica-1: observability.logs",
        "replica-2: default.config_tenants",
    ] {
        assert!(error.contains(expected), "{expected} is not in: {error}");
    }
    cluster
        .run(2, "DROP TABLE default.config_tenants SYNC")
        .await?;
    cluster.run(1, "DROP TABLE observability.logs SYNC").await?;

    // A database that is not Replicated stops startup on its own.
    let error = format!("{:#}", cluster.migrate().await.unwrap_err());
    assert!(
        error.contains("replica-1: observability (Atomic)"),
        "{error}"
    );
    cluster.run(1, "DROP DATABASE observability SYNC").await
}

async fn schema_is_equal_on_both_replicas(cluster: &Cluster) -> anyhow::Result<()> {
    const SCHEMA: &str = "SELECT concat(database, '.', name, ' ', engine, ' ', create_table_query) \
        FROM system.tables WHERE database IN ('observability', 'rush_config') ORDER BY 1";
    cluster.migrate().await?;
    drop(cluster.open(1).await?);
    let schema = cluster
        .server(1)
        .query(SCHEMA)
        .fetch_all::<String>()
        .await?;
    assert!(schema.len() > 80, "only {} tables", schema.len());
    assert_eq!(
        schema,
        cluster
            .server(2)
            .query(SCHEMA)
            .fetch_all::<String>()
            .await?
    );
    let plain = "SELECT count() FROM system.tables WHERE endsWith(engine, 'MergeTree') \
        AND NOT startsWith(engine, 'Replicated') AND database IN ('observability', 'rush_config', 'default')";
    assert_eq!(cluster.count(1, plain).await?, 0);

    cluster.migrate().await?;
    drop(cluster.open(1).await?);
    assert_eq!(
        schema,
        cluster
            .server(1)
            .query(SCHEMA)
            .fetch_all::<String>()
            .await?,
        "a second start must not change the schema"
    );
    Ok(())
}

fn startup_without_the_option_is_rejected(cluster: &Cluster) -> anyhow::Result<()> {
    let output = Command::new(env!("CARGO_BIN_EXE_rush-api"))
        .env_remove("RUSH_CLICKHOUSE_REPLICATION")
        .env("CLICKHOUSE_URL", &cluster.urls[0])
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("RUSH_CLICKHOUSE_REPLICATION is off, but the database rush_config exists"),
        "{stderr}"
    );
    Ok(())
}

async fn create_key(db: &ConfigDb, hash: &str) -> anyhow::Result<()> {
    db.create_api_key(
        hash,
        "test",
        hash,
        "rush_",
        "default",
        "ingest",
        "",
        false,
        &["logs".into()],
        100,
        &[],
        &[],
    )
    .await?;
    Ok(())
}

async fn config_writes_are_visible_on_the_other_replica(
    first: &ConfigDb,
    second: &ConfigDb,
) -> anyhow::Result<()> {
    let user = first.create_user("replica-user", PASSWORD, "Test").await?;
    for round in 0..10 {
        let (_, _, _, _, _, version) = second
            .authenticate("replica-user", PASSWORD)
            .await?
            .expect("the new user can sign in on the other replica");
        let session = first.create_session_at_version(&user, version).await?;
        assert!(second.get_session_user(&session.token).await.is_some());
        first.delete_session(&session.token).await?;
        assert!(second.get_session_user(&session.token).await.is_none());

        let key = format!("visible-{round}");
        create_key(first, &key).await?;
        assert!(second.resolve_api_key(&key).await?.is_some());
        assert!(first.delete_api_key(&key).await?);
        assert!(second.resolve_api_key(&key).await?.is_none());
    }
    Ok(())
}

async fn equal_rows_are_kept_except_repeated_telemetry(
    cluster: &Cluster,
    first: &ConfigDb,
) -> anyhow::Result<()> {
    for _ in 0..4 {
        first.record_login_ip_attempt("same-address").await?;
    }
    let attempts =
        "SELECT count() FROM rush_config.config_login_attempts WHERE ip_hash = 'same-address'";
    assert_eq!(cluster.count(2, attempts).await?, 4);

    let ingest = telemetry_ingest(unconfirmed_writes(
        cluster.server(1).with_database("observability"),
    ));
    let batch = SpoolBatch::Profiles(vec![ProfileRow {
        tenant_id: "default".into(),
        timestamp: 1_900_000_000_000_000_000,
        service_name: "repeated".into(),
        service_version: String::new(),
        pod: String::new(),
        profile_type: "cpu".into(),
        profile_id: "repeated".into(),
        sample_index: 0,
        value_index: 0,
        duration_nano: 1,
        cpu_nanoseconds: 1,
        frames: vec!["main".into()],
        trace_id: String::new(),
        span_id: String::new(),
    }]);
    try_insert(&ingest, &batch).await?;
    try_insert(&ingest, &batch).await?;
    let profiles =
        "SELECT count() FROM observability.profile_samples WHERE service_name = 'repeated'";
    assert_eq!(cluster.count(1, profiles).await?, 1);

    let usage = unconfirmed_writes(cluster.server(1));
    for _ in 0..3 {
        usage
            .query(
                "INSERT INTO observability.tenant_usage \
                 (bucket, tenant_id, signal, events_count, bytes_count) \
                 VALUES (toDateTime('2030-01-01 00:00:00'), 'default', 'equal-usage', 5, 7)",
            )
            .execute()
            .await?;
    }
    let events = "SELECT toUInt64(sum(events_count)) FROM observability.tenant_usage \
        WHERE signal = 'equal-usage'";
    assert_eq!(cluster.count(1, events).await?, 15);
    Ok(())
}

async fn missing_policies_are_created_again(
    cluster: &Cluster,
    first: &ConfigDb,
) -> anyhow::Result<()> {
    let admin = cluster.server(1);
    cluster
        .run(
            1,
            &format!("CREATE USER {READER} ON CLUSTER '{{cluster}}' IDENTIFIED WITH no_password"),
        )
        .await?;
    migrations::apply_row_policies(&admin, READER).await?;
    let policies = "SELECT uniqExact(table) FROM system.row_policies \
        WHERE short_name = 'tenant_isolation' AND position(select_filter, 'notEmpty') > 0";
    let expected = cluster.count(1, policies).await?;
    assert!(expected > 18);
    assert_eq!(cluster.count(2, policies).await?, expected);

    cluster
        .run(2, "DROP ROW POLICY tenant_isolation ON observability.logs")
        .await?;
    cluster
        .run(
            2,
            &format!(
                "ALTER ROW POLICY tenant_isolation ON observability.spans USING 1 TO {READER}"
            ),
        )
        .await?;
    let replicas = replica_guard::check_and_repair(&admin, Some(READER)).await?;
    assert_eq!(replicas.len(), 2);
    assert!(
        replicas
            .iter()
            .all(|replica| replica.tables_without_policy.is_empty()),
        "{replicas:?}"
    );
    assert_eq!(cluster.count(2, policies).await?, expected);

    // A problem that Rush cannot repair is reported, and requests continue.
    cluster
        .run(
            2,
            "CREATE TABLE default.config_stray (id String) ENGINE = MergeTree ORDER BY id",
        )
        .await?;
    let replicas = replica_guard::check_and_repair(&admin, Some(READER)).await?;
    let stray = replicas
        .iter()
        .find(|replica| replica.host == "replica-2")
        .unwrap();
    assert_eq!(stray.plain_tables, ["default.config_stray"]);
    create_key(first, "during-problem").await?;
    cluster.run(2, "DROP TABLE default.config_stray SYNC").await
}

/// ClickHouse does not copy users to a rebuilt replica unless they are in
/// Keeper. The replica then refuses every policy that names the read user.
async fn startup_continues_while_a_replica_lacks_the_read_user(
    cluster: &Cluster,
) -> anyhow::Result<()> {
    let tables = cluster
        .server(1)
        .query(
            "SELECT DISTINCT table FROM system.row_policies WHERE short_name = 'tenant_isolation'",
        )
        .fetch_all::<String>()
        .await?;
    let grants: Vec<_> = tables
        .iter()
        .map(|table| format!("SELECT ON observability.`{table}`"))
        .collect();
    let grant = format!("GRANT {} TO {READER}", grants.join(", "));
    cluster.run(1, &grant).await?;
    for number in [1, 2] {
        for table in &tables {
            let drop = format!("DROP ROW POLICY tenant_isolation ON observability.`{table}`");
            cluster.run(number, &drop).await?;
        }
    }
    cluster.run(2, &format!("DROP USER {READER}")).await?;

    let (balanced, next) = load_balancer(&cluster.urls).await?;
    let start = |url: &str, user: &'static str| {
        let admin = cluster.server(1).with_url(url);
        async move {
            let read = admin.clone().with_user(user);
            let verified = migrations::enforce_row_policies(&admin, &read, user).await?;
            rush_api::verify_read_grants(&admin, &read, user).await?;
            anyhow::Ok(verified)
        }
    };
    let [first, second] = &cluster.urls;
    assert!(!start(first, READER).await?);
    assert!(!start(second, READER).await?, "this server lacks the user");
    // Begin at each server, so that each read reaches the bad one once. The two
    // reads of the grant check need their own round, because startup sends more
    // requests if a read before them failed.
    let admin = cluster.server(1).with_url(&balanced);
    let read = admin.clone().with_user(READER);
    for server in [0, 1] {
        next.store(server, Ordering::SeqCst);
        assert!(!start(&balanced, READER).await?);
        next.store(server, Ordering::SeqCst);
        rush_api::verify_read_grants(&admin, &read, READER).await?;
    }
    let error = start(first, "rush_no_such_reader").await.unwrap_err();
    assert!(
        format!("{error:#}").contains("AUTHENTICATION_FAILED"),
        "a user that no replica has is a wrong configuration: {error:#}"
    );
    let missing = |replicas: &[replica_guard::ReplicaHealth]| {
        let mut missing: Vec<_> = replicas
            .iter()
            .map(|replica| (replica.host.clone(), replica.tables_without_policy.len()))
            .collect();
        missing.sort();
        missing
    };
    let replicas = replica_guard::check_and_repair(&cluster.server(1), Some(READER)).await?;
    assert_eq!(
        missing(&replicas),
        [
            ("replica-1".to_string(), 0),
            ("replica-2".to_string(), tables.len())
        ]
    );

    cluster
        .run(
            2,
            &format!("CREATE USER {READER} IDENTIFIED WITH no_password"),
        )
        .await?;
    cluster.run(2, &grant).await?;
    tenant_reads_are_limited_without_row_policies(cluster).await?;
    let replicas = replica_guard::check_and_repair(&cluster.server(1), Some(READER)).await?;
    assert_eq!(
        missing(&replicas),
        [("replica-1".to_string(), 0), ("replica-2".to_string(), 0)]
    );
    assert!(start(second, READER).await?);
    assert!(start(&balanced, READER).await?);

    // ClickHouse returns the rows that any policy allows.
    for (target, unprotected) in [("logs", 1), ("*", tables.len())] {
        let extra = format!("rush_extra ON observability.{target}");
        cluster
            .run(2, &format!("CREATE ROW POLICY {extra} USING 1 TO {READER}"))
            .await?;
        let replicas = replica_guard::check_and_repair(&cluster.server(1), Some(READER)).await?;
        assert_eq!(
            missing(&replicas),
            [
                ("replica-1".to_string(), 0),
                ("replica-2".to_string(), unprotected)
            ],
            "{target}"
        );
        cluster.run(2, &format!("DROP ROW POLICY {extra}")).await?;
    }
    Ok(())
}

/// Replica 2 has the read user but no policy, so ClickHouse alone returns the
/// rows of all tenants there.
async fn tenant_reads_are_limited_without_row_policies(cluster: &Cluster) -> anyhow::Result<()> {
    cluster
        .run(
            2,
            "INSERT INTO observability.rum (tenant_id, SessionId, Timestamp, EventType, AppName) \
             VALUES ('filter_a', 'a', now64(9), 'pageview', 'filter_probe'), \
                    ('filter_b', 'b', now64(9), 'pageview', 'filter_probe')",
        )
        .await?;
    // Rush reads the backing table of this view, which has a generated name.
    let sessions = cluster
        .server(2)
        .query(
            "SELECT concat('.inner_id.', toString(uuid)) FROM system.tables \
             WHERE database = 'observability' AND name = 'rum_sessions_mv'",
        )
        .fetch_one::<String>()
        .await?;
    let read = cluster.server(2).with_user(READER);
    for table in ["rum", &sessions] {
        let sql = format!(
            "SELECT DISTINCT tenant_id FROM observability.`{table}` \
             WHERE startsWith(tenant_id, 'filter_') ORDER BY tenant_id"
        );
        let unfiltered = read
            .query(&sql)
            .with_setting("rush_tenant_id", "filter_a")
            .fetch_all::<String>()
            .await?;
        assert_eq!(unfiltered, ["filter_a", "filter_b"], "{table}");
        let filtered = rush_api::tenant_query(&read, &sql, "filter_a")
            .fetch_all::<String>()
            .await?;
        assert_eq!(filtered, ["filter_a"], "{table}");
        let no_tenant = rush_api::tenant_query(&read, &sql, "")
            .fetch_all::<String>()
            .await?;
        assert!(no_tenant.is_empty(), "{table}");
    }
    Ok(())
}

/// The state of a replica that was rebuilt with an empty disk.
async fn a_replica_without_databases_gets_them_back(cluster: &Cluster) -> anyhow::Result<()> {
    let users = "SELECT count() FROM rush_config.config_users";
    let expected = cluster.count(1, users).await?;
    assert!(expected > 0);
    cluster.run(2, "DROP DATABASE rush_config SYNC").await?;
    assert!(cluster.count(2, users).await.is_err());
    assert_eq!(cluster.count(1, users).await?, expected);

    let replicas = replica_guard::check_and_repair(&cluster.server(1), Some(READER)).await?;
    assert!(
        replicas
            .iter()
            .all(|replica| replica.missing_databases.is_empty()),
        "{replicas:?}"
    );
    // ClickHouse creates the tables one by one. A server that is killed during
    // that work cannot finish it, and the next step kills this one.
    let tables = "SELECT count() FROM system.tables WHERE database = 'rush_config'";
    let all_tables = cluster.count(1, tables).await?;
    eventually("the config tables and data to return", || async {
        Ok(cluster.count(2, tables).await? == all_tables
            && cluster.count(2, users).await? == expected)
    })
    .await
}

/// A rebuilt replica has the tables before the rows. A Rush process that starts
/// then must not treat it as a new installation.
async fn defaults_do_not_replace_config_that_a_replica_lacks(
    cluster: &Cluster,
    first: &ConfigDb,
) -> anyhow::Result<()> {
    // The replica does not know yet that it lacks rows. Its queue is empty.
    const RETENTION: &str = "rush_config.config_global_retention";
    let rows = format!("SELECT count() FROM {RETENTION}");
    assert_eq!(cluster.count(1, &rows).await?, 0);
    cluster
        .run(
            2,
            &format!("SYSTEM STOP PULLING REPLICATION LOG {RETENTION}"),
        )
        .await?;
    first.set_global_retention(7, 7, 7, 7).await?;

    let behind = cluster.open(2).await?;
    assert!(behind.get_global_retention().await?.is_none());
    assert!(!behind.may_write_defaults().await);
    behind.ensure_global_retention(365, 365, 365, 365).await?;
    assert_eq!(cluster.count(1, &rows).await?, 1, "defaults were written");
    cluster
        .run(
            2,
            &format!("SYSTEM START PULLING REPLICATION LOG {RETENTION}"),
        )
        .await?;

    // The replica knows the rows but does not have them. Startup must not turn
    // SSO off because the active provider looks deleted.
    const PROVIDERS: &str = "rush_config.config_sso_providers";
    cluster
        .run(2, &format!("SYSTEM STOP FETCHES {PROVIDERS}"))
        .await?;
    first
        .upsert_sso_provider(
            "idp",
            "IdP",
            "oidc",
            true,
            "client",
            "",
            "https://idp.test",
            "openid",
            "groups",
            "email",
            "",
            "",
            false,
            "",
            "",
            "",
            "",
            "",
        )
        .await?;
    let behind = cluster.open(2).await?;
    eventually("the active provider on the other replica", || async {
        Ok(behind.active_sso_provider_id().await?.as_deref() == Some("idp"))
    })
    .await?;
    assert!(behind.get_sso_provider("idp").await?.is_none());
    assert!(!behind.reconcile_active_sso_provider().await?.changed);
    assert_eq!(
        first.active_sso_provider_id().await?.as_deref(),
        Some("idp")
    );
    cluster
        .run(2, &format!("SYSTEM START FETCHES {PROVIDERS}"))
        .await?;

    let complete = cluster.open(2).await?;
    assert!(complete.may_write_defaults().await);
    complete.ensure_global_retention(365, 365, 365, 365).await?;
    let stored = complete.get_global_retention().await?.unwrap();
    assert_eq!(stored.default_days, 7);
    let reconciled = complete.reconcile_active_sso_provider().await?;
    assert_eq!(reconciled.active_provider_id.as_deref(), Some("idp"));
    first.delete_sso_provider("idp").await?;
    Ok(())
}

async fn writes_continue_while_a_replica_is_down(
    cluster: &Cluster,
    first: &ConfigDb,
) -> anyhow::Result<()> {
    create_key(first, "revoked-after-crash").await?;

    // ClickHouse still counts the killed replica as active. The first write
    // fails its quorum after it stored the row, so the lookup table that key
    // checks read depends on the second attempt.
    cluster.docker("kill")?;
    let started = Instant::now();
    assert!(first.delete_api_key("revoked-after-crash").await?);
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "a crash held a write for {:?}",
        started.elapsed()
    );
    assert!(
        first
            .resolve_api_key("revoked-after-crash")
            .await?
            .is_none()
    );
    let revocations = "SELECT countIf(is_deleted = 1) FROM rush_config.config_api_keys_by_hash \
        WHERE key_hash = 'revoked-after-crash'";
    assert_eq!(cluster.count(1, revocations).await?, 1);

    cluster.wait_for_active(1).await?;
    cluster.migrate().await?;
    let restarted = cluster.open(1).await?;
    create_key(&restarted, "made-while-down").await?;
    assert!(
        restarted
            .resolve_api_key("made-while-down")
            .await?
            .is_some()
    );
    let replicas = replica_guard::check_and_repair(&cluster.server(1), Some(READER)).await?;
    assert_eq!(replicas.len(), 1);

    cluster.docker("start")?;
    cluster.wait_for_active(2).await?;
    eventually("the returned replica to catch up", || async {
        let second = cluster.open(2).await?;
        Ok(second.resolve_api_key("made-while-down").await?.is_some()
            && second
                .resolve_api_key("revoked-after-crash")
                .await?
                .is_none())
    })
    .await
}
