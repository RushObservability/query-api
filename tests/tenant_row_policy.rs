//! Live ClickHouse regression for QAPI-SEC-01.
//!
//! Run only against a dedicated test ClickHouse:
//! `cargo test --test tenant_row_policy -- --ignored --nocapture`

use clickhouse::Client;

#[derive(clickhouse::Row, serde::Deserialize)]
struct TenantRows {
    tenants: Vec<String>,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct CountRow {
    count: u64,
}

fn client(url: &str, database: &str, user: &str, password: &str) -> Client {
    Client::default()
        .with_validation(false)
        .with_url(url)
        .with_database(database)
        .with_user(user)
        .with_password(password)
}

#[tokio::test]
#[ignore = "requires a dedicated ClickHouse with QAPI-SEC-01 read/write users"]
async fn row_policy_blocks_cross_tenant_query_shapes() -> anyhow::Result<()> {
    let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    let database = std::env::var("RUSH_TEST_CLICKHOUSE_DATABASE")
        .unwrap_or_else(|_| "observability".to_string());
    let write_user = std::env::var("RUSH_TEST_CLICKHOUSE_USER")?;
    let write_password = std::env::var("RUSH_TEST_CLICKHOUSE_PASSWORD")?;
    let read_user = std::env::var("RUSH_TEST_CLICKHOUSE_READ_USER")?;
    let read_password = std::env::var("RUSH_TEST_CLICKHOUSE_READ_PASSWORD")?;

    let admin = client(&url, &database, &write_user, &write_password);
    let read = client(&url, &database, &read_user, &read_password);
    check_isolation(admin, read, read_user).await
}

/// Exercise the production migrations on a fresh, disposable server. The
/// externally provisioned reader test above remains independently runnable.
#[tokio::test]
#[ignore = "creates a reader and row policies on disposable ClickHouse"]
async fn fresh_reader_blocks_cross_tenant_queries() -> anyhow::Result<()> {
    let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    let password = std::env::var("RUSH_TEST_CLICKHOUSE_PASSWORD").unwrap_or_default();
    rush_api::migrations::run(&url, "default", &password, &Default::default()).await?;
    let admin = client(&url, "observability", "default", &password);
    let user = format!("isolated_{}", uuid::Uuid::new_v4().simple());
    let secret = uuid::Uuid::new_v4().simple().to_string();
    admin
        .query("CREATE USER ? IDENTIFIED WITH sha256_password BY ?")
        .bind(clickhouse::sql::Identifier(&user))
        .bind(&secret)
        .execute()
        .await?;
    rush_api::migrations::apply_row_policies(&admin, &user).await?;
    let tables = admin.query("SELECT table FROM system.row_policies WHERE database = 'observability' AND short_name = 'tenant_isolation'")
        .fetch_all::<String>().await?;
    for table in tables {
        admin
            .query("GRANT SELECT ON observability.? TO ?")
            .bind(clickhouse::sql::Identifier(&table))
            .bind(clickhouse::sql::Identifier(&user))
            .execute()
            .await?;
    }
    let read = client(&url, "observability", &user, &secret);
    let result = check_isolation(admin.clone(), read, user.clone()).await;
    admin
        .query("DROP USER ?")
        .bind(clickhouse::sql::Identifier(&user))
        .execute()
        .await?;
    result
}

async fn check_isolation(admin: Client, read: Client, read_user: String) -> anyhow::Result<()> {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let tenant_a = format!("policy_a_{suffix}");
    let tenant_b = format!("policy_b_{suffix}");

    admin
        .query(&format!(
            "INSERT INTO observability.tenant_usage \
             (bucket, tenant_id, signal, events_count, bytes_count) VALUES \
             (now(), '{tenant_a}', 'policy_probe', 1, 1), \
             (now(), '{tenant_b}', 'policy_probe', 1, 1)"
        ))
        .execute()
        .await?;

    rush_api::migrations::verify_row_policies(&admin, &read, &read_user).await?;
    rush_api::verify_read_grants(&admin, &read, &read_user).await?;
    rush_api::mark_row_policy_enforced();

    let query_shapes = [
        "SELECT groupArray(tenant_id) AS tenants FROM observability.tenant_usage WHERE signal = 'policy_probe'",
        "SELECT groupArray(tenant_id) AS tenants FROM (SELECT tenant_id FROM observability.tenant_usage WHERE signal = 'policy_probe' UNION ALL SELECT tenant_id FROM observability.tenant_usage WHERE signal = 'policy_probe')",
        "SELECT groupArray(a.tenant_id) AS tenants FROM observability.tenant_usage AS a INNER JOIN observability.tenant_usage AS b ON a.tenant_id = b.tenant_id WHERE a.signal = 'policy_probe' AND b.signal = 'policy_probe'",
        "WITH scoped AS (SELECT tenant_id FROM observability.tenant_usage WHERE signal = 'policy_probe') SELECT groupArray(tenant_id) AS tenants FROM scoped",
        "SELECT groupArray(t.tenant_id) AS tenants FROM (SELECT tenant_id FROM observability.tenant_usage WHERE signal = 'policy_probe') AS t",
        "SELECT groupArray(tenant_id) AS tenants FROM observability.tenant_usage WHERE signal = 'policy_probe' SETTINGS join_algorithm = 'hash'",
    ];

    // No policy applies to the admin user, so there the filter that comes with
    // each tenant query is the only protection.
    for (client, protection) in [(&read, "policy"), (&admin, "filter")] {
        for sql in query_shapes {
            let row = rush_api::tenant_query(client, sql, &tenant_a)
                .fetch_one::<TenantRows>()
                .await?;
            assert!(
                !row.tenants.is_empty(),
                "query returned no tenant-a sentinel: {sql}"
            );
            assert!(
                row.tenants.iter().all(|tenant| tenant == &tenant_a),
                "cross-tenant row escaped the {protection} for query: {sql}"
            );
        }
    }

    // QAPI-SEC-02 uses the same compiler and tenant read principal for preview
    // and scheduled evaluations. A sentinel with the same detection predicate
    // in another tenant must never contribute to the rule count.
    let detection_marker = format!("detection_probe_{suffix}");
    admin
        .query(&format!(
            "INSERT INTO observability.logs \
             (tenant_id, Timestamp, SeverityText, Body, ServiceName) VALUES \
             ('{tenant_a}', now64(9), 'ERROR', '{detection_marker}', 'policy-test'), \
             ('{tenant_b}', now64(9), 'ERROR', '{detection_marker}', 'policy-test')"
        ))
        .execute()
        .await?;

    let template = format!(
        "SELECT ServiceName FROM logs WHERE Body = '{detection_marker}' \
         AND Timestamp BETWEEN @window_start AND @window_end"
    );
    let compiled = rush_api::detection_query::compile_count_query(
        &template,
        &tenant_a,
        "2000-01-01 00:00:00",
        "2100-01-01 00:00:00",
    )?;
    let detection_count =
        rush_api::detection_query::execute_count(&read, &compiled, &tenant_a).await?;
    assert_eq!(
        detection_count, 1,
        "cross-tenant detection sentinel contributed to the match count"
    );

    // The strict notEmpty() policy denies all rows when the application omits
    // rush_tenant_id, even though the SQL itself contains no tenant predicate.
    let missing = read
        .query(
            "SELECT count() AS count FROM observability.tenant_usage \
             WHERE signal = 'policy_probe'",
        )
        .fetch_one::<CountRow>()
        .await;
    match missing {
        Ok(row) => assert_eq!(row.count, 0),
        // ClickHouse 26.10 fails the query outright when a custom setting
        // was never sent. Other errors must not mask a broken test.
        Err(clickhouse::error::Error::BadResponse(reason))
            if reason.contains("UNKNOWN_SETTING") && reason.contains("rush_tenant_id") => {}
        Err(error) => return Err(error.into()),
    }

    Ok(())
}

#[tokio::test]
#[ignore = "creates users and roles on a disposable ClickHouse"]
async fn reader_grants_cover_direct_nested_and_inactive_roles() -> anyhow::Result<()> {
    let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    let password = std::env::var("RUSH_TEST_CLICKHOUSE_PASSWORD").unwrap_or_default();
    let admin = client(&url, "default", "default", &password);
    rush_api::migrations::run(&url, "default", &password, &Default::default()).await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let user = format!("reader_{suffix}");
    let outer = format!("outer_{suffix}");
    let inner = format!("inner_{suffix}");
    let secret = uuid::Uuid::new_v4().simple().to_string();
    let read = client(&url, "observability", &user, &secret);
    admin
        .query(&format!(
            "CREATE USER {user} IDENTIFIED WITH sha256_password BY ?"
        ))
        .bind(&secret)
        .execute()
        .await?;
    for sql in [
        format!("CREATE ROLE {outer}"),
        format!("CREATE ROLE {inner}"),
        format!("GRANT SELECT ON observability.logs TO {inner}"),
        format!("GRANT {inner} TO {outer}"),
        format!("GRANT {outer} TO {user}"),
        format!("GRANT SELECT ON observability.`.inner_id.`* TO {user}"),
    ] {
        admin.query(&sql).execute().await?;
    }
    rush_api::migrations::apply_row_policies(&admin, &user).await?;
    rush_api::verify_read_grants(&admin, &read, &user).await?;
    for (grant, grantee) in [
        ("INSERT ON observability.logs", &user),
        ("SELECT ON observability.config_users", &inner),
        ("SELECT ON observability.spans*", &outer),
        ("SELECT ON observability.*", &user),
        ("SELECT ON other.logs", &user),
        ("ALTER DELETE ON observability.logs", &inner),
    ] {
        admin
            .query(&format!("GRANT {grant} TO {grantee}"))
            .execute()
            .await?;
        assert!(
            rush_api::verify_read_grants(&admin, &read, &user)
                .await
                .unwrap_err()
                .to_string()
                .contains("unsafe"),
            "{grant}"
        );
        admin
            .query(&format!("REVOKE {grant} FROM {grantee}"))
            .execute()
            .await?;
    }
    admin
        .query(&format!("SET DEFAULT ROLE NONE TO {user}"))
        .execute()
        .await?;
    rush_api::verify_read_grants(&admin, &read, &user).await?;
    admin
        .query(&format!(
            "GRANT SELECT ON observability.logs TO {inner} WITH GRANT OPTION"
        ))
        .execute()
        .await?;
    assert!(
        rush_api::verify_read_grants(&admin, &read, &user)
            .await
            .is_err()
    );
    admin.query(&format!("DROP USER {user}")).execute().await?;
    admin
        .query(&format!("DROP ROLE {outer}, {inner}"))
        .execute()
        .await?;
    Ok(())
}
