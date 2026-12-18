use rush_api::clickhouse_config::ConfigDb;

#[test]
fn production_refuses_anonymous_override_before_connecting_to_clickhouse() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rush-api"))
        .env_clear()
        .env("RUSH_ENVIRONMENT", "production")
        .env("RUSH_ALLOW_ANONYMOUS_DEFAULT", " YeS ")
        .env("CLICKHOUSE_URL", "http://127.0.0.1:1")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("RUSH_ALLOW_ANONYMOUS_DEFAULT"));
}

#[tokio::test]
#[ignore = "requires an empty disposable ClickHouse with the anonymous override unset"]
async fn bootstrap_locks_both_policies_and_preserves_independent_upgrade_choices()
-> anyhow::Result<()> {
    let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    let password = std::env::var("RUSH_TEST_CLICKHOUSE_PASSWORD").unwrap_or_default();
    let db = ConfigDb::open(&url, "default", &password).await?;
    assert!(db.ensure_default_tenant().await?);
    assert_eq!(
        db.tenant_auth_required_checked("default").await?,
        Some(true)
    );
    assert_eq!(
        db.tenant_ingest_auth_required_checked("default").await?,
        Some(true)
    );
    for (query, ingest) in [(false, true), (true, false), (false, false)] {
        db.set_tenant_auth_required("default", query).await?;
        db.set_tenant_ingest_auth_required("default", ingest)
            .await?;
        assert!(!db.ensure_default_tenant().await?);
        assert_eq!(
            db.tenant_auth_required_checked("default").await?,
            Some(query)
        );
        assert_eq!(
            db.tenant_ingest_auth_required_checked("default").await?,
            Some(ingest)
        );
    }
    Ok(())
}
