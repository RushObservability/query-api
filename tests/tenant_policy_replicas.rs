//! Run only against a disposable ClickHouse with Keeper and RUSH_QUERY_API_REPLICAS=2.
use rush_api::clickhouse_config::{ConfigDb, TenantNameConflict};

async fn replicas() -> anyhow::Result<(ConfigDb, ConfigDb)> {
    let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    anyhow::ensure!(std::env::var("RUSH_QUERY_API_REPLICAS")? == "2");
    let password = std::env::var("RUSH_TEST_CLICKHOUSE_PASSWORD").unwrap_or_default();
    let first = ConfigDb::open(&url, "default", &password).await?;
    let second = ConfigDb::open(&url, "default", &password).await?;
    Ok((first, second))
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse with Keeper"]
async fn case_insensitive_name_reservation_has_one_winner_and_survives_delete() -> anyhow::Result<()>
{
    let (first, second) = replicas().await?;
    let name = format!("test-{}", uuid::Uuid::new_v4());
    let upper = name.to_ascii_uppercase();
    let a = format!("a-{name}");
    let b = format!("b-{name}");
    let (one, two) = tokio::join!(
        first.create_tenant(&a, &name, true, true),
        second.create_tenant(&b, &upper, true, true),
    );
    let (winner, conflict) = match (one, two) {
        (Ok(()), Err(error)) => (&a, error),
        (Err(error), Ok(())) => (&b, error),
        other => anyhow::bail!("expected a single winner, got {other:?}"),
    };
    assert!(conflict.is::<TenantNameConflict>(), "{conflict}");
    assert_eq!(
        first
            .list_tenants()
            .await?
            .iter()
            .filter(|t| t.1.eq_ignore_ascii_case(&name))
            .count(),
        1
    );
    assert!(second.delete_tenant(winner).await?);
    let again = first
        .create_tenant(&format!("c-{name}"), &upper, true, true)
        .await;
    assert!(again.unwrap_err().is::<TenantNameConflict>());
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse with Keeper"]
async fn subsequent_reads_observe_revocation_without_waiting_for_a_ttl() -> anyhow::Result<()> {
    let (writer, mut reader) = replicas().await?;
    let id = uuid::Uuid::new_v4().to_string();
    let name = format!("team-{id}");
    writer.create_tenant(&id, &name, false, false).await?;
    let hash = format!("test-{id}");
    writer
        .create_api_key(
            &id,
            "test",
            &hash,
            "rush_",
            &name,
            "ingest",
            "",
            false,
            &["logs".into()],
            100,
            &[],
            &[],
        )
        .await?;
    assert!(reader.resolve_api_key(&hash).await?.is_some());
    assert_eq!(
        reader.tenant_access_checked(&name).await?,
        Some((true, false))
    );
    let open = reader.ingest_policy(&name).await?.unwrap();
    assert!(!open.ingest_auth_required);
    assert!(open.allows("logs"));
    writer.set_tenant_auth_required(&id, true).await?;
    writer.set_tenant_ingest_auth_required(&id, true).await?;
    writer.set_tenant_signal(&id, "logs", false).await?;
    assert!(writer.delete_api_key(&id).await?);
    assert!(reader.resolve_api_key(&hash).await?.is_none());
    assert_eq!(
        reader.tenant_access_checked(&name).await?,
        Some((true, true))
    );
    let locked = reader.ingest_policy(&name).await?.unwrap();
    assert!(locked.ingest_auth_required);
    assert!(!locked.allows("logs"));
    assert!(locked.allows("metrics"));
    assert!(!reader.tenant_signal_enabled(&id, "logs").await?);
    writer.set_tenant_enabled(&id, false).await?;
    assert!(!reader.ingest_policy(&name).await?.unwrap().enabled);
    assert!(
        reader
            .tenant_signal_enabled("missing-tenant", "logs")
            .await
            .is_err()
    );
    // Warm open policies on a separate tenant, then disconnect just this replica.
    let other = format!("other-{id}");
    writer.create_tenant(&other, &other, false, false).await?;
    assert!(reader.tenant_signal_enabled(&other, "logs").await?);
    assert_eq!(
        reader.tenant_auth_required_checked(&other).await?,
        Some(false)
    );
    reader.client = reader.client.clone().with_url("http://127.0.0.1:1");
    assert!(reader.tenant_auth_required_checked(&other).await.is_err());
    assert!(
        reader
            .tenant_ingest_auth_required_checked(&other)
            .await
            .is_err()
    );
    assert!(reader.tenant_signal_enabled(&other, "logs").await.is_err());
    Ok(())
}
