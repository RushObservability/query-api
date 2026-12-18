//! Run only on disposable ClickHouse with Keeper and RUSH_QUERY_API_REPLICAS=2.
use rush_api::{
    clickhouse_config::ConfigDb,
    ingest_rate::{IngestRate, Rejection},
};
use std::sync::Arc;

#[tokio::test]
#[ignore = "requires disposable ClickHouse with Keeper"]
async fn rate_budget_survives_concurrency_restarts_and_store_failure() -> anyhow::Result<()> {
    let url = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    anyhow::ensure!(std::env::var("RUSH_QUERY_API_REPLICAS")? == "2");
    let password = std::env::var("RUSH_TEST_CLICKHOUSE_PASSWORD").unwrap_or_default();
    let db = ConfigDb::open(&url, "default", &password).await?;
    let replicas = [
        Arc::new(IngestRate::open(&db).await?),
        Arc::new(IngestRate::open(&db).await?),
    ];
    let second = db
        .client
        .query("SELECT toSecond(now())")
        .fetch_one::<u8>()
        .await?;
    if second > 48 {
        tokio::time::sleep(std::time::Duration::from_secs(61 - second as u64)).await;
    }
    let key = uuid::Uuid::new_v4().to_string();
    let mut requests = tokio::task::JoinSet::new();
    for n in 0..24 {
        let replica = replicas[n % replicas.len()].clone();
        let id = key.clone();
        requests.spawn(async move { replica.consume(&id, 9).await });
    }
    let mut allowed = 0;
    while let Some(result) = requests.join_next().await {
        match result? {
            Ok(()) => allowed += 1,
            Err(Rejection::Limited(wait)) => assert!((1..=60).contains(&wait)),
            Err(Rejection::Unavailable) => anyhow::bail!("unexpected store failure"),
        }
    }
    assert_eq!(allowed, 9);
    let third = IngestRate::open(&db).await?;
    assert!(matches!(
        third.consume(&key, 9).await,
        Err(Rejection::Limited(_))
    ));
    assert!(third.consume(&format!("{key}-other"), 1).await.is_ok());
    let large = format!("{key}-large");
    for i in 0..259 {
        assert_eq!(
            replicas[i % 2].consume(&large, 259).await,
            Ok(()),
            "request {i}"
        );
    }
    assert!(matches!(
        third.consume(&large, 259).await,
        Err(Rejection::Limited(_))
    ));
    // Point the next client at an unavailable database, leaving the fixture intact.
    let mut db = db;
    db.client = db.client.clone().with_database("absent_rate_database");
    assert!(IngestRate::open(&db).await.is_err());
    Ok(())
}
