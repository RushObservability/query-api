//! Both entry points must reject an unknown backend before opening any database.
#[test]
fn invalid_backend_stops_api_and_worker_before_migrations() {
    let file = std::env::temp_dir().join(format!("rush-storage-{}.toml", uuid::Uuid::new_v4()));
    std::fs::write(&file, "[storage]\nbackend = 'unsupported'\n").unwrap();
    for binary in [
        env!("CARGO_BIN_EXE_rush-api"),
        env!("CARGO_BIN_EXE_rush-anomaly-engine"),
    ] {
        let result = std::process::Command::new(binary)
            .env_clear()
            .env("RUSH_ENVIRONMENT", "development")
            .env("RUSH_CONFIG", &file)
            .env("CLICKHOUSE_URL", "http://127.0.0.1:1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success());
        assert!(
            stderr.contains("unknown variant `unsupported`"),
            "{binary}: {stderr}"
        );
    }
    std::fs::remove_file(file).unwrap();
}

#[test]
fn startup_rejects_insecure_tenant_reads_before_running_migrations() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rush-api"))
        .env_clear()
        .env("RUSH_ENVIRONMENT", "production")
        .env("RUSH_API_KEY_SECRET", uuid::Uuid::new_v4().to_string())
        .env("RUSH_ALLOW_INSECURE_TENANT_READS", "true")
        .env("CLICKHOUSE_URL", "http://127.0.0.1:1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("RUSH_ALLOW_INSECURE_TENANT_READS"),
        "{stderr}"
    );
}
