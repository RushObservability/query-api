//! A bad listen setting must stop the start before the API connects to
//! ClickHouse or runs migrations.

fn startup_error(variable: &str, value: &str) -> String {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rush-api"))
        .env_clear()
        .env("RUSH_ENVIRONMENT", "development")
        .env("CLICKHOUSE_URL", "http://127.0.0.1:1")
        .env(variable, value)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{variable}={value} must fail");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn invalid_listen_settings_stop_the_start() {
    for (variable, value) in [
        ("RUSH_LISTEN_ADDR", "rush.example.com"),
        ("RUSH_LISTEN_ADDR", "127.0.0.1,::1"),
        ("RUSH_LISTEN_ADDR", "0.0.0.0:8080"),
        ("RUSH_PORT", "abc"),
        ("RUSH_PORT", "tcp://10.96.0.12:8080"),
    ] {
        let stderr = startup_error(variable, value);
        assert!(
            stderr.contains(&format!("invalid listen configuration: {variable} must be")),
            "{variable}={value}: {stderr}"
        );
    }
}
