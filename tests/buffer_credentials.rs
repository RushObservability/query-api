//! An incomplete S3 key pair must stop the start before the API connects to
//! ClickHouse. One replica is the default, so this also proves that the disk
//! fallback does not hide the error. An incomplete AWS identity gives a warning.

/// The logs (stdout) and the error (stderr) of a start that fails.
fn failed_start(vars: &[(&str, &str)]) -> String {
    // The API loads the nearest `.env` from its directory or a parent. An empty
    // file here keeps the settings of the developer out of the test.
    let dir = std::env::temp_dir().join(format!("rush-credentials-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join(".env"), "").unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rush-api"))
        .current_dir(&dir)
        .env_clear()
        .env("RUSH_ENVIRONMENT", "development")
        .env("CLICKHOUSE_URL", "http://127.0.0.1:1")
        .env("RUSH_BUFFER_S3_BUCKET", "ingest")
        .envs(vars.iter().copied())
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(!output.status.success(), "{vars:?} must fail");
    [output.stdout, output.stderr]
        .map(|stream| String::from_utf8_lossy(&stream).into_owned())
        .concat()
}

const PREFIX: &str = "invalid object-store buffer configuration: ";

#[test]
fn an_incomplete_key_pair_stops_the_start() {
    for (set, missing) in [
        ("RUSH_BUFFER_S3_ACCESS_KEY", "RUSH_BUFFER_S3_SECRET_KEY"),
        ("RUSH_BUFFER_S3_SECRET_KEY", "RUSH_BUFFER_S3_ACCESS_KEY"),
        ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"),
        ("AWS_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID"),
    ] {
        let output = failed_start(&[
            ("RUSH_BUFFER_BACKEND", "object_store"),
            (set, "private-value"),
            (missing, ""),
        ]);
        assert!(
            output.contains(&format!("{PREFIX}{set} is set but {missing} is missing")),
            "{set}: {output}"
        );
        assert!(!output.contains("private-value"), "{set}: {output}");
    }
}

#[test]
fn the_disk_backend_does_not_check_the_keys() {
    let output = failed_start(&[("RUSH_BUFFER_S3_ACCESS_KEY", "private-value")]);
    assert!(!output.contains(PREFIX), "{output}");
    // The start continues past the key check, to the ClickHouse connection.
    assert!(output.contains("client error (Connect)"), "{output}");
}

#[test]
fn an_incomplete_aws_identity_gives_a_warning() {
    let role = ("AWS_ROLE_ARN", "private-value");
    let warning = "AWS_ROLE_ARN is set but AWS_WEB_IDENTITY_TOKEN_FILE is missing or empty";
    let output = failed_start(&[("RUSH_BUFFER_BACKEND", "object_store"), role]);
    assert!(output.contains(warning), "{output}");
    assert!(!output.contains("private-value"), "{output}");
    // It is only a warning, so the start continues to the ClickHouse connection.
    assert!(output.contains("client error (Connect)"), "{output}");

    let output = failed_start(&[role]);
    assert!(!output.contains(warning), "{output}");
}
