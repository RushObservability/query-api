//! Transport policy for operator-configured services carrying credentials or telemetry.
use anyhow::ensure;
use object_store::{
    ClientConfigKey,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
};

pub(crate) fn check(name: &str, endpoint: &str, production: bool) -> anyhow::Result<()> {
    let valid = url::Url::parse(endpoint).is_ok_and(|url| {
        url.host().is_some()
            && (url.scheme() == "https" || (!production && url.scheme() == "http"))
            && url.username().is_empty()
            && url.password().is_none()
    });
    ensure!(
        valid,
        "{name} needs a valid URL without embedded credentials. Production requires verified HTTPS"
    );
    Ok(())
}

pub(crate) fn secure_store(
    mut builder: AmazonS3Builder,
    production: bool,
) -> anyhow::Result<AmazonS3Builder> {
    // AWS_ENDPOINT_URL_S3 can override an endpoint supplied by Rush.
    for key in [
        AmazonS3ConfigKey::Endpoint,
        AmazonS3ConfigKey::S3Endpoint,
        AmazonS3ConfigKey::StsEndpoint,
    ] {
        if let Some(value) = builder.get_config_value(&key) {
            check("S3 or STS endpoint", &value, production)?;
        }
    }
    if production {
        builder = builder.with_allow_http(false).with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
            "false",
        );
    }
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_urls_require_tls_by_default_and_errors_omit_credentials() {
        assert!(check("service", "https://collector:8443", true).is_ok());
        assert!(check("service", "http://localhost:8081", false).is_ok());
        for endpoint in [
            "http://collector",
            "http://localhost",
            "file:///etc/",
            "https://user:private@db",
            "",
        ] {
            let error = check("service", endpoint, true).unwrap_err().to_string();
            assert!(!error.contains("private"));
        }
    }

    #[test]
    fn s3_environment_cannot_downgrade_tls() {
        let builder = AmazonS3Builder::new()
            .with_endpoint("https://storage")
            .with_config(AmazonS3ConfigKey::S3Endpoint, "http://storage");
        assert!(secure_store(builder, true).is_err());
        let invalid = AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates);
        let builder = AmazonS3Builder::new()
            .with_allow_http(true)
            .with_config(invalid, "true");
        let safe = secure_store(builder, true).unwrap();
        for key in [
            invalid,
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowHttp),
        ] {
            assert_eq!(safe.get_config_value(&key).as_deref(), Some("false"));
        }
    }
}
