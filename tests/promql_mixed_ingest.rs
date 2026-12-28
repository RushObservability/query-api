//! Live regression: one metric name sent through OTLP (stored in metrics_sum) and
//! Prometheus remote write (stored in metrics_gauge) must come back in full from both
//! `name` and `{__name__="name"}`.
//!
//! Runs against an already running API and writes a uniquely named test counter:
//! `RUSH_TEST_API_URL=http://localhost:8080 cargo test --test promql_mixed_ingest -- --ignored`
//! Set `RUSH_TEST_API_KEY` when the default tenant requires auth.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric,
    number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use rush_api::handlers::remote_write::{Label, Sample, TimeSeries, WriteRequest};

struct Api {
    url: String,
    key: Option<String>,
    http: reqwest::Client,
}

impl Api {
    fn post(&self, path: &str, body: Vec<u8>) -> reqwest::RequestBuilder {
        let req = self
            .http
            .post(format!("{}{path}", self.url))
            .header("content-type", "application/x-protobuf")
            .body(body);
        match &self.key {
            Some(key) => req.bearer_auth(key),
            None => req,
        }
    }

    /// The sorted `service_name` of every series `query` returns.
    async fn services(&self, query: &str) -> anyhow::Result<Vec<String>> {
        let url = reqwest::Url::parse_with_params(
            &format!("{}/prom/api/v1/query", self.url),
            [("query", query)],
        )?;
        let mut req = self.http.get(url);
        if let Some(key) = &self.key {
            req = req.bearer_auth(key);
        }
        let body: serde_json::Value = req.send().await?.error_for_status()?.json().await?;
        let mut services: Vec<String> = body["data"]["result"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("unexpected response: {body}"))?
            .iter()
            .map(|s| {
                s["metric"]["service_name"]
                    .as_str()
                    .unwrap_or("")
                    .to_string()
            })
            .collect();
        services.sort();
        Ok(services)
    }

    /// Ingest is asynchronous: poll until `query` returns a series.
    async fn wait_for(&self, query: &str) -> anyhow::Result<()> {
        for _ in 0..60 {
            if !self.services(query).await?.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        anyhow::bail!("`{query}` returned nothing after 30s")
    }
}

fn otlp_counter(name: &str, service: &str, now_ns: u64) -> Vec<u8> {
    let attr = |key: &str, value: &str| KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
        ..Default::default()
    };
    let point = NumberDataPoint {
        attributes: vec![attr("route", "/pay")],
        start_time_unix_nano: now_ns - 60_000_000_000,
        time_unix_nano: now_ns,
        value: Some(number_data_point::Value::AsDouble(42.0)),
        ..Default::default()
    };
    let metric = Metric {
        name: name.into(),
        data: Some(metric::Data::Sum(Sum {
            data_points: vec![point],
            aggregation_temporality: AggregationTemporality::Cumulative as i32,
            is_monotonic: true,
        })),
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![attr("service.name", service)],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn remote_write_counter(name: &str, job: &str, now_ms: i64) -> anyhow::Result<Vec<u8>> {
    let label = |name: &str, value: &str| Label {
        name: name.into(),
        value: value.into(),
    };
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                label("__name__", name),
                label("job", job),
                label("cluster", "kind-demo"),
            ],
            samples: vec![Sample {
                value: 7.0,
                timestamp: now_ms,
            }],
        }],
        metadata: Vec::new(),
    };
    Ok(snap::raw::Encoder::new().compress_vec(&request.encode_to_vec())?)
}

#[tokio::test]
#[ignore = "requires a running API: set RUSH_TEST_API_URL"]
async fn both_selector_forms_return_otlp_and_remote_write_series() -> anyhow::Result<()> {
    let api = Api {
        url: std::env::var("RUSH_TEST_API_URL")?
            .trim_end_matches('/')
            .to_string(),
        key: std::env::var("RUSH_TEST_API_KEY").ok(),
        http: reqwest::Client::new(),
    };
    let name = format!("rush_mixed_ingest_{}_total", uuid::Uuid::new_v4().simple());
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;

    api.post(
        "/v1/metrics",
        otlp_counter(&name, "payments", now.as_nanos() as u64),
    )
    .send()
    .await?
    .error_for_status()?;
    // A filtered query that finds only the OTLP series used to pin the bare name to
    // metrics_sum, hiding remote-write series for it.
    api.wait_for(&format!(r#"{name}{{service_name="payments"}}"#))
        .await?;

    api.post(
        "/prom/api/v1/write",
        remote_write_counter(&name, "checkout", now.as_millis() as i64)?,
    )
    .header("content-encoding", "snappy")
    .send()
    .await?
    .error_for_status()?;
    api.wait_for(&format!(r#"{{__name__="{name}", job="checkout"}}"#))
        .await?;

    for query in [name.clone(), format!(r#"{{__name__="{name}"}}"#)] {
        assert_eq!(
            api.services(&query).await?,
            ["checkout", "payments"],
            "{query}"
        );
    }
    assert_eq!(
        api.services(&format!(r#"{name}{{job="checkout"}}"#))
            .await?,
        ["checkout"]
    );
    Ok(())
}
