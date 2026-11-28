use axum::{
    Extension, Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde::Deserialize;

use super::dd_common::{decode_body, validate_api_key};
use crate::AppState;
use crate::TenantContext;
use crate::ch_writer::{SpoolBatch, WriteError};
use crate::ingest_limits::{IngestError, IngestLimits, capped, capped_json};
use crate::models::ingest::{GaugeRow, SumRow};

/// Gauge rows, sum rows and the number of series they came from.
type SeriesRows = (Vec<GaugeRow>, Vec<SumRow>, usize);

// ═══ V1 Series payload ═══

// Series, points and tags are the entities counted by the limit; `capped`
// stops the decode at the first one past it.
#[derive(Debug, Deserialize)]
struct V1SeriesPayload {
    #[serde(deserialize_with = "capped")]
    series: Vec<V1Series>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct V1Series {
    metric: String,
    /// [[timestamp, value], ...]
    #[serde(deserialize_with = "capped")]
    points: Vec<Vec<f64>>,
    #[serde(default)]
    r#type: String,
    #[serde(default)]
    host: String,
    #[serde(default, deserialize_with = "capped")]
    tags: Vec<String>,
    #[serde(default)]
    interval: Option<i64>,
}

// ═══ V2 Series payload ═══

#[derive(Debug, Deserialize)]
struct V2SeriesPayload {
    #[serde(deserialize_with = "capped")]
    series: Vec<V2Series>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct V2Series {
    metric: String,
    #[serde(default)]
    r#type: Option<serde_json::Value>, // can be int (3) or string ("gauge")
    #[serde(deserialize_with = "capped")]
    points: Vec<V2Point>,
    #[serde(default)]
    resources: Vec<V2Resource>,
    #[serde(default, deserialize_with = "capped")]
    tags: Vec<String>,
    #[serde(default)]
    unit: String,
    #[serde(default)]
    interval: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct V2Point {
    timestamp: i64,
    value: f64,
}

#[derive(Debug, Deserialize)]
struct V2Resource {
    #[serde(default)]
    r#type: String,
    #[serde(default)]
    name: String,
}

// ═══ Service check payload ═══

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct ServiceCheck {
    check: String,
    #[serde(default)]
    host_name: String,
    #[serde(default)]
    status: i32,
    #[serde(default, deserialize_with = "deserialize_nullable_tags")]
    tags: Vec<String>,
    #[serde(default)]
    timestamp: Option<i64>,
    #[serde(default)]
    message: Option<String>,
}

fn deserialize_nullable_tags<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Vec<String>> = Option::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

/// Parse DD tags list into (service_name, attributes).
fn extract_tags(tags: &[String]) -> (String, Vec<(String, String)>) {
    let mut service_name = String::new();
    let mut attrs = Vec::new();
    for tag in tags {
        if let Some((k, v)) = tag.split_once(':') {
            match k {
                "service" => service_name = v.to_string(),
                _ => attrs.push((k.to_string(), v.to_string())),
            }
        } else {
            attrs.push((tag.clone(), String::new()));
        }
    }
    (service_name, attrs)
}

/// Determine which table to insert into based on DD metric type.
/// Returns "metrics_gauge" or "metrics_sum".
fn table_for_type(dd_type: &str) -> &'static str {
    match dd_type.to_lowercase().as_str() {
        "count" | "1" => "metrics_sum",
        "rate" | "2" => "metrics_sum",
        _ => "metrics_gauge", // gauge (3), unspecified (0), default
    }
}

fn build_template(
    service_name: String,
    metric_name: String,
    unit: String,
    attrs: Vec<(String, String)>,
    host: &str,
    tenant_id: &std::sync::Arc<str>,
) -> GaugeRow {
    let mut resource_attributes = Vec::new();
    if !host.is_empty() {
        resource_attributes.push(("host.name".to_string(), host.to_string()));
    }
    GaugeRow {
        tenant_id: tenant_id.clone(),
        resource_attributes: std::sync::Arc::new(resource_attributes),
        resource_schema_url: "".into(),
        scope_name: "datadog".into(),
        scope_version: "".into(),
        scope_attributes: std::sync::Arc::new(Vec::new()),
        scope_dropped_attr_count: 0,
        scope_schema_url: "".into(),
        service_name: service_name.as_str().into(),
        metric_name: metric_name.as_str().into(),
        metric_description: "".into(),
        metric_unit: unit.as_str().into(),
        attributes: attrs,
        start_time_unix: 0,
        time_unix: 0,
        value: 0.0,
        flags: 0,
        exemplars_filtered_attributes: Vec::new(),
        exemplars_time_unix: Vec::new(),
        exemplars_value: Vec::new(),
        exemplars_span_id: Vec::new(),
        exemplars_trace_id: Vec::new(),
    }
}

/// POST /datadog/api/v1/series — Datadog V1 metrics intake (JSON).
pub async fn ingest_v1(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let tenant_arc: std::sync::Arc<str> = tenant_id.as_str().into();
    validate_api_key(&headers)?;
    let (built, raw_len) = decode_body(&state.ingest_limits, &headers, body, move |limits, raw| {
        Ok((build_v1_rows(limits, &tenant_arc, &raw)?, raw.len()))
    })
    .await?;
    let (gauge_rows, sum_rows, series_count) = built;
    if series_count == 0 {
        return Ok((
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"status": "ok"})),
        ));
    }

    let total = gauge_rows.len() + sum_rows.len();
    let gauge_len = gauge_rows.len();
    let sum_len = sum_rows.len();

    // Write gauges and sums in parallel through the durable writer.
    let map_err = |e: WriteError| match e {
        WriteError::Backpressure => (
            StatusCode::TOO_MANY_REQUESTS,
            "ingest backpressure: clickhouse unavailable, spool full".to_string(),
        ),
        WriteError::Fatal(s) => crate::api_error::internal_legacy("dd_metrics.write", s),
    };
    let gauge_fut = async {
        if !gauge_rows.is_empty() {
            crate::handlers::ingest_gate::write_gated(
                &state,
                tenant_id,
                SpoolBatch::Gauge(gauge_rows),
            )
            .await
            .map_err(map_err)?;
        }
        Ok::<_, (StatusCode, String)>(())
    };
    let sum_fut = async {
        if !sum_rows.is_empty() {
            crate::handlers::ingest_gate::write_gated(&state, tenant_id, SpoolBatch::Sum(sum_rows))
                .await
                .map_err(map_err)?;
        }
        Ok::<_, (StatusCode, String)>(())
    };
    let (gauge_res, sum_res) = tokio::join!(gauge_fut, sum_fut);
    gauge_res?;
    sum_res?;

    // Record usage for per-tenant ingest metering
    state
        .usage_accumulator
        .record(tenant_id, "metrics", total as u64, raw_len as u64);

    tracing::debug!(
        signal = "metrics",
        tenant_id = %tenant_id,
        series_count = series_count,
        datapoints = total,
        gauge_count = gauge_len,
        sum_count = sum_len,
        source = "datadog",
        endpoint = "v1",
        "ingested metrics"
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({"status": "ok"})),
    ))
}

/// POST /datadog/api/v2/series — Datadog V2 metrics intake.
/// The DD agent sends either JSON or protobuf (default). We parse JSON and
/// gracefully accept protobuf payloads we can't yet decode.
pub async fn ingest_v2(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let tenant_arc: std::sync::Arc<str> = tenant_id.as_str().into();
    validate_api_key(&headers)?;
    let (built, raw_len) = decode_body(&state.ingest_limits, &headers, body, move |limits, raw| {
        Ok((build_v2_rows(limits, &tenant_arc, &raw)?, raw.len()))
    })
    .await?;
    let Some((gauge_rows, sum_rows, series_count)) = built else {
        tracing::debug!(
            signal = "metrics",
            endpoint = "v2",
            bytes = raw_len,
            content_type = headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("none"),
            "received non-JSON payload, accepting"
        );
        return Ok((
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"status": "ok"})),
        ));
    };
    if series_count == 0 {
        return Ok((
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"status": "ok"})),
        ));
    }

    let total = gauge_rows.len() + sum_rows.len();

    let map_err = |e: WriteError| match e {
        WriteError::Backpressure => (
            StatusCode::TOO_MANY_REQUESTS,
            "ingest backpressure: clickhouse unavailable, spool full".to_string(),
        ),
        WriteError::Fatal(s) => crate::api_error::internal_legacy("dd_metrics.write", s),
    };
    let gauge_fut = async {
        if !gauge_rows.is_empty() {
            crate::handlers::ingest_gate::write_gated(
                &state,
                tenant_id,
                SpoolBatch::Gauge(gauge_rows),
            )
            .await
            .map_err(map_err)?;
        }
        Ok::<_, (StatusCode, String)>(())
    };
    let sum_fut = async {
        if !sum_rows.is_empty() {
            crate::handlers::ingest_gate::write_gated(&state, tenant_id, SpoolBatch::Sum(sum_rows))
                .await
                .map_err(map_err)?;
        }
        Ok::<_, (StatusCode, String)>(())
    };
    let (gauge_res, sum_res) = tokio::join!(gauge_fut, sum_fut);
    gauge_res?;
    sum_res?;

    // Record usage for per-tenant ingest metering
    state
        .usage_accumulator
        .record(tenant_id, "metrics", total as u64, raw_len as u64);

    tracing::debug!(
        signal = "metrics",
        tenant_id = %tenant_id,
        series_count = series_count,
        datapoints = total,
        source = "datadog",
        endpoint = "v2",
        "ingested metrics"
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({"status": "ok"})),
    ))
}

/// POST /datadog/api/v1/check_run — Datadog service checks.
/// Maps check status to a gauge metric: dd.check.{check_name} = status.
pub async fn check_run(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant_id = &tenant.tenant_id;
    let tenant_arc: std::sync::Arc<str> = tenant_id.as_str().into();
    validate_api_key(&headers)?;
    let (rows, raw_len) = decode_body(&state.ingest_limits, &headers, body, move |limits, raw| {
        Ok((build_check_rows(limits, &tenant_arc, &raw)?, raw.len()))
    })
    .await?;
    if rows.is_empty() {
        return Ok(Json(serde_json::json!({"status": "ok"})));
    }
    let check_count = rows.len();

    crate::handlers::ingest_gate::write_gated(&state, tenant_id, SpoolBatch::Gauge(rows))
        .await
        .map_err(|e| match e {
            WriteError::Backpressure => (
                StatusCode::TOO_MANY_REQUESTS,
                "ingest backpressure: clickhouse unavailable, spool full".to_string(),
            ),
            WriteError::Fatal(s) => crate::api_error::internal_legacy("dd_metrics.write", s),
        })?;

    // Record usage for per-tenant ingest metering
    state
        .usage_accumulator
        .record(tenant_id, "metrics", check_count as u64, raw_len as u64);

    tracing::debug!(
        signal = "metrics",
        tenant_id = %tenant_id,
        count = check_count,
        source = "datadog",
        endpoint = "check_run",
        "ingested service checks"
    );

    Ok(Json(serde_json::json!({"status": "ok"})))
}

/// Parse a Datadog V1 series payload and build its rows. Runs on the blocking pool.
fn build_v1_rows(
    limits: &IngestLimits,
    tenant_arc: &std::sync::Arc<str>,
    raw: &[u8],
) -> Result<SeriesRows, IngestError> {
    let payload: V1SeriesPayload = limits
        .decode_capped("datadog", || serde_json::from_slice(raw))?
        .map_err(|_| limits.malformed("datadog", "invalid Datadog metrics payload"))?;

    if payload.series.is_empty() {
        return Ok((Vec::new(), Vec::new(), 0));
    }
    limits.check_count("datadog", payload.series.len(), limits.max_series)?;
    let entity_count = payload
        .series
        .iter()
        .try_fold(payload.series.len(), |count, series| {
            count
                .checked_add(series.points.len())
                .and_then(|count| count.checked_add(series.tags.len()))
        })
        .ok_or_else(|| limits.check_entities("datadog", usize::MAX).unwrap_err())?;
    limits.check_entities("datadog", entity_count)?;

    // Group by target table
    let mut gauge_rows: Vec<GaugeRow> = Vec::new();
    let mut sum_rows: Vec<SumRow> = Vec::new();
    let mut fan_out = 0usize;

    for series in &payload.series {
        let (svc, attrs) = extract_tags(&series.tags);
        limits.check_labels("datadog", &attrs)?;
        limits.check_label("datadog", "service", &svc)?;
        // The tags are copied into every point's row.
        limits.check_fan_out(
            "datadog",
            &mut fan_out,
            crate::ingest_limits::attr_bytes(&attrs),
            series.points.len(),
        )?;
        let is_sum = table_for_type(&series.r#type) == "metrics_sum";
        let template = build_template(
            svc,
            series.metric.clone(),
            String::new(),
            attrs,
            &series.host,
            &tenant_arc,
        );

        // Clone template once per series; only time_unix/value (scalars) change per point.
        let mut row = template.clone();
        let is_count = series.r#type.to_lowercase() == "count";
        for point in &series.points {
            if point.len() < 2 {
                continue;
            }
            row.time_unix = (point[0] as i64) * 1_000_000_000; // seconds → ns
            row.value = point[1];

            if is_sum {
                sum_rows.push(SumRow::from_gauge(&row, is_count));
            } else {
                gauge_rows.push(row.clone());
            }
        }
    }

    Ok((gauge_rows, sum_rows, payload.series.len()))
}

/// Parse a Datadog V2 series payload and build its rows. Runs on the blocking
/// pool. `None` means the body is not JSON (the agent's protobuf default).
fn build_v2_rows(
    limits: &IngestLimits,
    tenant_arc: &std::sync::Arc<str>,
    raw: &[u8],
) -> Result<Option<SeriesRows>, IngestError> {
    // DD agent v7 sends protobuf by default for v2/series.
    // Try JSON first; if it fails, accept gracefully (protobuf support TODO).
    let payload: V2SeriesPayload =
        match limits.decode_capped("datadog", || serde_json::from_slice(raw))? {
            Ok(p) => p,
            Err(_) => return Ok(None),
        };

    if payload.series.is_empty() {
        return Ok(Some((Vec::new(), Vec::new(), 0)));
    }
    limits.check_count("datadog", payload.series.len(), limits.max_series)?;
    let entity_count = payload
        .series
        .iter()
        .try_fold(payload.series.len(), |count, series| {
            count
                .checked_add(series.points.len())
                .and_then(|count| count.checked_add(series.tags.len()))
        })
        .ok_or_else(|| limits.check_entities("datadog", usize::MAX).unwrap_err())?;
    limits.check_entities("datadog", entity_count)?;

    let mut gauge_rows: Vec<GaugeRow> = Vec::new();
    let mut sum_rows: Vec<SumRow> = Vec::new();
    let mut fan_out = 0usize;

    for series in &payload.series {
        let (svc, attrs) = extract_tags(&series.tags);
        limits.check_labels("datadog", &attrs)?;
        limits.check_label("datadog", "service", &svc)?;
        // The tags are copied into every point's row.
        limits.check_fan_out(
            "datadog",
            &mut fan_out,
            crate::ingest_limits::attr_bytes(&attrs),
            series.points.len(),
        )?;
        let host = series
            .resources
            .iter()
            .find(|r| r.r#type == "host")
            .map(|r| r.name.as_str())
            .unwrap_or("");

        // Determine type from the type field (can be int or string)
        let dd_type = match &series.r#type {
            Some(serde_json::Value::Number(n)) => match n.as_i64().unwrap_or(0) {
                1 => "count",
                2 => "rate",
                3 => "gauge",
                _ => "gauge",
            },
            Some(serde_json::Value::String(s)) => s.as_str(),
            _ => "gauge",
        };
        let is_sum = table_for_type(dd_type) == "metrics_sum";

        let template = build_template(
            svc,
            series.metric.clone(),
            series.unit.clone(),
            attrs,
            host,
            &tenant_arc,
        );

        // Clone template once per series; only time_unix/value (scalars) change per point.
        let mut row = template.clone();
        let is_count = dd_type == "count";
        for point in &series.points {
            row.time_unix = point.timestamp * 1_000_000_000; // seconds → ns
            row.value = point.value;

            if is_sum {
                sum_rows.push(SumRow::from_gauge(&row, is_count));
            } else {
                gauge_rows.push(row.clone());
            }
        }
    }

    Ok(Some((gauge_rows, sum_rows, payload.series.len())))
}

/// Parse a Datadog service-check payload and build its rows. Runs on the
/// blocking pool. Unparseable payloads are ignored, as the agent expects.
fn build_check_rows(
    limits: &IngestLimits,
    tenant_arc: &std::sync::Arc<str>,
    raw: &[u8],
) -> Result<Vec<GaugeRow>, IngestError> {
    // Agent may send null or non-array — handle gracefully
    let checks: Vec<ServiceCheck> = match limits.decode_capped("datadog", || capped_json(raw))? {
        Ok(c) => c,
        Err(_) => {
            // Try to parse as single check, or return empty
            match serde_json::from_slice::<ServiceCheck>(raw) {
                Ok(c) => vec![c],
                Err(_) => {
                    tracing::debug!(
                        signal = "metrics",
                        endpoint = "check_run",
                        "ignoring unparseable payload"
                    );
                    return Ok(Vec::new());
                }
            }
        }
    };

    if checks.is_empty() {
        return Ok(Vec::new());
    }
    limits.check_entities("datadog", checks.len())?;

    let now_s = time::OffsetDateTime::now_utc().unix_timestamp();

    checks
        .iter()
        .map(|check| {
            let (svc, attrs) = extract_tags(&check.tags);
            limits.check_labels("datadog", &attrs)?;
            limits.check_label("datadog", "service", &svc)?;
            let ts = check.timestamp.unwrap_or(now_s) * 1_000_000_000;
            let mut row = build_template(
                svc,
                format!("dd.check.{}", check.check),
                String::new(),
                attrs,
                &check.host_name,
                tenant_arc,
            );
            row.time_unix = ts;
            row.value = check.status as f64;
            Ok(row)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> crate::ingest_limits::IngestLimits {
        crate::ingest_limits::IngestLimits::for_test(std::sync::Arc::new(
            crate::self_metrics::SelfMetrics::new(),
        ))
    }

    #[test]
    fn shared_tags_copied_into_every_point_and_label_limits_are_bounded() {
        let limits = limits();
        let tenant: std::sync::Arc<str> = "t".into();
        let body = |tag: &str| {
            let points = vec!["[1764000000,1]"; 50].join(",");
            format!(r#"{{"series":[{{"metric":"m","points":[{points}],"tags":["k:{tag}"]}}]}}"#)
        };
        // 100 bytes x 50 points exceeds the 4096-byte test limit.
        let long = body(&"a".repeat(100));
        assert_eq!(
            build_v1_rows(&limits, &tenant, long.as_bytes())
                .unwrap_err()
                .0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        let v2 = long.replace("[1764000000,1]", r#"{"timestamp":1764000000,"value":1}"#);
        assert_eq!(
            build_v2_rows(&limits, &tenant, v2.as_bytes())
                .unwrap_err()
                .0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        // Label limits match remote write: 33-byte name, 65-byte value, 9 labels.
        for tags in [
            format!(r#"["{}:v"]"#, "n".repeat(33)),
            format!(r#"["k:{}"]"#, "v".repeat(65)),
            format!(r#"["service:{}"]"#, "v".repeat(65)),
            serde_json::to_string(&(0..9).map(|i| format!("k{i}:v")).collect::<Vec<_>>()).unwrap(),
        ] {
            let series = format!(r#"{{"series":[{{"metric":"m","points":[],"tags":{tags}}}]}}"#);
            assert_eq!(
                build_v1_rows(&limits, &tenant, series.as_bytes())
                    .unwrap_err()
                    .0,
                StatusCode::PAYLOAD_TOO_LARGE,
                "{tags}"
            );
            let check = format!(r#"[{{"check":"c","tags":{tags}}}]"#);
            assert_eq!(
                build_check_rows(&limits, &tenant, check.as_bytes())
                    .unwrap_err()
                    .0,
                StatusCode::PAYLOAD_TOO_LARGE,
                "{tags}"
            );
        }

        let short = body("v");
        assert_eq!(
            build_v1_rows(&limits, &tenant, short.as_bytes())
                .unwrap()
                .0
                .len(),
            50
        );
    }
}
