use super::{Release, comparison::*};
use crate::{
    AppState,
    query_builder::{ERROR_SPAN, escape_string_literal, json_attribute},
    service_tags::{REQUEST_SPAN, ServiceTag},
};
use anyhow::{Result, ensure};
use serde::Deserialize;

#[derive(clickhouse::Row, Deserialize)]
struct Row {
    version: String,
    route: String,
    region: String,
    after: u8,
    bucket: i64,
    requests: u64,
    errors: u64,
    p95_ms: f64,
    slow_trace: String,
    failures: Vec<(String, String)>,
}

fn environment() -> String {
    let keys = ["deployment.environment.name", "deployment.environment"];
    let values = ["resource_attributes", "attributes"]
        .iter()
        .flat_map(|col| {
            keys.iter()
                .map(move |key| format!("nullIf({}, '')", json_attribute(col, key)))
        })
        .collect::<Vec<_>>();
    format!("coalesce({}, '')", values.join(", "))
}

fn requests_sql() -> String {
    let version = ServiceTag::Version.expression();
    let region = ServiceTag::Region.expression();
    let endpoint = ServiceTag::Endpoint.expression();
    let method = json_attribute("attributes", "http.request.method");
    let environment = environment();
    format!(
        r#"WITH fromUnixTimestamp64Milli(?) AS pivot
        SELECT version, route, region, after_deploy,
            if(grouping(slot) = 1, toInt64(3), slot) AS bucket,
            count(), countIf(failed), quantileExact(0.95)(duration_ns) / 1000000.0,
            argMaxIf(example, duration_ns, notEmpty(example)),
            maxMapIf(map(signature, example), failed)
        FROM (
          SELECT {version} AS version,
              if(empty({endpoint}), '', trim(concat(coalesce(nullIf(http_method, ''), {method}), ' ', {endpoint}))) AS route,
              {region} AS region, toUInt8(timestamp >= pivot) AS after_deploy,
              intDiv(toUnixTimestamp64Milli(timestamp) - toUnixTimestamp64Milli(pivot)
                  + if(after_deploy, 0, {WINDOW}), {BUCKET_MS}) AS slot,
              duration_ns, {ERROR_SPAN} AS failed,
              if(empty(trace_id) OR trace_id = '00000000000000000000000000000000', '',
                  concat(trace_id, '/', span_id)) AS example,
              coalesce(nullIf(leftUTF8(JSONExtractString(attributes, 'error.type'), 100), ''),
                       nullIf(leftUTF8(JSONExtractString(attributes, 'exception.type'), 100), ''),
                       if(http_status_code >= 400, concat('HTTP ',toString(http_status_code)), 'Span error')) AS signature
          FROM spans
          PREWHERE tenant_id = ? AND service_name = ?
            AND timestamp >= fromUnixTimestamp64Milli(?) AND timestamp < fromUnixTimestamp64Milli(?)
          WHERE {REQUEST_SPAN} AND {environment} = ?
        )
        GROUP BY GROUPING SETS ((version, route, region, after_deploy, slot),
                                 (version, route, region, after_deploy))
        LIMIT 4001"#
    )
}

pub(super) async fn samples(
    state: &AppState,
    tenant: &str,
    release: &Release,
    report: &mut Report,
) -> Result<Samples> {
    let from = report.from_ms
        - if report.original_id.is_some() {
            0
        } else {
            WINDOW
        };
    let rows = crate::tenant_query(&state.ch, &requests_sql(), tenant)
        .bind(report.from_ms)
        .bind(tenant)
        .bind(&release.service_name)
        .bind(from)
        .bind(report.to_ms)
        .bind(&release.environment)
        .with_setting("timeout_overflow_mode", "throw")
        .fetch_all::<Row>()
        .await?;
    ensure!(rows.len() <= 4000, "too many release cohorts");
    let mut samples = Samples::new();
    for row in rows {
        let mapped = !row.version.is_empty() && !row.region.is_empty() && !row.route.is_empty();
        if row.bucket == 3 {
            report.observed += row.requests;
            if mapped {
                report.mapped += row.requests;
            }
        }
        if !mapped {
            continue;
        }
        ensure!(row.failures.len() <= 64, "too many distinct error types");
        let sample = samples
            .entry((row.version, row.route, row.region, row.after != 0))
            .or_default();
        let stats = Stats {
            requests: row.requests,
            errors: row.errors,
            p95_ms: row.p95_ms,
            slow_trace: row.slow_trace,
            failures: row.failures,
            http_count: None,
        };
        if row.bucket == 3 {
            sample.total = stats;
        } else {
            ensure!((0..3).contains(&row.bucket), "invalid observation interval");
            sample.buckets[row.bucket as usize] = stats;
        }
    }
    // A delta HTTP histogram supplies an independent denominator. Cumulative
    // counters, missing labels and plain traffic changes cannot establish coverage.
    #[derive(clickhouse::Row, Deserialize)]
    struct Coverage {
        version: String,
        route: String,
        region: String,
        after: u8,
        requests: u64,
    }
    let sql = r#"SELECT ResourceAttributes['service.version'] AS release_version,
        trim(concat(coalesce(nullIf(Attributes['http.request.method'], ''), Attributes['http.method']), ' ', Attributes['http.route'])) AS route_name,
        ResourceAttributes['cloud.region'] AS release_region, toUInt8(TimeUnix >= fromUnixTimestamp64Milli(?)) AS after_deploy, sum(Count)
        FROM metrics_histogram PREWHERE tenant_id = ? AND ServiceName = ?
          AND TimeUnix >= fromUnixTimestamp64Milli(?) AND TimeUnix < fromUnixTimestamp64Milli(?)
        WHERE MetricName = 'http.server.request.duration' AND AggregationTemporality = 1
          AND coalesce(nullIf(ResourceAttributes['deployment.environment.name'], ''), ResourceAttributes['deployment.environment']) = ?
        GROUP BY release_version, route_name, release_region, after_deploy LIMIT 1001"#;
    let coverage = crate::tenant_query(&state.ch, sql, tenant)
        .bind(report.from_ms)
        .bind(tenant)
        .bind(&release.service_name)
        .bind(from)
        .bind(report.to_ms)
        .bind(&release.environment)
        .with_setting("timeout_overflow_mode", "throw")
        .fetch_all::<Coverage>()
        .await?;
    ensure!(coverage.len() <= 1000, "too many coverage cohorts");
    for row in coverage {
        if row.requests > 0
            && let Some(sample) =
                samples.get_mut(&(row.version, row.route, row.region, row.after != 0))
        {
            sample.total.http_count = Some(row.requests);
        }
    }
    Ok(samples)
}

// Attribute a transition to the release only at the step it actually served.
// Keep the rest of the ordered trace in the same deployment environment.
pub(super) async fn transitions(
    state: &AppState,
    tenant: &str,
    release: &Release,
    report: &Report,
) -> Result<Vec<serde_json::Value>> {
    use super::super::funnels::{FunnelStep, progress_sql_scoped};
    let mut matches = Vec::new();
    let mut checks = 0;
    let env = escape_string_literal(&release.environment);
    let version = escape_string_literal(&report.version);
    let service = escape_string_literal(&release.service_name);
    let scoped = format!(
        "service_name = '{service}' AND {REQUEST_SPAN} AND {} = '{version}' AND notEmpty({}) AND notEmpty({})",
        ServiceTag::Version.expression(),
        ServiceTag::Region.expression(),
        ServiceTag::Endpoint.expression()
    );
    let scope = format!("{} = '{env}'", environment());
    for (id, name, json, _) in state.config_db.list_funnels(tenant).await? {
        let steps: Vec<FunnelStep> = serde_json::from_str(&json)?;
        for (i, step) in steps.iter().enumerate() {
            if step
                .service_name
                .as_deref()
                .is_some_and(|s| s != release.service_name)
            {
                continue;
            }
            // The actual HTTP path may contain a concrete ID where http.route has a parameter.
            // Let the ordered query match it instead of comparing route templates to paths.
            checks += 1;
            ensure!(checks <= 16, "too many funnel transitions to check");
            let sql = progress_sql_scoped(
                &steps,
                tenant,
                report.from_ms * 1_000_000,
                report.to_ms * 1_000_000 - 1,
                false,
                Some((i, &scoped, &scope)),
            );
            #[derive(clickhouse::Row, Deserialize)]
            struct Transition {
                entered: u64,
                advanced: u64,
                example: String,
            }
            let level = i + 1;
            let sql = format!(
                "SELECT countIf(reached >= {level}), countIf(reached > {level}), argMinIf(trace_id, reached, reached >= {level}) FROM ({sql})"
            );
            let row = crate::tenant_query(&state.ch, &sql, tenant)
                .with_setting("timeout_overflow_mode", "throw")
                .fetch_one::<Transition>()
                .await?;
            if row.entered == 0 {
                continue;
            }
            if let Some(next) = steps.get(i + 1) {
                matches.push(
                    serde_json::json!({"id":id,"name":name,"from":step.label,"to":next.label,
                    "entered":row.entered,"advanced":row.advanced,"example":row.example}),
                );
            }
            // Traces that never reached this service have no attributable version.
            if i > 0 {
                matches.push(
                    serde_json::json!({"id":id,"name":name,"from":steps[i-1].label,"to":step.label,
                    "entered":null,"advanced":row.entered,"example":row.example}),
                );
            }
        }
    }
    Ok(matches)
}
