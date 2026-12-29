pub(crate) use super::telemetry_quality::SAMPLE_LIMIT as LIMIT;
use crate::{query_builder::escape_string_literal, timestamps::TimestampExt};
use time::OffsetDateTime;

pub(crate) const SOURCES: [&str; 7] = [
    "logs",
    "spans",
    "metrics_gauge",
    "metrics_sum",
    "metrics_histogram",
    "metrics_exp_histogram",
    "metrics_summary",
];

pub(crate) fn sample_sql(
    table: &str,
    tenant: &str,
    from: OffsetDateTime,
    to: OffsetDateTime,
) -> String {
    assert!(SOURCES.contains(&table));
    let (fields, time, order) = match table {
        "logs" => ("ServiceName AS service, '' AS metric, toUnixTimestamp64Milli(Timestamp) AS observed_at, toUInt8(if(SeverityNumber BETWEEN 1 AND 24, SeverityNumber, transform(upperUTF8(trimBoth(SeverityText)), ['TRACE','DEBUG','INFO','INFORMATION','NOTICE','WARN','WARNING','ERROR','ERR','FATAL','CRITICAL'], [1,5,9,9,9,13,13,17,17,21,21], 0))) AS severity, cityHash64(Body) AS body_hash, toUInt64(length(Body)) AS body_bytes, toUInt8(0) AS health, toUInt8(0) AS static_asset, toUInt8(0) AS short_internal, toUInt8(0) AS span_identity, toUInt64(0) AS record_hash, toUInt64(0) AS series_hash, CAST([], 'Array(String)') AS label_keys, CAST([], 'Array(UInt64)') AS label_hashes, toUInt8(0) AS labels_capped".to_string(), "Timestamp", ""),
        "spans" => {
            let method = "coalesce(nullIf(http_method, ''), JSONExtractString(attributes, 'http.request.method'))";
            let success = format!("http_status_code BETWEEN 200 AND 299 AND status NOT IN ('ERROR', 'STATUS_CODE_ERROR') AND {method} IN ('GET','HEAD')");
            let path = "lowerUTF8(splitByChar(char(63), http_path)[1])";
            let health = format!("{success} AND trimRight({path}, '/') IN ('/health','/healthz','/ready','/readyz','/live','/livez','/liveness','/readiness','/ping','/metrics')");
            let assets = format!("{success} AND match({path}, '[.](js|css|map|woff|woff2|ttf|ico|png|jpg|jpeg|gif|svg|webp|avif)$')");
            (format!("service_name AS service, '' AS metric, toUnixTimestamp64Milli(timestamp) AS observed_at, toUInt8(0) AS severity, toUInt64(0) AS body_hash, toUInt64(0) AS body_bytes, toUInt8({health}) AS health, toUInt8({assets}) AS static_asset, toUInt8(kind IN ('INTERNAL','SPAN_KIND_INTERNAL') AND notEmpty(parent_span_id) AND duration_ns > 0 AND duration_ns < 1000000 AND status NOT IN ('ERROR','STATUS_CODE_ERROR')) AS short_internal, toUInt8(notEmpty(trace_id) AND notEmpty(span_id)) AS span_identity, cityHash64(tuple(tenant_id,timestamp,trace_id,span_id,parent_span_id,service_name,span_name,kind,status,duration_ns,http_method,http_path,http_status_code,attributes,event_names,event_timestamps,event_attributes,link_trace_ids,link_span_ids,resource_attributes)) AS record_hash, toUInt64(0) AS series_hash, CAST([], 'Array(String)') AS label_keys, CAST([], 'Array(UInt64)') AS label_hashes, toUInt8(0) AS labels_capped"), "timestamp", " ORDER BY timestamp DESC")
        },
        _ => {
            let monotonic = if table == "metrics_sum" { "IsMonotonic" } else { "0" };
            let temporality = if matches!(table,"metrics_sum"|"metrics_histogram"|"metrics_exp_histogram") { "AggregationTemporality" } else { "0" };
            (format!("ServiceName AS service, MetricName AS metric, toUnixTimestamp64Milli(TimeUnix) AS observed_at, toUInt8(0) AS severity, toUInt64(0) AS body_hash, toUInt64(0) AS body_bytes, toUInt8(0) AS health, toUInt8(0) AS static_asset, toUInt8(0) AS short_internal, toUInt8(0) AS span_identity, toUInt64(0) AS record_hash, cityHash64(tuple(MetricName,MetricUnit,ScopeName,ScopeVersion,ScopeSchemaUrl,ResourceSchemaUrl,arraySort(mapKeys(ResourceAttributes)),arrayMap(k -> ResourceAttributes[k], arraySort(mapKeys(ResourceAttributes))),arraySort(mapKeys(ScopeAttributes)),arrayMap(k -> ScopeAttributes[k], arraySort(mapKeys(ScopeAttributes))),arraySort(mapKeys(Attributes)),arrayMap(k -> Attributes[k], arraySort(mapKeys(Attributes))),{temporality},{monotonic})) AS series_hash, arraySlice(mapKeys(Attributes),1,64) AS label_keys, arrayMap(v -> cityHash64(v), arraySlice(mapValues(Attributes),1,64)) AS label_hashes, toUInt8(length(Attributes) > 64) AS labels_capped"), "TimeUnix", " ORDER BY MetricName, ServiceName, TimeUnix")
        }
    };
    let tenant = escape_string_literal(tenant);
    let from = from.clickhouse_nanos();
    let to = to.clickhouse_nanos();
    format!(
        "SELECT {fields} FROM {table} PREWHERE tenant_id = '{tenant}' AND {time} >= toDateTime64('{from}',9,'UTC') AND {time} <= toDateTime64('{to}',9,'UTC'){order} LIMIT {}",
        LIMIT + 1
    )
}
