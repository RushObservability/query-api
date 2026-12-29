const MAX_OPTION_SPANS: usize = 10_000;
use crate::handlers::trace_sampling::{Rule, SETTLE_SECONDS, Window};
use crate::query_builder::{ERROR_SPAN, escape_string_literal};

const IS_ROOT: &str = "spans.parent_span_id IN ('', '0000000000000000')";
const IS_SERVER: &str = "kind IN ('SPAN_KIND_SERVER', 'SERVER')";
const HTTP_METHOD: &str = "substringUTF8(if(empty(http_method), JSONExtractString(attributes, 'http.request.method'), http_method), 1, 17)";
const ROUTE_TEMPLATE: &str = "substringUTF8(JSONExtractString(attributes, 'http.route'), 1, 161)";

pub(crate) fn options_sql(tenant: &str, window: Window, limit: usize) -> String {
    let tenant = escape_string_literal(tenant);
    let from = window.from.unix_timestamp();
    let to = window.to.unix_timestamp();
    // Aggregate combinations from the same stored span. Never suggest raw URLs.
    format!(
        "SELECT service, method, route, http_status, root, server
         FROM (
             SELECT substringUTF8(service_name, 1, 97) AS service, {HTTP_METHOD} AS method,
                    {ROUTE_TEMPLATE} AS route, http_status_code AS http_status,
                    toUInt8({IS_ROOT}) AS root, toUInt8({IS_SERVER}) AS server
             FROM spans
             PREWHERE tenant_id = '{tenant}'
              AND timestamp >= fromUnixTimestamp64Milli({from} * 1000, 'UTC')
              AND timestamp < fromUnixTimestamp64Milli({to} * 1000, 'UTC')
             ORDER BY timestamp DESC LIMIT {MAX_OPTION_SPANS}
         )
         GROUP BY service, method, route, http_status, root, server
         ORDER BY count() DESC, service, method, route, http_status, root, server LIMIT {limit}"
    )
}

pub(crate) fn discovery_sql(tenant: &str, window: Window, limit: usize) -> String {
    let tenant = escape_string_literal(tenant);
    let from = window.from.unix_timestamp();
    let to = window.to.unix_timestamp();
    format!(
        "SELECT if(length(spans.trace_id) = 32, spans.trace_id, '') AS trace_id,
                intDiv(toUnixTimestamp64Milli(timestamp), 60000) AS minute
         FROM spans
         PREWHERE tenant_id = '{tenant}'
          AND timestamp >= fromUnixTimestamp64Milli({from} * 1000, 'UTC')
          AND timestamp < fromUnixTimestamp64Milli({to} * 1000, 'UTC')
         ORDER BY timestamp DESC LIMIT {limit}"
    )
}

pub(crate) fn lookup_sql(
    tenant: &str,
    window: Window,
    ids: &[String],
    limit: usize,
    rules: &[Rule],
) -> String {
    let tenant = escape_string_literal(tenant);
    let from = window.from.unix_timestamp() - SETTLE_SECONDS;
    let to = window.to.unix_timestamp() + SETTLE_SECONDS;
    let ids = ids
        .iter()
        .map(|id| format!("'{}'", escape_string_literal(id)))
        .collect::<Vec<_>>()
        .join(",");
    let all_services = u8::from(rules.iter().any(|rule| rule.service.is_some()));
    let all_methods = u8::from(rules.iter().any(|rule| rule.method.is_some()));
    let all_routes = u8::from(rules.iter().any(|rule| rule.route.is_some()));
    // Use recorded route templates. http_path can contain raw URLs or IDs.
    format!(
        "SELECT trace_id, substring(spans.span_id, 1, 17) AS span_id,
                substring(spans.parent_span_id, 1, 17) AS parent_span_id,
                toUnixTimestamp64Nano(timestamp) AS start_ns, duration_ns, toUInt8({ERROR_SPAN}) AS error,
                toUInt8({IS_SERVER}) AS server, http_status_code AS http_status,
                if({IS_ROOT} OR {all_services}, substringUTF8(service_name, 1, 97), '') AS service,
                if({IS_ROOT} OR {all_methods}, {HTTP_METHOD}, '') AS method,
                if({IS_ROOT} OR {all_routes}, {ROUTE_TEMPLATE}, '') AS route
         FROM spans
         WHERE tenant_id = '{tenant}'
           AND timestamp >= fromUnixTimestamp64Milli({from} * 1000, 'UTC')
           AND timestamp < fromUnixTimestamp64Milli({to} * 1000, 'UTC')
           AND trace_id IN ({ids})
         LIMIT {limit} BY trace_id"
    )
}
