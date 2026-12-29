pub(crate) fn catalog_sql(
    table: &str,
    field: &str,
    timestamp: &str,
    tenant: &str,
    from: &str,
    to: &str,
) -> String {
    format!(
        "SELECT DISTINCT {field} AS name FROM {table} PREWHERE tenant_id = '{}' AND {timestamp} >= parseDateTimeBestEffort('{}') AND {timestamp} <= parseDateTimeBestEffort('{}') WHERE name != '' AND length(name) <= 128 ORDER BY name LIMIT 100",
        crate::query_builder::escape_string_literal(tenant),
        crate::query_builder::sanitize_datetime(from),
        crate::query_builder::sanitize_datetime(to)
    )
}
