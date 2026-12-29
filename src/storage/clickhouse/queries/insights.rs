use crate::handlers::services::LOG_BODY_TEMPLATE;
use crate::timestamps::UTC_NANOS;
use time::OffsetDateTime;

const MIN_PATTERN_COUNT: u64 = 3;
const MAX_PATTERNS: u64 = 50;

pub(crate) fn log_patterns_sql(
    escaped_tenant: &str,
    from: OffsetDateTime,
    to: OffsetDateTime,
) -> String {
    // Formatted from parsed times, so safe to inline.
    let (from, to) = (
        from.format(UTC_NANOS).expect("valid timestamp format"),
        to.format(UTC_NANOS).expect("valid timestamp format"),
    );
    format!(
        "SELECT ServiceName AS service, SeverityText AS severity, \
            {LOG_BODY_TEMPLATE} AS template, \
            argMax(Body, Timestamp) AS example, \
            count() AS count, \
            toString(max(Timestamp)) AS last_seen \
         FROM logs \
         PREWHERE tenant_id = '{escaped_tenant}' \
            AND TimestampDate >= toDate(parseDateTime64BestEffort('{from}', 9)) \
            AND TimestampDate <= toDate(parseDateTime64BestEffort('{to}', 9)) \
            AND TimestampTime >= toDateTime(parseDateTime64BestEffort('{from}', 9)) \
            AND TimestampTime <= toDateTime(parseDateTime64BestEffort('{to}', 9)) \
            AND Timestamp >= parseDateTime64BestEffort('{from}', 9) \
            AND Timestamp <= parseDateTime64BestEffort('{to}', 9) \
         WHERE SeverityText IN ('ERROR', 'WARN', 'FATAL') \
         GROUP BY service, severity, template \
         HAVING count >= {MIN_PATTERN_COUNT} \
         ORDER BY count DESC \
         LIMIT {MAX_PATTERNS}"
    )
}
