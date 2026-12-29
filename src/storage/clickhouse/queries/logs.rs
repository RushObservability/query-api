use crate::timestamps::{TimestampExt, parse_rfc3339};
use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};

use crate::AppState;
use crate::TenantContext;
use crate::models::log::{LogListRecord, LogRecord};
use crate::models::query::{CountBucket, CountQueryRequest, Filter, FilterOp, TimeRange};
use crate::query_builder::{QueryClauses, build_log_search_sql, format_value, query_time_bounds};

/// HTTP response status for a log row. Logs have no status column (spans keep it
/// in `http_status_code`); OpenTelemetry HTTP semantic conventions put it in a log
/// attribute: `http.response.status_code` (current) or `http.status_code` (legacy).
/// A plain `status_code` attribute is the last fallback so queries that relied on
/// the old unqualified-key lookup keep matching. The result is a String; numeric
/// comparisons go through `toFloat64OrNull` in [`log_filter_condition`].
const LOG_HTTP_STATUS_EXPR: &str = "multiIf(\
    LogAttributes['http.response.status_code'] != '', LogAttributes['http.response.status_code'], \
    LogAttributes['http.status_code'] != '', LogAttributes['http.status_code'], \
    LogAttributes['status_code'])";

/// Span-table columns that have no log counterpart. Without this check they fell
/// through to an attribute lookup and, with the numeric values the span UI sends
/// (e.g. `duration_ns >= 500000000`), produced a ClickHouse type error → HTTP 500.
/// A log attribute with one of these names is still reachable as `log.<name>`.
const SPAN_ONLY_FIELDS: &[&str] = &["duration_ns", "span_name", "span_kind", "parent_span_id"];

/// Reject span-only structured fields with a 400 instead of building SQL for them.
fn validate_log_filter_field(field: &str) -> Result<(), (StatusCode, String)> {
    if SPAN_ONLY_FIELDS.contains(&field) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "'{field}' is a span field and does not exist on logs; \
                 query it in traces mode, or use 'log.{field}' for a log attribute"
            ),
        ));
    }
    Ok(())
}

/// Resolve a log field name to a ClickHouse column expression.
/// Uses materialized columns for common resource attributes (avoids Map lookups).
pub(crate) fn resolve_log_field(field: &str) -> String {
    match field {
        // Span-style status names (the natural-language parser and span facets
        // emit these) resolve to the OTel HTTP status log attribute.
        "status_code" | "http_status_code" | "http.status_code" | "http.response.status_code" => {
            LOG_HTTP_STATUS_EXPR.to_string()
        }
        "time" | "timestamp" | "Timestamp" => "Timestamp".to_string(),
        "service_name" | "ServiceName" => "ServiceName".to_string(),
        // `level` is the cross-signal name the Explore search bar and the
        // natural-language parser emit; for logs it means the severity column.
        "level" | "severity" | "severity_text" | "SeverityText" => "SeverityText".to_string(),
        "severity_number" | "SeverityNumber" => "SeverityNumber".to_string(),
        "body" | "Body" => "Body".to_string(),
        "trace_id" | "TraceId" => "TraceId".to_string(),
        "span_id" | "SpanId" => "SpanId".to_string(),
        "scope_name" | "ScopeName" => "ScopeName".to_string(),
        _ => {
            if let Some(attr) = field.strip_prefix("resource.") {
                // Use materialized columns for common k8s/deployment attributes
                match attr {
                    "k8s.namespace.name" => "mat_k8s_namespace".to_string(),
                    "k8s.pod.name" => "mat_k8s_pod".to_string(),
                    "k8s.container.name" => "mat_k8s_container".to_string(),
                    "k8s.deployment.name" => "mat_k8s_deployment".to_string(),
                    "deployment.environment" | "deployment.environment.name" => {
                        // Existing parts may predate the canonical OTel semantic-convention
                        // key. Keep those rows queryable without forcing a full-table rewrite.
                        "if(notEmpty(mat_environment), mat_environment, ResourceAttributes['deployment.environment.name'])".to_string()
                    }
                    _ => format!(
                        "ResourceAttributes['{}']",
                        crate::query_builder::escape_string_literal(attr)
                    ),
                }
            } else if let Some(attr) = field.strip_prefix("log.") {
                format!(
                    "LogAttributes['{}']",
                    crate::query_builder::escape_string_literal(attr)
                )
            } else if let Some(path) = field.strip_prefix("body.") {
                format!(
                    "JSON_VALUE(Body, '{}')",
                    crate::query_builder::escape_string_literal(&format!("$.{path}"))
                )
            } else {
                // Unqualified key: check both LogAttributes and ResourceAttributes
                let escaped = crate::query_builder::escape_string_literal(&field);
                format!(
                    "if(LogAttributes['{escaped}'] != '', LogAttributes['{escaped}'], ResourceAttributes['{escaped}'])"
                )
            }
        }
    }
}

/// Build PREWHERE-optimized query clauses for logs.
/// tenant_id + time range go into PREWHERE (evaluated at granule level before decompression);
/// column filters and full-text search go into WHERE.
pub(crate) fn build_log_where(
    filters: &[Filter],
    from: &str,
    to: &str,
    search: Option<&str>,
    tenant_id: &str,
) -> Result<QueryClauses, (StatusCode, String)> {
    let escaped_tenant = crate::query_builder::escape_string_literal(&tenant_id);
    let (from, to) = query_time_bounds(filters, from, to);
    // Bound the partition column `TimestampDate` (PARTITION BY TimestampDate) in addition
    // to the precise `Timestamp` filter: a predicate on raw `Timestamp` alone does not
    // reliably drive partition pruning, so add the date range to prune partitions first.
    // `Timestamp` is not in the primary key either; `TimestampTime` (whole seconds,
    // `toDateTime(Timestamp)`) is, so bounding it keeps granule reads inside the window
    // instead of the whole UTC day. Flooring both sides keeps the bound exact.
    let time_tenant = format!(
        "tenant_id = '{escaped_tenant}' \
         AND TimestampDate >= toDate({from}) \
         AND TimestampDate <= toDate({to}) \
         AND TimestampTime >= toDateTime({from}) \
         AND TimestampTime <= toDateTime({to}) \
         AND Timestamp >= {from} \
         AND Timestamp <= {to}"
    );

    let mut conditions = Vec::new();
    let mut has_search = false;

    for filter in filters {
        if filter.field == crate::models::monitor::MONITOR_SCOPE_FIELD {
            let scope =
                crate::monitor_engine::alert_scope_condition(filter, true).map_err(|_| {
                    (
                        StatusCode::BAD_REQUEST,
                        "invalid log alert scope".to_string(),
                    )
                })?;
            conditions.push(scope);
            has_search = true;
            continue;
        }
        validate_log_filter_field(&filter.field)?;
        let field = resolve_log_field(&filter.field);
        // `?` in field names/values is encoded by `escape_string_literal`, so the
        // predicate never carries a bare `clickhouse` crate bind placeholder.
        conditions.push(log_filter_condition(&field, filter));
    }

    if let Some(term) = search {
        if let Some(sql) = build_log_search_sql(term) {
            conditions.push(sql);
            has_search = true;
        }
    }

    // A free-text term compiles to a native token predicate, a wildcard substring
    // predicate, or a TraceId/SpanId match. Body predicates rely on the text/search
    // indexes. An *explicit* PREWHERE on tenant/time defeats those indexes: ClickHouse
    // reads the entire index (tens of GiB) instead of using it to skip granules,
    // turning a ~150 ms query into multi-second / tens-of-GiB scans. Emitting a
    // single WHERE lets `optimize_move_to_prewhere` re-derive the prewhere while
    // keeping the skip index effective. With no search term there's no Body index
    // in play, so the explicit PREWHERE (efficient granule skipping) is kept.
    if has_search {
        let mut all = Vec::with_capacity(conditions.len() + 1);
        all.push(time_tenant);
        all.extend(conditions);
        Ok(QueryClauses {
            prewhere: String::new(),
            where_clause: all.join(" AND "),
        })
    } else {
        Ok(QueryClauses {
            prewhere: time_tenant,
            where_clause: conditions.join(" AND "),
        })
    }
}

/// Build one log filter predicate for an already-resolved column expression.
///
/// Every log field except `Timestamp` and `SeverityNumber` is String-typed (native
/// string columns, `LogAttributes[...]`/`ResourceAttributes[...]` map lookups,
/// `JSON_VALUE`). ClickHouse has no common type for String and a number, so a
/// numeric value such as `status_code >= 500` — which the Explore UI sends for any
/// numeric-looking input — failed with NO_COMMON_TYPE and surfaced as HTTP 500.
/// For String expressions, range operators compare numerically through
/// `toFloat64OrNull` (non-numeric/missing values never match), and every other
/// operator compares the value's text form.
fn log_filter_condition(field: &str, filter: &Filter) -> String {
    let string_typed = !matches!(field, "Timestamp" | "SeverityNumber");
    let range_op = match filter.op {
        FilterOp::Gt => Some(">"),
        FilterOp::Gte => Some(">="),
        FilterOp::Lt => Some("<"),
        FilterOp::Lte => Some("<="),
        _ => None,
    };
    if let (true, Some(op), Some(number)) = (string_typed, range_op, numeric_value(&filter.value)) {
        return format!("toFloat64OrNull({field}) {op} {number}");
    }

    let text_filter;
    let filter = if string_typed {
        text_filter = Filter {
            value: text_value(&filter.value),
            ..filter.clone()
        };
        &text_filter
    } else {
        filter
    };
    if let Some(condition) = crate::query_builder::log_severity_condition(field, filter) {
        return condition;
    }
    match &filter.op {
        FilterOp::Eq => format!("{field} = {}", format_value(&filter.value)),
        FilterOp::Ne => format!("{field} != {}", format_value(&filter.value)),
        FilterOp::Gt => format!("{field} > {}", format_value(&filter.value)),
        FilterOp::Gte => format!("{field} >= {}", format_value(&filter.value)),
        FilterOp::Lt => format!("{field} < {}", format_value(&filter.value)),
        FilterOp::Lte => format!("{field} <= {}", format_value(&filter.value)),
        FilterOp::Like => format!("{field} LIKE {}", format_value(&filter.value)),
        FilterOp::NotLike => format!("{field} NOT LIKE {}", format_value(&filter.value)),
        FilterOp::In => format!(
            "{field} IN {}",
            crate::query_builder::format_array_value(&filter.value)
        ),
        FilterOp::NotIn => format!(
            "{field} NOT IN {}",
            crate::query_builder::format_array_value(&filter.value)
        ),
    }
}

/// A finite number from a JSON number or a numeric-looking string, rendered as a
/// SQL numeric literal (Rust's float formatting emits only digits, `.` and `-`).
fn numeric_value(value: &serde_json::Value) -> Option<String> {
    let number = match value {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    number.is_finite().then(|| number.to_string())
}

/// Text form of a scalar (or array of scalars) for comparison against a String
/// column: attribute maps store numbers and booleans as their text.
fn text_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Number(n) => serde_json::Value::String(n.to_string()),
        serde_json::Value::Bool(b) => serde_json::Value::String(b.to_string()),
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(text_value).collect())
        }
        other => other.clone(),
    }
}

/// Log query request.
#[derive(Debug, serde::Deserialize)]
pub struct LogQueryRequest {
    pub time_range: TimeRange,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default = "default_limit")]
    pub limit: u64,
    #[serde(default)]
    pub offset: u64,
    /// Authenticated keyset cursor returned by the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub search: Option<String>,
    /// Omit large attribute maps and return lazy-detail locators.
    #[serde(default)]
    pub slim: bool,
    #[serde(default)]
    pub display_fields: Vec<String>,
}

fn default_limit() -> u64 {
    100
}

pub(crate) const LOG_LIST_BASE_COLS: &str = "Timestamp, TraceId, SpanId, SeverityText, \
    SeverityNumber, ServiceName, Body, toString(toUnixTimestamp64Nano(Timestamp)) AS TimestampNs, \
    toString(_block_number) AS BlockNumber, toString(_block_offset) AS BlockOffset, \
    toString(cityHash64(Body)) AS BodyHash, hex(SHA256(Body)) AS CursorHash";

pub(crate) fn log_list_select(fields: &[String]) -> Result<String, (StatusCode, String)> {
    crate::handlers::log_views::validate_fields(fields)?;
    let values = fields
        .iter()
        .map(|field| {
            format!(
                "'{}', toString({})",
                crate::query_builder::escape_string_literal(field),
                resolve_log_field(field)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "{LOG_LIST_BASE_COLS}, CAST(map({values}), 'Map(String, String)') AS DisplayValues"
    ))
}

const LOG_DETAIL_SELECT_COLS: &str = "Timestamp, TraceId, SpanId, SeverityText, \
    SeverityNumber, ServiceName, Body, ResourceAttributes, ScopeName, LogAttributes";

#[derive(serde::Serialize)]
#[serde(untagged)]
enum LogQueryRows {
    Full(Vec<LogRecord>),
    Slim(Vec<LogListRecord>),
}

impl LogQueryRows {
    fn len(&self) -> usize {
        match self {
            Self::Full(rows) => rows.len(),
            Self::Slim(rows) => rows.len(),
        }
    }

    fn truncate(&mut self, len: usize) {
        match self {
            Self::Full(rows) => rows.truncate(len),
            Self::Slim(rows) => rows.truncate(len),
        }
    }

    fn last_position(&self) -> Option<crate::pagination::CursorPosition> {
        use sha2::{Digest, Sha256};
        match self {
            Self::Full(rows) => rows.last().map(|row| crate::pagination::CursorPosition {
                timestamp_ns: row.timestamp,
                tie: vec![
                    row.service_name.clone(),
                    row.trace_id.clone(),
                    row.span_id.clone(),
                    hex::encode_upper(Sha256::digest(row.body.as_bytes())),
                ],
            }),
            Self::Slim(rows) => rows.last().map(|row| crate::pagination::CursorPosition {
                timestamp_ns: row.timestamp,
                tie: vec![
                    row.service_name.clone(),
                    row.trace_id.clone(),
                    row.span_id.clone(),
                    row.cursor_hash.clone(),
                ],
            }),
        }
    }
}

/// Row order for the logs table. The leading primary-key columns (functions of
/// `Timestamp`, so the order is unchanged) let ClickHouse read in key order and
/// stop after the LIMIT instead of reading and hashing every row in the window.
pub(crate) const LOG_ORDER: &str = "TimestampDate DESC, TimestampTime DESC, Timestamp DESC, \
    ServiceName DESC, TraceId DESC, SpanId DESC, hex(SHA256(Body)) DESC";
/// The same order over selected rows, for queries over a subquery.
const LOG_ROW_ORDER: &str =
    "Timestamp DESC, ServiceName DESC, TraceId DESC, SpanId DESC, hex(SHA256(Body)) DESC";

fn invalid_cursor() -> (StatusCode, String) {
    (
        StatusCode::BAD_REQUEST,
        "invalid or expired pagination cursor".to_string(),
    )
}

fn log_before_predicate(
    position: &crate::pagination::CursorPosition,
) -> Result<String, (StatusCode, String)> {
    let [service, trace_id, span_id, body_hash] = position.tie.as_slice() else {
        return Err(invalid_cursor());
    };
    if body_hash.len() != 64
        || !body_hash
            .chars()
            .all(|character| character.is_ascii_hexdigit())
    {
        return Err(invalid_cursor());
    }
    let service = crate::query_builder::escape_string_literal(service);
    let trace_id = crate::query_builder::escape_string_literal(trace_id);
    let span_id = crate::query_builder::escape_string_literal(span_id);
    // The key-column bound skips the granules of earlier pages.
    Ok(format!(
        "TimestampTime <= toDateTime({}) AND \
         (Timestamp, ServiceName, TraceId, SpanId, hex(SHA256(Body))) < \
         (fromUnixTimestamp64Nano({}), '{}', '{}', '{}', '{}')",
        position.timestamp_ns.div_euclid(1_000_000_000),
        position.timestamp_ns,
        service,
        trace_id,
        span_id,
        body_hash,
    ))
}

async fn fetch_log_rows(
    state: &AppState,
    sql: &str,
    tenant_id: &str,
    slim: bool,
) -> Result<LogQueryRows, clickhouse::error::Error> {
    if slim {
        crate::tenant_query(&state.ch, sql, tenant_id)
            .fetch_all::<LogListRecord>()
            .await
            .map(LogQueryRows::Slim)
    } else {
        crate::tenant_query(&state.ch, sql, tenant_id)
            .fetch_all::<LogRecord>()
            .await
            .map(LogQueryRows::Full)
    }
}

/// Query logs from logs.
pub async fn query_logs(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<LogQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    let start = std::time::Instant::now();
    let tenant_id = &tenant.tenant_id;

    if let Some(ref s) = req.search {
        if s.len() > 512 {
            return Err((
                StatusCode::BAD_REQUEST,
                "search query too long (max 512 chars)".into(),
            ));
        }
    }
    let offset = req.offset.min(10_000);
    let limit = req.limit.clamp(1, 1000);
    let fetch_limit = limit + 1;
    let select_cols = if req.slim {
        log_list_select(&req.display_fields)?
    } else {
        LOG_DETAIL_SELECT_COLS.to_string()
    };

    // Fast path: try a narrow recent window first. The base table's time-first
    // primary key makes ordinary browsing cheap, while Body search predicates
    // can still require work across the requested range. One hour usually fills
    // the first page without paying for the full range.
    let clauses = build_log_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        req.search.as_deref(),
        tenant_id,
    )?;

    let scope = crate::pagination::query_scope(
        tenant_id,
        "logs",
        if req.slim { "slim" } else { "wide" },
        &req.time_range,
        &req.filters,
        req.search.as_deref(),
    );
    let position = req
        .cursor
        .as_deref()
        .map(|token| crate::pagination::decode(&state.config_db, token, "logs", &scope))
        .transpose()
        .map_err(|_| invalid_cursor())?;

    let (mut rows, mut has_more) = if position.is_none() && offset == 0 {
        // Progressive fast path (applies to browse AND free-text search): try a narrow
        // recent window first and ONLY scan the full range when the narrow one doesn't
        // fill the page.
        //
        // Browsing (no search term) already terminates early over wide ranges via
        // read-in-order on the time-first primary key. A free-text term compiles to a
        // Body search predicate that defeats that early-termination, so a wide search
        // would otherwise scan the entire range (measured ~31s over 48h on a hot,
        // high-volume service). Starting with the last hour returns the newest matches
        // in well under a second in the common "what's happening now" case; the search
        // term is included in the narrow query so it benefits too (previously the narrow
        // probe ran only for browse and passed `None`). When the narrow window doesn't
        // fill the page we fall through to the full requested range, so results are
        // never missed — the miss case just pays one cheap probe before the full scan.
        let narrow_to = &req.time_range.to;
        let to_dt = parse_rfc3339(narrow_to)
            .or_else(|_| parse_rfc3339(&format!("{narrow_to}Z")))
            .unwrap_or_else(|_| time::OffsetDateTime::now_utc());
        let from_dt = parse_rfc3339(&req.time_range.from)
            .or_else(|_| parse_rfc3339(&format!("{}Z", req.time_range.from)))
            .ok();
        // Only probe when the requested range is wider than the probe window — for an
        // already-narrow range (e.g. a 5-minute zoom) the probe == full range, so skip
        // straight to the single query and avoid a redundant round-trip.
        let probe_from_dt = to_dt - time::Duration::hours(1);
        let worth_probing = from_dt.map(|f| f < probe_from_dt).unwrap_or(true);

        let narrow_rows = if worth_probing {
            let narrow_from = probe_from_dt.to_rfc3339();
            let narrow_clauses = build_log_where(
                &req.filters,
                &narrow_from,
                narrow_to,
                req.search.as_deref(),
                tenant_id,
            )?;
            let narrow_sql = format!(
                "SELECT {select_cols} FROM logs {} \
                 ORDER BY {LOG_ORDER} LIMIT {fetch_limit}",
                narrow_clauses.to_sql(),
            );
            fetch_log_rows(&state, &narrow_sql, tenant_id, req.slim)
                .await
                .map_err(|e| {
                    tracing::error!(error = %e, signal = "logs", handler = "query_logs", "narrow query failed");
                    state.self_metrics.record_query_and_search("explore_logs", "logs", req.search.as_ref().map(|s| s.chars().count()), 0, start.elapsed().as_millis() as u64, false);
                    (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
                })?
        } else {
            if req.slim {
                LogQueryRows::Slim(Vec::new())
            } else {
                LogQueryRows::Full(Vec::new())
            }
        };

        if worth_probing && (narrow_rows.len() as u64) >= limit {
            // Even exactly `limit` recent rows imply older rows may exist in the
            // requested window, so retain a continuation cursor.
            (narrow_rows, true)
        } else {
            // Narrow window didn't fill the page (or the range was already narrow):
            // scan the full requested range.
            let full_sql = format!(
                "SELECT {select_cols} FROM logs {} \
                 ORDER BY {LOG_ORDER} LIMIT {fetch_limit}",
                clauses.to_sql(),
            );
            let rows = fetch_log_rows(&state, &full_sql, tenant_id, req.slim)
                .await
                .map_err(|e| {
                    tracing::error!(error = %e, signal = "logs", handler = "query_logs", "full-range query failed");
                    state.self_metrics.record_query_and_search("explore_logs", "logs", req.search.as_ref().map(|s| s.chars().count()), 0, start.elapsed().as_millis() as u64, false);
                    (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
                })?;
            let has_more = rows.len() as u64 > limit;
            (rows, has_more)
        }
    } else {
        // Cursor continuation is keyset-based and never scans/discards previous
        // pages. OFFSET is retained only as a capped compatibility path.
        let paged_clauses = if let Some(ref position) = position {
            clauses.with_where_extra(&log_before_predicate(position)?)
        } else {
            clauses
        };
        let offset_clause = if position.is_none() && offset > 0 {
            format!(" OFFSET {offset}")
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT {select_cols} FROM logs {} \
             ORDER BY {LOG_ORDER} LIMIT {fetch_limit}{offset_clause}",
            paged_clauses.to_sql(),
        );
        if req.search.is_some() {
            tracing::debug!(
                signal = "logs",
                handler = "query_logs",
                "log search query executing"
            );
        }
        let rows = fetch_log_rows(&state, &sql, tenant_id, req.slim)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, signal = "logs", handler = "query_logs", "search query failed");
                state.self_metrics.record_query_and_search("explore_logs", "logs", req.search.as_ref().map(|s| s.chars().count()), 0, start.elapsed().as_millis() as u64, false);
                (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
            })?;
        let has_more = rows.len() as u64 > limit;
        (rows, has_more)
    };

    rows.truncate(limit as usize);
    let next_cursor = if has_more {
        rows.last_position()
            .map(|position| crate::pagination::encode(&state.config_db, "logs", &scope, position))
    } else {
        None
    };
    // Compatibility hint for old clients. Cursor-aware clients use has_more and
    // next_cursor because exact counts intentionally do not rescan the range.
    let total = offset + rows.len() as u64 + u64::from(has_more);
    has_more &= next_cursor.is_some();
    let duration_ms = start.elapsed().as_millis() as u64;

    tracing::info!(
        signal = "logs",
        tenant_id = %tenant_id,
        query = "log_search",
        rows = rows.len(),
        total = total,
        duration_ms,
        "log search completed"
    );

    // Self-metric: search-quality signals (latency, result count, query length). Low
    // cardinality — labeled only by the fixed `signal`. `query_len` is None for pure
    // browse (no term) so the length histogram only reflects real searches; char count
    // (not bytes) matches the 512-char validation above.
    state.self_metrics.record_query_and_search(
        "explore_logs",
        "logs",
        req.search.as_ref().map(|s| s.chars().count()),
        rows.len() as u64,
        duration_ms,
        true,
    );

    // Only track usage if the query returned results
    if total > 0 {
        let filter_pairs: Vec<(String, String)> = req
            .filters
            .iter()
            .map(|f| {
                (
                    f.field.clone(),
                    f.value.as_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        let signals = crate::usage_tracker::extract_span_signals(&filter_pairs);
        state.usage.track_many_with_stats(
            tenant_id,
            signals,
            "log",
            "explore",
            duration_ms,
            rows.len() as u64,
        );
    }

    #[derive(serde::Serialize)]
    struct Resp {
        rows: LogQueryRows,
        total: u64,
        has_more: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        next_cursor: Option<String>,
    }
    Ok(Json(Resp {
        rows,
        total,
        has_more,
        next_cursor,
    }))
}

/// Locator returned with a slim list row and posted back when the row is opened.
/// The stable fields are deliberately duplicated with the block coordinates so
/// details remain available if a background merge replaces the original part.
#[derive(Debug, serde::Deserialize)]
pub struct LogDetailRequest {
    pub timestamp_ns: String,
    pub block_number: String,
    pub block_offset: String,
    pub body_hash: String,
    pub service_name: String,
    pub severity_text: String,
    #[serde(default)]
    pub trace_id: String,
    #[serde(default)]
    pub span_id: String,
}

fn log_detail_sql(req: &LogDetailRequest, tenant_id: &str) -> (String, String) {
    let tenant = crate::query_builder::escape_string_literal(tenant_id);
    let service = crate::query_builder::escape_string_literal(&req.service_name);
    let severity = crate::query_builder::escape_string_literal(&req.severity_text);
    let trace_id = crate::query_builder::escape_string_literal(&req.trace_id);
    let span_id = crate::query_builder::escape_string_literal(&req.span_id);
    let ts = req
        .timestamp_ns
        .parse::<i64>()
        .expect("validated timestamp locator");
    let block_number = req
        .block_number
        .parse::<u64>()
        .expect("validated block locator");
    let block_offset = req
        .block_offset
        .parse::<u64>()
        .expect("validated offset locator");
    let body_hash = req
        .body_hash
        .parse::<u64>()
        .expect("validated body hash locator");

    let coordinate = format!(
        "SELECT {LOG_DETAIL_SELECT_COLS} FROM logs \
         PREWHERE tenant_id = '{tenant}' \
           AND TimestampDate = toDate(fromUnixTimestamp64Nano({ts})) \
           AND TimestampTime = toDateTime(fromUnixTimestamp64Nano({ts})) \
         WHERE Timestamp = fromUnixTimestamp64Nano({ts}) \
           AND _block_number = {} AND _block_offset = {} \
         LIMIT 1",
        block_number, block_offset,
    );

    let stable = format!(
        "SELECT {LOG_DETAIL_SELECT_COLS} FROM logs \
         PREWHERE tenant_id = '{tenant}' \
           AND TimestampDate = toDate(fromUnixTimestamp64Nano({ts})) \
           AND TimestampTime = toDateTime(fromUnixTimestamp64Nano({ts})) \
           AND Timestamp = fromUnixTimestamp64Nano({ts}) \
         WHERE ServiceName = '{service}' AND SeverityText = '{severity}' \
           AND TraceId = '{trace_id}' AND SpanId = '{span_id}' \
           AND cityHash64(Body) = {} \
         LIMIT 1",
        body_hash,
    );

    (coordinate, stable)
}

/// Fetch the full attribute maps for one row selected from the slim log list.
pub async fn get_log_detail(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<LogDetailRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    if req.service_name.len() > 1024
        || req.severity_text.len() > 128
        || req.trace_id.len() > 128
        || req.span_id.len() > 128
    {
        return Err((StatusCode::BAD_REQUEST, "invalid log detail locator".into()));
    }
    if req.timestamp_ns.parse::<i64>().is_err()
        || req.block_number.parse::<u64>().is_err()
        || req.block_offset.parse::<u64>().is_err()
        || req.body_hash.parse::<u64>().is_err()
    {
        return Err((StatusCode::BAD_REQUEST, "invalid log detail locator".into()));
    }

    let (coordinate_sql, stable_sql) = log_detail_sql(&req, &tenant.tenant_id);
    let coordinate_row = crate::tenant_query(&state.ch, &coordinate_sql, &tenant.tenant_id)
        .fetch_optional::<LogRecord>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "logs", handler = "get_log_detail", "coordinate lookup failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "detail query failed".into())
        })?;

    if let Some(row) = coordinate_row {
        return Ok(Json(row));
    }

    let stable_row = crate::tenant_query(&state.ch, &stable_sql, &tenant.tenant_id)
        .fetch_optional::<LogRecord>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "logs", handler = "get_log_detail", "stable lookup failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "detail query failed".into())
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "log detail no longer available".into()))?;

    Ok(Json(stable_row))
}

/// Identity of the selected log used to center a context stream. Unlike the
/// lazy-detail locator this also works for span-event logs that do not have
/// ClickHouse block coordinates.
#[derive(Debug, serde::Deserialize)]
pub struct LogContextAnchor {
    pub timestamp_ns: String,
    #[serde(default)]
    pub service_name: String,
    #[serde(default)]
    pub trace_id: String,
    #[serde(default)]
    pub span_id: String,
    #[serde(default)]
    pub body: String,
}

#[derive(Debug, serde::Deserialize)]
pub struct LogContextRequest {
    pub time_range: TimeRange,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default)]
    pub search: Option<String>,
    pub anchor: LogContextAnchor,
    #[serde(default = "default_context_side")]
    pub before: u64,
    #[serde(default = "default_context_side")]
    pub after: u64,
}

fn default_context_side() -> u64 {
    100
}

/// The anchor's ordering tuple and its whole second (for the key-column bound).
fn context_anchor_tuple(anchor: &LogContextAnchor) -> Result<(String, i64), (StatusCode, String)> {
    let timestamp = anchor.timestamp_ns.parse::<i64>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "invalid context anchor".to_string(),
        )
    })?;
    if anchor.service_name.len() > 1024
        || anchor.trace_id.len() > 128
        || anchor.span_id.len() > 128
        || anchor.body.len() > 65_536
    {
        return Err((StatusCode::BAD_REQUEST, "invalid context anchor".into()));
    }
    let service = crate::query_builder::escape_string_literal(&anchor.service_name);
    let trace = crate::query_builder::escape_string_literal(&anchor.trace_id);
    let span = crate::query_builder::escape_string_literal(&anchor.span_id);
    let body = crate::query_builder::escape_string_literal(&anchor.body);
    Ok((
        format!(
            "(fromUnixTimestamp64Nano({timestamp}), '{service}', '{trace}', '{span}', hex(SHA256('{body}')))"
        ),
        timestamp.div_euclid(1_000_000_000),
    ))
}

/// Return one bounded stream centered on a selected record in a single
/// ClickHouse request. Each UNION leg walks away from the anchor using the same
/// deterministic tuple as pagination, so dense windows do not require repeated
/// shrinking retries from the browser.
pub async fn get_log_context(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<LogContextRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    if req
        .search
        .as_ref()
        .is_some_and(|value| value.chars().count() > 512)
    {
        return Err((StatusCode::BAD_REQUEST, "search query too long".into()));
    }
    let (anchor, anchor_secs) = context_anchor_tuple(&req.anchor)?;
    let before = req.before.clamp(1, 250);
    let after = req.after.clamp(1, 250);
    let clauses = build_log_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        req.search.as_deref(),
        &tenant.tenant_id,
    )?;
    let tuple = "(Timestamp, ServiceName, TraceId, SpanId, hex(SHA256(Body)))";
    let newer = clauses.with_where_extra(&format!(
        "TimestampTime >= toDateTime({anchor_secs}) AND {tuple} > {anchor}"
    ));
    let older = clauses.with_where_extra(&format!(
        "TimestampTime <= toDateTime({anchor_secs}) AND {tuple} <= {anchor}"
    ));
    let ascending = "TimestampDate ASC, TimestampTime ASC, Timestamp ASC, ServiceName ASC, \
        TraceId ASC, SpanId ASC, hex(SHA256(Body)) ASC";
    let select_cols = log_list_select(&[])?;
    let sql = format!(
        "SELECT * FROM (\
           (SELECT {select_cols} FROM logs {} ORDER BY {ascending} LIMIT {before}) \
           UNION ALL \
           (SELECT {select_cols} FROM logs {} ORDER BY {LOG_ORDER} LIMIT {after})\
         ) ORDER BY {LOG_ROW_ORDER}",
        newer.to_sql(),
        older.to_sql(),
    );
    let rows = crate::tenant_query(&state.ch, &sql, &tenant.tenant_id)
        .fetch_all::<LogListRecord>()
        .await
        .map_err(|error| {
            tracing::error!(%error, signal = "logs", handler = "get_log_context", "context query failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "context query failed".to_string(),
            )
        })?;

    Ok(Json(serde_json::json!({ "rows": rows })))
}

/// Log export request — same shape as a log query plus output format and an
/// optional human-readable query string for the export's metadata header.
#[derive(Debug, serde::Deserialize)]
pub struct LogExportRequest {
    pub time_range: TimeRange,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default)]
    pub limit: u64,
    #[serde(default)]
    pub search: Option<String>,
    #[serde(default)]
    pub format: crate::handlers::export::ExportFormat,
    #[serde(default)]
    pub query_text: Option<String>,
}

/// Export logs matching the current query as a CSV or JSON file.
/// Limit is clamped to the admin-configured `export_max_rows` (not the 1000 cap).
pub async fn export_logs(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Extension(identity): Extension<crate::RequestIdentity>,
    headers: HeaderMap,
    Json(req): Json<LogExportRequest>,
) -> Result<axum::response::Response, (StatusCode, String)> {
    use crate::handlers::export;
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    let tenant_id = &tenant.tenant_id;

    if let Some(ref s) = req.search {
        if s.len() > 512 {
            return Err((
                StatusCode::BAD_REQUEST,
                "search query too long (max 512 chars)".into(),
            ));
        }
    }

    if req
        .query_text
        .as_ref()
        .is_some_and(|value| value.len() > 8192)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "export query metadata too long (max 8192 bytes)".into(),
        ));
    }
    let cap = export::read_export_max_rows(&state).await;
    let limit = export::effective_limit(req.limit, cap);
    let max_bytes = export::max_export_bytes();

    // AUDIT: data export. Do NOT log the full search/query text (it may contain
    // sensitive values) — only a has_search boolean and the row cap.
    {
        state.audit.log(
            crate::audit::AuditEvent::for_request("data.export", &identity)
                .tenant(tenant.tenant_id.clone())
                .resource("logs", tenant.tenant_id.clone())
                .changes(serde_json::json!({
                    "signal": "logs",
                    "format": match req.format { export::ExportFormat::Csv => "csv", export::ExportFormat::Json => "json" },
                    "limit": limit,
                    "mode": if export::requires_async(req.limit, limit) { "async" } else { "stream" },
                    "has_search": req.search.as_deref().map(|s| !s.is_empty()).unwrap_or(false)
                }).to_string())
                .description("logs exported")
                .context(crate::audit::actor_context_from_headers(&headers)),
        ).await;
    }

    let select_cols = "Timestamp, TraceId, SpanId, SeverityText, SeverityNumber, \
         ServiceName, Body, ResourceAttributes, ScopeName, LogAttributes";
    let clauses = build_log_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        req.search.as_deref(),
        tenant_id,
    )?;
    let sql = format!(
        "SELECT {select_cols} FROM logs {} \
         ORDER BY TimestampDate DESC, TimestampTime DESC, Timestamp DESC LIMIT {limit}",
        clauses.to_sql(),
    );

    let unix = time::OffsetDateTime::now_utc().unix_timestamp();
    if export::requires_async(req.limit, limit) {
        let filename = format!(
            "rush-logs-{unix}.{}",
            match req.format {
                export::ExportFormat::Csv => "csv",
                export::ExportFormat::Json => "json",
            }
        );
        let status = state
            .export_jobs
            .create(tenant_id, "logs", req.format, filename.clone(), limit)
            .await
            .map_err(|error| crate::api_error::internal_legacy("create export job", error))?;
        let job_id = status.id.clone();
        state
            .audit
            .log(
                crate::audit::AuditEvent::for_request("export_job.create", &identity)
                .tenant(tenant_id.clone())
                .resource("export_job", job_id.clone())
                .changes(
                    serde_json::json!({
                        "signal": "logs",
                        "format": match req.format { export::ExportFormat::Csv => "csv", export::ExportFormat::Json => "json" },
                        "requested_rows": limit,
                        "expires_at": status.expires_at,
                    })
                    .to_string(),
                )
                .context(crate::audit::actor_context_from_headers(&headers)),
            )
            .await;

        let background_state = state.clone();
        let background_tenant = tenant_id.clone();
        let background_job_id = job_id.clone();
        let format = req.format;
        let mut csv_prelude = export::csv_query_preamble(
            "logs",
            &req.time_range.from,
            &req.time_range.to,
            req.search.as_deref(),
            req.query_text.as_deref(),
        );
        csv_prelude.push_str("Timestamp,Severity,ServiceName,Body,TraceId\n");
        let json_prelude = export::json_query_preamble(serde_json::json!({
            "signal": "logs",
            "time_range": { "from": req.time_range.from, "to": req.time_range.to },
            "search": req.search,
            "query_text": req.query_text,
        }));
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            let guard = match background_state
                .query_governor
                .admit(
                    crate::query_governor::WorkloadClass::Export,
                    &background_tenant,
                )
                .await
            {
                Ok(guard) => guard,
                Err(_) => {
                    background_state
                        .export_jobs
                        .mark_failed(&background_job_id, "export capacity unavailable")
                        .await;
                    return;
                }
            };
            let budget = guard.budget().clone();
            let deadline = tokio::time::Instant::now()
                + std::time::Duration::from_secs(budget.request_timeout_secs);
            let progress = background_state
                .export_jobs
                .progress_callback(&background_job_id);
            let work = async {
                let cursor = crate::tenant_query(&background_state.ch, &sql, &background_tenant)
                    .fetch::<LogRecord>()?;
                let response = match format {
                    export::ExportFormat::Csv => export::stream_csv_response(
                        cursor,
                        csv_prelude,
                        |row: &LogRecord| {
                            format!(
                                "{},{},{},{},{}\n",
                                export::csv_field(&export::ts_rfc3339(row.timestamp)),
                                export::csv_field(&row.severity_text),
                                export::csv_field(&row.service_name),
                                export::csv_field(&row.body),
                                export::csv_field(&row.trace_id),
                            )
                        },
                        &filename,
                        limit,
                        max_bytes,
                        Some(progress),
                        background_state.self_metrics.clone(),
                    ),
                    export::ExportFormat::Json => export::stream_json_response(
                        cursor,
                        json_prelude,
                        &filename,
                        limit,
                        max_bytes,
                        Some(progress),
                        background_state.self_metrics.clone(),
                    ),
                };
                let response = crate::query_governor::retain_artifact_until_body_deadline(
                    response, guard, deadline,
                );
                background_state
                    .export_jobs
                    .write_response(&background_job_id, response)
                    .await
            };
            let result = crate::query_governor::with_budget(
                budget.clone(),
                tokio::time::timeout_at(deadline, work),
            )
            .await;
            match result {
                Ok(Ok(())) => {}
                _ if background_state
                    .export_jobs
                    .is_cancelled(&background_job_id) => {}
                _ => {
                    background_state
                        .export_jobs
                        .mark_failed(&background_job_id, "export could not be completed")
                        .await;
                }
            }
        });
        return Ok(export::accepted_job_response(status));
    }
    match req.format {
        export::ExportFormat::Csv => {
            // Stream rows from the ClickHouse cursor instead of buffering the full
            // result set + the concatenated CSV string in memory. Peak memory is one
            // row at a time, so a million-row export no longer materializes hundreds of
            // MB. Output bytes (preamble, header, per-row escaping) are byte-identical
            // to the previous fetch_all path. The LIMIT in the SQL still enforces the
            // configured row cap. tenant_query carries tenant settings/row-policy.
            let mut prelude = export::csv_query_preamble(
                "logs",
                &req.time_range.from,
                &req.time_range.to,
                req.search.as_deref(),
                req.query_text.as_deref(),
            );
            prelude.push_str("Timestamp,Severity,ServiceName,Body,TraceId\n");

            let cursor = crate::tenant_query(&state.ch, &sql, tenant_id)
                .fetch::<LogRecord>()
                .map_err(|_error| {
                    tracing::error!(
                        reason = "cursor_init",
                        signal = "logs",
                        handler = "export_logs",
                        "export stream init failed"
                    );
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "export query failed".into(),
                    )
                })?;

            let fmt_row = |r: &LogRecord| -> String {
                format!(
                    "{},{},{},{},{}\n",
                    export::csv_field(&export::ts_rfc3339(r.timestamp)),
                    export::csv_field(&r.severity_text),
                    export::csv_field(&r.service_name),
                    export::csv_field(&r.body),
                    export::csv_field(&r.trace_id),
                )
            };
            Ok(export::stream_csv_response(
                cursor,
                prelude,
                fmt_row,
                &format!("rush-logs-{unix}.csv"),
                limit,
                max_bytes,
                None,
                state.self_metrics.clone(),
            ))
        }
        export::ExportFormat::Json => {
            let cursor = crate::tenant_query(&state.ch, &sql, tenant_id)
                .fetch::<LogRecord>()
                .map_err(|_error| {
                    tracing::error!(
                        reason = "cursor_init",
                        signal = "logs",
                        handler = "export_logs",
                        "export stream init failed"
                    );
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "export query failed".into(),
                    )
                })?;
            let prelude = export::json_query_preamble(serde_json::json!({
                "signal": "logs",
                "time_range": { "from": req.time_range.from, "to": req.time_range.to },
                "search": req.search,
                "query_text": req.query_text,
            }));
            Ok(export::stream_json_response(
                cursor,
                prelude,
                &format!("rush-logs-{unix}.json"),
                limit,
                max_bytes,
                None,
                state.self_metrics.clone(),
            ))
        }
    }
}

/// Count logs bucketed by time interval.
pub async fn count_logs(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<CountQueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    let tenant_id = &tenant.tenant_id;
    let clauses = build_log_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        req.search.as_deref(),
        tenant_id,
    )?;

    // The interval is client-supplied: clamp so (range / interval) <= 2000 buckets
    // (a 1s interval over 30d would otherwise be ~2.6M GROUP BY buckets).
    let interval = crate::query_builder::clamp_bucket_interval(
        &req.interval,
        &req.time_range.from,
        &req.time_range.to,
        2000,
    )
    .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let interval_fn = match interval {
        "1s" => "toStartOfSecond(Timestamp)",
        "10s" => "toStartOfTenSeconds(Timestamp)",
        "1m" => "toStartOfMinute(Timestamp)",
        "5m" => "toStartOfFiveMinutes(Timestamp)",
        "15m" => "toStartOfFifteenMinutes(Timestamp)",
        "1h" => "toStartOfHour(Timestamp)",
        "1d" => "toStartOfDay(Timestamp)",
        _ => "toStartOfMinute(Timestamp)",
    };

    let sql = format!(
        "SELECT toString({interval_fn}) as bucket, count() as count, \
         countIf(SeverityNumber >= 17) as error_count \
         FROM logs \
         {} \
         GROUP BY bucket \
         ORDER BY bucket ASC",
        clauses.to_sql(),
    );

    let buckets = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<CountBucket>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "logs", handler = "count_logs", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    Ok(Json(buckets))
}

/// Adaptive time-bucketed "match histogram" request — same shape as a log
/// query but only the time range, optional filters, and optional free-text
/// search matter.
#[derive(Debug, serde::Deserialize)]
pub struct LogHistogramRequest {
    pub time_range: TimeRange,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default)]
    pub search: Option<String>,
}

/// "Nice" bucket sizes (seconds). The histogram picks the smallest value that
/// is >= the computed bucket so adjacent ranges snap to readable intervals
/// (1s, 5s, 15s, … 6h, 1d) rather than arbitrary widths.
const NICE_BUCKET_SECS: [u64; 11] = [1, 5, 15, 30, 60, 300, 900, 1800, 3600, 21600, 86400];

/// Bucket size for a histogram over `from`..`to`: ~120 buckets, snapped up to the
/// smallest "nice" interval. Bounds parse like the admission check (Unix seconds or
/// RFC3339); anything else is an error rather than a 1s bucket over an unknown range.
fn histogram_bucket_secs(from: &str, to: &str) -> Result<u64, String> {
    let parse = crate::query_builder::parse_datetime_secs;
    let (Some(from), Some(to)) = (parse(from), parse(to)) else {
        return Err("time range must contain valid RFC3339 timestamps or Unix seconds".to_string());
    };
    let span_secs = (to - from).max(1) as u64;
    let computed = (span_secs / 120).max(1);
    Ok(NICE_BUCKET_SECS
        .iter()
        .copied()
        .find(|&n| n >= computed)
        .unwrap_or(computed))
}

/// Time-bucketed histogram of matching log lines across the selected range.
/// Buckets adapt to the span (~120 buckets, snapped to a "nice" interval) so
/// the UI can render a compact sparkline and let users zoom into a spike.
pub async fn log_histogram(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<LogHistogramRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    let tenant_id = &tenant.tenant_id;

    if let Some(ref s) = req.search {
        if s.len() > 512 {
            return Err((
                StatusCode::BAD_REQUEST,
                "search query too long (max 512 chars)".into(),
            ));
        }
    }

    let clauses = build_log_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        req.search.as_deref(),
        tenant_id,
    )?;

    let bucket_secs = histogram_bucket_secs(&req.time_range.from, &req.time_range.to)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;

    let sql = format!(
        "SELECT toUnixTimestamp(toStartOfInterval(Timestamp, INTERVAL {bucket_secs} SECOND)) AS bucket, \
         count() AS c \
         FROM logs {} \
         GROUP BY bucket \
         ORDER BY bucket",
        clauses.to_sql(),
    );

    #[derive(Debug, clickhouse::Row, serde::Deserialize)]
    struct HistoRow {
        bucket: i64,
        c: u64,
    }

    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<HistoRow>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "logs", handler = "log_histogram", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    #[derive(serde::Serialize)]
    struct Bucket {
        ts: i64,
        count: u64,
    }
    #[derive(serde::Serialize)]
    struct Resp {
        interval_secs: u64,
        buckets: Vec<Bucket>,
    }

    let buckets = rows
        .into_iter()
        .map(|r| Bucket {
            ts: r.bucket,
            count: r.c,
        })
        .collect();
    Ok(Json(Resp {
        interval_secs: bucket_secs,
        buckets,
    }))
}

/// Group logs by a single field (e.g. SeverityText) → top-N {field, count}.
/// Mirrors the spans `group_query` response shape so the frontend reuses the
/// same normalization. Backs the dashboard "logs" widget source for bar charts.
pub async fn group_logs(
    State(state): State<AppState>,
    Extension(tenant): Extension<TenantContext>,
    Json(req): Json<crate::models::query::QueryRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let _query_guard = state.self_metrics.query_guard("explore_logs", "logs");
    if req.group_by.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "group_by must have at least one field".to_string(),
        ));
    }
    let field = &req.group_by[0];
    let col = resolve_log_field(field);
    let tenant_id = &tenant.tenant_id;
    let clauses = build_log_where(
        &req.filters,
        &req.time_range.from,
        &req.time_range.to,
        req.search.as_deref(),
        tenant_id,
    )?;

    let sql = format!(
        "SELECT toString({col}) as group_0, count() as count \
         FROM logs {} \
         GROUP BY group_0 \
         ORDER BY count DESC \
         LIMIT {}",
        clauses.to_sql(),
        req.limit.min(1000),
    );

    #[derive(Debug, serde::Serialize, serde::Deserialize, clickhouse::Row)]
    struct SingleGroupRow {
        group_0: String,
        count: u64,
    }

    let rows = crate::tenant_query(&state.ch, &sql, tenant_id)
        .fetch_all::<SingleGroupRow>()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, signal = "logs", handler = "group_logs", "query failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "query failed".into())
        })?;

    let json_rows: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|r| serde_json::json!({ field.as_str(): r.group_0, "count": r.count }))
        .collect();

    Ok(Json(serde_json::json!({ "groups": json_rows })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_filters_accept_current_and_legacy_otel_names() {
        let current = resolve_log_field("resource.deployment.environment.name");
        let legacy = resolve_log_field("resource.deployment.environment");

        assert_eq!(current, legacy);
        assert!(current.contains("mat_environment"));
        assert!(current.contains("deployment.environment.name"));
    }

    #[test]
    fn histogram_sizes_unix_second_ranges_and_rejects_unparsable_ones() {
        // 7 days / 120 = 5,040 s → the 6h nice bucket, not a 1s fallback.
        assert_eq!(
            histogram_bucket_secs("1780000000", "1780604800"),
            Ok(21_600)
        );
        assert_eq!(
            histogram_bucket_secs("2026-01-01T00:00:00Z", "2026-01-01T02:00:00Z"),
            Ok(60)
        );
        assert!(histogram_bucket_secs("yesterday", "today").is_err());
    }

    fn filter(field: &str, op: FilterOp, value: serde_json::Value) -> Filter {
        Filter {
            field: field.to_string(),
            op,
            value,
        }
    }

    #[test]
    fn time_range_bounds_the_primary_key_time_column() {
        let clauses = build_log_where(
            &[],
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:05:00Z",
            None,
            "default",
        )
        .unwrap();
        assert!(clauses.prewhere.contains(
            "TimestampTime >= toDateTime(parseDateTimeBestEffort('2026-01-01T00:00:00Z')) \
             AND TimestampTime <= toDateTime(parseDateTimeBestEffort('2026-01-01T00:05:00Z'))"
        ));
    }

    #[test]
    fn level_and_severity_aliases_resolve_to_severity_text() {
        for alias in ["level", "severity", "severity_text", "SeverityText"] {
            assert_eq!(resolve_log_field(alias), "SeverityText", "alias {alias}");
        }
    }

    #[test]
    fn level_filter_compares_severity_case_insensitively() {
        let clauses = build_log_where(
            &[
                filter(
                    "service_name",
                    FilterOp::Eq,
                    serde_json::json!("notifications"),
                ),
                filter("level", FilterOp::Eq, serde_json::json!("error")),
            ],
            "2026-01-01T00:00:00Z",
            "2026-01-01T01:00:00Z",
            None,
            "default",
        )
        .unwrap();
        assert!(
            clauses
                .where_clause
                .contains("ServiceName = 'notifications'")
        );
        assert!(
            clauses
                .where_clause
                .contains("upper(SeverityText) = 'ERROR'")
        );
        assert!(!clauses.where_clause.contains("LogAttributes['level']"));

        let clauses = build_log_where(
            &[
                filter("severity", FilterOp::Ne, serde_json::json!("Debug")),
                filter(
                    "severity_text",
                    FilterOp::In,
                    serde_json::json!("error,fatal"),
                ),
                filter(
                    "level",
                    FilterOp::NotIn,
                    serde_json::json!(["info", "Warn"]),
                ),
            ],
            "2026-01-01T00:00:00Z",
            "2026-01-01T01:00:00Z",
            None,
            "default",
        )
        .unwrap();
        assert!(
            clauses
                .where_clause
                .contains("upper(SeverityText) != 'DEBUG'")
        );
        assert!(
            clauses
                .where_clause
                .contains("upper(SeverityText) IN ('ERROR', 'FATAL')")
        );
        assert!(
            clauses
                .where_clause
                .contains("upper(SeverityText) NOT IN ('INFO', 'WARN')")
        );
    }

    #[test]
    fn severity_case_folding_does_not_touch_other_columns_or_ops() {
        let clauses = build_log_where(
            &[
                filter("log.level", FilterOp::Eq, serde_json::json!("error")),
                filter("level", FilterOp::Like, serde_json::json!("%ERR%")),
            ],
            "2026-01-01T00:00:00Z",
            "2026-01-01T01:00:00Z",
            None,
            "default",
        )
        .unwrap();
        assert!(
            clauses
                .where_clause
                .contains("LogAttributes['level'] = 'error'")
        );
        assert!(clauses.where_clause.contains("SeverityText LIKE '%ERR%'"));
    }

    fn where_for(filters: &[Filter]) -> Result<String, (StatusCode, String)> {
        build_log_where(
            filters,
            "2026-01-01T00:00:00Z",
            "2026-01-01T01:00:00Z",
            None,
            "default",
        )
        .map(|clauses| clauses.where_clause)
    }

    #[test]
    fn status_code_aliases_resolve_to_the_otel_http_status_attribute() {
        for alias in [
            "status_code",
            "http_status_code",
            "http.status_code",
            "http.response.status_code",
        ] {
            let expr = resolve_log_field(alias);
            assert_eq!(expr, LOG_HTTP_STATUS_EXPR, "alias {alias}");
            assert!(expr.contains("LogAttributes['http.response.status_code']"));
            assert!(expr.contains("LogAttributes['http.status_code']"));
        }
        // An explicit attribute path is left alone.
        assert_eq!(
            resolve_log_field("log.status_code"),
            "LogAttributes['status_code']"
        );
    }

    // Regression: the logs NL parser sent `status_code >= 500` / `= 503`, which
    // compared a String map lookup with a number (NO_COMMON_TYPE → HTTP 500).
    #[test]
    fn numeric_status_filters_never_compare_a_string_with_a_number() {
        let sql = where_for(&[
            filter("status_code", FilterOp::Gte, serde_json::json!(500)),
            filter("http_status_code", FilterOp::Lt, serde_json::json!("600")),
        ])
        .unwrap();
        assert!(sql.contains(&format!("toFloat64OrNull({LOG_HTTP_STATUS_EXPR}) >= 500")));
        assert!(sql.contains(&format!("toFloat64OrNull({LOG_HTTP_STATUS_EXPR}) < 600")));

        let sql =
            where_for(&[filter("status_code", FilterOp::Eq, serde_json::json!(503))]).unwrap();
        assert!(sql.contains(&format!("{LOG_HTTP_STATUS_EXPR} = '503'")));

        let sql = where_for(&[filter(
            "status_code",
            FilterOp::In,
            serde_json::json!([500, 503]),
        )])
        .unwrap();
        assert!(sql.contains(&format!("{LOG_HTTP_STATUS_EXPR} IN ('500', '503')")));
    }

    #[test]
    fn numeric_values_on_string_columns_are_compared_as_text_or_numbers() {
        let sql = where_for(&[
            filter("user_id", FilterOp::Eq, serde_json::json!(123)),
            filter("log.retry", FilterOp::Ne, serde_json::json!(true)),
            filter("body", FilterOp::Eq, serde_json::json!(5)),
            filter("level", FilterOp::Eq, serde_json::json!(5)),
            filter("log.latency_ms", FilterOp::Gt, serde_json::json!(1.5)),
        ])
        .unwrap();
        assert!(sql.contains(
            "if(LogAttributes['user_id'] != '', LogAttributes['user_id'], ResourceAttributes['user_id']) = '123'"
        ));
        assert!(sql.contains("LogAttributes['retry'] != 'true'"));
        assert!(sql.contains("Body = '5'"));
        assert!(sql.contains("upper(SeverityText) = '5'"));
        assert!(sql.contains("toFloat64OrNull(LogAttributes['latency_ms']) > 1.5"));

        // Non-numeric range values keep the existing string comparison, and the
        // genuinely numeric columns are not wrapped.
        let sql = where_for(&[
            filter("log.version", FilterOp::Gte, serde_json::json!("v2")),
            filter("severity_number", FilterOp::Gte, serde_json::json!(17)),
        ])
        .unwrap();
        assert!(sql.contains("LogAttributes['version'] >= 'v2'"));
        assert!(sql.contains("SeverityNumber >= 17"));
        assert!(!sql.contains("toFloat64OrNull(SeverityNumber)"));
    }

    #[test]
    fn span_only_fields_are_a_bad_request() {
        for field in SPAN_ONLY_FIELDS {
            let err =
                where_for(&[filter(field, FilterOp::Gte, serde_json::json!(1))]).expect_err(field);
            assert_eq!(err.0, StatusCode::BAD_REQUEST);
            assert!(err.1.contains(field), "{}", err.1);
            assert!(err.1.contains("log."), "{}", err.1);
        }
        // The same name as an explicit log attribute is allowed.
        assert!(
            where_for(&[filter(
                "log.duration_ns",
                FilterOp::Gte,
                serde_json::json!(1)
            )])
            .is_ok()
        );
    }

    #[test]
    fn filter_predicates_contain_no_bind_placeholders() {
        let sql = where_for(&[
            filter("what?", FilterOp::Eq, serde_json::json!("a?b")),
            filter("log.q", FilterOp::Like, serde_json::json!("%?%")),
            filter("body.a?b", FilterOp::In, serde_json::json!(["x?", "y"])),
        ])
        .unwrap();
        assert!(!sql.contains('?'), "{sql}");
        assert!(sql.contains("LogAttributes['what\\x3F']"), "{sql}");
        assert!(sql.contains("= 'a\\x3Fb'"), "{sql}");
    }

    #[test]
    fn slim_projection_excludes_attribute_maps() {
        let cols = log_list_select(&[]).unwrap();
        assert!(!cols.contains("ResourceAttributes"));
        assert!(!cols.contains("LogAttributes"));
        assert!(cols.contains("toString(toUnixTimestamp64Nano(Timestamp)) AS TimestampNs"));
        assert!(cols.contains("toString(_block_number) AS BlockNumber"));
        assert!(cols.contains("toString(_block_offset) AS BlockOffset"));
        assert!(cols.contains("toString(cityHash64(Body)) AS BodyHash"));
    }

    #[test]
    fn custom_columns_project_only_requested_fields_and_escape_keys() {
        let sql = log_list_select(&[
            "log.airline".into(),
            "resource.flight'number".into(),
            "body.status".into(),
        ])
        .unwrap();
        assert!(sql.contains("LogAttributes['airline']"));
        assert!(sql.contains("ResourceAttributes['flight''number']"));
        assert!(sql.contains("JSON_VALUE(Body, '$.status')"));
        assert!(sql.contains("AS DisplayValues"));
        assert!(log_list_select(&vec!["body".into(); 21]).is_err());
    }

    #[test]
    fn detail_lookup_is_tenant_scoped_and_has_merge_fallback() {
        let req = LogDetailRequest {
            timestamp_ns: "1720000000123456789".into(),
            block_number: "42".into(),
            block_offset: "7".into(),
            body_hash: "99".into(),
            service_name: "api'edge".into(),
            severity_text: "ERROR".into(),
            trace_id: "abc".into(),
            span_id: "def".into(),
        };
        let (coordinate, stable) = log_detail_sql(&req, "tenant'one");

        assert!(coordinate.contains("tenant_id = 'tenant''one'"));
        assert!(coordinate.contains("_block_number = 42 AND _block_offset = 7"));
        assert!(coordinate.contains("Timestamp = fromUnixTimestamp64Nano(1720000000123456789)"));
        for sql in [&coordinate, &stable] {
            assert!(sql.contains(
                "TimestampTime = toDateTime(fromUnixTimestamp64Nano(1720000000123456789))"
            ));
        }
        assert!(stable.contains("ServiceName = 'api''edge'"));
        assert!(stable.contains("cityHash64(Body) = 99"));
        assert!(stable.contains("TraceId = 'abc' AND SpanId = 'def'"));
    }

    #[test]
    fn log_cursor_uses_the_complete_deterministic_ordering_tuple() {
        let predicate = log_before_predicate(&crate::pagination::CursorPosition {
            timestamp_ns: 1_749_600_000_123_456_789,
            tie: vec!["gateway".into(), "abc".into(), "def".into(), "A".repeat(64)],
        })
        .unwrap();
        // Key-prefix first so ClickHouse can read in order; same row order after it.
        assert!(LOG_ORDER.starts_with("TimestampDate DESC, TimestampTime DESC, Timestamp DESC, "));
        assert!(LOG_ORDER.ends_with(LOG_ROW_ORDER));
        assert!(predicate.starts_with("TimestampTime <= toDateTime(1749600000) AND "));
        assert!(predicate.contains("fromUnixTimestamp64Nano(1749600000123456789)"));
        assert!(predicate.contains("'gateway', 'abc', 'def'"));
        assert!(predicate.contains("hex(SHA256(Body))"));
    }

    #[test]
    fn log_cursor_rejects_an_incomplete_or_non_hex_tie_breaker() {
        for tie in [
            vec!["gateway".into()],
            vec![
                "gateway".into(),
                "abc".into(),
                "def".into(),
                "not-hex".into(),
            ],
        ] {
            assert!(
                log_before_predicate(&crate::pagination::CursorPosition {
                    timestamp_ns: 1,
                    tie,
                })
                .is_err()
            );
        }
    }
}
