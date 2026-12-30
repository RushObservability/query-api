mod runs;
use clickhouse::Client;
use runs::{Delete, Run};
pub(crate) use runs::{LastRun, latest_runs};
use std::sync::Arc;
use std::time::Duration;

use crate::clickhouse_config::ConfigDb;
use crate::config::{MetricRetentionRule, RushConfig, TenantRetentionRules, TraceRetentionRule};
use crate::query_builder::escape_string_literal as esc;

/// Spawn the retention enforcer as a background task (fire-and-forget).
/// Follows the same pattern as `alert_engine::spawn_alert_engine`.
pub fn spawn_retention_enforcer(
    ch: Client,
    config: RushConfig,
    config_db: Arc<ConfigDb>,
    self_metrics: Arc<crate::self_metrics::SelfMetrics>,
    lease: Arc<crate::leader::EngineLease>,
    audit: Arc<crate::audit::AuditLogger>,
) {
    if !config.retention.enforcer.enabled {
        tracing::info!(
            engine = "retention",
            "retention enforcer disabled by config"
        );
        return;
    }

    let interval_secs = config.retention.enforcer.interval_secs;
    let dry_run = config.retention.enforcer.dry_run;

    tokio::spawn(async move {
        // Wait 60s on startup to let tables settle
        tokio::time::sleep(Duration::from_secs(60)).await;
        tracing::info!(
            engine = "retention",
            interval_secs = interval_secs,
            dry_run = dry_run,
            "retention enforcer started"
        );

        let mut daily_done = None;
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
        loop {
            interval.tick().await;
            if !lease.is_leader() {
                continue;
            }
            let start = std::time::Instant::now();
            let mut run = Run::default();
            let ok = crate::leader::fenced(lease.clone(), async {
                let mut ok = true;
                // A replica that lacks rows answers with default or old limits,
                // and a delete cannot be undone.
                let config_is_complete = config_db.config_is_complete().await;
                if !config_is_complete {
                    tracing::warn!(engine = "retention", "retention settings were not applied, because a ClickHouse replica lacks config rows");
                    ok = false;
                }
                // Apply table-level TTLs from the UI-editable global-retention store
                // (the source of truth; rush.toml only seeds it and was applied at boot).
                if config_is_complete && !dry_run && crate::leader::ensure_leader().is_ok() {
                    if let Err(e) = apply_global_retention_ttls(&ch, &config_db).await {
                        tracing::error!(error = %e, engine = "retention", "applying global retention TTLs failed");
                        ok = false;
                    }
                }
                if let Err(e) = enforce_retention(&ch, &config, &config_db, &mut run).await {
                    tracing::error!(error = %e, engine = "retention", "global retention enforcement failed");
                    ok = false;
                }
                if config_is_complete
                    && let Err(e) =
                        enforce_tenant_retention(&ch, &config, &config_db, &mut daily_done, &mut run)
                            .await
                {
                    tracing::error!(error = %e, engine = "retention", "tenant retention enforcement failed");
                    ok = false;
                }
                ok
            })
            .await;
            run.finish(&self_metrics, &audit, ok, dry_run).await;
            self_metrics.record_engine(
                "retention_enforcer",
                start.elapsed().as_millis() as u64,
                ok,
            );
        }
    });
}

async fn enforce_retention(
    ch: &Client,
    config: &RushConfig,
    config_db: &ConfigDb,
    run: &mut Run,
) -> anyhow::Result<()> {
    if config.retention.metrics.is_empty() && config.retention.traces.is_empty() {
        return Ok(());
    }
    let tenants = config_db
        .list_tenants()
        .await?
        .into_iter()
        .filter(|(id, name, ..)| {
            !id.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
                && !name.eq_ignore_ascii_case(crate::audit::AUDIT_TENANT)
        })
        .map(|(id, name, ..)| {
            run.alias(&id, &name);
            id
        })
        .collect::<Vec<_>>();
    let mut ok = true;
    let table_metrics_ttl = config.effective_metrics_ttl_days();
    let table_traces_ttl = config.effective_traces_ttl_days();
    let dry_run = config.retention.enforcer.dry_run;

    // ── Metric rules ──
    // OR all rules' predicates together so each metric table gets ONE mutation
    // per tick instead of one per rule (mutations are heavyweight in ClickHouse
    // and queue serially).
    let metric_preds: Vec<String> = config
        .retention
        .metrics
        .iter()
        .filter(|rule| rule.retain_days < table_metrics_ttl)
        .filter_map(|rule| {
            let where_clause = build_metric_where(rule);
            if where_clause.is_empty() {
                None
            } else {
                Some(format!(
                    "(toDateTime(TimeUnix) < now() - INTERVAL {} DAY AND {where_clause})",
                    rule.retain_days
                ))
            }
        })
        .collect();
    if !metric_preds.is_empty() {
        let combined = metric_preds.join(" OR ");
        let metric_tables = [
            "metrics_gauge",
            "metrics_sum",
            "metrics_histogram",
            "metrics_exp_histogram",
            "metrics_summary",
        ];
        for table in metric_tables {
            let deletion = Delete {
                table,
                predicate: combined.clone(),
                tenants: tenants.clone(),
            };
            ok &= run.execute(ch, &deletion, dry_run).await;
        }
    }

    // ── Trace rules ── (same combining, per span table)
    // spans_raw is gone — spans are stored only in the wide `spans` table below.
    let wide_preds: Vec<String> = config
        .retention
        .traces
        .iter()
        .filter(|rule| rule.retain_days < table_traces_ttl)
        .filter_map(|rule| {
            build_trace_where_wide(rule).map(|clause| {
                format!(
                    "(toDateTime(timestamp) < now() - INTERVAL {} DAY AND {clause})",
                    rule.retain_days
                )
            })
        })
        .collect();
    if !wide_preds.is_empty() {
        let deletion = Delete {
            table: "spans",
            predicate: wide_preds.join(" OR "),
            tenants,
        };
        ok &= run.execute(ch, &deletion, dry_run).await;
    }
    anyhow::ensure!(ok, "one or more global retention deletes failed");
    Ok(())
}

fn build_metric_where(rule: &MetricRetentionRule) -> String {
    let mut parts: Vec<String> = Vec::new();

    if let Some(ref name) = rule.name {
        // Glob → SQL LIKE: `*` → `%`, `?` → `_`
        let like = esc(&name.replace('*', "%").replace('?', "_"));
        parts.push(format!("MetricName LIKE '{like}'"));
    }
    if let Some(ref re) = rule.name_regex {
        parts.push(format!("match(MetricName, '{}')", esc(re)));
    }
    for (k, v) in &rule.labels {
        parts.push(format!("Attributes['{}'] = '{}'", esc(k), esc(v)));
    }

    parts.join(" AND ")
}

fn build_trace_where_wide(rule: &TraceRetentionRule) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();

    if let Some(ref svc) = rule.service_name {
        parts.push(format!("service_name = '{}'", esc(svc)));
    }
    if let Some(ref attr) = rule.attribute {
        // spans has `environment` as a first-class column for the common case
        if attr.key == "deployment.environment" {
            parts.push(format!("environment = '{}'", esc(&attr.value)));
        } else {
            // Fall back to the JSON attributes column
            parts.push(format!(
                "JSONExtractString(attributes, '{}') = '{}'",
                esc(&attr.key),
                esc(&attr.value)
            ));
        }
    }

    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" AND "))
    }
}

/// Returns false when the delete was attempted and failed or was not run.
async fn execute_or_log(ch: &Client, sql: &str, dry_run: bool) -> bool {
    if dry_run {
        tracing::info!(
            engine = "retention",
            dry_run = true,
            "would execute retention delete"
        );
        return true;
    }
    if let Err(error) = crate::leader::ensure_leader() {
        tracing::info!(engine = "retention", %error, "retention delete not executed");
        return false;
    }
    tracing::debug!(engine = "retention", "executing retention delete");
    // A successful submission alone does not mean the data was removed.
    if let Err(e) = ch
        .query(sql)
        .with_setting("mutations_sync", "1")
        .execute()
        .await
    {
        tracing::warn!(error = %e, engine = "retention", "retention delete failed");
        return false;
    }
    true
}

/// Enforce per-tenant retention overrides via active DELETE mutations.
///
/// ClickHouse TTLs are table-level and cannot vary per tenant_id. For tenants
/// with SHORTER retention than the global TTL, we issue
/// `ALTER TABLE ... DELETE WHERE toDate(ts) < cutoff AND tenant_id IN (...)`.
///
/// Tenants wanting LONGER retention than global are not supported (the global
/// TTL will have already removed the data).
/// Read the global-retention store and apply the effective per-signal caps as
/// table-level TTLs. This makes the UI-editable caps the source of truth.
async fn apply_global_retention_ttls(ch: &Client, config_db: &ConfigDb) -> anyhow::Result<()> {
    let replay_days = crate::handlers::retention::rum_replay_retention_days(config_db).await?;
    crate::migrations::apply_replay_retention_ttl(ch, replay_days).await?;
    let g = match config_db.get_global_retention().await? {
        Some(g) => g,
        None => return Ok(()), // not seeded yet; boot-time rush.toml TTLs stand
    };
    crate::migrations::apply_retention_ttls(
        ch,
        g.effective_logs() as u32,
        g.effective_metrics() as u32,
        g.effective_apm() as u32,
    )
    .await
}

/// AUDIT EXEMPTION: this enforcer only ever touches the telemetry tables
/// (logs/spans/metrics*/rum*) listed explicitly in `enforce_retention` and
/// below, driven by per-tenant override rows from `list_all_tenant_retention()`.
/// `observability.audit_events` is never in any of those lists and the reserved
/// `_audit` tenant has no retention overrides, so audit data is governed solely
/// by the table's own long TTL (RUSH_AUDIT_RETENTION_DAYS, default 730d) and is
/// never deleted by tenant retention.
///
/// All tenants' overrides for a table go into one mutation (ClickHouse refuses
/// new mutations past `number_of_mutations_to_throw`, 1000 by default). The
/// blanket overrides use UTC days. Selective rules use the time of this check.
async fn enforce_tenant_retention(
    ch: &Client,
    config: &RushConfig,
    config_db: &ConfigDb,
    done: &mut Option<DailyOverrides>,
    run: &mut Run,
) -> anyhow::Result<()> {
    let dry_run = config.retention.enforcer.dry_run;

    let overrides = config_db.list_all_tenant_retention().await?;
    let policies = config_db.list_tenant_retention_rules().await?;
    if overrides.is_empty() && policies.is_empty() {
        *done = None;
        return Ok(());
    }

    tracing::debug!(
        engine = "retention",
        tenant_overrides = overrides.len(),
        "processing tenant retention overrides"
    );

    // Caps come from the global-retention store (falling back to rush.toml only
    // if the store hasn't been seeded yet).
    let store = config_db.get_global_retention().await?;
    let caps = GlobalCaps {
        metrics: store
            .map(|g| g.effective_metrics())
            .unwrap_or(config.effective_metrics_ttl_days() as i32),
        traces: store
            .map(|g| g.effective_apm())
            .unwrap_or(config.effective_traces_ttl_days() as i32),
        logs: store
            .map(|g| g.effective_logs())
            .unwrap_or(config.effective_logs_ttl_days() as i32),
    };

    // Freeze one cutoff for the count and DELETE, including every split batch.
    let now = time::OffsetDateTime::now_utc();
    let daily = DailyOverrides {
        day: now.date(),
        overrides,
        caps,
    };
    let due = if done.as_ref() == Some(&daily) {
        &[][..]
    } else {
        &daily.overrides
    };
    let statements = tenant_delete_plan(due, &policies, caps, now);
    for (id, name, _) in &policies {
        run.alias(id, name);
    }
    let mut all_ok = true;
    for deletion in &statements {
        all_ok &= run.execute(ch, deletion, dry_run).await;
    }
    anyhow::ensure!(all_ok, "one or more tenant retention deletes failed");
    *done = Some(daily);
    Ok(())
}

#[derive(PartialEq, Eq)]
struct DailyOverrides {
    day: time::Date,
    overrides: Vec<(String, String, i32)>,
    caps: GlobalCaps,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GlobalCaps {
    metrics: i32,
    traces: i32,
    logs: i32,
}

/// Keeps each mutation well under ClickHouse's 256 KiB `max_query_size`.
const MAX_TENANT_DELETE_SQL: usize = 100_000;

// Use the same extraction for suggestions and mutations. A key may be on
// the log/span itself or on its resource, and both values can be present.
fn metadata_values(signal: &str, key: &str) -> Option<String> {
    use crate::query_builder::json_attribute;
    let columns = match signal {
        "logs" => {
            let key = esc(key);
            format!("LogAttributes['{key}'], ResourceAttributes['{key}']")
        }
        "traces" => format!(
            "{}, {}",
            json_attribute("attributes", key),
            json_attribute("resource_attributes", key)
        ),
        _ => return None,
    };
    Some(format!("arrayFilter(v -> notEmpty(v), [{columns}])"))
}

fn search_column(signal: &str, key: &str) -> Option<String> {
    if !crate::config::retention_search_field(signal, key) {
        return None;
    }
    Some(if signal == "logs" {
        super::queries::logs::resolve_log_field(key)
    } else if let Some(path) = key.strip_prefix("resource.") {
        crate::query_builder::json_attribute("resource_attributes", path)
    } else {
        crate::query_builder::resolve_field(key)
    })
}

pub(crate) async fn retention_metadata(
    ch: &Client,
    id: &str,
    name: &str,
    signal: &str,
    key: Option<&str>,
    field: Option<&str>,
    prefix: &str,
) -> anyhow::Result<Vec<String>> {
    let (source, order, keys) = match signal {
        "logs" => (
            "FROM logs
             PREWHERE tenant_id = ? AND TimestampDate >= today() - 1 AND Timestamp >= now() - INTERVAL 24 HOUR",
            "ORDER BY TimestampDate DESC, TimestampTime DESC, Timestamp DESC",
            "arrayConcat(mapKeys(LogAttributes), mapKeys(ResourceAttributes))",
        ),
        "traces" => (
            "FROM spans
             PREWHERE tenant_id = ? AND timestamp >= now() - INTERVAL 24 HOUR",
            "ORDER BY timestamp DESC",
            "arrayConcat(JSONExtractKeys(attributes), JSONExtractKeys(resource_attributes))",
        ),
        _ => anyhow::bail!("unsupported metadata signal"),
    };
    let service = field == Some("service_name");
    let (sql, limit) = if service {
        // Search the low-cardinality service column before limiting results. Sampling
        // the newest records first hides quieter services on busy tenants.
        let column = if signal == "logs" {
            "ServiceName"
        } else {
            "service_name"
        };
        (
            format!(
                "SELECT DISTINCT CAST({column} AS String) AS item {source}
            WHERE length(item) BETWEEN 1 AND 256 AND startsWith(lowerUTF8(item), lowerUTF8(?))
            ORDER BY item LIMIT 40"
            ),
            40,
        )
    } else {
        let (items, max_length, limit) = match (key, field) {
            (_, Some(field)) => {
                let column = search_column(signal, field)
                    .ok_or_else(|| anyhow::anyhow!("unsupported field"))?;
                (format!("[toString({column})]"), 256, 40)
            }
            (Some(key), None) => (
                metadata_values(signal, key)
                    .ok_or_else(|| anyhow::anyhow!("unsupported signal"))?,
                256,
                40,
            ),
            (None, None) => (keys.to_string(), 128, 200),
        };
        (format!(
            "SELECT item FROM (SELECT arrayJoin(arrayDistinct(items)) AS item FROM (SELECT {items} AS items {source} {order} LIMIT 2000))
             WHERE length(item) BETWEEN 1 AND {max_length}
             GROUP BY item ORDER BY count() DESC, item LIMIT {limit}"
        ), limit)
    };
    let mut suggestions = Vec::new();
    // Historical rows may use the tenant ID. Keep both reads behind the row policy.
    for tenant in [name, id] {
        let query = crate::tenant_query(ch, &sql, tenant).bind(tenant);
        let query = if service { query.bind(prefix) } else { query };
        let rows = query.fetch_all::<String>().await?;
        for item in rows {
            if item.trim() == item
                && !item.contains(char::is_control)
                && !suggestions.contains(&item)
            {
                suggestions.push(item);
            }
        }
        if name == id || suggestions.len() >= limit {
            break;
        }
    }
    suggestions.truncate(limit);
    Ok(suggestions)
}

// Only fixed column names and operators enter a mutation. Never search arbitrary
// message text for URLs: mentioning a route is not a request to that route.
fn rule_filter(
    signal: &str,
    field: &str,
    key: Option<&str>,
    op: &str,
    value: &str,
) -> Option<String> {
    let raw = value;
    let value = esc(value);
    let compare = |col: &str| match op {
        "eq" => Some(format!("{col} = '{value}'")),
        "neq" if field != "url" => Some(format!("{col} != '{value}'")),
        "contains" => Some(format!("position({col}, '{value}') > 0")),
        "regex" => Some(format!("match({col}, '{value}')")),
        "gt" | "gte" | "lt" | "lte" => {
            let cmp = match op {
                "gt" => ">",
                "gte" => ">=",
                "lt" => "<",
                _ => "<=",
            };
            let number = raw.parse::<f64>().ok().filter(|n| n.is_finite())?;
            Some(format!(
                "ifNull(toFloat64OrNull(toString({col})) {cmp} {number}, 0)"
            ))
        }
        _ => None,
    };
    match (signal, field) {
        ("logs", "service_name") => compare("ServiceName"),
        ("traces", "service_name") => compare("service_name"),
        ("metrics", "metric_name") => compare("MetricName"),
        ("logs" | "traces", "explore") => {
            let key = key?;
            let column = search_column(signal, key)?;
            if matches!(op, "eq" | "neq") {
                if matches!(key, "duration_ns" | "error" | "severity_number")
                    || (signal == "traces" && key == "http_status_code")
                {
                    let number = raw.parse::<u64>().ok()?;
                    let cmp = if op == "eq" { "=" } else { "!=" };
                    return Some(format!("{column} {cmp} {number}"));
                }
                use crate::models::query::{Filter, FilterOp};
                let f = Filter {
                    field: key.into(),
                    op: if op == "eq" {
                        FilterOp::Eq
                    } else {
                        FilterOp::Ne
                    },
                    value: raw.into(),
                };
                if signal == "logs" {
                    if let Some(sql) = crate::query_builder::log_severity_condition(&column, &f) {
                        return Some(sql);
                    }
                } else if let Some(sql) = crate::query_builder::span_status_condition(&f) {
                    return Some(sql);
                }
            }
            compare(&format!("toString({column})"))
        }
        ("logs" | "traces", "metadata") => {
            let values = metadata_values(signal, key?)?;
            // Missing keys must not match a negative filter or a regex like .*.
            if op == "neq" {
                Some(format!(
                    "(notEmpty({values}) AND NOT has({values}, '{value}'))"
                ))
            } else {
                Some(format!("arrayExists(v -> {}, {values})", compare("v")?))
            }
        }
        ("logs" | "traces", "url") => {
            let is_url = format!(
                "p -> p.1 IN ('url.full','url.path','http.url','http.route','http.target','http.path','request.url','request_uri','http_path','url','path') AND notEmpty(p.2) AND {}",
                compare("p.2")?
            );
            if signal == "logs" {
                Some(format!(
                    "(arrayExists({is_url}, arrayZip(mapKeys(LogAttributes), mapValues(LogAttributes))) OR (startsWith(trimLeft(Body), '{{') AND arrayExists({is_url}, JSONExtractKeysAndValues(Body, 'String'))))"
                ))
            } else {
                Some(format!(
                    "((notEmpty(http_path) AND {}) OR arrayExists({is_url}, JSONExtractKeysAndValues(attributes, 'String')))",
                    compare("http_path")?
                ))
            }
        }
        _ => None,
    }
}

// Keep matches form one union. Negating each exception separately and then
// OR-ing the deletes would erase rows protected by a different exception.
fn selective_filter(
    policy: &TenantRetentionRules,
    signal: &str,
    ts: &str,
    now: time::OffsetDateTime,
) -> Option<String> {
    let older_than = |days: i32| {
        let cutoff = now - time::Duration::days(i64::from(days));
        format!("{ts} < toDateTime({}, 'UTC')", cutoff.unix_timestamp())
    };
    let conjunction = |first: Option<String>, terms: &[crate::config::RetentionTerm]| {
        let mut sql = first?;
        for term in terms {
            sql.push_str(" AND ");
            sql.push_str(&rule_filter(
                signal,
                &term.field,
                term.key.as_deref(),
                &term.op,
                &term.value,
            )?);
        }
        Some(sql)
    };
    let mut expire = Vec::new();
    let mut guard = String::new();
    if let Some(keep) = policy.keep_only.iter().find(|k| k.signal == signal) {
        if keep.matches.is_empty() {
            return None;
        }
        let protected = keep
            .matches
            .iter()
            .map(|m| {
                conjunction(
                    rule_filter(signal, &m.field, m.key.as_deref(), &m.op, &m.value),
                    &m.and,
                )
            })
            .collect::<Option<Vec<_>>>()?;
        guard = format!("NOT ({})", protected.join(" OR "));
        if keep.delete_others_after_days == 0 {
            return Some(guard);
        }
        guard.push_str(" AND ");
        expire.push(older_than(keep.delete_others_after_days));
    }
    for rule in policy.rules.iter().filter(|r| r.signal == signal) {
        let filter = conjunction(
            rule_filter(
                signal,
                &rule.field,
                rule.key.as_deref(),
                &rule.op,
                &rule.value,
            ),
            &rule.and,
        )?;
        expire.push(format!("({} AND {filter})", older_than(rule.retain_days)));
    }
    (!expire.is_empty()).then(|| format!("{guard}({})", expire.join(" OR ")))
}

/// One DELETE per table for every override shorter than its signal's global
/// cap (more only when the predicate would pass `MAX_TENANT_DELETE_SQL`).
/// Tenants with the same retention share one `IN` list.
fn tenant_delete_plan(
    overrides: &[(String, String, i32)],
    policies: &[(String, String, TenantRetentionRules)],
    caps: GlobalCaps,
    now: time::OffsetDateTime,
) -> Vec<Delete> {
    use std::collections::BTreeMap;
    // signal -> retain_days -> escaped tenant ids
    let mut grouped: BTreeMap<&str, BTreeMap<i32, Vec<String>>> = BTreeMap::new();
    for (tenant_id, signal, retain_days) in overrides {
        let global_days = match signal.as_str() {
            "metrics" => caps.metrics,
            "traces" => caps.traces,
            "logs" => caps.logs,
            other => {
                tracing::warn!(
                    engine = "retention",
                    tenant_id = %tenant_id,
                    signal = %other,
                    "unknown signal type, skipping"
                );
                continue;
            }
        };

        // Only enforce if the tenant wants SHORTER retention than global.
        // Longer retention is not possible — the global TTL already dropped the data.
        if *retain_days >= global_days {
            tracing::debug!(
                engine = "retention",
                tenant_id = %tenant_id,
                signal = %signal,
                retain_days = retain_days,
                global_days = global_days,
                "tenant retention >= global, skipping"
            );
            continue;
        }
        grouped
            .entry(signal.as_str())
            .or_default()
            .entry(*retain_days)
            .or_default()
            .push(tenant_id.clone());
    }

    for (_, _, policy) in policies {
        for rule in &policy.rules {
            grouped.entry(&rule.signal).or_default();
        }
        for keep in &policy.keep_only {
            grouped.entry(&keep.signal).or_default();
        }
    }
    let mut statements = Vec::new();
    for (signal, by_days) in grouped {
        for (table, ts) in tenant_tables(signal) {
            let prefix = format!("ALTER TABLE observability.{table} DELETE WHERE ");
            let mut predicates = Vec::new();
            for (days, tenants) in &by_days {
                let cutoff = now.date() - time::Duration::days(i64::from(*days));
                // Chunks keep one predicate from passing the size limit on its own.
                for chunk in tenants.chunks(1000) {
                    let ids = chunk
                        .iter()
                        .map(|id| format!("'{}'", esc(id)))
                        .collect::<Vec<_>>();
                    predicates.push((
                        format!(
                            "(toDate({ts}) < toDate('{cutoff}') AND tenant_id IN ({}))",
                            ids.join(", ")
                        ),
                        chunk.to_vec(),
                    ));
                }
            }
            // APM rules target individual spans. RUM only inherits the blanket cap.
            if signal != "traces" || *table == "spans" {
                // Keep a partially expired rollup until its newest samples expire.
                let as_of = if table.ends_with("_1h") {
                    now.replace_time(time::Time::from_hms(now.hour(), 0, 0).unwrap())
                } else if table.ends_with("_1m") {
                    now.replace_second(0).unwrap()
                } else {
                    now
                };
                for (id, name, policy) in policies {
                    if let Some(filter) = selective_filter(policy, signal, ts, as_of) {
                        predicates.push((
                            format!(
                                "(tenant_id IN ('{}', '{}') AND {filter})",
                                esc(id),
                                esc(name)
                            ),
                            vec![id.clone()],
                        ));
                    }
                }
            }
            let empty = || Delete {
                table,
                predicate: String::new(),
                tenants: Vec::new(),
            };
            let mut batch = empty();
            for (predicate, targets) in predicates {
                if !batch.predicate.is_empty()
                    && prefix.len() + batch.predicate.len() + predicate.len() + 4
                        > MAX_TENANT_DELETE_SQL
                {
                    statements.push(batch);
                    batch = empty();
                }
                if !batch.predicate.is_empty() {
                    batch.predicate.push_str(" OR ");
                }
                batch.predicate.push_str(&predicate);
                batch.tenants.extend(targets);
            }
            if !batch.predicate.is_empty() {
                batch.tenants.sort_unstable();
                batch.tenants.dedup();
                statements.push(batch);
            }
        }
    }
    statements
}

/// The tables a tenant's retention override deletes from, with each table's
/// timestamp column.
fn tenant_tables(signal: &str) -> &'static [(&'static str, &'static str)] {
    match signal {
        // Rollups too: reads over long ranges are served from them, and they
        // keep Attributes and values as long as raw or longer.
        "metrics" => &[
            ("metrics_gauge", "TimeUnix"),
            ("metrics_sum", "TimeUnix"),
            ("metrics_histogram", "TimeUnix"),
            ("metrics_exp_histogram", "TimeUnix"),
            ("metrics_summary", "TimeUnix"),
            ("metrics_gauge_1m", "bucket"),
            ("metrics_sum_1m", "bucket"),
            ("metrics_gauge_1h", "bucket"),
            ("metrics_sum_1h", "bucket"),
        ],
        // spans is the single wide table (spans_raw was removed). RUM is
        // governed by the apm cap too (per product decision).
        "traces" => &[
            ("spans", "timestamp"),
            ("rum", "Timestamp"),
            ("rum_replay", "chunk_ts"),
        ],
        "logs" => &[("logs", "Timestamp")],
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AttributeMatch;

    fn tenant_retention_statements(
        overrides: &[(String, String, i32)],
        policies: &[(String, String, TenantRetentionRules)],
        caps: GlobalCaps,
        now: time::OffsetDateTime,
    ) -> Vec<String> {
        tenant_delete_plan(overrides, policies, caps, now)
            .iter()
            .map(Delete::sql)
            .collect()
    }

    #[test]
    fn tenant_metric_retention_covers_the_rollups() {
        let tables = tenant_tables("metrics");
        for rollup in [
            "metrics_gauge_1m",
            "metrics_sum_1m",
            "metrics_gauge_1h",
            "metrics_sum_1h",
        ] {
            assert!(tables.contains(&(rollup, "bucket")), "{rollup} missing");
        }
        assert!(tables.contains(&("metrics_gauge", "TimeUnix")));
        // Every metric table with a TTL is covered.
        assert_eq!(tables.len(), 9);
        assert_eq!(tenant_tables("traces")[0], ("spans", "timestamp"));
        assert_eq!(tenant_tables("logs"), &[("logs", "Timestamp")]);
    }

    #[test]
    fn gateway_expires_after_24_hours_and_the_cutoff_advances_within_the_day() {
        let policy: TenantRetentionRules = serde_json::from_value(serde_json::json!({
            "rules": [{"signal":"logs", "field":"service_name", "op":"eq", "value":"gateway", "retain_days":1}]
        })).unwrap();
        let now = time::macros::datetime!(2026-12-30 15:26:07 UTC);
        for hour in [0, 1] {
            let check = now + time::Duration::hours(hour);
            let cutoff = check.unix_timestamp() - 86_400;
            assert_eq!(
                selective_filter(&policy, "logs", "Timestamp", check).unwrap(),
                format!("((Timestamp < toDateTime({cutoff}, 'UTC') AND ServiceName = 'gateway'))")
            );
        }
    }

    #[test]
    fn selective_retention_is_scoped_and_uses_independent_cutoffs() {
        let rules: TenantRetentionRules = serde_json::from_value(serde_json::json!({"rules": [
            {"signal":"logs","field":"service_name","op":"neq","value":"pay'ments?","retain_days":90},
            {"signal":"logs","field":"url","op":"contains","value":"/health","retain_days":7},
            {"signal":"traces","field":"url","op":"contains","value":"/health","retain_days":7},
            {"signal":"metrics","field":"metric_name","op":"regex","value":"^node_.*","retain_days":28}
        ]})).unwrap();
        rules.validate().unwrap();
        let sql = tenant_retention_statements(
            &[],
            &[("id".into(), "shop".into(), rules)],
            GlobalCaps {
                logs: 365,
                traces: 365,
                metrics: 365,
            },
            time::macros::datetime!(2026-12-29 15:26:07 UTC),
        );
        assert_eq!(sql.len(), 11);
        assert!(
            sql.iter()
                .all(|s| s.contains("tenant_id IN ('id', 'shop')")
                    && !s.contains("observability.rum"))
        );
        let logs = &sql[0];
        assert_eq!(logs.matches("tenant_id IN").count(), 1);
        assert!(logs.contains(r"ServiceName != 'pay''ments\x3F'"));
        for cutoff in [
            time::macros::datetime!(2026-09-30 15:26:07 UTC),
            time::macros::datetime!(2026-12-22 15:26:07 UTC),
        ] {
            assert!(logs.contains(&format!(
                "Timestamp < toDateTime({}, 'UTC')",
                cutoff.unix_timestamp()
            )));
        }
        assert!(logs.contains("LogAttributes") && logs.contains("JSONExtractKeysAndValues(Body"));
        assert_eq!(
            sql.iter()
                .filter(|s| s.contains("match(MetricName, '^node_.*')"))
                .count(),
            9
        );
        for (table, cutoff) in [
            (
                "metrics_gauge",
                time::macros::datetime!(2026-12-01 15:26:07 UTC),
            ),
            (
                "metrics_gauge_1m",
                time::macros::datetime!(2026-12-01 15:26:00 UTC),
            ),
            (
                "metrics_gauge_1h",
                time::macros::datetime!(2026-12-01 15:00:00 UTC),
            ),
        ] {
            let query = sql
                .iter()
                .find(|s| s.contains(&format!(".{table} DELETE")))
                .unwrap();
            assert!(query.contains(&format!("toDateTime({}, 'UTC')", cutoff.unix_timestamp())));
        }
        let spans = sql.last().unwrap();
        assert!(
            spans.contains("position(http_path, '/health')")
                && spans.contains("JSONExtractKeysAndValues(attributes")
        );
    }

    #[test]
    fn retention_searches_match_all_terms_within_each_alternative() {
        let mut raw = serde_json::json!({
            "rules": [{"signal":"traces","retain_days":7,"field":"explore","key":"status","op":"eq","value":"error","and":[
                {"field":"explore","key":"duration_ns","op":"gte","value":"1000"},
                {"field":"explore","key":"attributes.http.route","op":"eq","value":"/pay"}
            ]}],
            "keep_only":[{"signal":"logs","delete_others_after_days":90,"matches":[
                {"field":"service_name","op":"eq","value":"payments","and":[
                    {"field":"explore","key":"level","op":"eq","value":"error"}
                ]},
                {"field":"explore","key":"resource.team","op":"eq","value":"billing"}
            ]}]
        });
        let parse = |v| serde_json::from_value::<TenantRetentionRules>(v).unwrap();
        let policy = parse(raw.clone());
        policy.validate().unwrap();
        let today = time::macros::datetime!(2026-12-29 15:26:07 UTC);
        let logs = selective_filter(&policy, "logs", "Timestamp", today).unwrap();
        assert!(logs.starts_with("NOT (ServiceName = 'payments' AND upper(SeverityText) = 'ERROR' OR toString(ResourceAttributes['team']) = 'billing') AND "));
        let spans = selective_filter(&policy, "traces", "timestamp", today).unwrap();
        assert!(spans.contains("status IN ('STATUS_CODE_ERROR', 'ERROR') AND "));
        assert!(
            spans.contains(">= 1000, 0) AND ")
                && spans.contains("JSONExtractString(attributes, 'http.route')")
        );
        let extra = &mut raw["keep_only"][0]["matches"][0]["and"][0];
        extra["key"] = serde_json::json!("tenant_id");
        let unsupported = parse(raw.clone());
        assert!(unsupported.validate().is_err());
        assert!(selective_filter(&unsupported, "logs", "Timestamp", today).is_none());
        for (field, op, value) in [
            ("level", "neq", "error"),
            ("level", "gt", "1"),
            ("severity_number", "lt", "NaN"),
            ("severity_number", "gt", "five"),
            ("attributes.wrong", "eq", "test"),
        ] {
            raw["keep_only"][0]["matches"][0]["and"][0] =
                serde_json::json!({"field":"explore","key":field,"op":op,"value":value});
            assert!(parse(raw.clone()).validate().is_err());
        }
        raw["keep_only"][0]["matches"][0]["and"] = serde_json::json!(vec![
            serde_json::json!({"field":"service_name","op":"eq","value":"payments"});
            32
        ]);
        assert!(parse(raw).validate().unwrap_err().contains("32"));
    }

    #[test]
    fn keep_lists_protect_every_match_even_from_earlier_deletes() {
        let policy: TenantRetentionRules = serde_json::from_value(serde_json::json!({
            "rules": [{"signal":"logs","field":"url","op":"contains","value":"/health","retain_days":7}],
            "keep_only": [
                {"signal":"logs","delete_others_after_days":90,"matches":[
                    {"field":"service_name","op":"eq","value":"payments"},
                    {"field":"service_name","op":"eq","value":"billing"}
                ]},
                {"signal":"traces","delete_others_after_days":0,"matches":[
                    {"field":"service_name","op":"eq","value":"payments"}
                ]},
                {"signal":"metrics","delete_others_after_days":28,"matches":[
                    {"field":"metric_name","op":"regex","value":"^keep_.*"}
                ]}
            ]
        })).unwrap();
        policy.validate().unwrap();
        assert_eq!(policy.rule_count(), 4);
        let today = time::macros::datetime!(2026-12-29 15:26:07 UTC);
        let logs = selective_filter(&policy, "logs", "Timestamp", today).unwrap();
        assert!(logs.starts_with(&format!("NOT (ServiceName = 'payments' OR ServiceName = 'billing') AND (Timestamp < toDateTime({}, 'UTC') OR (Timestamp < toDateTime({}, 'UTC') AND ",
            time::macros::datetime!(2026-09-30 15:26:07 UTC).unix_timestamp(),
            time::macros::datetime!(2026-12-22 15:26:07 UTC).unix_timestamp())));
        let sql = tenant_retention_statements(
            &[],
            &[("id".into(), "shop".into(), policy)],
            GlobalCaps {
                logs: 365,
                traces: 365,
                metrics: 365,
            },
            today,
        );
        assert_eq!(sql.len(), 11);
        assert_eq!(
            sql.last().unwrap(),
            "ALTER TABLE observability.spans DELETE WHERE (tenant_id IN ('id', 'shop') AND NOT (service_name = 'payments'))"
        );
        assert_eq!(
            sql.iter()
                .filter(|s| s.contains("NOT (match(MetricName, '^keep_.*'))"))
                .count(),
            9
        );
    }

    #[test]
    fn invalid_keep_lists_cannot_become_unconditional_deletes() {
        let keep = serde_json::json!({"signal":"logs","delete_others_after_days":0,"matches":[
            {"field":"service_name","op":"eq","value":"payments"}
        ]});
        let valid = |lists| {
            serde_json::from_value::<TenantRetentionRules>(
                serde_json::json!({"rules":[],"keep_only":lists}),
            )
            .is_ok_and(|p| p.validate().is_ok())
        };
        assert!(valid(serde_json::json!([keep])));
        assert!(!valid(serde_json::json!([keep, keep])));
        for matches in [
            serde_json::json!([]),
            serde_json::json!([{"field":"service_name","op":"neq","value":"payments"}]),
            serde_json::json!([{"field":"service_name","op":"eq","value":""}]),
            serde_json::json!([{"field":"url","op":"regex","value":"["}]),
        ] {
            let mut item = keep.clone();
            item["matches"] = matches;
            assert!(!valid(serde_json::json!([item])));
        }
        let mut item = keep.clone();
        item.as_object_mut()
            .unwrap()
            .remove("delete_others_after_days");
        assert!(!valid(serde_json::json!([item])));
    }

    #[test]
    fn metadata_is_scoped_validated_and_escaped() {
        let mut policy: TenantRetentionRules = serde_json::from_value(serde_json::json!({
            "rules": [{"signal":"traces","field":"metadata","key":"kubernetes.deployment","op":"regex","value":"^pay","retain_days":7}],
            "keep_only": [{"signal":"logs","delete_others_after_days":90,"matches":[
                {"field":"metadata","key":"kubernetes.deployment","op":"eq","value":"payments"}
            ]}]
        })).unwrap();
        policy.validate().unwrap();
        let today = time::macros::datetime!(2026-12-29 15:26:07 UTC);
        let logs = selective_filter(&policy, "logs", "Timestamp", today).unwrap();
        assert!(logs.contains("NOT (arrayExists(v -> v = 'payments'"));
        assert!(logs.contains(
            "LogAttributes['kubernetes.deployment'], ResourceAttributes['kubernetes.deployment']"
        ));
        let spans = selective_filter(&policy, "traces", "timestamp", today).unwrap();
        assert!(spans.contains("match(v, '^pay')"));
        assert!(spans.contains("JSONExtractString(attributes, 'kubernetes.deployment')"));
        assert!(
            spans.contains("JSONExtractString(resource_attributes, 'kubernetes', 'deployment')")
        );
        assert!(
            rule_filter("logs", "metadata", Some("a'b?"), "neq", "x")
                .unwrap()
                .contains(r"LogAttributes['a''b\x3F']")
        );
        for key in [
            None,
            Some(""),
            Some(" x"),
            Some("a\nb"),
            Some("x".repeat(129).as_str()),
        ] {
            policy.keep_only[0].matches[0].key = key.map(str::to_owned);
            assert!(policy.validate().is_err());
        }
        policy.keep_only[0].matches[0].key = Some("k8s.deployment.name".into());
        policy.rules[0].signal = "metrics".into();
        assert!(policy.validate().is_err());
        policy.rules[0].field = "metric_name".into();
        assert!(policy.validate().is_err());
    }

    #[test]
    fn rejects_ambiguous_or_invalid_retention_rules() {
        let mut policy: TenantRetentionRules =
            serde_json::from_value(serde_json::json!({"rules": [
                {"signal":"logs","field":"url","op":"neq","value":"/health","retain_days":7}
            ]}))
            .unwrap();
        assert!(policy.validate().is_err());
        policy.rules[0].op = "contains".into();
        assert!(policy.validate().is_ok());
        policy.rules[0].signal = "metrics".into();
        assert!(policy.validate().is_err());
        policy.rules[0].field = "metric_name".into();
        policy.rules[0].op = "regex".into();
        for value in ["", " ", "(", " x", "ab\nc", &"a".repeat(257)] {
            policy.rules[0].value = value.into();
            assert!(policy.validate().is_err());
        }
        policy.rules[0].value = "^node_".into();
        for days in [0, -1, 3651] {
            policy.rules[0].retain_days = days;
            assert!(policy.validate().is_err());
        }
    }

    #[test]
    fn tenant_overrides_share_one_mutation_per_table() {
        let caps = GlobalCaps {
            metrics: 30,
            traces: 30,
            logs: 30,
        };
        let today = time::macros::datetime!(2026-11-27 00:00 UTC);
        // 1000 tenants used to mean 1000 mutations on each metric table every hour.
        let mut overrides: Vec<(String, String, i32)> = (0..1000)
            .map(|i| (format!("t{i}"), "metrics".to_string(), 7 + i % 2))
            .collect();
        overrides.push(("o'k".into(), "logs".into(), 3));
        overrides.push(("long".into(), "logs".into(), 90));
        overrides.push(("x".into(), "bogus".into(), 1));
        let sql = tenant_retention_statements(&overrides, &[], caps, today);
        assert_eq!(sql.len(), 10, "logs + 9 metric tables");
        let gauge = &sql[1];
        assert!(gauge.starts_with("ALTER TABLE observability.metrics_gauge DELETE WHERE "));
        assert!(
            gauge.contains("(toDate(TimeUnix) < toDate('2026-11-20') AND tenant_id IN ('t0', ")
        );
        assert!(
            gauge.contains(" OR (toDate(TimeUnix) < toDate('2026-11-19') AND tenant_id IN ('t1', ")
        );
        assert!(sql.iter().any(|s| {
            s.starts_with("ALTER TABLE observability.metrics_sum_1h DELETE WHERE (toDate(bucket)")
        }));
        assert_eq!(
            sql[0],
            "ALTER TABLE observability.logs DELETE WHERE (toDate(Timestamp) < toDate('2026-11-24') AND tenant_id IN ('o''k'))"
        );
        // Same input, same statements: the next hourly run sends nothing.
        assert_eq!(
            tenant_retention_statements(&overrides, &[], caps, today),
            sql
        );
        assert_ne!(
            tenant_retention_statements(&overrides, &[], caps, today + time::Duration::DAY),
            sql
        );
    }

    #[test]
    fn tenant_deletes_split_before_the_query_size_limit() {
        let caps = GlobalCaps {
            metrics: 30,
            traces: 30,
            logs: 30,
        };
        let overrides: Vec<(String, String, i32)> = (0..20_000)
            .map(|i| (format!("tenant-{i:08}"), "logs".to_string(), 1 + i % 3))
            .collect();
        let sql = tenant_retention_statements(
            &overrides,
            &[],
            caps,
            time::macros::datetime!(2026-11-27 00:00 UTC),
        );
        assert!(sql.len() > 1);
        assert!(sql.iter().all(|s| s.len() <= MAX_TENANT_DELETE_SQL));
        let tenants: usize = sql.iter().map(|s| s.matches("'tenant-").count()).sum();
        assert_eq!(tenants, 20_000);
    }

    #[test]
    fn rule_values_are_escaped_as_sql_literals() {
        let metric = MetricRetentionRule {
            name: Some("o'k*".into()),
            name_regex: Some(r"^http_\d+?$".into()),
            labels: [("en'v".to_string(), "pr?d".to_string())].into(),
            retain_days: 1,
        };
        assert_eq!(
            build_metric_where(&metric),
            r"MetricName LIKE 'o''k%' AND match(MetricName, '^http_\\d+\x3F$') AND Attributes['en''v'] = 'pr\x3Fd'"
        );
        let trace = TraceRetentionRule {
            service_name: Some("o'brien".into()),
            attribute: Some(AttributeMatch {
                key: "team?".into(),
                value: "a'b".into(),
            }),
            retain_days: 1,
        };
        assert_eq!(
            build_trace_where_wide(&trace).unwrap(),
            r"service_name = 'o''brien' AND JSONExtractString(attributes, 'team\x3F') = 'a''b'"
        );
    }
}
