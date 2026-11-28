use crate::clickhouse_config::ConfigDb;
use crate::engine_metrics::{EvaluationObservation, EvaluationOutcome};
use crate::models::detection::DetectionRule;
use crate::timestamps::{TimestampExt, parse_rfc3339};
use clickhouse::Client;
use std::sync::Arc;

/// Max rules evaluated concurrently per cycle (bounds parallel CH data queries).
const ENGINE_CONCURRENCY: usize = 6;
/// Flush `last_eval_at` to the config table once per this many evals per rule.
const EVAL_FLUSH_EVERY: u32 = 10;

/// Spawn the SIEM detection engine as a background task.
/// Runs every 60 seconds, evaluating all enabled detection rules that are due.
pub fn spawn(
    ch: Client,
    config_db: Arc<ConfigDb>,
    self_metrics: Arc<crate::self_metrics::SelfMetrics>,
    lease: Arc<crate::leader::EngineLease>,
    smtp_config: crate::alert_engine::SmtpConfig,
) {
    tokio::spawn(async move {
        let notifier = crate::alert_engine::Notifier::new(smtp_config);
        tracing::info!(
            engine = "siem",
            interval_secs = 60,
            "detection engine started"
        );

        let mut eval_state = crate::eval_state::EvalState::new(EVAL_FLUSH_EVERY);
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            if !lease.is_leader() {
                continue;
            }
            let start = std::time::Instant::now();
            let cycle = run_detection_cycle(&ch, &config_db, &notifier, &mut eval_state);
            let ok = match crate::leader::fenced(lease.clone(), cycle).await {
                Ok(()) => true,
                Err(e) => {
                    tracing::error!(error = %e, engine = "siem", "detection cycle failed");
                    false
                }
            };
            self_metrics.record_engine("siem_engine", start.elapsed().as_millis() as u64, ok);
        }
    });
}

async fn run_detection_cycle(
    ch: &Client,
    config_db: &ConfigDb,
    notifier: &crate::alert_engine::Notifier,
    eval_state: &mut crate::eval_state::EvalState,
) -> anyhow::Result<()> {
    use futures_util::StreamExt;

    let now = time::OffsetDateTime::now_utc();
    let now_str = now.utc_seconds();

    let rules = config_db.list_enabled_detection_rules().await?;
    if rules.is_empty() {
        crate::engine_metrics::due(config_db.self_metrics(), "siem_engine", 0);
        tracing::debug!(engine = "siem", "tick -- no enabled detection rules");
        return Ok(());
    }

    // Due = DB-side last_eval_at check (coarse: flushed 1-in-N) AND in-memory
    // check ⇒ max(db, mem) + interval <= now semantics. The in-memory state
    // also paces retries after evaluation errors, replacing the old
    // write-last_eval_at-on-error round-trip.
    let jobs: Vec<(DetectionRule, bool)> = rules
        .into_iter()
        .filter(|r| is_rule_due(r, &now) && eval_state.is_due(&r.id, now, r.interval_secs))
        .map(|r| {
            let flush = eval_state.should_flush(&r.id);
            (r, flush)
        })
        .collect();

    crate::engine_metrics::due(config_db.self_metrics(), "siem_engine", jobs.len());
    let evaluated = jobs.len() as u32;
    let now_str_ref = now_str.as_str();

    let outcomes: Vec<(String, bool, bool, bool)> =
        futures_util::stream::iter(jobs.into_iter().map(|(rule, should_flush)| async move {
            let mut observation =
                EvaluationObservation::new(config_db.self_metrics(), "siem_engine");
            let evaluated = crate::query_governor::run_background(
                &rule.tenant_id,
                evaluate_rule(
                    ch,
                    config_db,
                    notifier,
                    &rule,
                    &now,
                    now_str_ref,
                    should_flush,
                ),
            )
            .await;
            match evaluated {
                Ok(Ok((did_fire, persisted))) => {
                    observation.finish(EvaluationOutcome::Completed);
                    (rule.id, did_fire, persisted, false)
                }
                Ok(Err(e)) => {
                    observation.finish(EvaluationOutcome::Error);
                    tracing::warn!(
                        error = %e,
                        engine = "siem",
                        rule_name = %rule.name,
                        rule_id = %rule.id,
                        "rule evaluation failed"
                    );
                    (rule.id, false, false, true)
                }
                Err(e) => {
                    observation.finish(EvaluationOutcome::AdmissionRejected);
                    tracing::warn!(
                        error = ?e,
                        engine = "siem",
                        rule_name = %rule.name,
                        rule_id = %rule.id,
                        "rule evaluation admission rejected"
                    );
                    (rule.id, false, false, true)
                }
            }
        }))
        .buffer_unordered(ENGINE_CONCURRENCY)
        .collect()
        .await;

    let mut fired = 0u32;
    let mut failures = 0;
    for (id, did_fire, persisted, failed) in outcomes {
        failures += usize::from(failed);
        if did_fire {
            fired += 1;
        }
        eval_state.record(id, now, persisted);
    }

    if evaluated > 0 {
        tracing::info!(
            engine = "siem",
            rules_evaluated = evaluated,
            rules_triggered = fired,
            "detection cycle completed"
        );
    } else {
        tracing::debug!(engine = "siem", "tick -- no rules due");
    }

    anyhow::ensure!(
        failures == 0,
        "{failures} detection evaluation job(s) failed"
    );
    Ok(())
}

fn is_rule_due(rule: &DetectionRule, now: &time::OffsetDateTime) -> bool {
    match &rule.last_eval_at {
        None => true, // never evaluated
        Some(last_eval) => {
            let parsed = parse_rfc3339(last_eval);
            match parsed {
                Ok(dt) => {
                    let elapsed = (*now - dt).whole_seconds();
                    elapsed >= rule.interval_secs
                }
                Err(_) => true, // can't parse, run it
            }
        }
    }
}

/// Evaluate one detection rule. Returns (did_fire, persisted_to_db).
async fn evaluate_rule(
    ch: &Client,
    config_db: &ConfigDb,
    notifier: &crate::alert_engine::Notifier,
    rule: &DetectionRule,
    now: &time::OffsetDateTime,
    now_str: &str,
    should_flush: bool,
) -> anyhow::Result<(bool, bool)> {
    let window_end = *now;
    // A stored out-of-range window would panic and stop the engine for every tenant.
    let window_start = window_end
        .checked_sub(time::Duration::seconds(rule.window_secs))
        .ok_or_else(|| anyhow::anyhow!("window_secs {} is out of range", rule.window_secs))?;

    let window_start_str = window_start.clickhouse_seconds();
    let window_end_str = window_end.clickhouse_seconds();

    let compiled = crate::detection_query::compile_count_query(
        &rule.query_sql,
        &rule.tenant_id,
        &window_start_str,
        &window_end_str,
    )?;

    tracing::debug!(
        engine = "siem",
        rule_name = %rule.name,
        tenant_id = %rule.tenant_id,
        window_secs = rule.window_secs,
        "evaluating rule"
    );

    let match_count =
        crate::detection_query::execute_count(ch, &compiled, &rule.tenant_id).await? as i64;
    let did_fire = match_count >= rule.threshold;

    if did_fire {
        // Fires persist last_triggered_at immediately, from the rule row we
        // already hold (no SELECT…FINAL re-read).
        fire_detection(config_db, notifier, rule, match_count, "[]", now_str).await;
        config_db
            .persist_detection_rule_eval(rule, now_str, Some(now_str))
            .await?;
        return Ok((true, true));
    }

    // No fire: only flush last_eval_at on the coarse cadence.
    if should_flush {
        config_db
            .persist_detection_rule_eval(rule, now_str, None)
            .await?;
        return Ok((false, true));
    }

    Ok((false, false))
}

/// Fire a detection: create an event and send notifications.
async fn fire_detection(
    config_db: &ConfigDb,
    notifier: &crate::alert_engine::Notifier,
    rule: &DetectionRule,
    match_count: i64,
    sample_data: &str,
    now_str: &str,
) {
    let event_id = uuid::Uuid::new_v4().to_string();

    tracing::info!(
        engine = "siem",
        event = "rule_fired",
        rule_name = %rule.name,
        tenant_id = %rule.tenant_id,
        severity = %rule.severity,
        match_count = match_count,
        "detection rule fired"
    );

    if let Err(e) = config_db
        .create_detection_event(
            &event_id,
            &rule.id,
            &rule.tenant_id,
            &rule.severity,
            match_count,
            sample_data,
        )
        .await
    {
        tracing::error!(error = %e, engine = "siem", rule_name = %rule.name, "failed to create detection event");
    }

    // Send notifications through configured channels
    let channel_ids: Vec<String> = serde_json::from_str(&rule.channels).unwrap_or_default();
    if channel_ids.is_empty() {
        return;
    }

    let message = format!(
        "[SIEM Detection] Rule '{}' fired (severity={}, match_count={}, tenant={})",
        rule.name, rule.severity, match_count, rule.tenant_id,
    );
    // Webhook receivers written for the old detection payload keep their fields.
    let webhook_fields = serde_json::json!({
        "detection_rule": rule.name,
        "severity": rule.severity,
        "tenant_id": rule.tenant_id,
        "match_count": match_count,
        "event_id": event_id,
        "fired_at": now_str,
    });
    notifier
        .notify(
            config_db,
            &rule.tenant_id,
            &channel_ids,
            &crate::alert_engine::ChannelNotification {
                source: "detection",
                signal_type: "detection",
                alert_name: &rule.name,
                message: &message,
                alert_state: "alert",
                value: match_count as f64,
                threshold: 0.0,
                condition_op: "",
                description: "",
                alert_id: &rule.id,
                // Each firing is its own incident; detections don't resolve.
                incident_key: &format!("detection:{event_id}"),
                runbook_url: "",
                webhook_fields: Some(&webhook_fields),
            },
        )
        .await;
}

/// Execute a detection rule query for dry-run / test purposes.
/// Returns (row_count, query_executed).
pub async fn test_detection_query(
    ch: &Client,
    query_sql: &str,
    tenant_id: &str,
    window_secs: i64,
) -> Result<(u64, String), crate::detection_query::DetectionQueryError> {
    let now = time::OffsetDateTime::now_utc();
    let window_start = now
        .checked_sub(time::Duration::seconds(window_secs))
        .ok_or_else(|| {
            crate::detection_query::DetectionQueryError::Invalid(
                "window_secs is out of range".to_string(),
            )
        })?
        .clickhouse_seconds();
    let window_end = now.clickhouse_seconds();

    let compiled = crate::detection_query::compile_count_query(
        query_sql,
        tenant_id,
        &window_start,
        &window_end,
    )?;
    let row_count = crate::detection_query::execute_count(ch, &compiled, tenant_id).await?;
    Ok((row_count, compiled.count_sql))
}
