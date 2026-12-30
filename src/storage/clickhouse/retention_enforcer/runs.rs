use std::collections::{BTreeMap, HashMap};

use clickhouse::Client;
use serde::{Deserialize, Serialize};

use crate::audit::{AUDIT_TENANT, AuditEvent, AuditLogger};
use crate::self_metrics::SelfMetrics;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Delete {
    pub table: &'static str,
    pub predicate: String,
    pub tenants: Vec<String>,
}

impl Delete {
    pub fn sql(&self) -> String {
        format!(
            "ALTER TABLE observability.{} DELETE WHERE {}",
            self.table, self.predicate
        )
    }

    // Rollups represent the same metric samples. Replay chunks are storage, not events.
    fn counts_events(&self) -> bool {
        !self.table.ends_with("_1m") && !self.table.ends_with("_1h") && self.table != "rum_replay"
    }

    async fn matches(&self, ch: &Client) -> clickhouse::error::Result<Vec<Matches>> {
        ch.query(&format!(
            "SELECT CAST(tenant_id AS String) AS tenant, count() AS events FROM observability.{} WHERE {} GROUP BY tenant_id",
            self.table, self.predicate
        ))
        .with_setting("use_query_cache", "0")
        .fetch_all::<Matches>()
        .await
    }
}

#[derive(clickhouse::Row, Deserialize)]
#[cfg_attr(test, derive(Serialize))]
struct Matches {
    tenant: String,
    events: u64,
}

#[derive(Default)]
struct Totals {
    events: u64,
    missing_count: bool,
    // Outstanding statements include failures and a cycle cancelled on lease loss.
    outstanding: usize,
}

#[derive(Default)]
pub(super) struct Run {
    by_tenant: BTreeMap<String, Totals>,
    aliases: HashMap<String, String>,
    attempted: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LastRun {
    pub finished_at: i64,
    pub success: bool,
    pub dry_run: bool,
    pub events_deleted: Option<u64>,
}

impl Run {
    pub fn alias(&mut self, id: &str, name: &str) {
        if id != name {
            self.aliases.insert(name.to_owned(), id.to_owned());
        }
    }

    fn tenant(&mut self, key: &str) -> &mut Totals {
        let id = self.aliases.get(key).map(String::as_str).unwrap_or(key);
        self.by_tenant.entry(id.to_owned()).or_default()
    }

    pub async fn execute(&mut self, ch: &Client, deletion: &Delete, dry_run: bool) -> bool {
        self.attempted = true;
        for id in &deletion.tenants {
            self.tenant(id).outstanding += 1;
        }
        let rows = if dry_run || !deletion.counts_events() {
            Some(Vec::new())
        } else {
            // ALTER DELETE does not return affected-row counts. Count the same
            // predicate once per batch, then credit it only after completion.
            deletion.matches(ch).await.map_err(|e| {
                tracing::warn!(engine = "retention", table = deletion.table, error = %e, "retention count unavailable");
            }).ok()
        };
        let empty =
            !dry_run && deletion.counts_events() && rows.as_ref().is_some_and(Vec::is_empty);
        if !empty && !super::execute_or_log(ch, &deletion.sql(), dry_run).await {
            return false;
        }
        for id in &deletion.tenants {
            let totals = self.tenant(id);
            totals.outstanding -= 1;
            totals.missing_count |= rows.is_none();
        }
        for row in rows.unwrap_or_default() {
            if !row.tenant.eq_ignore_ascii_case(AUDIT_TENANT) {
                self.tenant(&row.tenant).events += row.events;
            }
        }
        true
    }

    fn summaries(self, dry_run: bool, finished_at: i64) -> BTreeMap<String, LastRun> {
        self.by_tenant
            .into_iter()
            .filter(|(id, _)| !id.is_empty() && !id.eq_ignore_ascii_case(AUDIT_TENANT))
            .map(|(id, totals)| {
                let success = totals.outstanding == 0;
                (
                    id,
                    LastRun {
                        finished_at,
                        success,
                        dry_run,
                        events_deleted: (success && !totals.missing_count).then_some(totals.events),
                    },
                )
            })
            .collect()
    }

    fn record_metrics(&self, metrics: &SelfMetrics, now: i64, ok: bool, dry_run: bool) {
        // A failed later table must not erase known deletes on earlier tables.
        let deleted = self.by_tenant.values().map(|t| t.events).sum::<u64>();
        let complete = self
            .by_tenant
            .values()
            .all(|t| !t.missing_count && t.outstanding == 0);
        metrics.set_gauge("rush_retention_last_run_timestamp_seconds", &[], now as f64);
        metrics.set_gauge("rush_retention_last_run_success", &[], f64::from(ok));
        metrics.set_gauge("rush_retention_last_run_dry_run", &[], f64::from(dry_run));
        metrics.set_gauge(
            "rush_retention_last_run_tenants",
            &[],
            self.by_tenant.len() as f64,
        );
        metrics.set_gauge(
            "rush_retention_last_run_events_deleted",
            &[],
            deleted as f64,
        );
        metrics.set_gauge(
            "rush_retention_last_run_counts_complete",
            &[],
            f64::from(complete),
        );
        metrics.inc_counter("rush_retention_events_deleted_total", &[], deleted);
    }

    pub async fn finish(self, metrics: &SelfMetrics, audit: &AuditLogger, ok: bool, dry_run: bool) {
        // An unchanged hourly check must not replace the last actual sweep.
        if !self.attempted {
            return;
        }
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        self.record_metrics(metrics, now, ok, dry_run);
        let summaries = self.summaries(dry_run, now);
        // Keep tenant identities in the admin-only audit store, never in global labels.
        for (id, summary) in summaries {
            audit
                .log(
                    AuditEvent::new("retention.run", "system")
                        .tenant(&id)
                        .resource("retention", &id)
                        .outcome(if summary.success {
                            "success"
                        } else {
                            "failure"
                        })
                        .changes(serde_json::json!(summary).to_string()),
                )
                .await;
        }
    }
}

// One bounded result per tenant, shared by all API replicas and retained across restarts.
pub(crate) async fn latest_runs(
    ch: &Client,
    tenant: Option<&str>,
) -> clickhouse::error::Result<HashMap<String, LastRun>> {
    #[derive(clickhouse::Row, Deserialize)]
    struct Row {
        tenant_id: String,
        summary: String,
    }
    let filter = if tenant.is_some() {
        "AND tenant_id = ?"
    } else {
        ""
    };
    let sql = format!(
        "SELECT tenant_id, argMax(changes, (timestamp, id)) AS summary FROM audit_events
         WHERE action = 'retention.run' AND actor_type = 'system' AND tenant_id != '_audit' {filter}
         GROUP BY tenant_id SETTINGS use_query_cache = 0"
    );
    let query = ch.query(&sql);
    let query = if let Some(id) = tenant {
        query.bind(id)
    } else {
        query
    };
    Ok(query
        .fetch_all::<Row>()
        .await?
        .into_iter()
        .filter_map(|row| {
            serde_json::from_str(&row.summary)
                .ok()
                .map(|run| (row.tenant_id, run))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers};

    fn plan(table: &'static str, tenants: &[&str]) -> Delete {
        Delete {
            table,
            predicate: "tenant_id IN ('id', 'shop', 'quiet')".into(),
            tenants: tenants.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[tokio::test]
    async fn batches_preserve_aliases_zero_matches_and_private_tenant_names() {
        let mock = Mock::new();
        let ch = Client::default()
            .with_url(mock.url())
            .with_validation(false);
        let mut run = Run::default();
        run.alias("id", "shop");
        let logs = plan("logs", &["id", "quiet"]);
        mock.add(handlers::provide([
            Matches {
                tenant: "shop".into(),
                events: 4,
            },
            Matches {
                tenant: "id".into(),
                events: 2,
            },
        ]));
        let alter = mock.add(handlers::record_ddl());
        assert!(run.execute(&ch, &logs, false).await);
        assert_eq!(alter.query().await, logs.sql());
        for table in ["metrics_gauge_1m", "metrics_sum_1h", "rum_replay"] {
            mock.add(handlers::record_ddl());
            assert!(run.execute(&ch, &plan(table, &["id"]), false).await);
        }
        let metrics = SelfMetrics::new();
        run.record_metrics(&metrics, 100, true, false);
        let out = metrics.render_prometheus();
        assert!(out.contains("rush_retention_last_run_timestamp_seconds 100"));
        assert!(out.contains("rush_retention_last_run_tenants 2"));
        assert!(out.contains("rush_retention_events_deleted_total 6"));
        assert!(!out.contains("shop") && !out.contains("quiet"));
        let results = run.summaries(false, 100);
        assert_eq!(results["quiet"].events_deleted, Some(0));
        assert_eq!(results["id"].events_deleted, Some(6));
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn failed_deletes_are_not_counted_and_failed_counts_do_not_block_deletion() {
        let mock = Mock::new();
        let ch = Client::default()
            .with_url(mock.url())
            .with_validation(false);
        let mut run = Run::default();
        mock.add(handlers::provide([Matches {
            tenant: "shop".into(),
            events: 7,
        }]));
        mock.add(handlers::failure(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
        ));
        assert!(!run.execute(&ch, &plan("logs", &["shop"]), false).await);
        mock.add(handlers::failure(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
        ));
        mock.add(handlers::record_ddl());
        assert!(run.execute(&ch, &plan("spans", &["other"]), false).await);
        let metrics = SelfMetrics::new();
        run.record_metrics(&metrics, 200, false, false);
        let out = metrics.render_prometheus();
        assert!(out.contains("rush_retention_last_run_success 0"));
        assert!(out.contains("rush_retention_last_run_counts_complete 0"));
        assert!(out.contains("rush_retention_events_deleted_total 0"));
        let results = run.summaries(false, 200);
        assert!(!results["shop"].success);
        assert!(results["other"].success);
        assert!(results.values().all(|s| s.events_deleted.is_none()));
    }

    #[tokio::test]
    async fn empty_check_does_not_enqueue_an_empty_mutation() {
        let mock = Mock::new();
        let ch = Client::default()
            .with_url(mock.url())
            .with_validation(false);
        mock.add(handlers::provide(Vec::<Matches>::new()));
        let mut run = Run::default();
        assert!(run.execute(&ch, &plan("logs", &["shop"]), false).await);
        let result = &run.summaries(false, 100)["shop"];
        assert!(result.success);
        assert_eq!(result.events_deleted, Some(0));
    }

    #[tokio::test]
    async fn dry_run_does_not_count_or_delete() {
        let mut run = Run::default();
        assert!(
            run.execute(&Client::default(), &plan("logs", &["shop"]), true)
                .await
        );
        let summary = &run.summaries(true, 100)["shop"];
        assert!(summary.success && summary.dry_run);
        assert_eq!(summary.events_deleted, Some(0));
    }
}
