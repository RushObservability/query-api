//! Compare distinct traces in a single ordered transition. Only explicitly
//! allowed, pre-outcome features can enter the ranking.
use super::*;
use crate::{
    handlers::trace_sampling::{SETTLE_SECONDS, trace_root, valid_id},
    query_builder::ERROR_SPAN,
    service_tags::ServiceTag,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[cfg(test)]
mod tests;

const COMPLETION_SECONDS: i64 = 300;
const NS: i64 = 1_000_000_000;
const MAX_ROWS: usize = 100_000;
const MIN_GROUP: usize = 30;
const MIN_STALLED: usize = 5;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExplainRequest {
    query: FunnelTraceQuery,
    step: usize,
}

#[derive(clickhouse::Row, Deserialize, Default, Debug, PartialEq, Clone)]
struct Span {
    trace: String,
    source: String,
    source_ns: i64,
    target_ns: i64,
    id: String,
    parent: String,
    start_ns: i64,
    duration: u64,
    service: String,
    route: String,
    region: String,
    version: String,
    sampling: String,
    partial: u8,
    retry: u8,
    dependency_error: u8,
    source_match: u8,
}

fn evidence_sql(run: &FunnelRun, tenant: &str, step: usize) -> String {
    let ordered = ordered_query(
        &run.steps[..step],
        tenant,
        run.from,
        run.to,
        Output::Transition,
        None,
    );
    let tenant = escape_string_literal(tenant);
    let source_match = step_condition(&run.steps[step - 2]);
    // A failed attempt at a status-filtered destination reveals the outcome.
    // Omit the destination operation even when its HTTP status didn't match.
    let mut destination = run.steps[step - 1].clone();
    destination.min_status_code = None;
    destination.max_status_code = None;
    let target_operation = step_condition(&destination);
    let version = ServiceTag::Version.expression();
    let region = ServiceTag::Region.expression();
    let route = ServiceTag::Endpoint.expression();
    let keys = [
        "sampling.probability",
        "sampling.rate",
        "sampling_rate",
        "sample_rate",
        "_sample_rate",
        "_dd.rule_psr",
    ];
    let labels = ["attributes", "resource_attributes"]
        .iter()
        .flat_map(|column| {
            keys.iter()
                .map(move |key| format!(r#"nullIf(JSON_VALUE({column}, '$."{key}"'), '')"#))
        })
        .collect::<Vec<_>>();
    let sampling = format!("substring(coalesce({}, ''), 1, 32)", labels.join(", "));
    let depth = step - 1;
    let from = run.from;
    let to = run.to;
    let limit = MAX_ROWS + 1;
    format!(
        r#"SELECT s.trace_id, f.source_id, f.source_ns, f.target_ns,
          s.span_id, s.parent_span_id, toUnixTimestamp64Nano(timestamp), duration_ns,
          if(length(service_name) <= 256, service_name, ''),
          if(empty({route}), '', trim(concat(substringUTF8(if(empty(http_method),
              JSONExtractString(attributes, 'http.request.method'), http_method),1,17), ' ', {route}))),
          {region}, {version},
          {sampling},
          toUInt8(JSON_VALUE(attributes, '$."trace.incomplete"') IN ('true','1')
              OR JSON_VALUE(attributes, '$."trace.partial"') IN ('true','1')
              OR JSON_VALUE(attributes, '$."otel.trace.incomplete"') IN ('true','1')
              OR JSON_VALUE(attributes, '$."otel.trace.partial"') IN ('true','1')
              OR toUInt64OrZero(JSON_VALUE(attributes, '$."otel.dropped_spans_count"')) > 0
              OR toUInt64OrZero(JSON_VALUE(attributes, '$."dropped_spans_count"')) > 0),
          toUInt8(toUInt64OrZero(JSON_VALUE(attributes, '$."http.request.resend_count"')) > 0
              OR toUInt64OrZero(JSON_VALUE(attributes, '$."retry.count"')) > 0
              OR toUInt64OrZero(JSON_VALUE(attributes, '$."rpc.grpc.previous_rpc_attempts"')) > 0),
          toUInt8(kind IN ('SPAN_KIND_CLIENT','CLIENT','SPAN_KIND_PRODUCER','PRODUCER')
              AND {ERROR_SPAN} AND NOT ({target_operation})),
          toUInt8({source_match})
        FROM spans AS s
        INNER JOIN (SELECT * FROM ({ordered}) WHERE reached = {depth}) AS f
          ON s.trace_id = f.trace_id
        PREWHERE s.tenant_id = '{tenant}'
          AND s.timestamp >= fromUnixTimestamp64Nano({from}, 'UTC')
          AND s.timestamp <= fromUnixTimestamp64Nano({to}, 'UTC')
        LIMIT {limit}"#
    )
}

pub async fn explain(
    State(state): State<AppState>,
    headers: HeaderMap,
    Extension(tenant): Extension<TenantContext>,
    Path(id): Path<String>,
    Json(req): Json<ExplainRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let tenant = &tenant.tenant_id;
    let run = load_run(&state, &headers, tenant, &id, &req.query.range).await?;
    if run.scope != req.query.scope {
        return Err((
            StatusCode::CONFLICT,
            "Funnel changed. Refresh the report and try again.".into(),
        ));
    }
    if !(2..=run.steps.len()).contains(&req.step) {
        return Err((StatusCode::BAD_REQUEST, "Invalid funnel transition".into()));
    }
    let query = evidence_sql(&run, tenant, req.step);
    let spans = crate::tenant_query(&state.ch, &query, tenant)
        .with_setting("timeout_overflow_mode", "throw")
        .with_setting("read_overflow_mode", "throw")
        .with_setting("result_overflow_mode", "throw")
        .fetch_all::<Span>()
        .await
        .map_err(|e| crate::api_error::internal_legacy("funnels.explain", e))?;
    if spans.len() > MAX_ROWS {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "Over 100,000 spans matched. Choose a shorter time range to compare complete traces."
                .into(),
        ));
    }
    let now = time::OffsetDateTime::now_utc()
        .unix_nanos()
        .expect("system time");
    Ok(Json(analyze(&spans, run.to, now)))
}

#[derive(Default, Serialize)]
struct Report {
    reached: usize,
    completed: usize,
    stalled: usize,
    pending: usize,
    incomplete: usize,
    excluded: usize,
    completion_seconds: i64,
    ingest_seconds: i64,
    minimum_group: usize,
    minimum_stalled: usize,
    coverage: BTreeMap<&'static str, usize>,
    sampling_declared: usize,
    reason: Option<&'static str>,
    associations: Vec<Association>,
    examples: Option<Pair>,
}

#[derive(Serialize, Clone)]
struct Example {
    trace_id: String,
    span_id: String,
}

#[derive(Serialize)]
struct Pair {
    completed: Example,
    stalled: Example,
}

#[derive(Serialize)]
struct Group {
    value: String,
    stalled: usize,
    total: usize,
}

#[derive(Serialize)]
struct Association {
    field: &'static str,
    service: String,
    route: String,
    region: Option<String>,
    version: Option<String>,
    lower: Group,
    higher: Group,
    gap_pp: f64,
    examples: Pair,
}

struct Observation<'a> {
    source: &'a Span,
    completed: bool,
    retried: bool,
    failed: bool,
}

impl Observation<'_> {
    fn example(&self) -> Example {
        Example {
            trace_id: self.source.trace.clone(),
            span_id: self.source.id.clone(),
        }
    }
}

fn safe_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 96
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-+".contains(&c))
        && uuid::Uuid::try_parse(value).is_err()
        && !(value.len() >= 16 && value.bytes().all(|c| c.is_ascii_hexdigit()))
}

fn comparable_route(s: &Span) -> bool {
    !s.service.is_empty()
        && !s.route.is_empty()
        && !s.route.contains(['?', '#'])
        && !s.route.split('/').any(|part| {
            uuid::Uuid::try_parse(part).is_ok()
                || (part.len() >= 16 && part.bytes().all(|c| c.is_ascii_hexdigit()))
        })
}

fn analyze(spans: &[Span], to: i64, now: i64) -> Report {
    let mut r = Report {
        completion_seconds: COMPLETION_SECONDS,
        ingest_seconds: SETTLE_SECONDS,
        minimum_group: MIN_GROUP,
        minimum_stalled: MIN_STALLED,
        ..Report::default()
    };
    let mut traces = BTreeMap::<&str, Vec<&Span>>::new();
    for span in spans {
        traces.entry(&span.trace).or_default().push(span);
    }
    r.reached = traces.len();
    let mut observations = vec![];
    let mut rates = BTreeSet::new();
    let mut invalid_rate = false;
    for (id, rows) in traces {
        let first = rows[0];
        let deadline = first.source_ns.saturating_add(COMPLETION_SECONDS * NS);
        let last = rows
            .iter()
            .map(|s| s.start_ns.saturating_add_unsigned(s.duration))
            .max()
            .unwrap();
        // Give both cohorts equal time to finish and arrive. A historical
        // report cannot tell what happened beyond its right edge.
        if deadline.max(last).saturating_add(SETTLE_SECONDS * NS) > now {
            r.pending += 1;
            continue;
        }
        if deadline > to || last > to {
            r.excluded += 1;
            continue;
        }
        let mut unique = HashMap::new();
        if !valid_id(id, 32)
            || rows.iter().any(|&s| {
                s.partial != 0
                    || !valid_id(&s.id, 16)
                    || unique
                        .insert(s.id.as_str(), s)
                        .is_some_and(|other| other != s)
            })
            || trace_root(unique.values().map(|s| (s.id.as_str(), s.parent.as_str()))).is_none()
        {
            r.incomplete += 1;
            continue;
        }
        let Some(&source) = unique.get(first.source.as_str()) else {
            r.incomplete += 1;
            continue;
        };
        let mut declared = false;
        for s in unique.values().filter(|s| !s.sampling.is_empty()) {
            declared = true;
            match s.sampling.parse::<f64>() {
                Ok(rate) if rate > 0. && rate <= 1. => {
                    rates.insert(rate.to_bits());
                }
                _ => invalid_rate = true,
            }
        }
        r.sampling_declared += usize::from(declared);
        let completed = first.target_ns != 0;
        let cutoff = if completed { first.target_ns } else { deadline };
        let mut retried = source.retry != 0;
        let mut failed = false;
        for s in unique.values() {
            if s.start_ns >= cutoff || s.id == source.id {
                continue;
            }
            retried |= s.retry != 0
                || (s.source_match != 0
                    && s.service == source.service
                    && !source.route.is_empty()
                    && s.route == source.route
                    && s.start_ns > source.start_ns);
            failed |=
                s.dependency_error != 0 && s.start_ns.saturating_add_unsigned(s.duration) <= cutoff;
        }
        if completed {
            r.completed += 1;
        } else {
            r.stalled += 1;
        }
        observations.push(Observation {
            source,
            completed,
            retried,
            failed,
        });
    }
    let total = observations.len();
    let versions = observations
        .iter()
        .filter(|o| safe_label(&o.source.version))
        .count();
    let regions = observations
        .iter()
        .filter(|o| safe_label(&o.source.region))
        .count();
    let routes = observations
        .iter()
        .filter(|o| comparable_route(o.source))
        .count();
    r.coverage = BTreeMap::from([
        ("Service version", versions),
        ("Region", regions),
        ("Route", routes),
        ("Retries", total),
        ("Dependency failures", total),
    ]);
    r.reason = if r.incomplete > 0 {
        Some("Missing, conflicting or disconnected spans make this comparison unreliable.")
    } else if invalid_rate
        || rates.len() > 1
        || (r.sampling_declared > 0 && r.sampling_declared < total)
    {
        Some(
            "Sampling rates differ or are only partially recorded. Compare traces with consistent sampling.",
        )
    } else if routes != total || regions != total {
        Some(
            "Some source spans lack a usable route template or region. Comparable traffic cannot be established.",
        )
    } else if versions > 0 && versions < total {
        Some(
            "Service version is only partially recorded. Comparing the known versions could bias the result.",
        )
    } else if total < MIN_GROUP * 2 || r.stalled < MIN_STALLED || r.completed < MIN_GROUP {
        r.examples = matched_pair(&observations);
        Some("Too few mature traces or drop-offs to rank differences. Try a longer time range.")
    } else {
        rank(&observations, &mut r);
        if r.associations.is_empty() {
            r.examples = matched_pair(&observations);
        }
        None
    };
    r
}

#[derive(Default)]
struct Counts {
    total: usize,
    stalled: usize,
    completed_example: Option<Example>,
    stalled_example: Option<Example>,
}

impl Counts {
    fn add(&mut self, o: &Observation<'_>) {
        self.total += 1;
        if o.completed {
            self.completed_example.get_or_insert_with(|| o.example());
        } else {
            self.stalled += 1;
            self.stalled_example.get_or_insert_with(|| o.example());
        }
    }

    fn rate(&self) -> f64 {
        self.stalled as f64 / self.total as f64
    }

    fn group(&self, value: &str) -> Group {
        Group {
            value: value.into(),
            stalled: self.stalled,
            total: self.total,
        }
    }
}

fn rank(observations: &[Observation<'_>], report: &mut Report) {
    // Hold route and region fixed. To evaluate region itself hold the
    // version fixed instead. Never compare raw paths, IDs or arbitrary tags.
    for field in [
        "Service version",
        "Region",
        "Retries",
        "Dependency failures",
    ] {
        let mut strata = BTreeMap::<_, BTreeMap<&str, Counts>>::new();
        for o in observations {
            let s = o.source;
            let value = match field {
                "Service version" if safe_label(&s.version) => s.version.as_str(),
                "Region" if safe_label(&s.version) => s.region.as_str(),
                "Retries" => {
                    if o.retried {
                        "Retried"
                    } else {
                        "No retries"
                    }
                }
                "Dependency failures" => {
                    if o.failed {
                        "Failure"
                    } else {
                        "No failure"
                    }
                }
                _ => continue,
            };
            let region = (field != "Region").then_some(s.region.as_str());
            let version = (field == "Region").then_some(s.version.as_str());
            strata
                .entry((&s.service, &s.route, region, version))
                .or_default()
                .entry(value)
                .or_default()
                .add(o);
        }
        for ((service, route, region, version), groups) in strata {
            if groups.len() > 32 {
                continue;
            }
            let Some((&reference, baseline)) = groups.iter().max_by_key(|(_, g)| g.total) else {
                continue;
            };
            for (&label, group) in &groups {
                if label == reference
                    || group.total < MIN_GROUP
                    || baseline.total < MIN_GROUP
                    || group.stalled + baseline.stalled < MIN_STALLED
                {
                    continue;
                }
                let ((low_label, low), (high_label, high)) = if group.rate() > baseline.rate() {
                    ((reference, baseline), (label, group))
                } else {
                    ((label, group), (reference, baseline))
                };
                let gap_pp = (high.rate() - low.rate()) * 100.;
                if gap_pp < 0.01 {
                    continue;
                }
                let Some(completed) = low.completed_example.clone() else {
                    continue;
                };
                let Some(stalled) = high.stalled_example.clone() else {
                    continue;
                };
                report.associations.push(Association {
                    field,
                    service: service.clone(),
                    route: route.clone(),
                    region: region.map(String::from),
                    version: version.map(String::from),
                    lower: low.group(low_label),
                    higher: high.group(high_label),
                    gap_pp,
                    examples: Pair { completed, stalled },
                });
            }
        }
    }
    report.associations.sort_by(|a, b| {
        b.gap_pp
            .total_cmp(&a.gap_pp)
            .then_with(|| b.higher.stalled.cmp(&a.higher.stalled))
    });
    report.associations.truncate(10);
}

fn matched_pair(observations: &[Observation<'_>]) -> Option<Pair> {
    let mut pairs = BTreeMap::<_, Counts>::new();
    for o in observations {
        let s = o.source;
        pairs
            .entry((&s.service, &s.route, &s.region))
            .or_default()
            .add(o);
    }
    pairs
        .into_values()
        .filter(|g| g.completed_example.is_some() && g.stalled_example.is_some())
        .max_by_key(|g| g.total)
        .and_then(|g| {
            Some(Pair {
                completed: g.completed_example?,
                stalled: g.stalled_example?,
            })
        })
}
