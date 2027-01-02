use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const BUCKET_MS: i64 = 5 * 60 * 1000;
pub(super) const WINDOW: i64 = 3 * BUCKET_MS;
const CONSECUTIVE: usize = 2;
const MIN: u64 = 20;
const ERROR_PP: f64 = 2.0;
const LATENCY_PCT: f64 = 25.0;
const LATENCY_MS: f64 = 50.0;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub(super) struct Stats {
    pub requests: u64,
    pub errors: u64,
    pub p95_ms: f64,
    pub slow_trace: String,
    pub failures: Vec<(String, String)>,
    pub http_count: Option<u64>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub(super) struct Sample {
    pub total: Stats,
    pub buckets: [Stats; 3],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Difference {
    pub route: String,
    pub region: String,
    pub mode: String,
    pub stable_from_ms: i64,
    pub stable_to_ms: i64,
    pub stable: Sample,
    pub candidate: Sample,
    pub signals: Vec<String>,
    pub new_errors: Vec<(String, String)>,
    pub outcome: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Report {
    pub id: Option<String>,
    pub original_id: Option<String>,
    pub checked_ms: i64,
    pub from_ms: i64,
    pub to_ms: i64,
    pub stable_version: String,
    pub version: String,
    pub outcome: String,
    pub reason: String,
    pub thresholds: serde_json::Value,
    pub(super) routes: Vec<Difference>,
    pub observed: u64,
    pub mapped: u64,
    pub transitions: Vec<serde_json::Value>,
}

impl Report {
    pub(super) fn empty(version: &str, start: i64, end: i64, now: i64) -> Self {
        Self {
            id: None,
            original_id: None,
            checked_ms: now,
            from_ms: start,
            to_ms: end,
            stable_version: String::new(),
            version: version.to_string(),
            outcome: "insufficient".into(),
            reason: String::new(),
            routes: vec![],
            thresholds: serde_json::json!({"bucket_minutes": BUCKET_MS / 60000, "consecutive": CONSECUTIVE,
                "minimum": MIN, "error_pp": ERROR_PP, "latency_pct": LATENCY_PCT, "latency_ms": LATENCY_MS}),
            observed: 0,
            mapped: 0,
            transitions: vec![],
        }
    }

    // A canary may be rolled back as soon as it crosses the sustained limit.
    // Compare the same number of complete intervals that were observed then.
    pub(super) fn recheck_window(&self) -> i64 {
        if self.outcome == "regression" {
            let complete = (self.to_ms - self.from_ms) / BUCKET_MS;
            return (complete * BUCKET_MS).clamp(CONSECUTIVE as i64 * BUCKET_MS, WINDOW);
        }
        WINDOW
    }

    pub(super) fn insufficient(mut self, reason: &str) -> Self {
        self.outcome = "insufficient".into();
        self.reason = reason.into();
        self
    }
}

// Keys are version, route (including method), region and post-deploy flag.
pub(super) type Samples = BTreeMap<(String, String, String, bool), Sample>;

fn compare(
    route: String,
    region: String,
    mode: &str,
    stable: Sample,
    candidate: Sample,
    stable_window: (i64, i64),
    (elapsed, required): (i64, i64),
) -> Difference {
    let mut signals = Vec::new();
    let mut errors = 0;
    let mut latency = 0;
    let mut complete = true;
    let elapsed = elapsed.min(stable_window.1 - stable_window.0);
    for (index, (a, b)) in stable
        .buckets
        .iter()
        .zip(&candidate.buckets)
        .take((required / BUCKET_MS) as usize)
        .enumerate()
    {
        if (index as i64 + 1) * BUCKET_MS > elapsed || a.requests < MIN || b.requests < MIN {
            complete = false;
            errors = 0;
            latency = 0;
            continue;
        }
        let delta =
            100. * (b.errors as f64 / b.requests as f64 - a.errors as f64 / a.requests as f64);
        errors = if delta + 1e-9 >= ERROR_PP {
            errors + 1
        } else {
            0
        };
        latency = if b.p95_ms >= a.p95_ms * (1. + LATENCY_PCT / 100.)
            && b.p95_ms - a.p95_ms >= LATENCY_MS
        {
            latency + 1
        } else {
            0
        };
        if errors == CONSECUTIVE {
            signals.push("Error rate".into());
        }
        if latency == CONSECUTIVE {
            signals.push("p95 latency".into());
        }
    }
    let outcome = if !signals.is_empty() {
        "regression"
    } else if complete {
        "within_limits"
    } else {
        "insufficient"
    };
    let new_errors = candidate
        .total
        .failures
        .iter()
        .filter(|(label, _)| {
            stable.total.requests >= MIN
                && !stable
                    .total
                    .failures
                    .iter()
                    .any(|(other, _)| other == label)
        })
        .cloned()
        .collect();
    Difference {
        route,
        region,
        mode: mode.into(),
        stable_from_ms: stable_window.0,
        stable_to_ms: stable_window.1,
        stable,
        candidate,
        signals,
        new_errors,
        outcome: outcome.into(),
    }
}

pub(super) fn assess(
    mut report: Report,
    samples: &Samples,
    previous: &str,
    original: Option<&Report>,
) -> Report {
    let versions: BTreeSet<_> = samples
        .keys()
        .filter(|(v, _, _, _)| v != &report.version)
        .map(|k| k.0.as_str())
        .collect();
    report.stable_version = if let Some(old) = original {
        old.stable_version.clone()
    } else if previous == report.version {
        return report.insufficient(
            "Both deployments use the same service.version. Their traffic cannot be separated.",
        );
    } else if !previous.is_empty() {
        previous.to_string()
    } else if versions.len() == 1 {
        versions.first().unwrap().to_string()
    } else {
        String::new()
    };
    if report.stable_version.is_empty() {
        return report.insufficient(
            "No unique stable version. Record the preceding release and check service.version.",
        );
    }
    if let Some(old) = original
        && old.version != report.version
        && samples
            .keys()
            .any(|(version, _, _, after)| *after && version == &old.version)
    {
        return report.insufficient("The original candidate is still receiving requests. Recheck after traffic has shifted.");
    }
    let mut keys = BTreeSet::new();
    for (version, route, region, after) in samples.keys() {
        if (*after && version == &report.version)
            || (original.is_none() && version == &report.stable_version)
        {
            keys.insert((route.clone(), region.clone()));
        }
    }
    if let Some(old) = original {
        keys.extend(
            old.routes
                .iter()
                .map(|r| (r.route.clone(), r.region.clone())),
        );
    }
    if keys.len() > 100 {
        return report.insufficient(
            "Over 100 route and region pairs. Check route normalization before comparing.",
        );
    }
    let elapsed = report.to_ms - report.from_ms;
    let required = original.map_or(WINDOW, Report::recheck_window);
    for (route, region) in keys {
        let lookup = |version: &str, after| {
            samples.get(&(version.to_owned(), route.clone(), region.clone(), after))
        };
        let candidate = lookup(&report.version, true).cloned().unwrap_or_default();
        let (mode, stable, window) = if let Some(old) = original {
            let baseline = old
                .routes
                .iter()
                .find(|r| r.route == route && r.region == region);
            (
                "recheck",
                baseline.map(|r| &r.stable),
                baseline.map_or((0, 0), |r| (r.stable_from_ms, r.stable_to_ms)),
            )
        } else if let Some(active) = lookup(&report.stable_version, true) {
            ("canary", Some(active), (report.from_ms, report.to_ms))
        } else {
            (
                "before_after",
                lookup(&report.stable_version, false),
                (report.from_ms - WINDOW, report.from_ms),
            )
        };
        report.routes.push(compare(
            route,
            region,
            mode,
            stable.cloned().unwrap_or_default(),
            candidate,
            window,
            (elapsed, required),
        ));
    }
    report.routes.sort_by_key(|r| match r.outcome.as_str() {
        "regression" => 0,
        "insufficient" => 1,
        _ => 2,
    });
    if report
        .routes
        .iter()
        .all(|r| r.candidate.total.requests == 0)
    {
        return report.insufficient("No matching requests for the deployed version. Check the revision, service.version and environment.");
    }
    if report.mapped < report.observed {
        return report.insufficient("Some requests lack a version, route or region. Check the instrumentation before judging this release.");
    }
    let (outcome, reason) = if report.routes.iter().any(|r| r.outcome == "regression") {
        (
            "regression",
            "A route crossed the same limit in consecutive five-minute intervals.",
        )
    } else if elapsed < required {
        return report.insufficient(&format!(
            "The full {}-minute observation window is not available yet.",
            required / 60_000
        ));
    } else if report.routes.iter().any(|r| r.outcome == "insufficient") {
        (
            "insufficient",
            "At least one route or region lacks enough requests in both versions for a complete comparison.",
        )
    } else if original.is_some_and(|r| r.outcome == "regression") {
        (
            "recovered",
            "The previously affected routes are back within the original limits.",
        )
    } else {
        (
            "within_limits",
            "No sustained regression within the tested limits.",
        )
    };
    report.outcome = outcome.into();
    report.reason = reason.into();
    report
}
