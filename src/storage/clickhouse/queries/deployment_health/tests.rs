use super::comparison::*;

fn release(version: &str) -> Report {
    Report::empty(version, WINDOW, 2 * WINDOW, 2 * WINDOW)
}

fn sample(requests: u64, errors: u64, p95_ms: f64) -> Sample {
    let bucket = Stats {
        requests,
        errors,
        p95_ms,
        failures: if errors > 0 {
            vec![("HTTP 503".into(), "trace/span".into())]
        } else {
            vec![]
        },
        ..Stats::default()
    };
    Sample {
        total: Stats {
            requests: requests * 3,
            errors: errors * 3,
            ..bucket.clone()
        },
        buckets: std::array::from_fn(|_| bucket.clone()),
    }
}

fn traffic(candidate: Sample, canary: bool) -> Samples {
    Samples::from([
        (
            ("stable".into(), "POST /pay".into(), "west".into(), canary),
            sample(100, 0, 200.),
        ),
        (
            ("next".into(), "POST /pay".into(), "west".into(), true),
            candidate,
        ),
    ])
}

#[test]
fn canary_reports_the_route_and_new_error_at_the_limits() {
    let data = traffic(sample(100, 2, 250.), true);
    let mut r = release("next");
    r.to_ms -= BUCKET_MS;
    let evaluated = assess(r.clone(), &data, "stable", None);
    assert_eq!(evaluated.outcome, "regression");
    let row = &evaluated.routes[0];
    assert_eq!(row.route, "POST /pay");
    assert_eq!(row.mode, "canary");
    assert_eq!(row.signals, ["Error rate", "p95 latency"]);
    assert_eq!(row.new_errors[0].1, "trace/span");
    let now = Samples::from([(
        ("stable".into(), "POST /pay".into(), "west".into(), true),
        sample(100, 0, 200.),
    )]);
    let mut recheck = release("stable");
    recheck.to_ms = recheck.from_ms + evaluated.recheck_window();
    assert_eq!(evaluated.recheck_window(), 2 * BUCKET_MS);
    assert_eq!(
        assess(recheck, &now, "stable", Some(&evaluated)).outcome,
        "recovered"
    );
    r.to_ms -= 1;
    assert_eq!(assess(r, &data, "stable", None).outcome, "insufficient");
}

#[test]
fn gaps_and_different_signals_do_not_count_as_sustained() {
    let mut candidate = sample(100, 3, 245.);
    candidate.buckets[1] = sample(100, 0, 300.).total;
    let data = traffic(candidate, false);
    let r = assess(release("next"), &data, "", None);
    assert_eq!(r.outcome, "within_limits");
    assert_eq!(r.routes[0].mode, "before_after");
    assert_eq!(r.routes[0].stable_to_ms, r.from_ms);
}

#[test]
fn unknown_versions_low_volume_missing_labels_and_separate_regions_fail_closed() {
    let mut data = traffic(sample(19, 9, 500.), true);
    for version in ["unknown", "next", "stable"] {
        assert_eq!(
            assess(release(version), &data, "stable", None).outcome,
            "insufficient"
        );
    }
    let key = ("next".into(), "POST /pay".into(), "west".into(), true);
    data.remove(&key);
    data.insert(
        ("next".into(), "POST /pay".into(), "east".into(), true),
        sample(100, 10, 300.),
    );
    assert_eq!(
        assess(release("next"), &data, "stable", None).outcome,
        "insufficient"
    );
    data.insert(key, sample(100, 0, 200.));
    data.insert(
        ("other".into(), "POST /pay".into(), "east".into(), true),
        sample(100, 0, 200.),
    );
    let mut partial = release("next");
    partial.observed = 900;
    partial.mapped = 850;
    assert_eq!(
        assess(
            partial,
            &traffic(sample(100, 0, 200.), true),
            "stable",
            None
        )
        .outcome,
        "insufficient"
    );
    assert_eq!(
        assess(release("next"), &data, "", None).outcome,
        "insufficient"
    );
}

#[test]
fn rollback_preserves_original_and_coverage_is_independent() {
    let mut data = traffic(sample(100, 10, 300.), false);
    data.get_mut(&("stable".into(), "POST /pay".into(), "west".into(), false))
        .unwrap()
        .total
        .http_count = Some(300);
    let original = assess(release("next"), &data, "stable", None);
    let mut current = sample(100, 0, 200.);
    current.total.http_count = Some(600);
    let now = Samples::from([(
        ("stable".into(), "POST /pay".into(), "west".into(), true),
        current,
    )]);
    let recovered = assess(release("stable"), &now, "stable", Some(&original));
    assert_eq!(original.outcome, "regression");
    assert_eq!(recovered.outcome, "recovered");
    assert_eq!(recovered.routes[0].stable_from_ms, 0);
    assert_eq!(recovered.routes[0].candidate.total.http_count, Some(600));
    assert_eq!(recovered.routes[0].stable.total.http_count, Some(300));
    let mixed = traffic(sample(100, 10, 300.), true);
    assert_eq!(
        assess(release("stable"), &mixed, "stable", Some(&original)).outcome,
        "insufficient"
    );
    assert_eq!(
        assess(
            release("stable"),
            &Samples::new(),
            "stable",
            Some(&original)
        )
        .outcome,
        "insufficient"
    );
}
