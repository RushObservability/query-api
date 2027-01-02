use super::*;

fn checkout(n: usize, stalled: usize) -> Vec<Span> {
    (0..n)
        .map(|i| Span {
            trace: format!("{:032x}", i + 1),
            source: "0000000000000001".into(),
            source_ns: 10 * NS,
            target_ns: if i < stalled { 0 } else { 12 * NS },
            id: "0000000000000001".into(),
            start_ns: 10 * NS,
            duration: (3 * NS) as u64,
            service: "checkout".into(),
            route: "POST /checkout".into(),
            region: "west".into(),
            version: "stable".into(),
            source_match: 1,
            ..Default::default()
        })
        .collect()
}

fn run(spans: &[Span]) -> Report {
    analyze(spans, 1000 * NS, 2000 * NS)
}

fn suppressed(rows: &[Span], reason: &str) {
    let r = run(rows);
    assert!(r.reason.unwrap().contains(reason));
    assert!(r.associations.is_empty() && r.examples.is_none());
}

#[test]
fn checkout_gap_uses_distinct_traces_and_group_denominators() {
    let mut rows = checkout(10_000, 180);
    for (i, s) in rows[9000..].iter_mut().enumerate() {
        s.version = "candidate".into();
        if i < 100 {
            s.target_ns = 0;
        }
    }
    let report = run(&rows);
    assert_eq!(
        (report.reached, report.completed, report.stalled),
        (10_000, 9720, 280)
    );
    assert_eq!(report.coverage["Service version"], 10_000);
    assert_eq!(report.associations.len(), 1);
    let a = &report.associations[0];
    assert_eq!(a.field, "Service version");
    assert_eq!(
        (a.lower.value.as_str(), a.lower.stalled, a.lower.total),
        ("stable", 180, 9000)
    );
    assert_eq!(
        (a.higher.value.as_str(), a.higher.stalled, a.higher.total),
        ("candidate", 100, 1000)
    );
    assert!((a.gap_pp - 8.).abs() < 1e-8);
    assert_eq!(a.examples.completed.trace_id, rows[180].trace);
    assert_eq!(a.examples.stalled.trace_id, rows[9000].trace);
}

#[test]
fn wait_for_both_windows_and_exclude_clipped_history() {
    let mut rows = checkout(2, 1);
    let r = analyze(&rows, 429 * NS, 430 * NS - 1);
    assert_eq!((r.pending, r.stalled, r.completed), (2, 0, 0));
    let r = analyze(&rows, 430 * NS, 430 * NS);
    assert_eq!((r.pending, r.stalled, r.completed), (0, 1, 1));
    assert_eq!(analyze(&rows, 300 * NS, 2000 * NS).excluded, 2);
    rows[0].duration = (350 * NS) as u64;
    assert_eq!(analyze(&rows, 430 * NS, 430 * NS).pending, 1);
    assert_eq!(analyze(&rows, 320 * NS, 2000 * NS).excluded, 1);
}

#[test]
fn retries_duplicates_and_pre_outcome_failures_count_once() {
    let mut rows = checkout(100, 20);
    for i in 0..100 {
        let child = Span {
            id: "0000000000000002".into(),
            parent: rows[i].id.clone(),
            start_ns: if i < 40 { 11 * NS } else { 13 * NS },
            duration: 10,
            dependency_error: 1,
            ..rows[i].clone()
        };
        rows.extend([child.clone(), child]);
    }
    let r = run(&rows);
    assert_eq!((r.reached, r.stalled, r.completed), (100, 20, 80));
    assert_eq!(r.associations.len(), 2);
    assert_eq!(r.associations[0].field, "Retries");
    assert_eq!(r.associations[1].field, "Dependency failures");
    for a in r.associations {
        assert_eq!((a.higher.total, a.higher.stalled), (40, 20));
    }
}

#[test]
fn matching_keeps_routes_regions_and_versions_comparable() {
    let mut rows = checkout(100, 10);
    for s in &mut rows[..40] {
        s.region = "east".into();
    }
    assert_eq!(run(&rows).associations[0].field, "Region");
    for s in &mut rows[..40] {
        s.version = "candidate".into();
    }
    assert!(run(&rows).associations.is_empty());
    for s in &mut rows[..40] {
        s.region = "west".into();
        s.route = "POST /other".into();
    }
    assert!(run(&rows).associations.is_empty());
}

#[test]
fn suppress_incomplete_trees_and_conflicting_duplicates() {
    let mut rows = checkout(100, 10);
    for s in &mut rows[..40] {
        s.retry = 1;
    }
    assert_eq!(run(&rows).associations.len(), 1);
    rows[0].parent = "0000000000000004".into();
    assert_eq!(run(&rows).incomplete, 1);
    suppressed(&rows, "Missing");
    rows[0].parent.clear();
    rows[0].partial = 1;
    suppressed(&rows, "Missing");
    rows[0].partial = 0;
    rows.push(Span {
        version: "conflict".into(),
        ..rows[0].clone()
    });
    suppressed(&rows, "Missing");
}

#[test]
fn uneven_invalid_or_partial_sampling_blocks_rankings() {
    let mut rows = checkout(100, 10);
    for s in &mut rows {
        s.sampling = "0.5".into();
    }
    assert_eq!(run(&rows).sampling_declared, 100);
    assert!(run(&rows).reason.is_none());
    for rate in ["", "0.2", "0", "bad", "NaN"] {
        rows[0].sampling = rate.into();
        suppressed(&rows, "Sampling");
    }
}

#[test]
fn missing_fields_and_identifiers_never_form_comparison_groups() {
    let mut rows = checkout(100, 10);
    rows[0].region.clear();
    suppressed(&rows, "region");
    assert_eq!(run(&rows).coverage["Region"], 99);
    rows[0].region = "east".into();
    rows[0].version = "721d51b2-69eb-4f3c-a18e-a90774f4afb4".into();
    suppressed(&rows, "version");
    rows[0].route = "GET /checkout/0123456789abcdef".into();
    suppressed(&rows, "route");
}

#[test]
fn suppress_small_samples_and_tiny_strata() {
    for rows in [checkout(59, 10), checkout(200, 4)] {
        let r = run(&rows);
        assert!(r.reason.unwrap().contains("Too few"));
        assert!(r.associations.is_empty());
        assert!(r.examples.is_some());
    }
    let mut rows = checkout(200, 10);
    for s in &mut rows[..29] {
        s.version = "candidate".into();
    }
    let r = run(&rows);
    assert!(r.associations.is_empty());
    assert!(r.examples.is_some());
}
