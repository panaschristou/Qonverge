use super::*;

#[test]
fn disabled_reporter_never_emits() {
    let mut reporter = ExecutionProgressReporter::new(0);

    assert!(reporter
        .next_snapshot("microstep", u64::MAX, 1, 1, 1.0)
        .is_none());
}

#[test]
fn reporter_emits_at_thresholds_and_advances_over_reporting_intervals() {
    let mut reporter = ExecutionProgressReporter::new(10);

    assert!(reporter.next_snapshot("microstep", 9, 0, 4, 0.25).is_none());
    let first = reporter
        .next_snapshot("microstep", 10, 1, 4, 0.50)
        .expect("the first threshold should emit");
    assert_eq!(first.committed_transitions, 2);
    assert_eq!(first.logical_boundaries, 10);
    assert_eq!(first.jobs_completed, 1);
    assert_eq!(first.jobs_total, 4);

    let later = reporter
        .next_snapshot("microstep", 35, 3, 4, 0.75)
        .expect("crossing several reporting thresholds should emit once");
    assert_eq!(later.committed_transitions, 3);
    assert_eq!(later.logical_boundaries, 35);
    assert!(reporter
        .next_snapshot("microstep", 39, 3, 4, 0.80)
        .is_none());
    assert!(reporter
        .next_snapshot("microstep", 40, 4, 4, 1.00)
        .is_some());
}

#[test]
fn rendered_progress_is_structured_json() {
    let mut reporter = ExecutionProgressReporter::new(1);
    let snapshot = reporter
        .next_snapshot("microstep", 1, 2, 4, 0.125)
        .expect("the threshold should emit");

    let rendered: serde_json::Value =
        serde_json::from_str(&snapshot.render()).expect("progress should be valid JSON");
    assert_eq!(rendered["event"], "native_progress");
    assert_eq!(rendered["execution"], "microstep");
    assert_eq!(rendered["logical_boundaries"], 1);
    assert_eq!(rendered["jobs_completed"], 2);
    assert_eq!(rendered["jobs_total"], 4);
}
