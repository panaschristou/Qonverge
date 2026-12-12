use super::*;

#[test]
fn derives_stage_interval_from_all_active_dqc_execution() {
    let derived = QecIntervalDerivation::derive(QecIntervalScope::Stage, 10.0, 3, 5, 2.0, 4, 99.0);
    assert!((derived.active_exec_total_s - 0.0003).abs() < 1e-15);
    assert!((derived.protected_interval_s - derived.active_exec_total_s).abs() < 1e-15);
}

#[test]
fn derives_batch_interval_from_configured_executions() {
    let derived =
        QecIntervalDerivation::derive(QecIntervalScope::PubGroup, 10.0, 3, 5, 2.0, 4, 99.0);
    assert!((derived.active_exec_total_s - 0.0003).abs() < 1e-15);
    assert!((derived.protected_interval_s - 0.00004).abs() < 1e-15);
}

#[test]
fn circuit_shot_and_batch_fall_back_to_active_total_when_circuit_len_missing() {
    for scope in [
        QecIntervalScope::Pub,
        QecIntervalScope::Shot,
        QecIntervalScope::PubGroup,
    ] {
        let derived = QecIntervalDerivation::derive(scope, 0.0, 3, 5, 2.0, 4, 0.123);
        assert!((derived.active_exec_total_s - 0.123).abs() < 1e-15);
        assert!((derived.protected_interval_s - 0.123).abs() < 1e-15);
    }
}

#[test]
fn normalizes_unknown_scope_to_stage() {
    assert_eq!(normalize_interval_scope(""), QecIntervalScope::Stage);
    assert_eq!(normalize_interval_scope("stage"), QecIntervalScope::Stage);
    assert_eq!(
        normalize_interval_scope("not-a-scope"),
        QecIntervalScope::Stage
    );
}
