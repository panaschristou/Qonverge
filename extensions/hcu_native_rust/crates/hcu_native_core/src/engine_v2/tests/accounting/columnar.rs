use std::collections::BTreeMap;

use super::{
    AccountingColumnRegistry, AccountingDelta, AccountingLedger, ColumnarAccountingDelta,
    ColumnarAccountingLedger, ValidatedAccountingDelta,
};
use crate::engine_v2::{
    AllocationId, DurationTick, InstanceId, JobId, ResourceId, SequenceId, Tick, TraceRecord,
    TraceSpan,
};

fn complete_delta() -> AccountingDelta {
    let record = TraceRecord::new(
        AllocationId(1),
        InstanceId(2),
        JobId(3),
        ResourceId(4),
        "DQC_DECODE",
        SequenceId(5),
        Tick::new(10).unwrap(),
        Tick::new(20).unwrap(),
        Tick::new(50).unwrap(),
        2,
    )
    .unwrap()
    .with_batch("DQC_BATCH");
    let mut delta = AccountingDelta::from_completed_record(record).unwrap();
    delta.elapsed = DurationTick::new(40).unwrap();
    delta
        .active_resource_wall
        .insert(vec![ResourceId(4), ResourceId(7)], 40);
    delta.base_busy_wall.insert("DQC".to_string(), 30);
    delta
}

#[test]
fn columnar_delta_round_trips_every_accounting_and_trace_family() {
    let delta = complete_delta();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut compiled = ColumnarAccountingDelta::default();

    registry.compile_into(&delta, 11, &mut compiled).unwrap();

    registry.validate(&compiled, &delta).unwrap();
    assert_eq!(registry.expand(&compiled, &delta).unwrap(), delta);
    assert_eq!(compiled.spill_count(), 0);
}

#[test]
fn accounting_column_handles_reject_a_stale_semantic_revision() {
    let delta = complete_delta();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut stale = ColumnarAccountingDelta::default();
    let mut current = ColumnarAccountingDelta::default();

    registry.compile_into(&delta, 17, &mut stale).unwrap();
    registry.compile_into(&delta, 18, &mut current).unwrap();

    assert!(registry.validate(&stale, &delta).is_err());
    registry.validate(&current, &delta).unwrap();
}

#[test]
fn arbitrary_accounting_cardinality_spills_without_changing_order_or_values() {
    let delta = AccountingDelta {
        stage_service: BTreeMap::from([
            ("a".to_string(), 1),
            ("b".to_string(), 2),
            ("c".to_string(), 3),
        ]),
        ..AccountingDelta::default()
    };
    let mut registry = AccountingColumnRegistry::with_family_budget(1);
    let mut compiled = ColumnarAccountingDelta::default();

    registry.compile_into(&delta, 23, &mut compiled).unwrap();

    assert_eq!(compiled.spill_count(), 2);
    registry.validate(&compiled, &delta).unwrap();
    assert_eq!(registry.expand(&compiled, &delta).unwrap(), delta);
}

#[test]
fn spilled_columns_reject_a_substituted_canonical_source() {
    let original = AccountingDelta {
        stage_service: BTreeMap::from([
            ("a".to_string(), 1),
            ("b".to_string(), 2),
            ("c".to_string(), 3),
        ]),
        ..AccountingDelta::default()
    };
    let substituted = AccountingDelta {
        stage_service: BTreeMap::from([
            ("x".to_string(), 1),
            ("y".to_string(), 2),
            ("z".to_string(), 3),
        ]),
        ..AccountingDelta::default()
    };
    let mut registry = AccountingColumnRegistry::with_family_budget(0);
    let mut compiled = ColumnarAccountingDelta::default();

    registry.compile_into(&original, 24, &mut compiled).unwrap();

    assert_eq!(compiled.spill_count(), 3);
    assert!(registry.validate(&compiled, &substituted).is_err());
}

#[test]
fn trace_ordinals_reject_a_substituted_canonical_source() {
    let original = complete_delta();
    let mut substituted = original.clone();
    let TraceSpan::Record(record) = &mut substituted.trace_spans[0] else {
        panic!("complete delta must contain a concrete trace record");
    };
    record.allocation = AllocationId(101);
    record.instance = InstanceId(102);
    record.job = JobId(103);
    record.sequence = SequenceId(105);
    substituted.validate().unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut compiled = ColumnarAccountingDelta::default();

    registry.compile_into(&original, 25, &mut compiled).unwrap();

    assert!(registry.validate(&compiled, &substituted).is_err());
}

#[test]
fn warmed_fixed_shape_columnar_compilation_and_validation_are_allocation_free() {
    let delta = complete_delta();
    let validated = ValidatedAccountingDelta::try_new(&delta).unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut compiled = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 29, &mut compiled)
        .unwrap();
    registry.validate_compiled(&compiled, &validated).unwrap();
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        registry
            .compile_validated_into(&validated, 29, &mut compiled)
            .unwrap();
        registry.validate_compiled(&compiled, &validated).unwrap();
        std::hint::black_box(compiled.operation_count());
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn validated_columnar_capability_rejects_invalid_canonical_accounting() {
    let delta = AccountingDelta {
        stage_service: BTreeMap::from([("negative".to_string(), -1)]),
        ..AccountingDelta::default()
    };

    assert!(ValidatedAccountingDelta::try_new(&delta).is_err());
}

#[test]
fn columnar_ledger_applies_and_reverts_every_metric_exactly() {
    let delta = complete_delta();
    let validated = ValidatedAccountingDelta::try_new(&delta).unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut compiled = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 31, &mut compiled)
        .unwrap();
    let mut canonical = AccountingLedger::default();
    let mut columnar = ColumnarAccountingLedger::default();

    canonical.preflight_apply_known_valid(&delta).unwrap();
    columnar
        .preflight_apply(&registry, &compiled, &validated)
        .unwrap();
    canonical.commit_apply(&delta);
    columnar.commit_apply(&registry, &compiled, &validated);
    assert!(columnar.exactly_matches(&registry, &canonical));

    canonical.preflight_revert_known_valid(&delta).unwrap();
    columnar
        .preflight_revert(&registry, &compiled, &validated)
        .unwrap();
    canonical.commit_revert(&delta);
    columnar.commit_revert(&registry, &compiled, &validated);
    assert!(columnar.exactly_matches(&registry, &canonical));
}

#[test]
fn warmed_columnar_ledger_apply_revert_removes_map_reallocation() {
    let delta = complete_delta();
    let validated = ValidatedAccountingDelta::try_new(&delta).unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut compiled = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 37, &mut compiled)
        .unwrap();
    let mut columnar = ColumnarAccountingLedger::default();
    columnar
        .preflight_apply(&registry, &compiled, &validated)
        .unwrap();
    columnar.commit_apply(&registry, &compiled, &validated);
    columnar
        .preflight_revert(&registry, &compiled, &validated)
        .unwrap();
    columnar.commit_revert(&registry, &compiled, &validated);

    let columnar_before = crate::test_allocator::snapshot();
    for _ in 0..1_024 {
        columnar
            .preflight_apply(&registry, &compiled, &validated)
            .unwrap();
        columnar.commit_apply(&registry, &compiled, &validated);
        columnar
            .preflight_revert(&registry, &compiled, &validated)
            .unwrap();
        columnar.commit_revert(&registry, &compiled, &validated);
    }
    let columnar_allocation = crate::test_allocator::snapshot().delta_since(columnar_before);
    assert_eq!(
        columnar_allocation.allocation_calls, 0,
        "{columnar_allocation:?}"
    );
    assert_eq!(
        columnar_allocation.allocated_bytes, 0,
        "{columnar_allocation:?}"
    );

    let mut canonical = AccountingLedger::default();
    let canonical_before = crate::test_allocator::snapshot();
    for _ in 0..1_024 {
        canonical.preflight_apply_known_valid(&delta).unwrap();
        canonical.commit_apply(&delta);
        canonical.preflight_revert_known_valid(&delta).unwrap();
        canonical.commit_revert(&delta);
    }
    let canonical_allocation = crate::test_allocator::snapshot().delta_since(canonical_before);
    assert!(
        canonical_allocation.allocation_calls > 0,
        "{canonical_allocation:?}"
    );
    assert!(
        canonical_allocation.allocated_bytes > 0,
        "{canonical_allocation:?}"
    );
    assert!(columnar.exactly_matches(&registry, &canonical));
}

#[test]
fn columnar_ledger_spills_arbitrary_key_cardinality_exactly() {
    let stages = BTreeMap::from([
        ("a".to_string(), 1),
        ("b".to_string(), 2),
        ("c".to_string(), 3),
    ]);
    let delta = AccountingDelta {
        stage_service: stages.clone(),
        stage_wait: stages.clone(),
        stage_count: stages
            .into_iter()
            .map(|(key, value)| (key, u64::try_from(value).unwrap()))
            .collect(),
        ..AccountingDelta::default()
    };
    let validated = ValidatedAccountingDelta::try_new(&delta).unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(1);
    let mut compiled = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 41, &mut compiled)
        .unwrap();
    let mut canonical = AccountingLedger::default();
    let mut columnar = ColumnarAccountingLedger::default();

    assert_eq!(compiled.spill_count(), 6);
    canonical.preflight_apply_known_valid(&delta).unwrap();
    columnar
        .preflight_apply(&registry, &compiled, &validated)
        .unwrap();
    canonical.commit_apply(&delta);
    columnar.commit_apply(&registry, &compiled, &validated);
    assert!(columnar.exactly_matches(&registry, &canonical));

    canonical.preflight_revert_known_valid(&delta).unwrap();
    columnar
        .preflight_revert(&registry, &compiled, &validated)
        .unwrap();
    canonical.commit_revert(&delta);
    columnar.commit_revert(&registry, &compiled, &validated);
    assert!(columnar.exactly_matches(&registry, &canonical));
}

#[test]
fn columnar_ledger_overflow_and_underflow_preflight_are_atomic() {
    let delta = AccountingDelta {
        stage_service: BTreeMap::from([("stage".to_string(), i128::MAX)]),
        ..AccountingDelta::default()
    };
    let validated = ValidatedAccountingDelta::try_new(&delta).unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut compiled = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 43, &mut compiled)
        .unwrap();
    let mut canonical = AccountingLedger::default();
    let mut columnar = ColumnarAccountingLedger::default();

    assert!(columnar
        .preflight_revert(&registry, &compiled, &validated)
        .is_err());
    assert!(columnar.exactly_matches(&registry, &canonical));

    canonical.preflight_apply_known_valid(&delta).unwrap();
    columnar
        .preflight_apply(&registry, &compiled, &validated)
        .unwrap();
    canonical.commit_apply(&delta);
    columnar.commit_apply(&registry, &compiled, &validated);
    assert!(columnar
        .preflight_apply(&registry, &compiled, &validated)
        .is_err());
    assert!(columnar.exactly_matches(&registry, &canonical));
}

#[test]
fn columnar_ledger_rejects_revision_change_without_mutation() {
    let delta = complete_delta();
    let validated = ValidatedAccountingDelta::try_new(&delta).unwrap();
    let mut registry = AccountingColumnRegistry::with_family_budget(64);
    let mut first = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 47, &mut first)
        .unwrap();
    let mut canonical = AccountingLedger::default();
    let mut columnar = ColumnarAccountingLedger::default();
    canonical.preflight_apply_known_valid(&delta).unwrap();
    columnar
        .preflight_apply(&registry, &first, &validated)
        .unwrap();
    canonical.commit_apply(&delta);
    columnar.commit_apply(&registry, &first, &validated);

    let mut revised = ColumnarAccountingDelta::default();
    registry
        .compile_validated_into(&validated, 48, &mut revised)
        .unwrap();
    assert!(columnar
        .preflight_apply(&registry, &revised, &validated)
        .is_err());
    assert!(!columnar.exactly_matches(&registry, &canonical));
}

#[test]
fn two_record_trace_conservation_validation_is_allocation_free() {
    let mut delta = complete_delta();
    let second = TraceRecord::new(
        AllocationId(11),
        InstanceId(12),
        JobId(13),
        ResourceId(14),
        "SECOND_STAGE",
        SequenceId(15),
        Tick::new(60).unwrap(),
        Tick::new(70).unwrap(),
        Tick::new(90).unwrap(),
        3,
    )
    .unwrap()
    .with_batch("SECOND_BATCH");
    delta
        .merge(&AccountingDelta::from_completed_record(second).unwrap())
        .unwrap();
    delta.validate().unwrap();
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        delta.validate().unwrap();
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}
