use super::*;

fn proof_state() -> SchedulerState {
    let (mut state, delta) = materialization_fixture();
    let edit = &delta.instances[0];
    state
        .instances
        .0
        .insert(edit.instance, edit.after.clone().unwrap());
    state.synchronize_dense_indexes_for_test().unwrap();
    state
}

fn certified(state: &SchedulerState) -> DenseInvariantProofLedger {
    let mut proofs = DenseInvariantProofLedger::default();
    proofs.certify_dense_mirror(state, &state.dense_indexes, &state.dense_columns);
    proofs
}

#[test]
fn mutation_authority_clones_are_allocation_free_after_family_warmup() {
    let mut authority = MutationAuthority::default();
    authority.mark_mutated();
    std::hint::black_box(authority.clone());
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        std::hint::black_box(authority.clone());
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn unused_mutation_authority_defaults_are_allocation_free() {
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        std::hint::black_box(MutationAuthority::default());
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn unchanged_proof_hits_are_allocation_free() {
    let state = proof_state();
    let proofs = certified(&state);
    assert!(proofs.proves_dense_mirror(&state, &state.dense_indexes, &state.dense_columns,));
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        std::hint::black_box(proofs.proves_dense_mirror(
            std::hint::black_box(&state),
            std::hint::black_box(&state.dense_indexes),
            std::hint::black_box(&state.dense_columns),
        ));
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn unchanged_dense_mirror_reuses_exact_partition_proof() {
    let state = proof_state();
    let proofs = certified(&state);

    assert!(proofs.proves_dense_mirror(&state, &state.dense_indexes, &state.dense_columns,));
}

#[test]
fn direct_canonical_mutation_invalidates_dense_mirror_proof() {
    let mut state = proof_state();
    let proofs = certified(&state);

    state
        .instances
        .0
        .get_mut(&InstanceId(1))
        .unwrap()
        .remaining_work = WorkAmount::new(17);

    assert!(!proofs.proves_dense_mirror(&state, &state.dense_indexes, &state.dense_columns,));
}

#[test]
fn semantically_equal_store_replacement_cannot_reuse_foreign_proof() {
    let mut state = proof_state();
    let proofs = certified(&state);

    state.instances = state.instances.clone();

    assert!(!proofs.proves_dense_mirror(&state, &state.dense_indexes, &state.dense_columns,));
}

#[test]
fn direct_dense_value_mutation_invalidates_dense_mirror_proof() {
    let mut state = proof_state();
    let proofs = certified(&state);
    let handle = state
        .dense_indexes
        .instances
        .handle(&InstanceId(1))
        .unwrap();

    state
        .dense_columns
        .instances
        .get_mut(&state.dense_indexes.instances, handle)
        .unwrap()
        .remaining_work = WorkAmount::new(19);

    assert!(!proofs.proves_dense_mirror(&state, &state.dense_indexes, &state.dense_columns,));
}

#[test]
fn direct_dense_identity_mutation_invalidates_dense_mirror_proof() {
    let mut state = proof_state();
    let proofs = certified(&state);

    state.dense_indexes.instances.insert(InstanceId(2)).unwrap();

    assert!(!proofs.proves_dense_mirror(&state, &state.dense_indexes, &state.dense_columns,));
}

#[test]
fn checked_commits_reuse_proof_and_avoid_repeated_full_mirror_audits() {
    use crate::engine_v2::foundation::performance_instrumentation::{
        ccee_telemetry_snapshot, reset_ccee_telemetry,
    };

    let (mut state, mut delta) = materialization_fixture();
    let template = TemplateId(11);
    state
        .program
        .insert(
            template,
            NodeTemplate::Operation(OperationTemplate::new("proof-reuse", WorkAmount::new(13))),
        )
        .unwrap();
    state.program.set_root(JobId(7), template).unwrap();
    delta.time = None;
    delta.cursors.clear();
    reset_ccee_telemetry();

    state.apply_delta(&delta).unwrap();
    state.revert_delta(&delta).unwrap();

    let telemetry = ccee_telemetry_snapshot();
    assert_eq!(telemetry.proof_token_misses, 1);
    assert_eq!(telemetry.proof_token_hits, 1);
    assert_eq!(telemetry.proof_token_audits, 1);
    assert_eq!(telemetry.proof_token_updates, 11);
    assert_eq!(telemetry.proof_partition_checks, 9);
    assert_eq!(telemetry.proof_audit_entries_visited, 0);
    assert_eq!(telemetry.proof_audit_mismatches, 0);
    assert_eq!(telemetry.dense_sidecar_reconciliations, 0);
}

#[test]
fn bypassed_dense_mutation_forces_one_exact_audit_and_reconciliation() {
    use crate::engine_v2::foundation::performance_instrumentation::{
        ccee_telemetry_snapshot, reset_ccee_telemetry,
    };

    let (mut state, mut delta) = materialization_fixture();
    let template = TemplateId(11);
    state
        .program
        .insert(
            template,
            NodeTemplate::Operation(OperationTemplate::new(
                "proof-reconciliation",
                WorkAmount::new(13),
            )),
        )
        .unwrap();
    state.program.set_root(JobId(7), template).unwrap();
    delta.time = None;
    delta.cursors.clear();
    state.apply_delta(&delta).unwrap();
    let handle = state
        .dense_indexes
        .instances
        .handle(&InstanceId(1))
        .unwrap();
    state
        .dense_columns
        .instances
        .get_mut(&state.dense_indexes.instances, handle)
        .unwrap()
        .remaining_work = WorkAmount::new(29);
    reset_ccee_telemetry();

    state.revert_delta(&delta).unwrap();

    let telemetry = ccee_telemetry_snapshot();
    assert_eq!(telemetry.proof_token_hits, 0);
    assert_eq!(telemetry.proof_token_misses, 1);
    assert_eq!(telemetry.proof_token_audits, 1);
    assert_eq!(telemetry.proof_token_updates, 10);
    assert_eq!(telemetry.proof_partition_checks, 2);
    assert_eq!(telemetry.proof_audit_entries_visited, 3);
    assert_eq!(telemetry.proof_audit_mismatches, 1);
    assert_eq!(telemetry.dense_sidecar_reconciliations, 1);
    assert!(state.dense_indexes.exactly_matches_state(&state));
    assert!(state
        .dense_columns
        .exactly_matches_state(&state.dense_indexes, &state));
}
