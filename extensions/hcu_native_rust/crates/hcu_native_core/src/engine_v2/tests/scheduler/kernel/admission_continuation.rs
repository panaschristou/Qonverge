use super::admission::AdmissionOrder;
use super::journal::{AdmissionEpochCheckpoint, AdmissionEpochContinuationProof};
use super::prepared_admission_tests::{
    expose_ready_admission_as_boundary, two_zero_duration_scalar_admission_state,
};
use super::{
    admission_epoch_survivor_validations_for_test, candidate_projection_count_for_test,
    reset_admission_epoch_survivor_validations_for_test, reset_candidate_projection_count_for_test,
    set_admission_order_continuation_control_for_test, Kernel, ReusableKernelExecution,
    SegmentedBoundaryJournal,
};
use crate::engine_v2::{InstanceStatus, SequenceId, TemplateId, TraceSink};

#[test]
fn zero_duration_compact_admissions_retain_the_exact_candidate_epoch() {
    let mut state = two_zero_duration_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut state);
    let boundary = Kernel::peek_next_boundary(&state).unwrap();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();
    reset_candidate_projection_count_for_test();
    reset_admission_epoch_survivor_validations_for_test();

    Kernel::apply_boundary_segmented_reusing(&mut state, boundary, &mut execution, &mut journal)
        .unwrap();

    assert_eq!(journal.compact_admission_segment_count_for_test(), 2);
    assert_eq!(
        candidate_projection_count_for_test(),
        2,
        "the second zero-duration admission must consume the surviving certified candidate instead of rebuilding it",
    );
    assert_eq!(
        admission_epoch_survivor_validations_for_test(),
        0,
        "a typed changed-domain receipt must avoid rescanning the surviving candidate epoch",
    );
    assert!(state.ready.0.is_empty());
    assert!(state.running.0.is_empty());
    assert!(state
        .instances
        .0
        .values()
        .all(|instance| instance.status == InstanceStatus::Completed));
    state.validate_executable_indexes().unwrap();
}

#[test]
fn admission_epoch_continuation_control_restores_only_the_exact_rebuild() {
    struct ContinuationControlReset;

    impl Drop for ContinuationControlReset {
        fn drop(&mut self) {
            set_admission_order_continuation_control_for_test(false);
        }
    }

    let _reset = ContinuationControlReset;
    let mut candidate = two_zero_duration_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut candidate);
    let boundary = Kernel::peek_next_boundary(&candidate).unwrap();
    let mut candidate_execution = ReusableKernelExecution::default();
    let mut candidate_journal = SegmentedBoundaryJournal::default();
    set_admission_order_continuation_control_for_test(false);
    reset_candidate_projection_count_for_test();
    Kernel::apply_boundary_segmented_reusing(
        &mut candidate,
        boundary,
        &mut candidate_execution,
        &mut candidate_journal,
    )
    .unwrap();
    assert_eq!(candidate_projection_count_for_test(), 2);

    let mut control = two_zero_duration_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut control);
    let mut control_execution = ReusableKernelExecution::default();
    let mut control_journal = SegmentedBoundaryJournal::default();
    set_admission_order_continuation_control_for_test(true);
    reset_candidate_projection_count_for_test();
    Kernel::apply_boundary_segmented_reusing(
        &mut control,
        boundary,
        &mut control_execution,
        &mut control_journal,
    )
    .unwrap();

    assert_eq!(
        candidate_projection_count_for_test(),
        3,
        "the same-binary control must restore the one surviving-candidate reconstruction",
    );
    assert_eq!(
        control.normalized_signature(),
        candidate.normalized_signature()
    );
    assert_eq!(
        control.resources.normalized_signature(),
        candidate.resources.normalized_signature()
    );
    assert_eq!(control.accounting, candidate.accounting);
    assert_eq!(
        control.trace.retained_records(),
        candidate.trace.retained_records()
    );
    assert_eq!(
        control_journal.merged_for_test(&control).unwrap(),
        candidate_journal.merged_for_test(&candidate).unwrap()
    );
}

#[test]
fn admission_epoch_continuation_falls_back_after_program_revision() {
    let mut state = two_zero_duration_scalar_admission_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    let (selected, _) = order.select(&state, None, None).unwrap().unwrap();
    let checkpoint = AdmissionEpochCheckpoint::capture(0, state.program.revision(), &state);
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    let proof = AdmissionEpochContinuationProof::new(
        selected.candidate.instance,
        checkpoint,
        &state,
        Default::default(),
    );
    let additional = state.program.template(TemplateId(1)).unwrap().clone();
    state.program.insert(TemplateId(99), additional).unwrap();

    assert!(!order
        .try_record_quiescent_start(&state, &selected, Some(&proof))
        .unwrap());
}

#[test]
fn admission_epoch_continuation_falls_back_after_same_revision_program_substitution() {
    let mut state = two_zero_duration_scalar_admission_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    let (selected, _) = order.select(&state, None, None).unwrap().unwrap();
    let checkpoint = AdmissionEpochCheckpoint::capture(0, state.program.revision(), &state);
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    let proof = AdmissionEpochContinuationProof::new(
        selected.candidate.instance,
        checkpoint,
        &state,
        Default::default(),
    );
    let independent_program = two_zero_duration_scalar_admission_state().program;
    assert_eq!(independent_program.revision(), state.program.revision());
    assert!(!independent_program.shares_canonical_storage_with(&state.program));
    state.program = independent_program;

    assert!(!order
        .try_record_quiescent_start(&state, &selected, Some(&proof))
        .unwrap());
}

#[test]
fn admission_epoch_continuation_falls_back_after_certified_state_authority_changes() {
    let mut state = two_zero_duration_scalar_admission_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    let (selected, _) = order.select(&state, None, None).unwrap().unwrap();
    let checkpoint = AdmissionEpochCheckpoint::capture(0, state.program.revision(), &state);
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    let proof = AdmissionEpochContinuationProof::new(
        selected.candidate.instance,
        checkpoint,
        &state,
        Default::default(),
    );
    state.next_sequence = SequenceId(99);

    assert!(!order
        .try_record_quiescent_start(&state, &selected, Some(&proof))
        .unwrap());
}
