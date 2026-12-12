use super::*;
use crate::engine_v2::EngineV2Error;

fn representative_transitions() -> Vec<(SchedulerState, TransitionDelta)> {
    vec![
        materialization_fixture(),
        ready_policy_fixture(),
        resource_lifecycle_fixture(),
        completion_lifecycle_fixture(),
        cancellation_lifecycle_fixture(),
        qec_process_fixture(),
        qec_retry_fixture(),
        qec_buffer_handoff_fixture(),
        qec_buffer_drain_fixture(),
        batch_lifecycle_fixture(),
        canonical_lifecycle_span_fixture(),
        event_authority_fixture(),
        accounting_trace_fixture(),
        structural_family_fixture(),
    ]
}

fn representative_deltas() -> Vec<TransitionDelta> {
    representative_transitions()
        .into_iter()
        .map(|(_, delta)| delta)
        .collect()
}

#[test]
fn reversible_tape_expands_to_the_complete_canonical_typed_program() {
    let mut executor = KernelExecutor::default();

    for delta in representative_deltas() {
        let canonical = lower_shadow_effects(&delta).unwrap();
        let tape = executor.compile_shadow_tape(&delta).unwrap();
        let expected_inverse = canonical
            .effects
            .iter()
            .rev()
            .map(EffectInstruction::inverse)
            .collect::<Vec<_>>();

        assert_eq!(tape.expand_forward(&delta).unwrap(), canonical.effects);
        assert_eq!(tape.expand_inverse(&delta).unwrap(), expected_inverse);
        validate_shadow_tape(&delta, tape).unwrap();
        assert_eq!(tape.forward_len(), tape.inverse_len());
        assert!(!tape.spilled());
    }
}

#[test]
fn dynamic_tapes_spill_exactly_and_reuse_their_executor_owned_storage() {
    let mut delta = materialization_fixture().1;
    delta.diagnostic_boundaries = (0..INLINE_TAPE_OPCODES + 7)
        .map(|_| BoundaryReason::Materialization)
        .collect();
    let canonical = lower_shadow_effects(&delta).unwrap();
    let mut executor = KernelExecutor::default();

    let first_capacity = {
        let tape = executor.compile_shadow_tape(&delta).unwrap();
        assert!(tape.spilled());
        assert_eq!(tape.expand_forward(&delta).unwrap(), canonical.effects);
        tape.storage_capacity()
    };

    let small = ready_policy_fixture().1;
    let small_program = lower_shadow_effects(&small).unwrap();
    let tape = executor.compile_shadow_tape(&small).unwrap();
    assert!(!tape.spilled());
    assert_eq!(tape.expand_forward(&small).unwrap(), small_program.effects);
    assert!(tape.storage_capacity() >= first_capacity);
}

#[test]
#[ignore = "release-only fixed-shape owned-effects versus reusable-tape allocation ablation"]
fn fixed_shape_tape_compilation_is_allocation_free_after_warmup() {
    use std::hint::black_box;

    const ITERATIONS: usize = 10_000;
    let delta = resource_lifecycle_fixture().1;
    let mut executor = KernelExecutor::default();

    black_box(executor.compile_shadow_tape(&delta).unwrap().forward_len());
    black_box(lower_shadow_effects(&delta).unwrap());

    let tape_before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        black_box(
            executor
                .compile_shadow_tape(black_box(&delta))
                .unwrap()
                .forward_len(),
        );
    }
    let tape_allocations = crate::test_allocator::snapshot().delta_since(tape_before);

    let owned_before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        black_box(lower_shadow_effects(black_box(&delta)).unwrap());
    }
    let owned_allocations = crate::test_allocator::snapshot().delta_since(owned_before);

    assert_eq!(tape_allocations.allocation_calls, 0, "{tape_allocations:?}");
    assert_eq!(tape_allocations.allocated_bytes, 0, "{tape_allocations:?}");
    assert!(
        owned_allocations.allocation_calls > 0,
        "{owned_allocations:?}"
    );
    assert!(
        owned_allocations.allocated_bytes > 0,
        "{owned_allocations:?}"
    );
    println!(
        "fixed_shape_tape_allocation_ablation iterations={ITERATIONS} tape={tape_allocations:?} owned={owned_allocations:?}"
    );
}

#[test]
fn fixed_shape_tape_compilation_has_zero_steady_state_heap_allocation() {
    let delta = resource_lifecycle_fixture().1;
    let mut executor = KernelExecutor::default();
    let warmed_capacity = {
        let tape = executor.compile_shadow_tape(&delta).unwrap();
        assert!(!tape.spilled());
        tape.storage_capacity()
    };
    let allocation_before = crate::test_allocator::snapshot();

    for _ in 0..1_000 {
        let tape = executor.compile_shadow_tape(&delta).unwrap();
        std::hint::black_box(tape.forward_len());
    }

    let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
    assert_eq!(executor.compiled_tape().storage_capacity(), warmed_capacity);
}

#[test]
fn malformed_tape_reference_is_rejected_without_reading_outside_the_delta() {
    let delta = materialization_fixture().1;
    let mut executor = KernelExecutor::default();
    executor.compile_shadow_tape(&delta).unwrap();
    executor.corrupt_first_reference_for_test();

    let error = executor.compiled_tape().expand_forward(&delta).unwrap_err();
    assert!(matches!(error, EngineV2Error::ModelValidation(_)));
}

#[test]
fn independent_checker_rejects_a_corrupted_inverse_program() {
    let delta = resource_lifecycle_fixture().1;
    let mut executor = KernelExecutor::default();
    executor.compile_shadow_tape(&delta).unwrap();
    executor.corrupt_first_inverse_for_test();

    let error = validate_shadow_tape(&delta, executor.compiled_tape()).unwrap_err();
    assert!(matches!(
        error,
        EngineV2Error::KernelInvariant {
            phase: "typed-effect-validator",
            ..
        }
    ));
}

#[test]
fn every_opcode_pre_and_post_failure_is_atomic_across_complete_state_and_scratch() {
    for (state, delta) in representative_transitions() {
        let mut executor = KernelExecutor::default();
        let opcode_count = executor.compile_shadow_tape(&delta).unwrap().forward_len();
        let executor_before = executor.clone();
        let scheduler_before = state.normalized_signature();
        let resources_before = state.resources.normalized_signature();
        let diagnostics_before = state.diagnostics_signature();
        let accounting_before = state.accounting.clone();
        let trace_before = format!("{:?}", state.trace);
        let dense_indexes_before = state.dense_indexes.clone();
        let dense_columns_before = state.dense_columns.clone();

        for opcode in 0..opcode_count {
            for phase in [
                TapeValidationFailurePhase::Before,
                TapeValidationFailurePhase::After,
            ] {
                let error = validate_shadow_tape_with_injected_failure(
                    &delta,
                    executor.compiled_tape(),
                    opcode,
                    phase,
                )
                .unwrap_err()
                .to_string();

                assert!(
                    error.contains("injected transaction-tape failure"),
                    "{error}"
                );
                assert_eq!(state.normalized_signature(), scheduler_before);
                assert_eq!(state.resources.normalized_signature(), resources_before);
                assert_eq!(state.diagnostics_signature(), diagnostics_before);
                assert_eq!(state.accounting, accounting_before);
                assert_eq!(format!("{:?}", state.trace), trace_before);
                assert_eq!(state.dense_indexes, dense_indexes_before);
                assert_eq!(state.dense_columns, dense_columns_before);
                assert_eq!(executor, executor_before);
            }
        }
    }
}

#[test]
fn checked_tape_apply_and_revert_are_an_exact_canonical_involution() {
    let (mut state, mut delta) = materialization_fixture();
    let template = TemplateId(11);
    state
        .program
        .insert(
            template,
            NodeTemplate::Operation(OperationTemplate::new("checked-tape", WorkAmount::new(13))),
        )
        .unwrap();
    state.program.set_root(JobId(7), template).unwrap();
    delta.time = None;
    delta.cursors.clear();
    state.synchronize_dense_indexes_for_test().unwrap();
    state.kernel_executor.compile_shadow_tape(&delta).unwrap();

    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = format!("{:?}", state.trace);
    let executor_before = state.kernel_executor.clone();

    state.apply_kernel_planned_delta(&delta).unwrap();
    assert!(state.dense_indexes.exactly_matches_state(&state));
    assert!(state
        .dense_columns
        .exactly_matches_state(&state.dense_indexes, &state));
    state.revert_known_applied_delta(&delta).unwrap();

    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(format!("{:?}", state.trace), trace_before);
    assert_eq!(state.kernel_executor, executor_before);
    assert!(state.dense_indexes.exactly_matches_state(&state));
    assert!(state
        .dense_columns
        .exactly_matches_state(&state.dense_indexes, &state));
}
