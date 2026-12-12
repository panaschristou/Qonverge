use super::Kernel;
use crate::engine_v2::scheduler::state::{
    reset_scheduler_preflight_footprint, scheduler_preflight_footprint,
};
use crate::engine_v2::{
    CandidateClass, CapacityVector, DurationTick, InstanceId, InstanceStatus, JobId, LogicalOpId,
    NodeTemplate, OperationScheduling, OperationTemplate, ReadyEntry, ResourceClass,
    ResourceDemand, ResourceEligibility, ResourceId, RuntimeInstance, SchedulerState, SequenceId,
    ServiceDemand, ServiceModel, TemplateId, Tick, TraceSink, TransitionDelta, WorkAmount,
    WorkRate,
};

fn completion_boundary_state() -> SchedulerState {
    let resource = ResourceId(1);
    let template = TemplateId(1);
    let instance = InstanceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let identity = LogicalOpId::new(JobId(1), template, 0, 0, 0, instance.0);
    state
        .program
        .insert(
            template,
            NodeTemplate::Operation(
                OperationTemplate::new("prepared-completion", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            resource,
                            CapacityVector::new(1, 0, 0, 0, 0),
                        )
                        .with_service(ServiceDemand::new(identity.clone(), WorkAmount::new(10)))],
                        eligibility: ResourceEligibility::StaticDemands,
                        duration: DurationTick::new(10).unwrap(),
                        resource: ResourceClass::Cpu,
                        class: CandidateClass::Regular,
                        task_device_workload: DurationTick::new(10).unwrap(),
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    state.program.set_root(JobId(1), template).unwrap();
    let runtime = RuntimeInstance {
        id: instance,
        identity,
        template,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::new(1),
    };
    state.instances.0.insert(instance, runtime);
    state.ready.0.insert(
        instance,
        ReadyEntry::new(instance, Tick::ZERO, SequenceId(0)),
    );
    state.next_sequence = SequenceId(1);
    state.rebuild_executable_indexes_for_setup();

    let admission = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, admission).unwrap();
    state
}

fn completion_state() -> SchedulerState {
    let mut state = completion_boundary_state();
    state.advance_to(Tick::new(10).unwrap()).unwrap();
    state
}

#[test]
fn prepared_completion_matches_generic_commit_and_bypasses_generic_preflight() {
    let mut generic = completion_state();
    let delta = Kernel::prepare_next_completion_for_test(&generic)
        .unwrap()
        .delta;
    generic.apply_delta(&delta).unwrap();
    let mut prepared_state = completion_state();

    reset_scheduler_preflight_footprint();
    let prepared = Kernel::prepare_next_completion_for_test(&prepared_state).unwrap();
    let committed =
        Kernel::commit_prepared_completion_for_test(&mut prepared_state, prepared).unwrap();
    let footprint = scheduler_preflight_footprint();

    assert_eq!(committed, delta);
    assert_eq!(
        prepared_state.normalized_signature(),
        generic.normalized_signature()
    );
    assert_eq!(
        prepared_state.resources.normalized_signature(),
        generic.resources.normalized_signature()
    );
    assert_eq!(prepared_state.accounting, generic.accounting);
    assert_eq!(
        prepared_state.trace.retained_records(),
        generic.trace.retained_records()
    );
    assert_eq!(footprint.generic_delta_preflights, 0);
    assert_eq!(footprint.prepared_completion_preflights, 1);
}

#[test]
fn completion_planner_reuses_caller_owned_delta_vectors() {
    let state = completion_state();
    let canonical = super::completion::complete(&state, InstanceId(1)).unwrap();
    let mut scratch = TransitionDelta::default();

    Kernel::plan_next_completion_into_for_test(&state, &mut scratch).unwrap();
    assert_eq!(scratch, canonical);

    let diagnostic_pointer = scratch.diagnostic_boundaries.as_ptr();
    let diagnostic_capacity = scratch.diagnostic_boundaries.capacity();
    let consumed_pointer = scratch.consumed.as_ptr();
    let consumed_capacity = scratch.consumed.capacity();
    let operation_pointer = scratch.resource_operations.as_ptr();
    let operation_capacity = scratch.resource_operations.capacity();
    let completed_pointer = scratch.completed.as_ptr();
    let completed_capacity = scratch.completed.capacity();
    let instance_pointer = scratch.instances.as_ptr();
    let instance_capacity = scratch.instances.capacity();
    let running_pointer = scratch.running.as_ptr();
    let running_capacity = scratch.running.capacity();

    Kernel::plan_next_completion_into_for_test(&state, &mut scratch).unwrap();

    assert_eq!(scratch, canonical);
    assert_eq!(
        scratch.diagnostic_boundaries.capacity(),
        diagnostic_capacity
    );
    assert_eq!(scratch.diagnostic_boundaries.as_ptr(), diagnostic_pointer);
    assert_eq!(scratch.consumed.capacity(), consumed_capacity);
    assert_eq!(scratch.consumed.as_ptr(), consumed_pointer);
    assert_eq!(scratch.resource_operations.capacity(), operation_capacity);
    assert_eq!(scratch.resource_operations.as_ptr(), operation_pointer);
    assert_eq!(scratch.completed.capacity(), completed_capacity);
    assert_eq!(scratch.completed.as_ptr(), completed_pointer);
    assert_eq!(scratch.instances.capacity(), instance_capacity);
    assert_eq!(scratch.instances.as_ptr(), instance_pointer);
    assert_eq!(scratch.running.capacity(), running_capacity);
    assert_eq!(scratch.running.as_ptr(), running_pointer);
}

#[test]
fn boundary_execution_reuses_completion_storage_without_semantic_change() {
    let mut canonical_state = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&canonical_state).unwrap();
    let canonical_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut canonical_state, boundary).unwrap();
    let canonical_scheduler = canonical_state.normalized_signature();
    let canonical_resources = canonical_state.resources.normalized_signature();
    let canonical_accounting = canonical_state.accounting.clone();
    let canonical_trace = canonical_state.trace.retained_records().to_vec();

    let mut execution = super::ReusableKernelExecution::default();
    let mut first_state = completion_boundary_state();
    let first_delta = Kernel::apply_boundary_forced_scalar_reusing_for_test(
        &mut first_state,
        boundary,
        &mut execution,
    )
    .unwrap();
    assert_eq!(first_delta, &canonical_delta);
    assert_eq!(first_state.normalized_signature(), canonical_scheduler);
    assert_eq!(
        first_state.resources.normalized_signature(),
        canonical_resources
    );
    assert_eq!(first_state.accounting, canonical_accounting);
    assert_eq!(first_state.trace.retained_records(), canonical_trace);
    let first_storage = execution.completion_storage_identity_for_test();

    let mut second_state = completion_boundary_state();
    let second_delta = Kernel::apply_boundary_forced_scalar_reusing_for_test(
        &mut second_state,
        boundary,
        &mut execution,
    )
    .unwrap();
    assert_eq!(second_delta, &canonical_delta);
    assert_eq!(second_state.normalized_signature(), canonical_scheduler);
    assert_eq!(
        second_state.resources.normalized_signature(),
        canonical_resources
    );
    assert_eq!(second_state.accounting, canonical_accounting);
    assert_eq!(second_state.trace.retained_records(), canonical_trace);
    assert_eq!(
        execution.completion_storage_identity_for_test(),
        first_storage
    );
}

#[test]
fn production_segmented_completion_uses_direct_receipt_and_matches_generic() {
    let mut generic_state = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&generic_state).unwrap();
    let generic_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut generic_state, boundary).unwrap();

    let mut direct_state = completion_boundary_state();
    let mut execution = super::ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    reset_scheduler_preflight_footprint();
    {
        Kernel::apply_boundary_segmented_reusing(
            &mut direct_state,
            boundary,
            &mut execution,
            &mut journal,
        )
        .unwrap();
    }
    let direct_delta = journal.merged_for_test(&direct_state).unwrap();
    let footprint = scheduler_preflight_footprint();

    assert_eq!(
        journal.compact_completion_segment_count_for_test(),
        1,
        "the production journal must retain the typed completion frame instead of a rich delta"
    );
    assert_eq!(direct_delta, generic_delta);
    assert_eq!(
        direct_state.normalized_signature(),
        generic_state.normalized_signature()
    );
    assert_eq!(
        direct_state.resources.normalized_signature(),
        generic_state.resources.normalized_signature()
    );
    assert_eq!(direct_state.accounting, generic_state.accounting);
    assert_eq!(
        direct_state.trace.retained_records(),
        generic_state.trace.retained_records()
    );
    assert_eq!(
        footprint.prepared_completion_preflights, 0,
        "the production completion receipt must not reconstruct generic prepared preflight"
    );
    let expected_receipts = if std::env::var_os("HYBRIDQC_TEST_PLANNER_ISSUED_NO_SHADOW")
        .is_some_and(|value| value == "1")
    {
        1
    } else {
        2
    };
    assert_eq!(
        footprint.prepared_completion_direct_receipts, expected_receipts,
        "the production path must issue one receipt; the test-only legacy shadow records its \
         comparison receipt separately"
    );
    assert_eq!(footprint.prepared_completion_direct_commits, 1);
    assert_eq!(
        footprint.prepared_completion_executable_index_plan_compilations, expected_receipts,
        "the test-only legacy shadow compiles one additional comparison plan; the production \
         planner-issued path must compile exactly one"
    );
}

#[test]
fn compact_completion_moves_running_inverse_without_cloning_allocation_storage() {
    let mut state = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&state).unwrap();
    let running = state.running.0.get(&InstanceId(1)).unwrap();
    let planned_storage = (running.allocations.as_ptr(), running.allocations.capacity());
    assert!(
        !running.allocations.is_empty(),
        "the ownership test requires a real allocation buffer"
    );
    let mut execution = super::ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();

    Kernel::apply_boundary_segmented_reusing(&mut state, boundary, &mut execution, &mut journal)
        .unwrap();

    assert_eq!(
        journal.compact_completion_running_allocation_storage_for_test(),
        Some(planned_storage),
        "the compact inverse must move the canonical running entry out of state instead of cloning its allocation buffer"
    );
}

#[test]
fn compact_completion_runtime_inverse_retains_one_stable_identity_handle() {
    let mut compact = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&compact).unwrap();
    let mut compact_execution = super::ReusableKernelExecution::default();
    let mut compact_journal = super::SegmentedBoundaryJournal::default();

    Kernel::apply_boundary_segmented_reusing(
        &mut compact,
        boundary,
        &mut compact_execution,
        &mut compact_journal,
    )
    .unwrap();

    let mut rich = completion_boundary_state();
    let mut rich_execution = super::ReusableKernelExecution::default();
    let mut rich_journal =
        super::SegmentedBoundaryJournal::with_compact_completion_control_for_test(true);
    Kernel::apply_boundary_segmented_reusing(
        &mut rich,
        boundary,
        &mut rich_execution,
        &mut rich_journal,
    )
    .unwrap();

    let compact_references = compact
        .instances
        .0
        .get(&InstanceId(1))
        .unwrap()
        .identity
        .scope
        .retained_storage_references_for_test();
    let rich_references = rich
        .instances
        .0
        .get(&InstanceId(1))
        .unwrap()
        .identity
        .scope
        .retained_storage_references_for_test();
    assert_eq!(
        compact_references + 1,
        rich_references,
        "the compact inverse must retain one exact immutable identity handle, not the rich edit's cloned before/after identity graphs"
    );
}

#[test]
fn compact_completion_public_view_survives_later_runtime_removal() {
    let mut expected_state = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&expected_state).unwrap();
    let expected =
        Kernel::apply_boundary_forced_scalar_for_test(&mut expected_state, boundary).unwrap();

    let mut state = completion_boundary_state();
    let mut execution = super::ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    Kernel::apply_boundary_segmented_reusing(&mut state, boundary, &mut execution, &mut journal)
        .unwrap();

    let removed = state.instances.0.remove(&InstanceId(1)).unwrap();
    assert_eq!(removed.status, InstanceStatus::Completed);
    assert_eq!(
        journal.merged_for_test(&state).unwrap(),
        expected,
        "the compact journal must retain enough exact identity authority to materialize a completion after a later canonical segment removes the live runtime"
    );
}

#[test]
fn compact_completion_storage_control_preserves_the_rich_segment_exactly() {
    let mut canonical_state = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&canonical_state).unwrap();
    let canonical_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut canonical_state, boundary).unwrap();

    let mut control_state = completion_boundary_state();
    let mut execution = super::ReusableKernelExecution::default();
    let mut journal =
        super::SegmentedBoundaryJournal::with_compact_completion_control_for_test(true);
    reset_scheduler_preflight_footprint();
    Kernel::apply_boundary_segmented_reusing(
        &mut control_state,
        boundary,
        &mut execution,
        &mut journal,
    )
    .unwrap();
    let control_delta = journal.merged_for_test(&control_state).unwrap();
    let footprint = scheduler_preflight_footprint();

    assert_eq!(journal.compact_completion_segment_count_for_test(), 0);
    assert_eq!(control_delta, canonical_delta);
    assert_eq!(
        control_state.normalized_signature(),
        canonical_state.normalized_signature()
    );
    assert_eq!(
        control_state.resources.normalized_signature(),
        canonical_state.resources.normalized_signature()
    );
    assert_eq!(control_state.accounting, canonical_state.accounting);
    assert_eq!(
        control_state.trace.retained_records(),
        canonical_state.trace.retained_records()
    );
    assert_eq!(footprint.prepared_completion_preflights, 0);
    assert_eq!(footprint.prepared_completion_direct_receipts, 1);
    assert_eq!(footprint.prepared_completion_direct_commits, 1);
}

#[test]
fn sealed_completion_control_preserves_the_reusing_generic_fallback() {
    let mut generic_state = completion_boundary_state();
    let boundary = Kernel::peek_next_boundary(&generic_state).unwrap();
    let mut execution = super::ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();

    super::ReusableKernelExecution::set_sealed_completion_receipt_control_for_test(true);
    reset_scheduler_preflight_footprint();
    Kernel::apply_boundary_segmented_reusing(
        &mut generic_state,
        boundary,
        &mut execution,
        &mut journal,
    )
    .unwrap();
    let footprint = scheduler_preflight_footprint();
    super::ReusableKernelExecution::set_sealed_completion_receipt_control_for_test(false);

    assert_eq!(journal.compact_completion_segment_count_for_test(), 0);
    assert_eq!(footprint.prepared_completion_preflights, 1);
    assert_eq!(footprint.prepared_completion_direct_receipts, 0);
    assert_eq!(footprint.prepared_completion_direct_commits, 0);
}

#[test]
fn prepared_completion_rejects_stale_scheduler_authority_atomically() {
    let mut state = completion_state();
    let prepared = Kernel::prepare_next_completion_for_test(&state).unwrap();
    state.advance_to(state.now).unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    assert!(Kernel::commit_prepared_completion_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}

#[test]
fn prepared_completion_rejects_a_tampered_sealed_delta_atomically() {
    let mut state = completion_state();
    let mut prepared = Kernel::prepare_next_completion_for_test(&state).unwrap();
    prepared.delta.diagnostic_boundaries.clear();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    assert!(Kernel::commit_prepared_completion_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_completion_delta_remains_exactly_revertible() {
    let mut state = completion_state();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let prepared = Kernel::prepare_next_completion_for_test(&state).unwrap();

    let delta = Kernel::commit_prepared_completion_for_test(&mut state, prepared).unwrap();
    state.revert_delta(&delta).unwrap();

    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}
