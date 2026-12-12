use std::collections::BTreeMap;

use super::{BoundaryJournal, Kernel, ReusableKernelExecution, SegmentedBoundaryJournal};
use crate::engine_v2::foundation::performance_instrumentation::{
    performance_footprint, reset_performance_footprint,
};
use crate::engine_v2::scheduler::state::{
    reset_scheduler_preflight_footprint, scheduler_preflight_footprint,
};
use crate::engine_v2::{
    AccountingDelta, CandidateClass, CapacityVector, DurationTick, EventPayload, JobId,
    LogicalOpId, NodeTemplate, OperationScheduling, OperationTemplate, ResourceClass,
    ResourceDemand, ResourceEligibility, ResourceId, SchedulerState, SequenceTemplate,
    ServiceDemand, ServiceModel, TemplateId, Tick, TraceSink, TransitionDelta, WorkAmount,
    WorkRate,
};
use crate::test_allocator::snapshot;

fn operation(job: JobId, template: TemplateId, resource: ResourceId) -> NodeTemplate {
    let identity = LogicalOpId::new(job, template, 0, 0, 0, u64::from(template.0));
    NodeTemplate::Operation(
        OperationTemplate::new("prepared-materialization", WorkAmount::new(1)).with_scheduling(
            OperationScheduling {
                demands: vec![
                    ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                        .with_service(ServiceDemand::new(identity, WorkAmount::new(10))),
                ],
                eligibility: ResourceEligibility::StaticDemands,
                duration: DurationTick::new(10).unwrap(),
                resource: ResourceClass::Cpu,
                class: CandidateClass::Regular,
                task_device_workload: DurationTick::new(10).unwrap(),
                ..OperationScheduling::default()
            },
        ),
    )
}

fn materialization_state() -> SchedulerState {
    let resource = ResourceId(1);
    let job = JobId(1);
    let first = TemplateId(1);
    let second = TemplateId(2);
    let root = TemplateId(3);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    state
        .program
        .insert(first, operation(job, first, resource))
        .unwrap();
    state
        .program
        .insert(second, operation(job, second, resource))
        .unwrap();
    state
        .program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![first, second])),
        )
        .unwrap();
    state.program.set_root(job, root).unwrap();

    let arrival = Kernel::plan_external_arrival_for_test(&state, job).unwrap();
    state.apply_delta(&arrival).unwrap();
    let admission = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, admission).unwrap();
    state.advance_to(Tick::new(10).unwrap()).unwrap();
    let completion = Kernel::prepare_next_completion_for_test(&state).unwrap();
    Kernel::commit_prepared_completion_for_test(&mut state, completion).unwrap();
    assert!(matches!(
        state.events().peek().map(|event| &event.payload),
        Some(EventPayload::Materialize(_))
    ));
    state
}

#[test]
fn prepared_materialization_matches_generic_commit_and_bypasses_generic_preflight() {
    let mut generic = materialization_state();
    let delta = Kernel::prepare_next_materialization_for_test(&generic)
        .unwrap()
        .delta;
    generic.apply_delta(&delta).unwrap();
    let mut prepared_state = materialization_state();

    reset_scheduler_preflight_footprint();
    let prepared = Kernel::prepare_next_materialization_for_test(&prepared_state).unwrap();
    let committed =
        Kernel::commit_prepared_materialization_for_test(&mut prepared_state, prepared).unwrap();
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
    assert_eq!(footprint.prepared_materialization_preflights, 1);
    assert_eq!(
        footprint.prepared_materialization_direct_commits, 1,
        "a sealed materialization must commit only its proven transaction columns"
    );
}

#[test]
fn materialization_planner_reuses_caller_owned_delta_vectors() {
    let state = materialization_state();
    let event = state.events().peek().cloned().unwrap();
    let canonical = super::phases::apply_event(&state, event).unwrap();
    let mut scratch = TransitionDelta::default();

    Kernel::plan_next_materialization_into_for_test(&state, &mut scratch).unwrap();
    assert_eq!(scratch, canonical);

    let diagnostic_pointer = scratch.diagnostic_boundaries.as_ptr();
    let diagnostic_capacity = scratch.diagnostic_boundaries.capacity();
    let consumed_pointer = scratch.consumed.as_ptr();
    let consumed_capacity = scratch.consumed.capacity();
    let instance_pointer = scratch.instances.as_ptr();
    let instance_capacity = scratch.instances.capacity();
    let ready_pointer = scratch.ready.as_ptr();
    let ready_capacity = scratch.ready.capacity();
    let cursor_pointer = scratch.cursors.as_ptr();
    let cursor_capacity = scratch.cursors.capacity();

    Kernel::plan_next_materialization_into_for_test(&state, &mut scratch).unwrap();

    assert_eq!(scratch, canonical);
    assert_eq!(
        scratch.diagnostic_boundaries.capacity(),
        diagnostic_capacity
    );
    assert_eq!(scratch.diagnostic_boundaries.as_ptr(), diagnostic_pointer);
    assert_eq!(scratch.consumed.capacity(), consumed_capacity);
    assert_eq!(scratch.consumed.as_ptr(), consumed_pointer);
    assert_eq!(scratch.instances.capacity(), instance_capacity);
    assert_eq!(scratch.instances.as_ptr(), instance_pointer);
    assert_eq!(scratch.ready.capacity(), ready_capacity);
    assert_eq!(scratch.ready.as_ptr(), ready_pointer);
    assert_eq!(scratch.cursors.capacity(), cursor_capacity);
    assert_eq!(scratch.cursors.as_ptr(), cursor_pointer);
}

#[test]
fn boundary_execution_reuses_materialization_storage_without_semantic_change() {
    let mut canonical_state = materialization_state();
    let boundary = Kernel::peek_next_boundary(&canonical_state).unwrap();
    let canonical_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut canonical_state, boundary).unwrap();
    let canonical_scheduler = canonical_state.normalized_signature();
    let canonical_resources = canonical_state.resources.normalized_signature();
    let canonical_accounting = canonical_state.accounting.clone();
    let canonical_trace = canonical_state.trace.retained_records().to_vec();

    let mut execution = super::ReusableKernelExecution::default();
    let mut first_state = materialization_state();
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
    let first_storage = execution.materialization_storage_identity_for_test();
    let first_action_storage = execution.materialization_action_storage_identity_for_test();
    let first_boundary_storage = execution.boundary_storage_identity_for_test();

    let mut second_state = materialization_state();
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
        execution.materialization_storage_identity_for_test(),
        first_storage
    );
    assert_eq!(
        execution.materialization_action_storage_identity_for_test(),
        first_action_storage,
        "the production materialization planner must retain and reuse its typed action tape"
    );
    assert_eq!(
        execution.boundary_storage_identity_for_test(),
        first_boundary_storage
    );
}

#[test]
fn segmented_boundary_journal_expands_to_the_canonical_delta_and_reuses_bounded_storage() {
    let mut canonical_state = materialization_state();
    let boundary = Kernel::peek_next_boundary(&canonical_state).unwrap();
    let mut canonical_execution = ReusableKernelExecution::default();
    let canonical_delta =
        Kernel::apply_boundary_reusing(&mut canonical_state, boundary, &mut canonical_execution)
            .unwrap()
            .clone();
    let canonical_scheduler = canonical_state.normalized_signature();
    let canonical_resources = canonical_state.resources.normalized_signature();
    let canonical_accounting = canonical_state.accounting.clone();
    let canonical_trace = canonical_state.trace.retained_records().to_vec();

    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();
    let mut first_state = materialization_state();
    reset_performance_footprint();
    reset_scheduler_preflight_footprint();
    {
        let applied = Kernel::apply_boundary_segmented_reusing(
            &mut first_state,
            boundary,
            &mut execution,
            &mut journal,
        )
        .unwrap();
        let mut projected_active_resource_wall =
            std::collections::BTreeMap::<Vec<ResourceId>, i128>::new();
        for (resources, elapsed) in applied.active_resource_wall() {
            let total = projected_active_resource_wall
                .get(resources)
                .copied()
                .unwrap_or_default()
                .checked_add(elapsed)
                .unwrap();
            projected_active_resource_wall.insert(resources.to_vec(), total);
        }
        assert_eq!(
            projected_active_resource_wall,
            canonical_delta.accounting.active_resource_wall
        );
        assert_eq!(
            applied.cursor_edits().cloned().collect::<Vec<_>>(),
            canonical_delta.cursors
        );
    }
    let first_cursor_frame_detaches = performance_footprint().cursor_frame_detaches;
    let compact_footprint = scheduler_preflight_footprint();
    assert_eq!(
        compact_footprint.compact_materialization_segments, 1,
        "the production segmented path must retain materialization as a typed compact segment"
    );
    assert_eq!(
        compact_footprint.prepared_materialization_preflights, 0,
        "the typed materialization segment must not re-enter rich-delta preflight"
    );
    let expected_compact_preflights = if std::env::var_os("HYBRIDQC_TEST_PLANNER_ISSUED_NO_SHADOW")
        .is_some_and(|value| value == "1")
    {
        1
    } else {
        2
    };
    assert_eq!(
        compact_footprint.compact_materialization_preflights, expected_compact_preflights,
        "production must run one planner-issued preflight; the test-only legacy shadow records \
         its comparison preflight separately"
    );
    assert_eq!(
        journal.merged_for_test(&first_state).unwrap(),
        canonical_delta
    );
    assert_eq!(first_state.normalized_signature(), canonical_scheduler);
    assert_eq!(
        first_state.resources.normalized_signature(),
        canonical_resources
    );
    assert_eq!(first_state.accounting, canonical_accounting);
    assert_eq!(first_state.trace.retained_records(), canonical_trace);
    let first_storage = journal.storage_shape_for_test();

    let mut second_state = materialization_state();
    reset_performance_footprint();
    Kernel::apply_boundary_segmented_reusing(
        &mut second_state,
        boundary,
        &mut execution,
        &mut journal,
    )
    .unwrap();
    let reused_cursor_frame_detaches = performance_footprint().cursor_frame_detaches;
    assert_eq!(
        journal.merged_for_test(&second_state).unwrap(),
        canonical_delta
    );
    assert_eq!(journal.storage_shape_for_test(), first_storage);
    assert_eq!(second_state.normalized_signature(), canonical_scheduler);
    assert_eq!(
        second_state.resources.normalized_signature(),
        canonical_resources
    );
    assert_eq!(second_state.accounting, canonical_accounting);
    assert_eq!(second_state.trace.retained_records(), canonical_trace);
    assert!(
        reused_cursor_frame_detaches < first_cursor_frame_detaches,
        "the warmed segmented journal must reuse a unique cursor transaction buffer: \
         cold={first_cursor_frame_detaches} reused={reused_cursor_frame_detaches}"
    );

    let invalidations_before = journal.interner_counts_for_test().2;
    let interned_projections_before = journal.storage_shape_for_test().1;
    let mut revised_canonical_state = materialization_state();
    revised_canonical_state
        .program
        .insert(
            TemplateId(99),
            operation(JobId(1), TemplateId(99), ResourceId(1)),
        )
        .unwrap();
    let revised_boundary = Kernel::peek_next_boundary(&revised_canonical_state).unwrap();
    let mut revised_execution = ReusableKernelExecution::default();
    let revised_delta = Kernel::apply_boundary_reusing(
        &mut revised_canonical_state,
        revised_boundary,
        &mut revised_execution,
    )
    .unwrap()
    .clone();
    let mut revised_state = materialization_state();
    revised_state
        .program
        .insert(
            TemplateId(99),
            operation(JobId(1), TemplateId(99), ResourceId(1)),
        )
        .unwrap();
    Kernel::apply_boundary_segmented_reusing(
        &mut revised_state,
        revised_boundary,
        &mut execution,
        &mut journal,
    )
    .unwrap();
    assert_eq!(
        journal.merged_for_test(&revised_state).unwrap(),
        revised_delta
    );
    assert_eq!(
        revised_state.normalized_signature(),
        revised_canonical_state.normalized_signature()
    );
    assert!(
        interned_projections_before == 0
            || journal.interner_counts_for_test().2 > invalidations_before,
        "a program revision must invalidate every retained B11 projection handle; \
         a fully typed B14 boundary may correctly retain no rich projection handle"
    );
}

#[test]
fn segmented_consumed_event_projection_does_not_materialize_rich_public_views() {
    let mut state = materialization_state();
    let expected = state.events().peek().unwrap().key;
    let boundary = Kernel::peek_next_boundary(&state).unwrap();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();
    let applied = Kernel::apply_boundary_segmented_reusing(
        &mut state,
        boundary,
        &mut execution,
        &mut journal,
    )
    .unwrap();

    let before = snapshot();
    let consumed = applied.consumed_event_keys(&state).unwrap();
    let allocation = snapshot().delta_since(before);

    assert_eq!(consumed.as_slice(), &[expected]);
    assert_eq!(
        allocation.allocation_calls, 0,
        "ordinary no-observer event tracking must project typed event keys without materializing \
         rich TransitionDelta public views: {allocation:?}"
    );
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn segmented_boundary_journal_rolls_back_the_whole_boundary_after_a_late_failure() {
    let mut state = materialization_state();
    state.validate_program_if_changed().unwrap();
    let boundary = Kernel::peek_next_boundary(&state).unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let checkpoints_before = state.trace.test_checkpoint_shape();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();
    journal.fail_before_segment_for_test(Some(1));

    let error = match Kernel::apply_boundary_segmented_reusing(
        &mut state,
        boundary,
        &mut execution,
        &mut journal,
    ) {
        Ok(_) => panic!("injected segmented-journal failure unexpectedly committed"),
        Err(error) => error,
    };

    assert!(
        error
            .to_string()
            .contains("injected failure before segment 1"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(state.trace.test_checkpoint_shape(), checkpoints_before);
}

#[test]
fn prepared_materialization_rejects_stale_scheduler_authority_atomically() {
    let mut state = materialization_state();
    let prepared = Kernel::prepare_next_materialization_for_test(&state).unwrap();
    state.advance_to(state.now).unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    assert!(Kernel::commit_prepared_materialization_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}

#[test]
fn prepared_materialization_rejects_a_tampered_sealed_delta_atomically() {
    let mut state = materialization_state();
    let mut prepared = Kernel::prepare_next_materialization_for_test(&state).unwrap();
    prepared.delta.diagnostic_boundaries.clear();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    assert!(Kernel::commit_prepared_materialization_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_materialization_delta_remains_exactly_revertible() {
    let mut state = materialization_state();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let prepared = Kernel::prepare_next_materialization_for_test(&state).unwrap();

    let delta = Kernel::commit_prepared_materialization_for_test(&mut state, prepared).unwrap();
    state.revert_delta(&delta).unwrap();

    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}

#[test]
fn prepared_materialization_guard_rejects_richer_event_effects() {
    let state = materialization_state();
    let event = state.events().peek().cloned().unwrap();
    let mut delta = super::phases::apply_event(&state, event).unwrap();
    assert!(super::is_prepared_materialization_shape(&state, &delta));

    delta.scheduled.push(crate::engine_v2::ScheduledEvent::new(
        state.now,
        state.next_sequence,
        EventPayload::AccountingCheckpoint,
    ));
    assert!(!super::is_prepared_materialization_shape(&state, &delta));
}

#[test]
fn compact_known_sequential_proof_matches_rich_merge_acceptance_and_overflow_rejection() {
    let first = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(7).unwrap(),
            stage_count: BTreeMap::from([("stage".to_string(), 2)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let second = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(11).unwrap(),
            stage_count: BTreeMap::from([("stage".to_string(), 3)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let mut rich = first.clone();
    let mut storage = SegmentedBoundaryJournal::default();
    storage.begin(1);
    {
        let mut journal = BoundaryJournal::segmented(&mut storage);
        append_proof_segment(&mut journal, &first);
        assert_eq!(
            journal
                .prepare_append(&second)
                .map(|_| ())
                .map_err(|error| error.to_string()),
            rich.preflight_known_sequential_merge(&second)
                .map_err(|error| error.to_string())
        );
        append_proof_segment(&mut journal, &second);
        rich.merge_preflighted(second);

        let overflow = TransitionDelta {
            accounting: AccountingDelta {
                stage_count: BTreeMap::from([("stage".to_string(), u64::MAX - 4)]),
                ..AccountingDelta::default()
            },
            ..TransitionDelta::default()
        };
        assert_eq!(
            journal
                .prepare_append(&overflow)
                .map(|_| ())
                .map_err(|error| error.to_string()),
            rich.preflight_known_sequential_merge(&overflow)
                .map_err(|error| error.to_string())
        );
        assert!(journal.prepare_append(&overflow).is_err());
    }

    storage.begin(1);
    assert!(BoundaryJournal::segmented(&mut storage).is_empty());
}

#[test]
fn compact_accounting_proof_matches_every_numeric_overflow_column() {
    let cases = [
        (
            AccountingDelta {
                elapsed: DurationTick::new(i128::MAX).unwrap(),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                elapsed: DurationTick::new(1).unwrap(),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                stage_service: BTreeMap::from([("stage".to_string(), i128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                stage_service: BTreeMap::from([("stage".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                stage_wait: BTreeMap::from([("stage".to_string(), i128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                stage_wait: BTreeMap::from([("stage".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                resource_busy: BTreeMap::from([(ResourceId(1), u128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                resource_busy: BTreeMap::from([(ResourceId(1), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                queue_area: BTreeMap::from([(ResourceId(1), i128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                queue_area: BTreeMap::from([(ResourceId(1), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                active_resource_wall: BTreeMap::from([(vec![ResourceId(1)], i128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                active_resource_wall: BTreeMap::from([(vec![ResourceId(1)], 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                base_busy_wall: BTreeMap::from([("base".to_string(), i128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                base_busy_wall: BTreeMap::from([("base".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                stage_count: BTreeMap::from([("stage".to_string(), u64::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                stage_count: BTreeMap::from([("stage".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                batch_count: BTreeMap::from([("batch".to_string(), u64::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                batch_count: BTreeMap::from([("batch".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
    ];

    for (first_accounting, incoming_accounting) in cases {
        let first = TransitionDelta {
            accounting: first_accounting,
            ..TransitionDelta::default()
        };
        let incoming = TransitionDelta {
            accounting: incoming_accounting,
            ..TransitionDelta::default()
        };
        let rich = first.clone();
        let mut storage = SegmentedBoundaryJournal::default();
        storage.begin(1);
        let mut journal = BoundaryJournal::segmented(&mut storage);
        append_proof_segment(&mut journal, &first);

        let compact_error = match journal.prepare_append(&incoming) {
            Ok(_) => panic!("compact accounting proof unexpectedly accepted overflow"),
            Err(error) => error.to_string(),
        };
        let canonical_error = rich
            .preflight_known_sequential_merge(&incoming)
            .expect_err("canonical accounting merge must reject overflow")
            .to_string();
        assert_eq!(compact_error, canonical_error);
    }
}

#[test]
fn compact_accounting_proof_spills_arbitrary_key_cardinality_exactly() {
    let first = TransitionDelta {
        accounting: AccountingDelta {
            stage_count: (0..12).map(|index| (format!("stage-{index}"), 1)).collect(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let second = TransitionDelta {
        accounting: AccountingDelta {
            stage_count: (0..12).map(|index| (format!("stage-{index}"), 2)).collect(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let mut rich = first.clone();
    let mut storage = SegmentedBoundaryJournal::default();
    storage.begin(1);
    let mut journal = BoundaryJournal::segmented(&mut storage);
    append_proof_segment(&mut journal, &first);
    assert_eq!(
        journal
            .prepare_append(&second)
            .map(|_| ())
            .map_err(|error| error.to_string()),
        rich.preflight_known_sequential_merge(&second)
            .map_err(|error| error.to_string())
    );
    append_proof_segment(&mut journal, &second);
    rich.merge_preflighted(second);

    let overflow = TransitionDelta {
        accounting: AccountingDelta {
            stage_count: BTreeMap::from([("stage-11".to_string(), u64::MAX)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    assert_eq!(
        journal
            .prepare_append(&overflow)
            .map(|_| ())
            .map_err(|error| error.to_string()),
        rich.preflight_known_sequential_merge(&overflow)
            .map_err(|error| error.to_string())
    );
    assert!(journal.prepare_append(&overflow).is_err());
}

fn append_proof_segment(journal: &mut BoundaryJournal<'_>, delta: &TransitionDelta) {
    let token = journal.prepare_append(delta).unwrap();
    journal.append_owned(delta.clone(), token);
}

#[test]
#[ignore = "release-only B5 reusable proof-column allocation gate"]
fn compact_accounting_proof_reuses_common_key_storage_without_allocating() {
    let first = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(7).unwrap(),
            stage_service: BTreeMap::from([("stage".to_string(), 1)]),
            stage_wait: BTreeMap::from([("stage".to_string(), 2)]),
            resource_busy: BTreeMap::from([(ResourceId(1), 3)]),
            queue_area: BTreeMap::from([(ResourceId(1), 4)]),
            active_resource_wall: BTreeMap::from([(vec![ResourceId(1)], 5)]),
            base_busy_wall: BTreeMap::from([("base".to_string(), 6)]),
            stage_count: BTreeMap::from([("stage".to_string(), 7)]),
            batch_count: BTreeMap::from([("batch".to_string(), 8)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let second = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(11).unwrap(),
            stage_service: BTreeMap::from([("stage".to_string(), 2)]),
            stage_wait: BTreeMap::from([("stage".to_string(), 3)]),
            resource_busy: BTreeMap::from([(ResourceId(1), 4)]),
            queue_area: BTreeMap::from([(ResourceId(1), 5)]),
            active_resource_wall: BTreeMap::from([(vec![ResourceId(1)], 6)]),
            base_busy_wall: BTreeMap::from([("base".to_string(), 7)]),
            stage_count: BTreeMap::from([("stage".to_string(), 8)]),
            batch_count: BTreeMap::from([("batch".to_string(), 9)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let mut journal = SegmentedBoundaryJournal::default();

    journal.begin(1);
    journal.append_proof_delta_for_test(&first).unwrap();
    journal.append_proof_delta_for_test(&second).unwrap();
    journal.begin(1);

    let allocation_before = crate::test_allocator::snapshot();
    for _ in 0..128 {
        journal.begin(1);
        journal.append_proof_delta_for_test(&first).unwrap();
        journal.append_proof_delta_for_test(&second).unwrap();
    }
    let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);
    assert_eq!(
        allocation.allocation_calls, 0,
        "warmed common-shape B5 proof columns must retain and reuse key storage: {allocation:?}"
    );
}
