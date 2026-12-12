use super::*;

#[test]
fn zero_work_service_in_multi_service_bundle_does_not_release_early() {
    let mut state = fixtures::multi_service_bundle(0, 10);
    let admission = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(admission.started.len(), 1);
    assert!(admission.completed.is_empty());
    assert_eq!(state.now, Tick::ZERO);
    assert_eq!(state.running_count(), 1);
    assert_eq!(state.running_allocation_count(), 3);
    assert_eq!(state.resources.allocation_count(), 3);
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(10).unwrap()
    );

    let completion = Kernel::step(&mut state).unwrap();
    assert_eq!(completion.completed.len(), 1);
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.running_allocation_count(), 0);
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn atomic_multi_resource_rejection_leaves_every_resource_unallocated() {
    let mut state = fixtures::atomic_rejection_queue();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert!(delta.started.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
    assert_eq!(
        state.resources.used(ResourceId(1)).unwrap(),
        CapacityVector::ZERO
    );
    assert_eq!(state.ready_len(ResourceId(1)), 1);
}

#[test]
fn zero_duration_completion_is_not_stranded_at_dispatch_tick() {
    let mut state = fixtures::zero_duration_queue();
    let before = state.normalized_signature();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let after = state.normalized_signature();

    assert_eq!(delta.started.len(), 1);
    assert_eq!(delta.completed.len(), 1);
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.ready_len(ResourceId(1)), 0);
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Completed
    );
    assert!(state.events.is_empty());

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
    assert!(state.events.is_empty());
}

#[test]
fn deterministic_lane_selection_uses_lowest_stable_lane() {
    let mut state = fixtures::four_lane_five_item_queue();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let lanes = delta
        .started
        .iter()
        .map(|started| {
            delta.started_allocations(started).unwrap()[0]
                .lane
                .unwrap()
                .0
        })
        .collect::<Vec<_>>();

    assert_eq!(lanes, vec![0, 1, 2, 3]);
}

#[test]
fn fixed_point_rebuilds_policy_context_after_each_admission() {
    let mut state = fixtures::context_rebuild_queue();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(delta.started.len(), 1);
    assert_eq!(state.ready_len(ResourceId(1)), 1);
    assert_eq!(state.running_count(), 1);
}

#[test]
fn fixed_point_preserves_no_overcommit_and_unique_membership_invariants() {
    let mut state = fixtures::four_lane_five_item_queue();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    state.assert_invariants("kernel-test").unwrap();
    assert_eq!(state.resources.allocation_count(), state.running_count());
    assert!(state
        .ready
        .0
        .keys()
        .all(|instance| !state.running.0.contains_key(instance)));
}

#[test]
fn step_rejects_time_regression_transactionally() {
    let mut state = fixtures::same_time_completion_and_arrival();
    state.now = Tick::new(6).unwrap();
    let before = state.normalized_signature();

    assert!(Kernel::step(&mut state).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn malformed_ready_membership_is_rejected_transactionally() {
    let mut state = fixtures::four_lane_five_item_queue();
    state.instances.0.remove(&InstanceId(1));
    let before = state.normalized_signature();

    assert!(Kernel::dispatch_to_fixed_point(&mut state).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn later_same_tick_event_failure_rolls_back_earlier_boundary_effects() {
    let mut state = fixtures::every_same_tick_phase();
    let at = Tick::new(5).unwrap();
    let valid = ScheduledEvent::new(at, SequenceId(3), EventPayload::Materialize(InstanceId(3)));
    assert!(state.events.remove_exact(&valid));
    state.events.push(ScheduledEvent::new(
        at,
        SequenceId(3),
        EventPayload::Materialize(InstanceId(999)),
    ));
    let before = state.normalized_signature();

    assert!(Kernel::step(&mut state).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn later_fixed_point_failure_rolls_back_earlier_admission() {
    let mut state = late_fixed_point_overflow_state();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let indexes_before = state.executable_indexes_for_test();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    reset_scheduler_preflight_footprint();
    assert!(Kernel::dispatch_to_fixed_point(&mut state).is_err());
    let footprint = scheduler_preflight_footprint();

    assert_eq!(footprint.event_store_visits, 0);
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.executable_indexes_for_test(), indexes_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}

#[test]
fn boundary_dispatch_failure_rolls_back_prior_boundary_and_admission_effects() {
    let mut state = late_fixed_point_overflow_state();
    let sequence = state.next_sequence;
    state.events.push(ScheduledEvent::new(
        state.now,
        sequence,
        EventPayload::AccountingCheckpoint,
    ));
    state.next_sequence = SequenceId(sequence.0.checked_add(1).unwrap());
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let indexes_before = state.executable_indexes_for_test();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    assert!(Kernel::step(&mut state).is_err());

    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.executable_indexes_for_test(), indexes_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}

fn late_fixed_point_overflow_state() -> SchedulerState {
    let mut state = fixtures::four_lane_five_item_queue();
    state.now = Tick::new(i128::MAX - 1).unwrap();
    let crate::engine_v2::NodeTemplate::Operation(mut fast) =
        state.program.template(TemplateId(1)).unwrap().clone()
    else {
        unreachable!()
    };
    fast.scheduling.duration = DurationTick::new(1).unwrap();
    let mut overflowing = fast.clone();
    overflowing.scheduling.duration = DurationTick::new(2).unwrap();
    state
        .program
        .replace(
            TemplateId(1),
            crate::engine_v2::NodeTemplate::Operation(fast),
        )
        .unwrap();
    state
        .program
        .insert(
            TemplateId(2),
            crate::engine_v2::NodeTemplate::Operation(overflowing),
        )
        .unwrap();
    state.instances.0.get_mut(&InstanceId(2)).unwrap().template = TemplateId(2);
    for offset in 0..1_024_u64 {
        let sequence = state.next_sequence;
        state.events.push(ScheduledEvent::new(
            Tick::MAX,
            sequence,
            EventPayload::Arrive(JobId(-2 - i64::try_from(offset).unwrap())),
        ));
        state.next_sequence = SequenceId(sequence.0.checked_add(1).unwrap());
    }
    state
}

#[test]
fn kernel_delta_apply_revert_restores_complete_normalized_signature() {
    let mut state = fixtures::same_time_completion_and_arrival();
    let before = state.normalized_signature();
    let delta = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn merged_arrival_and_dispatch_issue_one_explicit_contiguous_sequence_journal() {
    let mut state = fixtures::same_time_completion_and_arrival();
    let before = state.normalized_signature();
    let delta = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    assert_eq!(
        delta.sequence,
        Some(ValueChange::new(SequenceId(2), SequenceId(4)))
    );
    assert_eq!(delta.ready.len(), 2);
    assert_eq!(
        delta.ready[0].after.as_ref().unwrap().queue_sequence,
        SequenceId(2)
    );
    let completion = delta
        .scheduled
        .iter()
        .find(|event| event.payload == EventPayload::Complete(InstanceId(2)))
        .unwrap();
    assert_eq!(completion.key.sequence, SequenceId(3));
    assert_eq!(completion.key.at, Tick::new(10).unwrap());
    assert_eq!(state.next_sequence, SequenceId(4));

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn admission_delta_advances_each_resource_revision_once_and_rejects_double_use() {
    let mut state = fixtures::four_lane_five_item_queue();
    let before = state.normalized_signature();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let after = state.normalized_signature();

    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 4);
    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), after);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 0);
    assert_eq!(state.normalized_signature(), before);
    assert!(state.revert_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);

    state.apply_delta(&delta).unwrap();
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 4);
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn scheduler_signature_covers_ready_queue_and_policy_candidate_signals() {
    let state = fixtures::four_lane_five_item_queue();
    let baseline = state.normalized_signature();

    let mut queue_changed = fixtures::four_lane_five_item_queue();
    queue_changed
        .ready
        .0
        .get_mut(&InstanceId(1))
        .unwrap()
        .queue_sequence = SequenceId(99);
    assert_ne!(queue_changed.normalized_signature(), baseline);

    let mut signal_changed = fixtures::four_lane_five_item_queue();
    let operation = match signal_changed
        .program
        .template(TemplateId(1))
        .unwrap()
        .clone()
    {
        crate::engine_v2::NodeTemplate::Operation(mut operation) => {
            operation.scheduling.feeds_qa = true;
            operation
        }
        _ => unreachable!(),
    };
    signal_changed
        .program
        .replace(
            TemplateId(1),
            crate::engine_v2::NodeTemplate::Operation(operation),
        )
        .unwrap();
    assert_ne!(signal_changed.normalized_signature(), baseline);
}
