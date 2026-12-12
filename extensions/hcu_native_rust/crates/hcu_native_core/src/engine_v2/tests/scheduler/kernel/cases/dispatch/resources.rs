use super::*;

#[test]
fn backfill_policies_skip_inadmissible_cpu_head() {
    for kind in [
        PolicyKind::OperationFifoV1,
        PolicyKind::MaxPressure,
        PolicyKind::Gmp,
    ] {
        let mut state = fixtures::blocked_head_queue(kind);
        let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

        assert_eq!(delta.started.len(), 1, "{kind:?}");
        assert_eq!(delta.started[0].instance, InstanceId(2), "{kind:?}");
        assert_eq!(state.ready_len(ResourceId(1)), 1, "{kind:?}");
    }
}

#[test]
fn prepared_backfill_rejects_when_the_blocked_higher_ranked_candidate_becomes_feasible() {
    let blocked_resource = ResourceId(1);
    let selected_resource = ResourceId(2);
    let blocked_demand = ResourceDemand::new(blocked_resource, CapacityVector::new(1, 0, 0, 0, 0));
    let selected_demand =
        ResourceDemand::new(selected_resource, CapacityVector::new(1, 0, 0, 0, 0));
    let mut state = SchedulerState {
        policy: fixtures::policy(PolicyKind::MaxPressure),
        ..SchedulerState::default()
    };
    state
        .resources
        .insert_capacity(blocked_resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_capacity(selected_resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    fixtures::operation(
        &mut state,
        1,
        vec![blocked_demand.clone()],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::operation(
        &mut state,
        2,
        vec![selected_demand],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::occupy(&mut state, 99, 99, 1, &[blocked_demand]);
    fixtures::queue(&mut state, 1, 1, 1, 0);
    fixtures::queue(&mut state, 2, 2, 2, 1);
    state.assert_invariants("prepared-backfill-before").unwrap();

    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    fixtures::release_for_setup(&mut state, InstanceId(99));
    state
        .assert_invariants("prepared-backfill-released")
        .unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error =
        Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("prepared admission scheduler choice frontier is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    state
        .assert_invariants("prepared-backfill-rejected")
        .unwrap();
}

#[test]
fn independent_partitions_fill_in_one_fixed_point() {
    let mut state = fixtures::independent_partition_queue();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(delta.started.len(), 2);
    assert_eq!(state.running_count(), 2);
    assert_eq!(state.resources.allocation_count(), 2);
}

#[test]
fn compatible_divisible_capacity_fills_in_one_fixed_point() {
    let mut state = fixtures::divisible_capacity_queue();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(delta.started.len(), 2);
    assert_eq!(state.running_count(), 2);
    assert_eq!(
        state.resources.used(ResourceId(1)).unwrap(),
        CapacityVector::new(2, 0, 0, 0, 0)
    );
}

#[test]
fn rate_shared_completions_follow_resource_boundaries_not_template_duration() {
    let mut state = fixtures::rate_shared_queue(10);
    let admission = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let admitted = state.normalized_signature();

    assert_eq!(admission.started.len(), 2);
    assert!(admission.scheduled.is_empty());
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(20).unwrap()
    );
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 2);

    let completion = Kernel::step(&mut state).unwrap();
    let completed = state.normalized_signature();
    assert_eq!(state.now, Tick::new(20).unwrap());
    assert_eq!(completion.completed.len(), 2);
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 5);

    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), admitted);
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 2);
    state.apply_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), completed);
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 5);
}

#[test]
fn internally_timed_zero_work_completes_at_the_dispatch_tick() {
    let mut state = fixtures::rate_shared_queue(0);
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(delta.started.len(), 2);
    assert_eq!(delta.completed.len(), 2);
    assert_eq!(state.now, Tick::ZERO);
    assert_eq!(state.running_count(), 0);
    assert!(state.events.is_empty());
    assert!(state
        .instances
        .0
        .values()
        .all(|instance| instance.status == InstanceStatus::Completed));
}

#[test]
fn multi_service_bundle_waits_for_every_driver_before_atomic_release() {
    let mut state = fixtures::multi_service_bundle(10, 20);
    let admission = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(admission.started.len(), 1);
    assert_eq!(
        admission
            .started_allocations(&admission.started[0])
            .unwrap()
            .len(),
        3
    );
    assert!(admission.scheduled.is_empty());
    assert_eq!(state.running_allocation_count(), 3);
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(10).unwrap()
    );

    let first_boundary = Kernel::step(&mut state).unwrap();
    assert!(first_boundary.completed.is_empty());
    assert_eq!(state.now, Tick::new(10).unwrap());
    assert_eq!(state.running_count(), 1);
    assert_eq!(state.running_allocation_count(), 3);
    assert_eq!(state.resources.allocation_count(), 3);
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(20).unwrap()
    );

    let final_boundary = Kernel::step(&mut state).unwrap();
    assert_eq!(final_boundary.completed.len(), 1);
    assert_eq!(state.now, Tick::new(20).unwrap());
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.running_allocation_count(), 0);
    assert_eq!(state.resources.allocation_count(), 0);
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Completed
    );
}

#[test]
fn preemptive_service_requeues_and_resumes_exactly_through_global_policy() {
    let resource = ResourceId(1);
    let low = InstanceId(1);
    let high = InstanceId(2);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();

    for (template, work, priority) in [(1, 100, 1), (2, 10, 10)] {
        let identity = LogicalOpId::new(JobId(0), TemplateId(template), 0, 0, 0, 0);
        fixtures::operation(
            &mut state,
            template,
            vec![
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                    ServiceDemand::new(identity, WorkAmount::new(work)).with_priority(priority),
                ),
            ],
            i128::try_from(work).unwrap(),
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
    }

    fixtures::queue(&mut state, low.0, 1, 1, 0);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let low_allocation = state.running.0[&low].allocations[0].id;
    state.advance_to(Tick::new(25).unwrap()).unwrap();
    assert_eq!(
        state.resources.remaining_exact(low_allocation).unwrap(),
        (75, 1)
    );

    fixtures::queue(&mut state, high.0, 2, 2, 1);
    let before_preemption = state.normalized_signature();
    let preemption = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let after_preemption = state.normalized_signature();
    let high_allocation = state.running.0[&high].allocations[0].id;

    assert_eq!(state.instances.0[&low].status, InstanceStatus::Running);
    assert_eq!(
        state.resources.service_status(low_allocation).unwrap(),
        ServiceStatus::Paused
    );
    assert_eq!(
        state.resources.remaining_exact(low_allocation).unwrap(),
        (75, 1)
    );
    assert_eq!(
        state.resources.service_status(high_allocation).unwrap(),
        ServiceStatus::Running
    );
    assert_eq!(state.ready.0[&low].enqueued_at, Tick::new(25).unwrap());
    assert_eq!(state.ready.0[&low].queue_sequence, SequenceId(2));
    assert_eq!(state.running.0[&low].allocations[0].id, low_allocation);
    state
        .assert_invariants("preempted-policy-frontier")
        .unwrap();

    state.revert_delta(&preemption).unwrap();
    assert_eq!(state.normalized_signature(), before_preemption);
    state.apply_delta(&preemption).unwrap();
    assert_eq!(state.normalized_signature(), after_preemption);

    let before_resume = state.normalized_signature();
    let resumed = Kernel::step(&mut state).unwrap();
    let after_resume = state.normalized_signature();
    assert_eq!(state.now, Tick::new(35).unwrap());
    assert_eq!(state.instances.0[&high].status, InstanceStatus::Completed);
    assert_eq!(
        state.resources.service_status(low_allocation).unwrap(),
        ServiceStatus::Running
    );
    assert!(!state.ready.0.contains_key(&low));
    assert_eq!(state.running.0[&low].allocations[0].id, low_allocation);
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(110).unwrap()
    );
    state.assert_invariants("resumed-policy-frontier").unwrap();

    state.revert_delta(&resumed).unwrap();
    assert_eq!(state.normalized_signature(), before_resume);
    state.apply_delta(&resumed).unwrap();
    assert_eq!(state.normalized_signature(), after_resume);

    let before_completion = state.normalized_signature();
    let completed = Kernel::step(&mut state).unwrap();
    let after_completion = state.normalized_signature();
    assert_eq!(state.now, Tick::new(110).unwrap());
    assert_eq!(state.instances.0[&low].status, InstanceStatus::Completed);
    assert_eq!(state.accounting.stage_service_ticks("kernel-op"), 110);
    assert_eq!(state.accounting.resource_busy_capacity_ticks(resource), 110);
    let low_traces = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.instance == low)
        .collect::<Vec<_>>();
    let [low_trace] = low_traces.as_slice() else {
        panic!("low-priority completion must emit one exact trace record");
    };
    assert_eq!(low_trace.instance, low);
    assert_eq!(low_trace.started_at, Tick::ZERO);
    assert_eq!(low_trace.completed_at, Tick::new(110).unwrap());
    assert_eq!(low_trace.service_ticks().unwrap(), 100);
    state
        .assert_invariants("completed-preemptive-cycle")
        .unwrap();

    state.revert_delta(&completed).unwrap();
    assert_eq!(state.normalized_signature(), before_completion);
    state.apply_delta(&completed).unwrap();
    assert_eq!(state.normalized_signature(), after_completion);
}

#[test]
fn multi_resource_preemption_and_resume_are_one_atomic_logical_transition() {
    let resources = [ResourceId(1), ResourceId(2)];
    let low = InstanceId(1);
    let high = InstanceId(2);
    let mut state = SchedulerState::default();
    for resource in resources {
        state
            .resources
            .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
            .unwrap();
    }
    for (template, work, priority) in [(1, 100, 1), (2, 10, 10)] {
        let identity = LogicalOpId::new(JobId(0), TemplateId(template), 0, 0, 0, 0);
        let demands = resources
            .into_iter()
            .map(|resource| {
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                    ServiceDemand::new(identity.clone(), WorkAmount::new(work))
                        .with_priority(priority),
                )
            })
            .collect();
        fixtures::operation(
            &mut state,
            template,
            demands,
            i128::try_from(work).unwrap(),
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
    }

    fixtures::queue(&mut state, low.0, 1, 1, 0);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let low_allocations = state.running.0[&low]
        .allocations
        .iter()
        .map(|allocation| allocation.id)
        .collect::<Vec<_>>();
    state.advance_to(Tick::new(25).unwrap()).unwrap();
    fixtures::queue(&mut state, high.0, 2, 2, 1);

    let preempted = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert!(preempted.resource_operations.iter().any(|operation| {
        operation.outcome().preempted.len() == 2 && operation.outcome().started.len() == 2
    }));
    assert_eq!(state.running.0[&low].allocations.len(), 2);
    assert!(low_allocations.iter().all(|allocation| {
        state.resources.service_status(*allocation).unwrap() == ServiceStatus::Paused
    }));
    assert!(state.ready.0.contains_key(&low));
    state
        .assert_invariants("atomic-multi-resource-preemption")
        .unwrap();

    let resumed = Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, Tick::new(35).unwrap());
    assert!(resumed
        .resource_operations
        .iter()
        .any(|operation| operation.outcome().resumed.len() == 2));
    assert!(low_allocations.iter().all(|allocation| {
        state.resources.service_status(*allocation).unwrap() == ServiceStatus::Running
    }));
    assert!(!state.ready.0.contains_key(&low));
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(110).unwrap()
    );
    state
        .assert_invariants("atomic-multi-resource-resume")
        .unwrap();
}

#[test]
fn partial_bundle_preemption_is_rejected_without_pausing_the_victim() {
    let resources = [ResourceId(1), ResourceId(2)];
    let low = InstanceId(1);
    let high = InstanceId(2);
    let mut state = SchedulerState::default();
    for resource in resources {
        state
            .resources
            .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
            .unwrap();
    }
    let low_identity = LogicalOpId::new(JobId(0), TemplateId(1), 0, 0, 0, 0);
    fixtures::operation(
        &mut state,
        1,
        resources
            .into_iter()
            .map(|resource| {
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                    ServiceDemand::new(low_identity.clone(), WorkAmount::new(100)).with_priority(1),
                )
            })
            .collect(),
        100,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    let high_identity = LogicalOpId::new(JobId(0), TemplateId(2), 0, 0, 0, 0);
    fixtures::operation(
        &mut state,
        2,
        vec![
            ResourceDemand::new(resources[0], CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                ServiceDemand::new(high_identity, WorkAmount::new(10)).with_priority(10),
            ),
        ],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );

    fixtures::queue(&mut state, low.0, 1, 1, 0);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    state.advance_to(Tick::new(25).unwrap()).unwrap();
    fixtures::queue(&mut state, high.0, 2, 2, 1);
    let before = state.normalized_signature();
    let rejected = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(rejected, TransitionDelta::default());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.instances.0[&high].status, InstanceStatus::Queued);
    assert!(!state.ready.0.contains_key(&low));
    assert!(state.running.0[&low].allocations.iter().all(|allocation| {
        state.resources.service_status(allocation.id).unwrap() == ServiceStatus::Running
    }));
    state
        .assert_invariants("partial-preemption-rejected")
        .unwrap();
}

pub(super) fn preemptive_lifecycle_delta() -> (SchedulerState, TransitionDelta) {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();

    for (template, work, priority) in [(1, 100, 1), (2, 10, 10)] {
        let identity = LogicalOpId::new(JobId(0), TemplateId(template), 0, 0, 0, 0);
        fixtures::operation(
            &mut state,
            template,
            vec![
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                    ServiceDemand::new(identity, WorkAmount::new(work)).with_priority(priority),
                ),
            ],
            i128::try_from(work).unwrap(),
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
    }

    fixtures::queue(&mut state, 1, 1, 1, 0);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    state.advance_to(Tick::new(25).unwrap()).unwrap();
    fixtures::queue(&mut state, 2, 2, 2, 1);
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    (state, delta)
}

pub(super) fn victim_running_edit(delta: &TransitionDelta, victim: InstanceId) -> usize {
    delta
        .running
        .iter()
        .position(|edit| {
            edit.instance == victim
                && edit.before.is_some()
                && edit.after.is_some()
                && edit.before.as_ref().unwrap().active_since
                    != edit.after.as_ref().unwrap().active_since
        })
        .expect("lifecycle delta must edit the victim's active-time journal")
}

#[test]
fn preemption_apply_rejects_missing_or_forged_active_time_journal_exactly() {
    let low = InstanceId(1);
    let (mut state, valid) = preemptive_lifecycle_delta();
    state.revert_delta(&valid).unwrap();

    let edit_index = victim_running_edit(&valid, low);
    let mut missing = valid.clone();
    missing.running.remove(edit_index);

    let mut stale_active_origin = valid.clone();
    let stale = stale_active_origin.running[edit_index]
        .before
        .as_ref()
        .unwrap()
        .active_since;
    stale_active_origin.running[edit_index]
        .after
        .as_mut()
        .unwrap()
        .active_since = stale;

    let mut wrong_elapsed = valid.clone();
    wrong_elapsed.running[edit_index]
        .after
        .as_mut()
        .unwrap()
        .active_service_ticks = DurationTick::new(24).unwrap();

    for malformed in [missing, stale_active_origin, wrong_elapsed] {
        let before = state.normalized_signature();
        assert!(state.apply_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }
}

#[test]
fn preemption_revert_rejects_missing_active_time_journal_exactly() {
    let low = InstanceId(1);
    let (state, valid) = preemptive_lifecycle_delta();
    let mut missing = valid.clone();
    missing.running.remove(victim_running_edit(&valid, low));

    assert_revert_rejected_exactly(state, &missing);
}

#[test]
fn resume_apply_rejects_missing_or_forged_active_time_journal_exactly() {
    let low = InstanceId(1);
    let (mut state, _) = preemptive_lifecycle_delta();
    let valid = Kernel::step(&mut state).unwrap();
    state.revert_delta(&valid).unwrap();

    let edit_index = victim_running_edit(&valid, low);
    let mut missing = valid.clone();
    missing.running.remove(edit_index);

    let mut missing_active_origin = valid.clone();
    missing_active_origin.running[edit_index]
        .after
        .as_mut()
        .unwrap()
        .active_since = None;

    let mut wrong_accumulator = valid.clone();
    wrong_accumulator.running[edit_index]
        .after
        .as_mut()
        .unwrap()
        .active_service_ticks = DurationTick::new(24).unwrap();

    for malformed in [missing, missing_active_origin, wrong_accumulator] {
        let before = state.normalized_signature();
        assert!(state.apply_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }
}

#[test]
fn resume_revert_rejects_missing_active_time_journal_exactly() {
    let low = InstanceId(1);
    let (mut state, _) = preemptive_lifecycle_delta();
    let valid = Kernel::step(&mut state).unwrap();
    let mut missing = valid.clone();
    missing.running.remove(victim_running_edit(&valid, low));

    assert_revert_rejected_exactly(state, &missing);
}
