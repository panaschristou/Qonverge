use super::*;

#[test]
fn canonical_commit_funnel_preserves_simultaneous_public_lane_swaps() {
    let device = ResourceId(9);
    let first_key = OwnershipKey::new(JobId(7), device);
    let second_key = OwnershipKey::new(JobId(8), device);
    let record =
        |key: OwnershipKey, owner_instance: InstanceId, public_lane: LaneId| OwnershipRecord {
            key,
            owner_instance,
            acquire_template: TemplateId(4),
            service_templates: vec![TemplateId(5)],
            release_template: TemplateId(6),
            template: OwnershipTemplate::DqcMultiprogrammed { device, qubits: 1 },
            allocations: Vec::new(),
            public_lane,
            service_queues: BTreeMap::new(),
        };
    let first = record(first_key.clone(), InstanceId(1), LaneId(0));
    let second = record(second_key.clone(), InstanceId(2), LaneId(1));
    let mut first_after = first.clone();
    first_after.public_lane = LaneId(1);
    let mut second_after = second.clone();
    second_after.public_lane = LaneId(0);
    let mut state = SchedulerState::default();
    state.ownerships.0.insert(first_key.clone(), first.clone());
    state
        .ownerships
        .0
        .insert(second_key.clone(), second.clone());
    state.rebuild_executable_indexes_for_setup();
    let delta = TransitionDelta {
        ownerships: vec![
            OwnershipEdit {
                key: first_key,
                before: Some(first),
                after: Some(first_after),
            },
            OwnershipEdit {
                key: second_key,
                before: Some(second),
                after: Some(second_after),
            },
        ],
        ..TransitionDelta::default()
    };

    state.commit_delta(&delta, true, false);
    state.validate_executable_indexes().unwrap();
    state.commit_delta(&delta, false, false);
    state.validate_executable_indexes().unwrap();
}

#[test]
fn executable_index_validation_rejects_each_corrupted_index() {
    let mut state = SchedulerState::default();
    insert_queued_for_setup(&mut state, queued_instance(InstanceId(1)));
    state.validate_executable_indexes().unwrap();

    state.instance_frontiers = Default::default();
    assert!(state.validate_executable_indexes().is_err());
    state.rebuild_executable_indexes_for_setup();

    state
        .ready_resources
        .by_resource
        .entry(ResourceId(99))
        .or_default()
        .insert(InstanceId(1));
    assert!(state.validate_executable_indexes().is_err());
    state.rebuild_executable_indexes_for_setup();

    state
        .ownership_lookup
        .public_lanes_by_device
        .entry(ResourceId(99))
        .or_default()
        .insert(LaneId(0));
    assert!(state.validate_executable_indexes().is_err());
}

#[test]
fn instance_frontier_validation_rejects_a_missing_entry() {
    let mut state = SchedulerState::default();
    insert_queued_for_setup(&mut state, queued_instance(InstanceId(1)));
    state.validate_executable_indexes().unwrap();

    state.instance_frontiers.live_by_job.remove(&JobId(7));

    let error = state.validate_executable_indexes().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("instance frontier index diverges from canonical instances"),
        "{error}"
    );
}

#[test]
fn instance_frontier_validation_rejects_an_extra_entry() {
    let mut state = SchedulerState::default();
    insert_queued_for_setup(&mut state, queued_instance(InstanceId(1)));
    state.validate_executable_indexes().unwrap();

    state
        .instance_frontiers
        .live_by_job
        .entry(JobId(7))
        .or_default()
        .insert(InstanceId(99));

    let error = state.validate_executable_indexes().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("instance frontier index diverges from canonical instances"),
        "{error}"
    );
}

#[test]
fn instance_frontier_validation_rejects_a_wrong_job_entry() {
    let mut state = SchedulerState::default();
    insert_queued_for_setup(&mut state, queued_instance(InstanceId(1)));
    state.validate_executable_indexes().unwrap();

    let instances = state
        .instance_frontiers
        .live_by_job
        .remove(&JobId(7))
        .unwrap();
    state
        .instance_frontiers
        .live_by_job
        .insert(JobId(8), instances);

    let error = state.validate_executable_indexes().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("instance frontier index diverges from canonical instances"),
        "{error}"
    );
}

#[test]
fn instance_frontier_validation_rejects_a_wrong_status_entry() {
    let mut state = SchedulerState::default();
    insert_queued_for_setup(&mut state, queued_instance(InstanceId(1)));
    state.validate_executable_indexes().unwrap();

    state
        .instance_frontiers
        .materialized_ready_by_job
        .entry(JobId(7))
        .or_default()
        .insert(InstanceId(1));

    let error = state.validate_executable_indexes().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("instance frontier index diverges from canonical instances"),
        "{error}"
    );
}

#[test]
fn running_signature_includes_the_selected_lock_endpoint() {
    let mut first = Allocation {
        id: AllocationId(1),
        resource: ResourceId(2),
        instance: InstanceId(3),
        capacity: CapacityVector::ZERO,
        lane: None,
        lock: Some(LockId(4)),
        affinity: None,
        started_at: Tick::ZERO,
    };
    let mut first_signature = Vec::new();
    RunningEntry::new(first.instance, vec![first.clone()]).append_signature(&mut first_signature);

    first.lock = Some(LockId(5));
    let mut second_signature = Vec::new();
    RunningEntry::new(first.instance, vec![first]).append_signature(&mut second_signature);

    assert_ne!(first_signature, second_signature);
}

#[test]
fn rejected_delta_leaves_the_state_unchanged() {
    let mut state = SchedulerState::default();
    state
        .instances
        .0
        .insert(InstanceId(1), instance(InstanceId(1)));
    let before = state.normalized_signature();
    let delta = TransitionDelta {
        instances: vec![InstanceEdit {
            instance: InstanceId(1),
            before: None,
            after: Some(instance(InstanceId(1))),
        }],
        ..TransitionDelta::default()
    };

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn late_invalid_store_edit_does_not_commit_a_valid_resource_operation() {
    let mut state = SchedulerState::default();
    let instance = instance(InstanceId(1));
    state.instances.0.insert(instance.id, instance.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            instance.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let delta = TransitionDelta {
        resource_operations: vec![operation],
        ready: vec![ReadyEdit {
            instance: instance.id,
            before: Some(ReadyEntry::new(instance.id, Tick::ZERO, SequenceId(0))),
            after: None,
        }],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn resource_only_admission_is_rejected_before_projecting_invalid_ownership() {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let delta = TransitionDelta {
        resource_operations: vec![operation],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn projected_running_bundle_must_match_the_resource_journal() {
    let mut state = SchedulerState::default();
    let runtime = instance(InstanceId(1));
    insert_queued_for_setup(&mut state, runtime.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            runtime.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let mut wrong_allocations = operation.allocations().to_vec();
    wrong_allocations[0].id = AllocationId(999);
    let mut running = runtime.clone();
    running.status = InstanceStatus::Running;
    let delta = TransitionDelta {
        resource_operations: vec![operation],
        started: vec![StartedAllocation {
            instance: runtime.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: Some(runtime.clone()),
            after: Some(running),
        }],
        running: vec![RunningEdit {
            instance: runtime.id,
            before: None,
            after: Some(RunningEntry::new(runtime.id, wrong_allocations)),
        }],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn same_id_allocation_metadata_must_match_the_resource_journal_everywhere() {
    let mut state = SchedulerState::default();
    let runtime = queued_instance(InstanceId(1));
    insert_queued_for_setup(&mut state, runtime.clone());
    state.resources.insert_replicated(ResourceId(1), 1).unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            runtime.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let mut wrong_allocations = operation.allocations().to_vec();
    wrong_allocations[0].started_at = Tick::new(1).unwrap();
    let mut running = runtime.clone();
    running.status = InstanceStatus::Running;
    let malformed = TransitionDelta {
        resource_operations: vec![operation.clone()],
        started: vec![StartedAllocation {
            instance: runtime.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: Some(runtime.clone()),
            after: Some(running),
        }],
        running: vec![RunningEdit {
            instance: runtime.id,
            before: None,
            after: Some(RunningEntry::new(runtime.id, wrong_allocations)),
        }],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&malformed).is_err());
    assert_eq!(state.normalized_signature(), before);

    let valid = start_delta(&runtime, operation);
    state.apply_delta(&valid).unwrap();
    state.running.0.get_mut(&runtime.id).unwrap().allocations[0].started_at = Tick::new(1).unwrap();
    assert!(state.assert_invariants("metadata-divergence").is_err());
}

#[test]
fn late_invalid_revert_endpoint_does_not_partially_revert_applied_delta() {
    let mut state = SchedulerState::default();
    let instance = queued_instance(InstanceId(1));
    insert_queued_for_setup(&mut state, instance.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            instance.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let mut projected_resources = state.resources.clone();
    projected_resources
        .apply_bundle_operation(&operation)
        .unwrap();
    let advanced_to = Tick::new(1).unwrap();
    let advance = projected_resources.plan_advance_to(advanced_to).unwrap();
    let mut delta = start_delta(&instance, operation);
    delta.boundary = BoundaryReason::PolicyDecision;
    delta.time = Some(ValueChange::new(Tick::ZERO, advanced_to));
    delta.resource_operations.push(advance);
    state.apply_delta(&delta).unwrap();
    let applied = state.normalized_signature();
    let mut invalid = delta;
    invalid.time = Some(ValueChange::new(Tick::ZERO, Tick::new(2).unwrap()));

    assert!(state.revert_delta(&invalid).is_err());
    assert_eq!(state.normalized_signature(), applied);
    assert_eq!(state.resources.allocation_count(), 1);
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Running
    );
}

#[test]
fn two_resource_allocation_bundle_applies_and_reverts_exactly() {
    let mut state = SchedulerState::default();
    let instance = queued_instance(InstanceId(1));
    insert_queued_for_setup(&mut state, instance.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_capacity(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let before = state.normalized_signature();
    let operation = state
        .resources
        .plan_admit_atomic(
            instance.id,
            &[
                ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0)),
            ],
            state.now,
        )
        .unwrap();
    let allocations = operation.allocations().to_vec();
    let delta = start_delta(&instance, operation);

    state.apply_delta(&delta).unwrap();
    assert_eq!(allocations.len(), 2);
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 1);
    assert_eq!(state.resources.resource_revision(ResourceId(2)).unwrap(), 1);
    assert_eq!(
        state.instances.0[&instance.id].status,
        InstanceStatus::Running
    );
    assert_eq!(state.resources.allocation_count(), 2);
    assert_eq!(state.running_allocation_count(), 2);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.resources.resource_revision(ResourceId(1)).unwrap(), 0);
    assert_eq!(state.resources.resource_revision(ResourceId(2)).unwrap(), 0);
    assert_eq!(state.running_allocation_count(), 0);
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn completed_allocation_bundle_preserves_every_allocation_and_reverts_exactly() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    let mut running = instance(InstanceId(1));
    running.status = InstanceStatus::Running;
    state.instances.0.insert(running.id, running.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_capacity(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let allocations = state
        .resources
        .admit_atomic(
            running.id,
            &[
                ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0)),
            ],
            state.now,
        )
        .unwrap();
    state.insert_running_for_setup(RunningEntry::new(running.id, allocations.clone()));
    state.rebuild_executable_indexes_for_setup();
    let before = state.normalized_signature();
    let operation = state
        .resources
        .plan_complete_atomic(running.id, &allocations, state.now)
        .unwrap();
    let delta = completion_delta(&running, allocations.clone(), operation);

    state.apply_delta(&delta).unwrap();
    assert_eq!(
        delta.completed_allocations(&delta.completed[0]),
        Some(allocations.as_slice())
    );
    assert_eq!(state.resources.allocation_count(), 0);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn allocation_bundle_membership_mismatch_is_rejected_transactionally() {
    let mut state = SchedulerState::default();
    let instance = instance(InstanceId(1));
    state.instances.0.insert(instance.id, instance.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_capacity(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            instance.id,
            &[
                ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0)),
            ],
            state.now,
        )
        .unwrap();
    let delta = TransitionDelta {
        started: vec![StartedAllocation {
            instance: instance.id,
            operation_index: 1,
        }],
        resource_operations: vec![operation],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn unrelated_allocation_in_bundle_is_rejected_transactionally() {
    let mut state = SchedulerState::default();
    let instance = instance(InstanceId(1));
    state.instances.0.insert(instance.id, instance.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            instance.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let delta = TransitionDelta {
        started: vec![StartedAllocation {
            instance: InstanceId(999),
            operation_index: 0,
        }],
        resource_operations: vec![operation],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn report_operation_must_match_the_canonical_resource_operation() {
    let mut state = SchedulerState::default();
    let first = queued_instance(InstanceId(1));
    let second = instance(InstanceId(2));
    insert_queued_for_setup(&mut state, first.clone());
    state.instances.0.insert(second.id, second.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let demand = ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0));
    let second_operation = state
        .resources
        .plan_admit_atomic(second.id, std::slice::from_ref(&demand), state.now)
        .unwrap();
    let allocations = second_operation.allocations().to_vec();
    let mut running = first.clone();
    running.status = InstanceStatus::Running;
    let delta = TransitionDelta {
        resource_operations: vec![second_operation],
        started: vec![StartedAllocation {
            instance: first.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: first.id,
            before: Some(first),
            after: Some(running),
        }],
        running: vec![RunningEdit {
            instance: InstanceId(1),
            before: None,
            after: Some(RunningEntry::new(InstanceId(1), allocations)),
        }],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn stale_touched_resource_operation_is_rejected_transactionally() {
    let mut state = SchedulerState::default();
    let first = queued_instance(InstanceId(1));
    let second = instance(InstanceId(2));
    insert_queued_for_setup(&mut state, first.clone());
    state.instances.0.insert(second.id, second.clone());
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let operation = state
        .resources
        .plan_admit_atomic(
            first.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    state
        .resources
        .admit_atomic(
            second.id,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            state.now,
        )
        .unwrap();
    let delta = start_delta(&first, operation);
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}
