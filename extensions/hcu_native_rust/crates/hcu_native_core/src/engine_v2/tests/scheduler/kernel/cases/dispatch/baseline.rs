use super::*;

#[test]
fn completion_releases_capacity_before_same_time_arrival_dispatch() {
    let mut state = fixtures::same_time_completion_and_arrival();
    Kernel::step(&mut state).unwrap();

    assert_eq!(
        state
            .resources
            .owner(ResourceId(1), crate::engine_v2::LaneId(0)),
        Some(InstanceId(2))
    );
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Completed
    );
}

pub(super) fn many_job_arrival_state(job_count: u64) -> SchedulerState {
    assert!(job_count > 1);
    let mut state = SchedulerState::default();
    fixtures::operation(
        &mut state,
        1,
        vec![],
        5,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    let mut seed = TransitionDelta::default();
    for id in 1..=job_count {
        let job = JobId(i64::try_from(id).unwrap());
        state.program.set_root(job, TemplateId(1)).unwrap();
        let instance = RuntimeInstance {
            id: InstanceId(id),
            identity: LogicalOpId::new(job, TemplateId(1), 0, 0, 0, id),
            template: TemplateId(1),
            status: InstanceStatus::Ready,
            remaining_work: WorkAmount::new(1),
        };
        seed.instances.push(InstanceEdit {
            instance: instance.id,
            before: None,
            after: Some(instance),
        });
    }
    state.apply_delta(&seed).unwrap();
    let target = JobId(i64::try_from(job_count).unwrap());
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(target),
    ));
    state.next_sequence = SequenceId(1);
    state
}

#[test]
fn arrival_visits_only_the_target_job_frontier() {
    const JOB_COUNT: u64 = 1_025;
    let target = InstanceId(JOB_COUNT);
    let mut state = many_job_arrival_state(JOB_COUNT);

    reset_scheduler_lookup_footprint();
    let delta = Kernel::step(&mut state).unwrap();
    let lookup = scheduler_lookup_footprint();

    assert_eq!(lookup.complete_instance_scans, 0);
    assert_eq!(lookup.job_frontier_visits, 1);
    assert_eq!(delta.started.len(), 1);
    assert_eq!(delta.started[0].instance, target);
}

#[test]
fn production_scalar_dispatch_has_no_avoidable_store_scan_or_audit_sweep() {
    let mut state = fixtures::four_lane_five_item_queue();

    reset_scheduler_lookup_footprint();
    reset_scheduler_preflight_footprint();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let lookup = scheduler_lookup_footprint();
    let preflight = scheduler_preflight_footprint();

    assert_eq!(delta.started.len(), 4);
    assert!(lookup.policy_ready_visits > 0);
    assert_eq!(lookup.complete_ready_scans, 0);
    assert_eq!(lookup.complete_ownership_scans, 0);
    assert_eq!(preflight.full_invariant_entries, 0);
}

#[test]
fn production_boundary_commit_uses_bounded_kernel_authority_not_exhaustive_replay() {
    let mut state = fixtures::same_time_completion_and_arrival();
    for raw in 10_000..11_025 {
        state
            .resources
            .insert_capacity(ResourceId(raw), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    let before = state.normalized_signature();

    reset_scheduler_preflight_footprint();
    reset_catalog_hot_path_footprint();
    let delta = Kernel::step(&mut state).unwrap();
    let scheduler = scheduler_preflight_footprint();
    let catalog = catalog_hot_path_footprint();
    let after = state.normalized_signature();

    assert_eq!(catalog.full_catalog_scans, 0);
    assert_eq!(catalog.arbiter_clones, 0);
    assert_eq!(scheduler.full_invariant_entries, 0);
    assert_eq!(scheduler.projected_invariant_entries, 0);
    assert_eq!(scheduler.sequence_domain_entries, 0);
    assert_eq!(scheduler.event_store_visits, 0);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn boundary_advance_ignores_idle_clock_capable_resources() {
    const IDLE_RESOURCE_COUNT: u32 = 1_024;
    let target = Tick::new(7).unwrap();
    let mut state = SchedulerState::default();
    for offset in 0..IDLE_RESOURCE_COUNT {
        let endpoint = 20_000 + offset * 2;
        state
            .resources
            .insert_route(
                ResourceId(10_000 + offset),
                1,
                vec![RouteLink::new(
                    RouteLinkId(offset + 1),
                    RouteEndpointId(endpoint),
                    RouteEndpointId(endpoint + 1),
                    CapacityVector::new(1, 0, 0, 0, 0),
                )],
            )
            .unwrap();
    }
    state.events.push(ScheduledEvent::new(
        target,
        SequenceId(0),
        EventPayload::AccountingCheckpoint,
    ));
    state.next_sequence = SequenceId(1);
    let before = state.normalized_signature();

    reset_catalog_hot_path_footprint();
    let delta = Kernel::step(&mut state).unwrap();
    let footprint = catalog_hot_path_footprint();
    let after = state.normalized_signature();

    assert_eq!(state.now, target);
    assert_eq!(footprint.full_catalog_scans, 0);
    assert_eq!(footprint.resource_entry_visits, 0);
    assert_eq!(delta.resource_operations.len(), 1);
    assert_eq!(
        delta
            .resource_operations
            .iter()
            .map(|operation| operation.touched_resource_count())
            .sum::<usize>(),
        0
    );
    assert_eq!(
        delta
            .resource_operations
            .iter()
            .map(|operation| operation.journal_units())
            .sum::<usize>(),
        0
    );

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn shared_batch_timeout_is_scheduled_once_from_direct_operation_authority() {
    let mut state = fixtures::timeout_batch_case();

    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let timeouts = delta
        .scheduled
        .iter()
        .filter_map(|event| match event.payload {
            EventPayload::BatchTimeout(timeout) => Some(timeout),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(delta.started.len(), 2);
    assert_eq!(timeouts.len(), 1);
    assert_eq!(
        state.events.batch_timeouts(ResourceId(20)),
        Some(&std::collections::BTreeSet::from([timeouts[0]]))
    );
}

#[test]
fn production_batch_admission_uses_bounded_timeout_authority() {
    let mut state = fixtures::timeout_batch_case();
    for raw in 10_000..11_025 {
        state
            .resources
            .insert_capacity(ResourceId(raw), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
        let event = ScheduledEvent::new(
            Tick::new(i128::from(raw) + 100_000).unwrap(),
            state.next_sequence,
            EventPayload::AccountingCheckpoint,
        );
        state.next_sequence = SequenceId(state.next_sequence.0 + 1);
        state.events.push(event);
    }
    let before = state.normalized_signature();

    reset_scheduler_preflight_footprint();
    reset_catalog_hot_path_footprint();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let scheduler = scheduler_preflight_footprint();
    let catalog = catalog_hot_path_footprint();
    let after = state.normalized_signature();

    assert_eq!(delta.started.len(), 2);
    assert_eq!(scheduler.event_store_visits, 0);
    assert_eq!(catalog.full_catalog_scans, 0);
    assert_eq!(catalog.arbiter_clones, 0);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn production_batch_formation_uses_bounded_exact_authority() {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    for raw in 10_000..11_025 {
        state
            .resources
            .insert_capacity(ResourceId(raw), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
        let event = ScheduledEvent::new(
            Tick::new(i128::from(raw) + 100_000).unwrap(),
            state.next_sequence,
            EventPayload::AccountingCheckpoint,
        );
        state.next_sequence = SequenceId(state.next_sequence.0 + 1);
        state.events.push(event);
    }
    let before = state.normalized_signature();

    reset_scheduler_preflight_footprint();
    reset_catalog_hot_path_footprint();
    let delta = Kernel::step(&mut state).unwrap();
    let scheduler = scheduler_preflight_footprint();
    let catalog = catalog_hot_path_footprint();
    let after = state.normalized_signature();

    assert_eq!(delta.batch_formations.len(), 1);
    assert_eq!(delta.batch_completion_anchors.len(), 1);
    assert_eq!(delta.batch_completion_issuances.len(), 1);
    assert_eq!(scheduler.event_store_visits, 0);
    assert_eq!(catalog.full_catalog_scans, 0);
    assert_eq!(catalog.arbiter_clones, 0);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn fixed_point_dispatch_fills_four_lanes_in_one_phase() {
    let mut state = fixtures::four_lane_five_item_queue();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(delta.started.len(), 4);
    assert_eq!(state.ready_len(ResourceId(1)), 1);
    assert_eq!(state.running_count(), 4);
}

#[test]
fn prepared_scalar_commit_ignores_large_unrelated_scheduler_populations() {
    let device = ResourceId(1);
    let target_resource = ResourceId(2);
    let target = InstanceId(10_000);
    let mut state = fixtures::dqc_ownership_case(&[(
        1,
        0,
        5,
        OwnershipTemplate::DqcExclusive { device, qubits: 2 },
    )]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    Kernel::step(&mut state).unwrap();

    state
        .resources
        .insert_capacity(target_resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    fixtures::operation(
        &mut state,
        100,
        vec![ResourceDemand::new(
            target_resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::eligible_operation(
        &mut state,
        200,
        ResourceDemand::new(device, CapacityVector::new(0, 0, 0, 0, 1)),
        ResourceEligibility::SameBase {
            base: "DQC".to_string(),
            candidates: vec![device],
            sticky: true,
        },
        10,
        ResourceClass::Dqc,
    );
    let target_sequence = state.next_sequence.0;
    fixtures::queue(&mut state, target.0, 100, 100, target_sequence);
    let noise_sequence = state.next_sequence.0;
    fixtures::queue(&mut state, 20_000, 200, 200, noise_sequence);

    assert!(!state.events.is_empty());
    assert!(state.instances.0.len() >= 4);
    assert_eq!(state.ready.0.len(), 2);
    assert_eq!(state.running.0.len(), 1);
    assert_eq!(state.ownerships.0.len(), 1);
    assert_eq!(state.resource_bindings.len(), 1);
    assert_eq!(state.instance_bindings.len(), 1);
    assert_eq!(state.resources.resource_count(), 2);
    assert_eq!(state.resources.allocation_count(), 1);
    state.assert_invariants("prepared-scalar-sentinel").unwrap();

    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    reset_scheduler_preflight_footprint();
    reset_catalog_hot_path_footprint();
    let delta = Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    let scheduler = scheduler_preflight_footprint();
    let catalog = catalog_hot_path_footprint();

    assert_eq!(delta.started[0].instance, target);
    assert_eq!(delta.scheduled.len(), 1);
    assert_eq!(scheduler.generic_delta_preflights, 0);
    assert_eq!(scheduler.full_invariant_entries, 0);
    assert_eq!(scheduler.event_preflight_entries, 0);
    assert_eq!(scheduler.projected_invariant_entries, 0);
    assert_eq!(scheduler.sequence_domain_entries, 0);
    assert_eq!(scheduler.event_store_visits, 0);
    assert_eq!(scheduler.instance_store_visits, 0);
    assert_eq!(scheduler.ready_store_visits, 0);
    assert_eq!(scheduler.running_store_visits, 0);
    assert_eq!(scheduler.ownership_store_visits, 0);
    assert_eq!(scheduler.resource_binding_store_visits, 0);
    assert_eq!(scheduler.instance_binding_store_visits, 0);
    assert_eq!(catalog.full_catalog_scans, 0);
    assert_eq!(catalog.resource_entry_visits, 1);
    assert_eq!(catalog.before_endpoint_validations, 1);
    assert_eq!(
        catalog.after_endpoint_validations, 0,
        "prepared dispatch must consume its sealed resource proof without a post-commit rescan"
    );
    assert_eq!(catalog.structural_validation_tree_indexes, 0);
}

#[test]
fn strict_fifo_does_not_backfill_around_blocked_head() {
    let mut state = fixtures::blocked_head_queue(PolicyKind::Fifo);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert_eq!(state.running_count(), 0);
    assert_eq!(state.ready_len(ResourceId(1)), 2);
}

#[test]
fn replicated_dispatch_fills_free_lanes_with_one_ready_population_traversal() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(resource, 4).unwrap();
    fixtures::operation(
        &mut state,
        1,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    for ordinal in 0..6_u64 {
        fixtures::queue(
            &mut state,
            ordinal + 1,
            i64::try_from(ordinal + 1).unwrap(),
            1,
            ordinal,
        );
    }

    reset_scheduler_lookup_footprint();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let footprint = scheduler_lookup_footprint();

    assert_eq!(
        delta
            .started
            .iter()
            .map(|started| started.instance)
            .collect::<Vec<_>>(),
        vec![InstanceId(1), InstanceId(2), InstanceId(3), InstanceId(4)]
    );
    assert_eq!(
        delta
            .resource_operations
            .iter()
            .map(|operation| operation.allocations()[0].lane)
            .collect::<Vec<_>>(),
        vec![
            Some(LaneId(0)),
            Some(LaneId(1)),
            Some(LaneId(2)),
            Some(LaneId(3)),
        ]
    );
    assert_eq!(footprint.policy_ready_visits, 6);
    assert_eq!(state.running_count(), 4);
    assert_eq!(state.ready_len(resource), 2);
}

#[test]
fn replicated_dispatch_uses_every_unoccupied_lane_without_rescanning_ready() {
    let resource = ResourceId(1);
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(resource, 4).unwrap();
    fixtures::operation(
        &mut state,
        1,
        vec![demand.clone()],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    let occupied = fixtures::occupy(&mut state, 99, 99, 1, std::slice::from_ref(&demand));
    assert_eq!(occupied[0].lane, Some(LaneId(0)));
    for ordinal in 0..4_u64 {
        fixtures::queue(
            &mut state,
            ordinal + 1,
            i64::try_from(ordinal + 1).unwrap(),
            1,
            ordinal,
        );
    }

    reset_scheduler_lookup_footprint();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let footprint = scheduler_lookup_footprint();

    assert_eq!(
        delta
            .started
            .iter()
            .map(|started| started.instance)
            .collect::<Vec<_>>(),
        vec![InstanceId(1), InstanceId(2), InstanceId(3)]
    );
    assert_eq!(
        delta
            .resource_operations
            .iter()
            .map(|operation| operation.allocations()[0].lane)
            .collect::<Vec<_>>(),
        vec![Some(LaneId(1)), Some(LaneId(2)), Some(LaneId(3))]
    );
    assert_eq!(footprint.policy_ready_visits, 4);
    assert_eq!(state.running_count(), 4);
    assert_eq!(state.ready_len(resource), 1);
}

#[test]
fn admission_order_rebuilds_exactly_when_hoba_crosses_a_backlog_threshold() {
    let qa = ResourceId(1);
    let cpu = ResourceId(2);
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(qa, 2).unwrap();
    state.resources.insert_replicated(cpu, 2).unwrap();
    state.policy = PolicyState {
        kind: PolicyKind::Hoba,
        params: fixtures::params(&[("qa_min_backlog", json!(2))]),
        version: 1,
    };
    fixtures::operation(
        &mut state,
        1,
        vec![ResourceDemand::new(qa, CapacityVector::new(1, 0, 0, 0, 0))],
        10,
        ResourceClass::Qa,
        CandidateClass::Batch,
    );
    for template in [2_u32, 3_u32] {
        fixtures::operation(
            &mut state,
            template,
            vec![ResourceDemand::new(cpu, CapacityVector::new(1, 0, 0, 0, 0))],
            10,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
    }
    let feeder = match state.program.template(TemplateId(3)).unwrap().clone() {
        NodeTemplate::Operation(mut operation) => {
            operation.scheduling.feeds_qa = true;
            operation
        }
        _ => unreachable!(),
    };
    state
        .program
        .replace(TemplateId(3), NodeTemplate::Operation(feeder))
        .unwrap();
    for (instance, template, sequence) in [(1, 1, 0), (2, 1, 1), (3, 2, 2), (4, 3, 3)] {
        fixtures::queue(
            &mut state,
            instance,
            i64::try_from(instance).unwrap(),
            template,
            sequence,
        );
    }

    reset_scheduler_lookup_footprint();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let footprint = scheduler_lookup_footprint();

    assert_eq!(
        delta
            .started
            .iter()
            .map(|started| started.instance)
            .collect::<Vec<_>>(),
        vec![InstanceId(1), InstanceId(2), InstanceId(4), InstanceId(3)]
    );
    assert_eq!(footprint.policy_ready_visits, 7);
    assert_eq!(state.running_count(), 4);
    assert!(state.ready.0.is_empty());
}

#[test]
fn retained_admission_order_recomputes_max_pressure_gate_population() {
    let dqc = ResourceId(1);
    let cpu = ResourceId(2);
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(dqc, 4).unwrap();
    state.resources.insert_replicated(cpu, 1).unwrap();
    state.policy = PolicyState {
        kind: PolicyKind::MaxPressure,
        params: fixtures::params(&[
            ("gate_dqc_ctrl", json!(true)),
            ("gate_min_tasks", json!(3)),
            ("gate_max_wait_s", json!(100)),
        ]),
        version: 1,
    };
    fixtures::operation(
        &mut state,
        1,
        vec![ResourceDemand::new(dqc, CapacityVector::new(1, 0, 0, 0, 0))],
        10,
        ResourceClass::DqcCtrl,
        CandidateClass::DqcControlStage,
    );
    fixtures::operation(
        &mut state,
        2,
        vec![ResourceDemand::new(cpu, CapacityVector::new(1, 0, 0, 0, 0))],
        1,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    for instance in 1..=4_u64 {
        fixtures::queue(&mut state, instance, instance as i64, 1, instance - 1);
    }
    fixtures::queue(&mut state, 5, 5, 2, 4);

    reset_scheduler_lookup_footprint();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let footprint = scheduler_lookup_footprint();

    assert_eq!(
        delta
            .started
            .iter()
            .map(|started| started.instance)
            .collect::<Vec<_>>(),
        vec![InstanceId(1), InstanceId(2), InstanceId(5)]
    );
    assert_eq!(footprint.policy_ready_visits, 5);
    assert_eq!(state.running_count(), 3);
    assert_eq!(state.ready_len(dqc), 2);
}

#[test]
fn retained_admission_order_failure_rolls_back_prior_lane_starts() {
    let valid = ResourceId(1);
    let missing = ResourceId(999);
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(valid, 2).unwrap();
    fixtures::operation(
        &mut state,
        1,
        vec![ResourceDemand::new(
            valid,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::operation(
        &mut state,
        2,
        vec![ResourceDemand::new(
            missing,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::queue(&mut state, 1, 1, 1, 0);
    fixtures::queue(&mut state, 2, 2, 2, 1);
    let before = state.normalized_signature();

    assert!(Kernel::dispatch_to_fixed_point(&mut state).is_err());

    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.ready.0.len(), 2);
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn same_tick_dispatch_mutations_precede_accounting_processing() {
    let mut state = fixtures::every_same_tick_phase();
    let delta = Kernel::step(&mut state).unwrap();
    let phases = delta
        .consumed
        .iter()
        .filter(|event| event.key.sequence <= SequenceId(6))
        .map(|event| event.key.phase)
        .collect::<Vec<_>>();

    assert_eq!(
        phases,
        &[
            EventPhase::Topology,
            EventPhase::Completion,
            EventPhase::Materialization,
            EventPhase::Arrival,
            EventPhase::Admission,
            EventPhase::Dispatch,
            EventPhase::Accounting,
        ]
    );
    assert_eq!(state.topology_epoch, 1);
    let dispatch = delta
        .diagnostic_boundaries
        .iter()
        .position(|reason| *reason == BoundaryReason::PolicyDecision)
        .unwrap();
    let accounting = delta
        .diagnostic_boundaries
        .iter()
        .position(|reason| *reason == BoundaryReason::Event(EventPhase::Accounting))
        .unwrap();
    assert!(dispatch < accounting);
}
