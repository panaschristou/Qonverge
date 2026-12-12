use super::*;

pub(super) fn cutting_spawn_kernel_state(
    count: u64,
    max_in_flight: u32,
    lanes: u32,
    duration: i128,
    continuation: bool,
) -> SchedulerState {
    let job = JobId(1);
    let resource = ResourceId(1);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(lanes, 0, 0, 0, 0))
        .unwrap();
    fixtures::operation(
        &mut state,
        child.0,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        duration,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    state
        .program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    child,
                    SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();

    let root = if continuation {
        let continuation = TemplateId(3);
        let root = TemplateId(4);
        fixtures::operation(
            &mut state,
            continuation.0,
            vec![ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            duration,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
        state
            .program
            .insert(
                root,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![spawn, continuation])),
            )
            .unwrap();
        root
    } else {
        spawn
    };
    state.program.set_root(job, root).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(job),
    ));
    state.next_sequence = SequenceId(1);
    state
}

pub(super) fn same_base_cutting_spawn_kernel_state(
    count: u64,
    max_in_flight: u32,
) -> SchedulerState {
    same_base_cutting_spawn_kernel_state_with_options(count, max_in_flight, 0, false)
}

pub(super) fn same_base_cutting_spawn_kernel_state_with_options(
    count: u64,
    max_in_flight: u32,
    lanes: u32,
    sticky: bool,
) -> SchedulerState {
    let job = JobId(1);
    let first = ResourceId(1);
    let second = ResourceId(2);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let mut state = SchedulerState::default();
    for resource in [first, second] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(lanes, 0, 0, 0, 0))
            .unwrap();
    }
    let operation = OperationTemplate::new("same-base-cutting-child", WorkAmount::new(1))
        .with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                first,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            eligibility: ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![first, second],
                sticky,
            },
            duration: DurationTick::new(5).unwrap(),
            resource: ResourceClass::Cpu,
            class: CandidateClass::Regular,
            ..OperationScheduling::default()
        });
    state
        .program
        .insert(child, NodeTemplate::Operation(operation))
        .unwrap();
    state
        .program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    child,
                    SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    state.program.set_root(job, spawn).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(job),
    ));
    state.next_sequence = SequenceId(1);
    state
}

pub(super) fn queue_static_ready_members(
    state: &mut SchedulerState,
    resource: ResourceId,
    count: u64,
) {
    let template = TemplateId(90);
    fixtures::operation(
        state,
        template.0,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    for offset in 0..count {
        fixtures::queue(
            state,
            10_000 + offset,
            10_000_i64 + i64::try_from(offset).unwrap(),
            template.0,
            10_000 + offset,
        );
    }
}

#[test]
fn cutting_spawn_queues_and_refills_in_canonical_generation_order() {
    let mut state = cutting_spawn_kernel_state(3, 2, 2, 5, false);
    let before = state.normalized_signature();
    let initial = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    let active_generations = state
        .instances
        .0
        .values()
        .filter(|instance| instance.status != InstanceStatus::Completed)
        .map(|instance| instance.identity.scope.coordinates()[0].generation)
        .collect::<Vec<_>>();
    assert_eq!(active_generations, vec![0, 1]);
    assert_eq!(state.running.0.len(), 2);
    let queue_sequences = initial
        .ready
        .iter()
        .filter_map(|edit| {
            (edit.before.is_none())
                .then(|| edit.after.as_ref().map(|entry| entry.queue_sequence.0))
                .flatten()
        })
        .collect::<Vec<_>>();
    assert_eq!(queue_sequences, vec![1, 2]);

    state.revert_delta(&initial).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&initial).unwrap();
    assert_eq!(state.normalized_signature(), after);

    Kernel::step(&mut state).unwrap();
    let active_generations = state
        .instances
        .0
        .values()
        .filter(|instance| instance.status != InstanceStatus::Completed)
        .map(|instance| instance.identity.scope.coordinates()[0].generation)
        .collect::<Vec<_>>();
    assert_eq!(active_generations, vec![2]);
    assert_eq!(state.running.0.len(), 1);

    Kernel::step(&mut state).unwrap();
    assert!(state.cursors.0.get(&CursorId(1)).unwrap().is_complete());
}

#[test]
fn cutting_spawn_never_exceeds_its_live_window() {
    let mut state = cutting_spawn_kernel_state(9, 3, 2, 1, false);
    for _ in 0..16 {
        Kernel::step(&mut state).unwrap();
        let active = state
            .instances
            .0
            .values()
            .filter(|instance| instance.status != InstanceStatus::Completed)
            .count();
        assert!(active <= 3, "active window grew to {active}");
        if state.cursors.0.get(&CursorId(1)).unwrap().is_complete() {
            assert_eq!(active, 0);
            return;
        }
    }
    panic!("cutting spawn did not drain within the focused boundary count");
}

#[test]
fn blocked_structural_live_window_keeps_one_resident_ready_head() {
    let mut state = cutting_spawn_kernel_state(64, 64, 0, 5, false);

    reset_catalog_hot_path_footprint();
    Kernel::step(&mut state).unwrap();
    let footprint = catalog_hot_path_footprint();

    assert!(state.running.0.is_empty());
    assert_eq!(state.ready.0.len(), 1);
    assert_eq!(state.instances.0.len(), 1);
    assert_eq!(state.ready_len(ResourceId(1)), 64);
    assert_eq!(footprint.resource_entry_visits, 1);
    state
        .assert_invariants("compact blocked structural ready frontier")
        .unwrap();
}

#[test]
fn blocked_same_base_structural_frontier_counts_hidden_bindings_exactly() {
    let mut state = same_base_cutting_spawn_kernel_state(4, 4);
    let before = state.normalized_signature();

    let delta = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    assert_eq!(state.ready.0.len(), 1);
    assert_eq!(state.instances.0.len(), 1);
    assert_eq!(state.ready_len(ResourceId(1)), 2);
    assert_eq!(state.ready_len(ResourceId(2)), 2);
    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
    state
        .assert_invariants("compact same-base frontier preserves hidden queue load")
        .unwrap();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn same_base_structural_projection_equalizes_preexisting_logical_queues() {
    let mut state = same_base_cutting_spawn_kernel_state(4, 4);
    queue_static_ready_members(&mut state, ResourceId(1), 2);

    Kernel::step(&mut state).unwrap();

    assert_eq!(state.ready_len(ResourceId(1)), 3);
    assert_eq!(state.ready_len(ResourceId(2)), 3);
    let structural_head = state
        .instances
        .0
        .values()
        .find(|instance| instance.identity.job == JobId(1) && instance.template == TemplateId(1))
        .unwrap()
        .id;
    assert_eq!(
        state.bound_instance_resource(structural_head),
        Some(ResourceId(2))
    );
    assert_eq!(state.instances.0.len(), 3);
    assert_eq!(state.ready.0.len(), 3);
    state
        .assert_invariants("same-base projection equalizes logical queues")
        .unwrap();
}

#[test]
fn same_base_structural_projection_drives_exact_promotion_order() {
    let mut state = same_base_cutting_spawn_kernel_state_with_options(4, 4, 1, false);

    Kernel::step(&mut state).unwrap();
    assert_eq!(
        state.running.0.keys().copied().collect::<Vec<_>>(),
        vec![InstanceId(1), InstanceId(2),]
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(2)),
        Some(ResourceId(2))
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(3)),
        Some(ResourceId(1))
    );
    assert_eq!(
        state.ready.0.keys().copied().collect::<Vec<_>>(),
        vec![InstanceId(3),]
    );

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, Tick::new(5).unwrap());
    assert_eq!(
        state.running.0.keys().copied().collect::<Vec<_>>(),
        vec![InstanceId(3), InstanceId(4),]
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(4)),
        Some(ResourceId(2))
    );
    state
        .assert_invariants("same-base projection promotion order")
        .unwrap();
}

#[test]
fn same_base_structural_refill_preserves_exact_projected_binding_order() {
    let mut state = same_base_cutting_spawn_kernel_state_with_options(5, 3, 1, false);

    Kernel::step(&mut state).unwrap();
    assert_eq!(
        state.ready.0.keys().copied().collect::<Vec<_>>(),
        vec![InstanceId(3),]
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(3)),
        Some(ResourceId(1))
    );

    let before_refill = state.normalized_signature();
    let refill = Kernel::step(&mut state).unwrap();
    let after_refill = state.normalized_signature();
    assert_eq!(state.now, Tick::new(5).unwrap());
    assert_eq!(
        state.running.0.keys().copied().collect::<Vec<_>>(),
        vec![InstanceId(3), InstanceId(4),]
    );
    assert_eq!(
        state.ready.0.keys().copied().collect::<Vec<_>>(),
        vec![InstanceId(5),]
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(4)),
        Some(ResourceId(2))
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(5)),
        Some(ResourceId(1))
    );
    assert_eq!(
        state.ready.0.get(&InstanceId(5)).unwrap().enqueued_at,
        state.now
    );
    assert_eq!(state.ready_len(ResourceId(1)), 1);
    assert_eq!(state.ready_len(ResourceId(2)), 0);
    state
        .assert_invariants("same-base refill preserves projected bindings")
        .unwrap();
    state.revert_delta(&refill).unwrap();
    assert_eq!(state.normalized_signature(), before_refill);
    state.apply_delta(&refill).unwrap();
    assert_eq!(state.normalized_signature(), after_refill);
}

#[test]
fn sticky_same_base_projection_reuses_each_generated_scope_binding_exactly() {
    let mut state = same_base_cutting_spawn_kernel_state_with_options(4, 4, 1, true);

    Kernel::step(&mut state).unwrap();
    for (instance, resource) in [
        (InstanceId(1), ResourceId(1)),
        (InstanceId(2), ResourceId(2)),
        (InstanceId(3), ResourceId(1)),
    ] {
        let runtime = state.instances.0.get(&instance).unwrap();
        assert_eq!(state.bound_instance_resource(instance), Some(resource));
        assert_eq!(
            state.bound_resource_in_scope(runtime.identity.job, &runtime.identity.scope, "CPU"),
            Some(resource)
        );
    }

    Kernel::step(&mut state).unwrap();
    let fourth = state.instances.0.get(&InstanceId(4)).unwrap();
    assert_eq!(
        state.bound_instance_resource(InstanceId(4)),
        Some(ResourceId(2))
    );
    assert_eq!(
        state.bound_resource_in_scope(fourth.identity.job, &fourth.identity.scope, "CPU"),
        Some(ResourceId(2))
    );
    state
        .assert_invariants("sticky same-base projected scope binding")
        .unwrap();
}

#[test]
fn billion_member_same_base_frontier_stays_constant_resident_and_exact() {
    const BILLION: u64 = 1_000_000_000;
    let mut state = same_base_cutting_spawn_kernel_state(BILLION, u32::try_from(BILLION).unwrap());

    Kernel::step(&mut state).unwrap();

    assert_eq!(state.instances.0.len(), 1);
    assert_eq!(state.ready.0.len(), 1);
    assert_eq!(state.ready_len(ResourceId(1)), BILLION / 2);
    assert_eq!(state.ready_len(ResourceId(2)), BILLION / 2);
    assert_eq!(state.structural_recurrence.ready_slice_count_for_test(), 1);
    state
        .assert_invariants("billion-member same-base projection")
        .unwrap();
}

#[test]
fn multi_lane_structural_live_window_keeps_only_its_next_ready_head() {
    let mut state = cutting_spawn_kernel_state(64, 64, 4, 5, false);

    Kernel::step(&mut state).unwrap();

    assert_eq!(state.running.0.len(), 4);
    assert_eq!(state.ready.0.len(), 1);
    assert_eq!(state.instances.0.len(), 5);
    assert_eq!(state.ready_len(ResourceId(1)), 60);
    assert_eq!(
        state
            .running
            .0
            .keys()
            .map(|instance| instance.0)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(state.ready.0.keys().next().unwrap().0, 5);
    state
        .assert_invariants("compact multi-lane structural ready frontier")
        .unwrap();
}

#[test]
fn promoted_structural_head_retains_its_original_logical_enqueue_tick() {
    let mut state = cutting_spawn_kernel_state(3, 3, 1, 5, false);

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, Tick::ZERO);
    assert_eq!(
        state.ready.0.get(&InstanceId(2)).unwrap().enqueued_at,
        Tick::ZERO
    );

    Kernel::step(&mut state).unwrap();
    let promoted = state.ready.0.get(&InstanceId(3)).unwrap();
    let lifecycle = state
        .structural_recurrence
        .lifecycle(InstanceId(3))
        .unwrap();

    assert_eq!(state.now, Tick::new(5).unwrap());
    assert_eq!(promoted.enqueued_at, Tick::ZERO);
    assert_eq!(lifecycle.enqueued_at(), Tick::ZERO);
    state
        .assert_invariants("promoted compact head retains logical ready time")
        .unwrap();
}

#[test]
fn refilled_structural_head_uses_the_completion_boundary_enqueue_tick() {
    let mut state = cutting_spawn_kernel_state(3, 2, 1, 5, false);

    Kernel::step(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();

    let refilled = state.ready.0.get(&InstanceId(3)).unwrap();
    let lifecycle = state
        .structural_recurrence
        .lifecycle(InstanceId(3))
        .unwrap();
    let refill_tick = Tick::new(5).unwrap();

    assert_eq!(state.now, refill_tick);
    assert_eq!(refilled.enqueued_at, refill_tick);
    assert_eq!(lifecycle.enqueued_at(), refill_tick);
    state
        .assert_invariants("refilled compact head records its refill boundary")
        .unwrap();
}

#[test]
fn zero_duration_cutting_spawn_drains_and_continues_parent_at_same_tick() {
    let mut state = cutting_spawn_kernel_state(4, 2, 2, 0, true);
    let before = state.normalized_signature();

    let delta = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    assert_eq!(state.now, Tick::ZERO);
    assert!(state.events.is_empty());
    assert!(state.ready.0.is_empty());
    assert!(state.running.0.is_empty());
    assert!(state.cursors.0.get(&CursorId(1)).unwrap().is_complete());
    assert_eq!(state.instances.0.len(), 5);
    assert!(state
        .instances
        .0
        .values()
        .all(|instance| instance.status == InstanceStatus::Completed));
    assert!(delta
        .instances
        .iter()
        .any(|edit| edit.after.as_ref().is_some_and(|instance| {
            instance.template == TemplateId(3) && instance.identity.scope.coordinates().is_empty()
        })));

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn cutting_spawn_resolves_one_keyed_decision_per_concurrent_child() {
    let job = JobId(1);
    let resource = ResourceId(1);
    let selected = TemplateId(2);
    let conditional = TemplateId(3);
    let spawn = TemplateId(4);
    let mut state = SchedulerState {
        random_seed_authority: 42,
        ..SchedulerState::default()
    };
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    for template in [TemplateId(1), selected] {
        fixtures::operation(
            &mut state,
            template.0,
            vec![ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            5,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
    }
    state
        .program
        .insert(
            conditional,
            NodeTemplate::Conditional(
                ConditionalTemplate::with_resolver(
                    vec![TemplateId(1), selected],
                    BranchResolver::KeyedRandom {
                        site: DecisionSiteId(7),
                        probabilities: vec![
                            Probability::from_units(0).unwrap(),
                            Probability::from_units(Probability::DENOMINATOR).unwrap(),
                        ],
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    state
        .program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    conditional,
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    state.program.set_root(job, spawn).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(job),
    ));
    state.next_sequence = SequenceId(1);

    Kernel::step(&mut state).unwrap();

    let selected_children = state
        .instances
        .0
        .values()
        .map(|instance| {
            (
                instance.template,
                instance.identity.scope.coordinates()[0].generation,
                instance.status,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        selected_children,
        vec![
            (selected, 0, InstanceStatus::Running),
            (selected, 1, InstanceStatus::Running),
        ]
    );
    assert_eq!(state.running.0.len(), 2);
    assert_eq!(
        state
            .diagnostics
            .boundary_reasons
            .get(&BoundaryReason::RandomDraw),
        Some(&2)
    );
}
