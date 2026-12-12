use super::lifecycle::multi_service_lifecycle_state;
use super::*;

pub(super) fn conditional_materialization_state(resolver: BranchResolver) -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState {
        random_seed_authority: 42,
        ..SchedulerState::default()
    };
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    for template in [1_u32, 2_u32] {
        fixtures::operation(
            &mut state,
            template,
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
            TemplateId(3),
            NodeTemplate::Conditional(
                ConditionalTemplate::with_resolver(vec![TemplateId(1), TemplateId(2)], resolver)
                    .unwrap(),
            ),
        )
        .unwrap();
    state.program.set_root(JobId(1), TemplateId(3)).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    state.next_sequence = SequenceId(1);
    state
}

pub(super) fn quality_load_shedding_state() -> SchedulerState {
    const QA_CTRL_PROGRAM: u32 = 10;
    const QA: u32 = 11;
    const QA_CTRL_READOUT: u32 = 12;
    const RECV_QA: u32 = 13;
    const SEND_DQC: u32 = 14;
    const DQC_CTRL: u32 = 15;
    const DQC: u32 = 16;
    const ACQUIRE: u32 = 18;
    const RELEASE: u32 = 19;
    const EXECUTE: u32 = 20;
    const SHED: u32 = 21;
    const ROOT: u32 = 22;

    let mut state = SchedulerState::default();
    for (resource, capacity) in [
        (ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0)),
        (ResourceId(3), CapacityVector::new(1, 0, 0, 0, 0)),
        (ResourceId(4), CapacityVector::new(0, 0, 0, 0, 1)),
        (ResourceId(5), CapacityVector::new(0, 0, 0, 0, 1)),
        (ResourceId(6), CapacityVector::new(1, 0, 0, 0, 0)),
        (ResourceId(7), CapacityVector::new(1, 0, 0, 0, 0)),
        (ResourceId(8), CapacityVector::new(0, 0, 0, 0, 1)),
        (ResourceId(9), CapacityVector::new(0, 0, 0, 0, 1)),
    ] {
        state.resources.insert_capacity(resource, capacity).unwrap();
    }
    state
        .resources
        .insert_route(
            ResourceId(50),
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(40),
                RouteEndpointId(41),
                CapacityVector::new(0, 0, 0, 1, 0),
            )],
        )
        .unwrap();

    let mut insert_operation = |template: u32,
                                name: &str,
                                source: ResourceId,
                                candidates: Vec<ResourceId>,
                                duration: i128,
                                class: ResourceClass| {
        let demand = if matches!(class, ResourceClass::Qa) {
            CapacityVector::new(0, 0, 0, 0, 1)
        } else {
            CapacityVector::new(1, 0, 0, 0, 0)
        };
        let base = match class {
            ResourceClass::QaCtrl => "QA_CTRL",
            ResourceClass::Qa => "QA",
            ResourceClass::DqcCtrl => "DQC_CTRL",
            _ => unreachable!(),
        };
        fixtures::eligible_operation(
            &mut state,
            template,
            ResourceDemand::new(source, demand),
            ResourceEligibility::SameBase {
                base: base.to_string(),
                candidates,
                sticky: true,
            },
            duration,
            class,
        );
        let NodeTemplate::Operation(mut operation) = state
            .program
            .template(TemplateId(template))
            .unwrap()
            .clone()
        else {
            unreachable!()
        };
        operation.name = name.to_string();
        state
            .program
            .replace(TemplateId(template), NodeTemplate::Operation(operation))
            .unwrap();
    };
    insert_operation(
        QA_CTRL_PROGRAM,
        "QA_CTRL_PROGRAM",
        ResourceId(2),
        vec![ResourceId(2), ResourceId(3)],
        2,
        ResourceClass::QaCtrl,
    );
    insert_operation(
        QA,
        "QA",
        ResourceId(4),
        vec![ResourceId(4), ResourceId(5)],
        3,
        ResourceClass::Qa,
    );
    insert_operation(
        QA_CTRL_READOUT,
        "QA_CTRL_READOUT",
        ResourceId(2),
        vec![ResourceId(2), ResourceId(3)],
        1,
        ResourceClass::QaCtrl,
    );
    insert_operation(
        DQC_CTRL,
        "DQC_CTRL_STAGE",
        ResourceId(6),
        vec![ResourceId(6), ResourceId(7)],
        6,
        ResourceClass::DqcCtrl,
    );
    fixtures::operation(
        &mut state,
        DQC,
        vec![],
        100,
        ResourceClass::Dqc,
        CandidateClass::Regular,
    );
    let NodeTemplate::Operation(mut dqc) = state.program.template(TemplateId(DQC)).unwrap().clone()
    else {
        unreachable!()
    };
    dqc.name = "DQC".to_string();
    state
        .program
        .replace(TemplateId(DQC), NodeTemplate::Operation(dqc))
        .unwrap();

    for template in [RECV_QA, SEND_DQC] {
        state
            .program
            .insert(
                TemplateId(template),
                NodeTemplate::Transfer(TransferTemplate {
                    stage: if template == RECV_QA {
                        "RECV_QA".to_string()
                    } else {
                        "SEND_DQC".to_string()
                    },
                    source: ResourceId(40),
                    destination: ResourceId(41),
                    payload_bytes: 0,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: None,
                    persistent_output_buffer: None,
                }),
            )
            .unwrap();
    }
    let ownership = OwnershipTemplate::DqcExclusive {
        device: ResourceId(8),
        qubits: 1,
    };
    state
        .program
        .insert(
            TemplateId(ACQUIRE),
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    state
        .program
        .set_acquire_eligibility(
            TemplateId(ACQUIRE),
            ResourceEligibility::SameBase {
                base: "DQC".to_string(),
                candidates: vec![ResourceId(8), ResourceId(9)],
                sticky: true,
            },
        )
        .unwrap();
    state
        .program
        .insert(
            TemplateId(RELEASE),
            NodeTemplate::Release(ReleaseTemplate { ownership }),
        )
        .unwrap();
    state
        .program
        .register_dqc_lifecycle(DqcOwnershipLifecycle {
            acquire: TemplateId(ACQUIRE),
            services: vec![TemplateId(DQC)],
            release: TemplateId(RELEASE),
        })
        .unwrap();
    state
        .program
        .insert(
            TemplateId(EXECUTE),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(SEND_DQC),
                TemplateId(ACQUIRE),
                TemplateId(DQC_CTRL),
                TemplateId(DQC),
                TemplateId(RELEASE),
            ])),
        )
        .unwrap();
    state
        .program
        .insert(
            TemplateId(SHED),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(QA_CTRL_PROGRAM),
                TemplateId(QA),
                TemplateId(QA_CTRL_READOUT),
                TemplateId(RECV_QA),
            ])),
        )
        .unwrap();
    state
        .program
        .insert(
            TemplateId(ROOT),
            NodeTemplate::Conditional(
                ConditionalTemplate::with_resolver(
                    vec![TemplateId(EXECUTE), TemplateId(SHED)],
                    BranchResolver::Adaptive {
                        site: DecisionSiteId(1),
                        predicate: AdaptivePredicate::QualityLoadShedding(
                            QualityLoadSheddingDecision {
                                extra_reads: 1,
                                size_gate_exceeded: false,
                                relative_amplification_gate_exceeded: false,
                                time_advantage_factor_bits: 1.0_f64.to_bits(),
                                generated_tasks: vec![
                                    TemplateId(QA_CTRL_PROGRAM),
                                    TemplateId(QA),
                                    TemplateId(QA_CTRL_READOUT),
                                    TemplateId(RECV_QA),
                                ],
                                first_pending_pre_dqc_probe: None,
                                send_dqc: TemplateId(SEND_DQC),
                                dqc_controller: TemplateId(DQC_CTRL),
                                dqc_service: TemplateId(DQC),
                            },
                        ),
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    state.program.set_root(JobId(1), TemplateId(ROOT)).unwrap();

    fixtures::operation(
        &mut state,
        30,
        vec![ResourceDemand::new(
            ResourceId(2),
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        100,
        ResourceClass::QaCtrl,
        CandidateClass::Regular,
    );
    fixtures::queue(&mut state, 1, 2, 30, 0);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(1),
        EventPayload::Arrive(JobId(1)),
    ));
    state.next_sequence = SequenceId(2);
    state
}

pub(super) fn mutate_quality_decision(
    state: &mut SchedulerState,
    update: impl FnOnce(&mut QualityLoadSheddingDecision),
) {
    let NodeTemplate::Conditional(mut conditional) =
        state.program.template(TemplateId(22)).unwrap().clone()
    else {
        unreachable!()
    };
    let Some(BranchResolver::Adaptive {
        predicate: AdaptivePredicate::QualityLoadShedding(decision),
        ..
    }) = conditional.resolver.as_mut()
    else {
        unreachable!()
    };
    update(decision);
    state
        .program
        .replace(TemplateId(22), NodeTemplate::Conditional(conditional))
        .unwrap();
}

#[test]
fn materialization_resolves_deterministic_conditional_before_enqueuing() {
    let mut state = conditional_materialization_state(BranchResolver::Deterministic { branch: 1 });

    Kernel::step(&mut state).unwrap();

    assert_eq!(
        state
            .instances
            .0
            .values()
            .map(|instance| instance.template)
            .collect::<Vec<_>>(),
        vec![TemplateId(2)]
    );
    assert!(!state
        .diagnostics
        .boundary_reasons
        .contains_key(&BoundaryReason::RandomDraw));
}

#[test]
fn materialization_draws_once_for_keyed_conditional() {
    let mut state = conditional_materialization_state(BranchResolver::KeyedRandom {
        site: DecisionSiteId(7),
        probabilities: vec![
            Probability::from_units(0).unwrap(),
            Probability::from_units(Probability::DENOMINATOR).unwrap(),
        ],
    });

    Kernel::step(&mut state).unwrap();

    assert_eq!(
        state
            .instances
            .0
            .values()
            .map(|instance| instance.template)
            .collect::<Vec<_>>(),
        vec![TemplateId(2)]
    );
    assert_eq!(
        state
            .diagnostics
            .boundary_reasons
            .get(&BoundaryReason::RandomDraw),
        Some(&1)
    );
}

#[test]
fn adaptive_quality_exact_tie_sheds_and_round_trips_selected_replica() {
    let mut state = quality_load_shedding_state();
    let before = state.normalized_signature();

    let delta = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();
    let generated = state
        .instances
        .0
        .values()
        .find(|instance| instance.identity.job == JobId(1))
        .unwrap();
    assert_eq!(generated.template, TemplateId(10));
    assert_eq!(
        state.bound_instance_resource(generated.id),
        Some(ResourceId(3))
    );
    let cursor = state
        .cursors
        .0
        .values()
        .find(|cursor| cursor.root() == TemplateId(22))
        .unwrap();
    assert_eq!(cursor.binding_hint(TemplateId(10)), Some(ResourceId(3)));
    assert!(!state.instances.0.values().any(|instance| {
        instance.identity.job == JobId(1) && [14, 18, 15, 16, 19].contains(&instance.template.0)
    }));

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn adaptive_quality_gates_force_execute_without_projection_hints() {
    let mut state = quality_load_shedding_state();
    mutate_quality_decision(&mut state, |decision| {
        decision.size_gate_exceeded = true;
    });

    Kernel::step(&mut state).unwrap();

    assert!(state.instances.0.values().any(|instance| {
        instance.identity.job == JobId(1) && [14, 18, 15, 16, 19].contains(&instance.template.0)
    }));
    assert!(!state.instances.0.values().any(|instance| {
        instance.identity.job == JobId(1) && [10, 11, 12, 13].contains(&instance.template.0)
    }));
    let cursor = state
        .cursors
        .0
        .values()
        .find(|cursor| cursor.root() == TemplateId(22))
        .unwrap();
    assert_eq!(cursor.binding_hint(TemplateId(18)), None);
}

#[test]
fn adaptive_quality_excludes_dqc_service_duration_from_ready_time() {
    let mut state = quality_load_shedding_state();
    let NodeTemplate::Operation(mut controller) =
        state.program.template(TemplateId(15)).unwrap().clone()
    else {
        unreachable!()
    };
    controller.scheduling.duration = DurationTick::new(1).unwrap();
    state
        .program
        .replace(TemplateId(15), NodeTemplate::Operation(controller))
        .unwrap();

    Kernel::step(&mut state).unwrap();

    assert!(state.instances.0.values().any(|instance| {
        instance.identity.job == JobId(1) && [14, 18, 15, 16, 19].contains(&instance.template.0)
    }));
    assert!(!state.instances.0.values().any(|instance| {
        instance.identity.job == JobId(1) && [10, 11, 12, 13].contains(&instance.template.0)
    }));
    let cursor = state
        .cursors
        .0
        .values()
        .find(|cursor| cursor.root() == TemplateId(22))
        .unwrap();
    assert_eq!(cursor.binding_hint(TemplateId(15)), Some(ResourceId(6)));
    assert_eq!(cursor.binding_hint(TemplateId(18)), Some(ResourceId(8)));
}

#[test]
fn adaptive_quality_shared_backlog_changes_the_exact_branch() {
    let set_controller_duration = |state: &mut SchedulerState| {
        let NodeTemplate::Operation(mut controller) =
            state.program.template(TemplateId(15)).unwrap().clone()
        else {
            unreachable!()
        };
        controller.scheduling.duration = DurationTick::new(5).unwrap();
        state
            .program
            .replace(TemplateId(15), NodeTemplate::Operation(controller))
            .unwrap();
    };

    let mut without_backlog = quality_load_shedding_state();
    set_controller_duration(&mut without_backlog);
    Kernel::step(&mut without_backlog).unwrap();
    assert!(!without_backlog.instances.0.values().any(|instance| {
        instance.identity.job == JobId(1) && [10, 11, 12, 13].contains(&instance.template.0)
    }));

    let mut with_backlog = quality_load_shedding_state();
    set_controller_duration(&mut with_backlog);
    for (template, instance, job, resource, duration, sequence) in
        [(31, 2, 3, 6, 2, 2), (32, 3, 4, 7, 100, 3)]
    {
        fixtures::operation(
            &mut with_backlog,
            template,
            vec![ResourceDemand::new(
                ResourceId(resource),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            duration,
            ResourceClass::DqcCtrl,
            CandidateClass::Regular,
        );
        fixtures::queue(&mut with_backlog, instance, job, template, sequence);
    }
    Kernel::step(&mut with_backlog).unwrap();
    let generated = with_backlog
        .instances
        .0
        .values()
        .find(|instance| instance.identity.job == JobId(1))
        .unwrap();
    assert_eq!(generated.template, TemplateId(10));
}

#[test]
fn resource_work_projection_attributes_multi_resource_work_to_every_demand() {
    let first = ResourceId(1);
    let second = ResourceId(2);
    let idle = ResourceId(3);
    let mut state = SchedulerState::default();
    for resource in [first, second, idle] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::operation(
        &mut state,
        1,
        vec![
            ResourceDemand::new(first, CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(second, CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::queue(&mut state, 1, 1, 1, 0);

    let queued = state.projected_resource_work_ticks_by_resource().unwrap();
    assert_eq!(queued.len(), 3);
    assert_eq!(queued[&first], 10);
    assert_eq!(queued[&second], 10);
    assert_eq!(queued[&idle], 0);

    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    state.advance_to(Tick::new(4).unwrap()).unwrap();
    let running = state.projected_resource_work_ticks_by_resource().unwrap();
    assert_eq!(running.len(), 3);
    assert_eq!(running[&first], 6);
    assert_eq!(running[&second], 6);
    assert_eq!(running[&idle], 0);
}

#[test]
fn resource_work_projection_keeps_secondary_exact_and_same_base_demands() {
    let source = ResourceId(1);
    let selected = ResourceId(2);
    let secondary = ResourceId(3);

    let mut exact = SchedulerState::default();
    for resource in [source, secondary] {
        exact
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut exact,
        1,
        ResourceDemand::new(source, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::Exact(source),
        10,
        ResourceClass::Cpu,
    );
    let NodeTemplate::Operation(mut operation) =
        exact.program.template(TemplateId(1)).unwrap().clone()
    else {
        unreachable!();
    };
    operation.scheduling.demands.push(ResourceDemand::new(
        secondary,
        CapacityVector::new(1, 0, 0, 0, 0),
    ));
    exact
        .program
        .replace(TemplateId(1), NodeTemplate::Operation(operation))
        .unwrap();
    fixtures::queue(&mut exact, 1, 1, 1, 0);
    assert_eq!(exact.projected_resource_work_ticks(source).unwrap(), 10);
    assert_eq!(exact.projected_resource_work_ticks(secondary).unwrap(), 10);
    Kernel::dispatch_to_fixed_point(&mut exact).unwrap();
    exact.advance_to(Tick::new(4).unwrap()).unwrap();
    assert_eq!(exact.projected_resource_work_ticks(source).unwrap(), 6);
    assert_eq!(exact.projected_resource_work_ticks(secondary).unwrap(), 6);

    let mut same_base = SchedulerState::default();
    for resource in [source, selected, secondary] {
        same_base
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut same_base,
        1,
        ResourceDemand::new(source, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![source, selected],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    let NodeTemplate::Operation(mut operation) =
        same_base.program.template(TemplateId(1)).unwrap().clone()
    else {
        unreachable!();
    };
    operation.scheduling.demands.push(ResourceDemand::new(
        secondary,
        CapacityVector::new(1, 0, 0, 0, 0),
    ));
    same_base
        .program
        .replace(TemplateId(1), NodeTemplate::Operation(operation))
        .unwrap();
    fixtures::queue(&mut same_base, 1, 1, 1, 0);
    same_base.instance_bindings.insert(InstanceId(1), selected);
    assert_eq!(same_base.projected_resource_work_ticks(source).unwrap(), 0);
    assert_eq!(
        same_base.projected_resource_work_ticks(selected).unwrap(),
        10
    );
    assert_eq!(
        same_base.projected_resource_work_ticks(secondary).unwrap(),
        10
    );
    Kernel::dispatch_to_fixed_point(&mut same_base).unwrap();
    same_base.advance_to(Tick::new(4).unwrap()).unwrap();
    assert_eq!(
        same_base.projected_resource_work_ticks(selected).unwrap(),
        6
    );
    assert_eq!(
        same_base.projected_resource_work_ticks(secondary).unwrap(),
        6
    );
}

#[test]
fn resource_work_projection_rejects_unknown_secondary_operation_resources() {
    let known = ResourceId(1);
    let unknown = ResourceId(99);
    for (eligibility, binding) in [
        (ResourceEligibility::StaticDemands, None),
        (ResourceEligibility::Exact(known), None),
        (
            ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![known],
                sticky: false,
            },
            Some(known),
        ),
    ] {
        let mut state = SchedulerState::default();
        state
            .resources
            .insert_capacity(known, CapacityVector::new(2, 0, 0, 0, 0))
            .unwrap();
        fixtures::operation(
            &mut state,
            1,
            vec![
                ResourceDemand::new(known, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(unknown, CapacityVector::new(1, 0, 0, 0, 0)),
            ],
            10,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
        let NodeTemplate::Operation(mut operation) =
            state.program.template(TemplateId(1)).unwrap().clone()
        else {
            unreachable!();
        };
        operation.scheduling.eligibility = eligibility;
        state
            .program
            .replace(TemplateId(1), NodeTemplate::Operation(operation))
            .unwrap();
        fixtures::queue(&mut state, 1, 1, 1, 0);
        if let Some(binding) = binding {
            state.instance_bindings.insert(InstanceId(1), binding);
        }

        assert!(state.projected_resource_work_ticks(known).is_err());
    }
}

#[test]
fn resource_work_projection_deduplicates_repeated_resource_demands() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    fixtures::operation(
        &mut state,
        1,
        vec![
            ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::queue(&mut state, 1, 1, 1, 0);

    assert_eq!(state.projected_resource_work_ticks(resource).unwrap(), 10);
}

#[test]
fn resource_work_projection_ignores_running_non_operation_endpoints() {
    let mut state = fixtures::two_hop_transfer_program();
    Kernel::step(&mut state).unwrap();
    let running = state.running.0.values().next().unwrap();
    assert!(matches!(
        state
            .program
            .template(state.instances.0[&running.instance].template)
            .unwrap(),
        NodeTemplate::Transfer(_)
    ));

    assert_eq!(
        state.projected_resource_work_ticks(ResourceId(10)).unwrap(),
        0
    );
}

#[test]
fn resource_work_projection_counts_concurrent_remainders_and_queued_work_exactly() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    for (template, duration) in [(1, 10), (2, 20), (3, 30)] {
        fixtures::operation(
            &mut state,
            template,
            vec![ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            duration,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
        fixtures::queue(
            &mut state,
            u64::from(template),
            i64::from(template),
            template,
            u64::from(template - 1),
        );
    }

    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert_eq!(state.running_count(), 2);
    assert_eq!(state.ready_len(resource), 1);
    assert_eq!(state.projected_resource_work_ticks(resource).unwrap(), 60);

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, Tick::new(10).unwrap());
    assert_eq!(state.running_count(), 2);
    assert_eq!(state.projected_resource_work_ticks(resource).unwrap(), 40);
}

#[test]
fn resource_work_projection_uses_only_the_canonical_same_base_replica() {
    let mut state = SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    let eligibility = ResourceEligibility::SameBase {
        base: "CPU".to_string(),
        candidates: vec![ResourceId(1), ResourceId(2)],
        sticky: false,
    };
    for (template, duration) in [(1, 11), (2, 17)] {
        fixtures::eligible_operation(
            &mut state,
            template,
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            eligibility.clone(),
            duration,
            ResourceClass::Cpu,
        );
        fixtures::queue(
            &mut state,
            u64::from(template),
            i64::from(template),
            template,
            u64::from(template - 1),
        );
    }

    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
    assert_eq!(
        state.bound_instance_resource(InstanceId(2)),
        Some(ResourceId(2))
    );
    assert_eq!(
        state.projected_resource_work_ticks(ResourceId(1)).unwrap(),
        11
    );
    assert_eq!(
        state.projected_resource_work_ticks(ResourceId(2)).unwrap(),
        17
    );
}

#[test]
fn resource_work_projection_rejects_running_work_without_completion_authority() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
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
    fixtures::occupy(
        &mut state,
        1,
        1,
        1,
        &[ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
    );

    assert!(state.projected_resource_work_ticks(resource).is_err());
}

#[test]
fn resource_work_projection_counts_queued_protected_dqc_acquire() {
    let device = ResourceId(1);
    let ownership = |qubits| crate::engine_v2::OwnershipTemplate::DqcExclusive { device, qubits };
    let mut state =
        fixtures::dqc_ownership_case(&[(1, 0, 5, ownership(2)), (2, 0, 7, ownership(2))]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();

    for _ in 0..10 {
        if state.running_count() == 1 && state.ownership_count() == 1 {
            break;
        }
        Kernel::step(&mut state).unwrap();
    }
    assert_eq!(state.now, Tick::ZERO);
    assert_eq!(state.running_count(), 1);
    assert_eq!(state.ownership_count(), 1);
    assert_eq!(state.projected_resource_work_ticks(device).unwrap(), 12);
}

#[test]
fn resource_work_projection_counts_only_the_first_service_behind_a_protected_acquire() {
    let device = ResourceId(1);
    let mut state = multi_service_lifecycle_state(vec![
        TemplateId(1),
        TemplateId(2),
        TemplateId(3),
        TemplateId(4),
    ]);
    let NodeTemplate::Operation(mut second) =
        state.program.template(TemplateId(3)).unwrap().clone()
    else {
        unreachable!();
    };
    second.scheduling.duration = DurationTick::new(9).unwrap();
    state
        .program
        .replace(TemplateId(3), NodeTemplate::Operation(second))
        .unwrap();
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    let instance = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, 1),
        template: TemplateId(1),
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::ZERO,
    };
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );

    assert_eq!(state.projected_resource_work_ticks(device).unwrap(), 1);
}

#[test]
fn resource_work_projection_rejects_protected_acquire_without_lifecycle() {
    let device = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    state
        .program
        .insert(
            TemplateId(1),
            NodeTemplate::Acquire(crate::engine_v2::AcquireTemplate {
                ownership: crate::engine_v2::OwnershipTemplate::DqcExclusive { device, qubits: 2 },
            }),
        )
        .unwrap();
    let instance = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, 1),
        template: TemplateId(1),
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::ZERO,
    };
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );

    assert!(state.projected_resource_work_ticks(device).is_err());
}

#[test]
fn resource_work_projection_uses_canonical_binding_for_every_protected_ownership_mode() {
    let source = ResourceId(1);
    let selected = ResourceId(2);
    let ownerships = [
        crate::engine_v2::OwnershipTemplate::DqcExclusive {
            device: source,
            qubits: 2,
        },
        crate::engine_v2::OwnershipTemplate::DqcCohort {
            device: source,
            cohort: CohortId(7),
            qubits: 2,
        },
        crate::engine_v2::OwnershipTemplate::DqcMultiprogrammed {
            device: source,
            qubits: 2,
        },
        crate::engine_v2::OwnershipTemplate::DqcPartition {
            device: source,
            qubits: 2,
        },
    ];

    for ownership in ownerships {
        let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership)]);
        for resource in [source, selected] {
            state
                .resources
                .insert_capacity(resource, CapacityVector::new(0, 0, 0, 0, 10))
                .unwrap();
        }
        state
            .program
            .set_acquire_eligibility(
                TemplateId(1),
                ResourceEligibility::SameBase {
                    base: "DQC".to_string(),
                    candidates: vec![source, selected],
                    sticky: false,
                },
            )
            .unwrap();
        let instance = RuntimeInstance {
            id: InstanceId(1),
            identity: LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, 1),
            template: TemplateId(1),
            status: InstanceStatus::Queued,
            remaining_work: WorkAmount::ZERO,
        };
        state.instances.0.insert(instance.id, instance);
        state.ready.0.insert(
            InstanceId(1),
            ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
        );
        state.instance_bindings.insert(InstanceId(1), selected);

        assert_eq!(state.projected_resource_work_ticks(source).unwrap(), 0);
        assert_eq!(state.projected_resource_work_ticks(selected).unwrap(), 5);

        state.instance_bindings.remove(&InstanceId(1));
        assert!(state.projected_resource_work_ticks(selected).is_err());
    }
}

#[test]
fn resource_work_projection_rejects_invalid_protected_same_base_bindings() {
    let source = ResourceId(1);
    let selected = ResourceId(2);
    let build = |candidates, sticky| {
        let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
            device: source,
            qubits: 2,
        };
        let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership)]);
        for resource in [source, selected] {
            state
                .resources
                .insert_capacity(resource, CapacityVector::new(0, 0, 0, 0, 10))
                .unwrap();
        }
        state
            .program
            .set_acquire_eligibility(
                TemplateId(1),
                ResourceEligibility::SameBase {
                    base: "DQC".to_string(),
                    candidates,
                    sticky,
                },
            )
            .unwrap();
        let instance = RuntimeInstance {
            id: InstanceId(1),
            identity: LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, 1),
            template: TemplateId(1),
            status: InstanceStatus::Queued,
            remaining_work: WorkAmount::ZERO,
        };
        state.instances.0.insert(instance.id, instance);
        state.ready.0.insert(
            InstanceId(1),
            ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
        );
        state
    };

    let mut outside = build(vec![source, selected], false);
    outside
        .instance_bindings
        .insert(InstanceId(1), ResourceId(3));
    assert!(outside.projected_resource_work_ticks(source).is_err());

    let mut unknown = build(vec![source, ResourceId(3)], false);
    unknown
        .instance_bindings
        .insert(InstanceId(1), ResourceId(3));
    assert!(unknown.projected_resource_work_ticks(source).is_err());

    let mut sticky = build(vec![source, selected], true);
    sticky.instance_bindings.insert(InstanceId(1), selected);
    sticky
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(1), "DQC"), source);
    assert!(sticky.projected_resource_work_ticks(source).is_err());
}

#[test]
fn resource_work_projection_collapses_formed_controller_batch_members() {
    let controller = ResourceId(9);
    let batch_arbiter = ResourceId(20);
    let mut state = fixtures::timeout_batch_case();

    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert!(state.batch_formations.0.is_empty());
    assert_eq!(
        state.projected_resource_work_ticks(controller).unwrap(),
        198
    );
    assert_eq!(
        state.projected_resource_work_ticks(batch_arbiter).unwrap(),
        0
    );

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, Tick::new(10).unwrap());
    assert_eq!(state.batch_formations.0.len(), 1);
    assert_eq!(state.projected_resource_work_ticks(controller).unwrap(), 10);
    assert_eq!(
        state.projected_resource_work_ticks(batch_arbiter).unwrap(),
        0
    );
}
