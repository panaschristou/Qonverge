use super::*;

#[test]
fn same_base_admission_fills_replicas_with_deterministic_ties_and_exact_binding() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(2), ResourceId(1)] {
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
    for (template, instance, job, sequence) in [(1, 1, 1, 0), (2, 2, 2, 1)] {
        fixtures::eligible_operation(
            &mut state,
            template,
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            eligibility.clone(),
            10,
            ResourceClass::Cpu,
        );
        fixtures::queue(&mut state, instance, job, template, sequence);
    }

    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert_eq!(state.running_count(), 2);
    assert_eq!(
        state.running.0[&InstanceId(1)].allocations[0].resource,
        ResourceId(1)
    );
    assert_eq!(
        state.running.0[&InstanceId(2)].allocations[0].resource,
        ResourceId(2)
    );

    let mut exact = crate::engine_v2::SchedulerState::default();
    exact
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    exact
        .resources
        .insert_capacity(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    for (template, instance, sequence) in [(1, 1, 0), (2, 2, 1)] {
        fixtures::eligible_operation(
            &mut exact,
            template,
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceEligibility::Exact(ResourceId(1)),
            10,
            ResourceClass::Cpu,
        );
        fixtures::queue(&mut exact, instance, instance as i64, template, sequence);
    }
    Kernel::dispatch_to_fixed_point(&mut exact).unwrap();
    assert_eq!(exact.running_count(), 1);
    assert_eq!(
        exact.resources.used(ResourceId(2)).unwrap(),
        CapacityVector::ZERO
    );
}

#[test]
fn sticky_same_base_binding_survives_load_changes_and_delta_reversion() {
    let mut state = crate::engine_v2::SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 1))
        .unwrap();
    state
        .resources
        .insert_capacity(ResourceId(2), CapacityVector::new(0, 0, 0, 0, 1))
        .unwrap();
    fixtures::operation(
        &mut state,
        9,
        vec![ResourceDemand::new(
            ResourceId(1),
            CapacityVector::new(0, 0, 0, 0, 1),
        )],
        100,
        ResourceClass::Dqc,
        CandidateClass::Regular,
    );
    fixtures::occupy(
        &mut state,
        90,
        90,
        9,
        &[ResourceDemand::new(
            ResourceId(1),
            CapacityVector::new(0, 0, 0, 0, 1),
        )],
    );
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 1)),
        ResourceEligibility::SameBase {
            base: "DQC".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        10,
        ResourceClass::Dqc,
    );
    fixtures::queue(&mut state, 1, 7, 1, 0);
    let before = state.normalized_signature();
    assert_eq!(
        state.bound_resource(crate::engine_v2::JobId(7), "DQC"),
        Some(ResourceId(2))
    );
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert_eq!(
        state.bound_resource(crate::engine_v2::JobId(7), "DQC"),
        Some(ResourceId(2))
    );
    assert_eq!(
        state.running.0[&InstanceId(1)].allocations[0].resource,
        ResourceId(2)
    );
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(
        state.bound_resource(crate::engine_v2::JobId(7), "DQC"),
        Some(ResourceId(2))
    );
    state.apply_delta(&delta).unwrap();

    Kernel::step(&mut state).unwrap();
    fixtures::release_for_setup(&mut state, InstanceId(90));
    fixtures::operation(
        &mut state,
        10,
        vec![ResourceDemand::new(
            ResourceId(2),
            CapacityVector::new(0, 0, 0, 0, 1),
        )],
        100,
        ResourceClass::Dqc,
        CandidateClass::Regular,
    );
    fixtures::occupy(
        &mut state,
        91,
        91,
        10,
        &[ResourceDemand::new(
            ResourceId(2),
            CapacityVector::new(0, 0, 0, 0, 1),
        )],
    );
    fixtures::eligible_operation(
        &mut state,
        2,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 1)),
        ResourceEligibility::SameBase {
            base: "DQC".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        10,
        ResourceClass::Dqc,
    );
    state
        .program
        .insert(
            TemplateId(3),
            crate::engine_v2::NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
            ])),
        )
        .unwrap();
    fixtures::queue(&mut state, 2, 7, 2, 1);
    state.program.set_root(JobId(7), TemplateId(3)).unwrap();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert!(state.ready.0.contains_key(&InstanceId(2)));
    assert_eq!(
        state.resources.used(ResourceId(1)).unwrap(),
        CapacityVector::ZERO
    );

    assert_eq!(
        state.bound_resource(crate::engine_v2::JobId(7), "DQC"),
        Some(ResourceId(2))
    );
}

#[test]
fn blocked_sticky_task_keeps_its_enqueue_time_tie_choice_when_another_replica_frees() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(0, 0, 0, 0, 1))
            .unwrap();
    }
    for (template, instance, resource) in [(9, 90, ResourceId(1)), (10, 91, ResourceId(2))] {
        let demand = ResourceDemand::new(resource, CapacityVector::new(0, 0, 0, 0, 1));
        fixtures::operation(
            &mut state,
            template,
            vec![demand.clone()],
            100,
            ResourceClass::Dqc,
            CandidateClass::Regular,
        );
        fixtures::occupy(&mut state, instance, instance as i64, template, &[demand]);
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 1)),
        ResourceEligibility::SameBase {
            base: "DQC".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        10,
        ResourceClass::Dqc,
    );
    fixtures::queue(&mut state, 1, 7, 1, 0);

    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert_eq!(
        state.bound_resource(crate::engine_v2::JobId(7), "DQC"),
        Some(ResourceId(1))
    );
    assert_eq!(delta.resource_bindings.len(), 0);
    assert!(state.ready.0.contains_key(&InstanceId(1)));

    fixtures::release_for_setup(&mut state, InstanceId(91));
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert!(state.ready.0.contains_key(&InstanceId(1)));
    assert_eq!(
        state.resources.used(ResourceId(2)).unwrap(),
        CapacityVector::ZERO
    );
}

#[test]
fn blocked_nonsticky_task_keeps_its_enqueue_binding_when_other_replica_frees() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    for (template, instance, resource) in [(9, 90, ResourceId(1)), (10, 91, ResourceId(2))] {
        let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
        fixtures::operation(
            &mut state,
            template,
            vec![demand.clone()],
            100,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
        fixtures::occupy(&mut state, instance, instance as i64, template, &[demand]);
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    fixtures::queue(&mut state, 1, 7, 1, 0);

    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert!(state.ready.0.contains_key(&InstanceId(1)));

    fixtures::release_for_setup(&mut state, InstanceId(91));
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();

    assert!(state.ready.0.contains_key(&InstanceId(1)));
    assert_eq!(
        state.resources.used(ResourceId(2)).unwrap(),
        CapacityVector::ZERO
    );
}

#[test]
fn canonical_ready_insertion_binds_once_counts_one_queue_and_reverts_exactly() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    for (template, instance, resource) in [(9, 90, ResourceId(1)), (10, 91, ResourceId(2))] {
        let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
        fixtures::operation(
            &mut state,
            template,
            vec![demand.clone()],
            100,
            ResourceClass::Cpu,
            CandidateClass::Regular,
        );
        fixtures::occupy(&mut state, instance, instance as i64, template, &[demand]);
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    fixtures::ready(&mut state, 1, 7, 1);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(7)),
    ));
    state.next_sequence = SequenceId(1);

    let before = state.normalized_signature();
    let delta = Kernel::step(&mut state).unwrap();
    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
    assert_eq!(state.ready_len(ResourceId(1)), 1);
    assert_eq!(state.ready_len(ResourceId(2)), 0);
    assert_eq!(delta.instance_bindings.len(), 1);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
}

#[test]
fn public_ready_insertion_requires_reachable_operation_and_exact_owned_work() {
    let mut state = crate::engine_v2::SchedulerState::default();
    fixtures::operation(
        &mut state,
        1,
        vec![],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::operation(
        &mut state,
        2,
        vec![],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    state
        .program
        .insert(
            TemplateId(3),
            crate::engine_v2::NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(1)])),
        )
        .unwrap();
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    state.program.set_root(JobId(9), TemplateId(3)).unwrap();

    let malformed = [
        ready_insertion_delta(1, 7, 999, 1),
        ready_insertion_delta(1, 9, 3, 1),
        ready_insertion_delta(1, 7, 2, 1),
        ready_insertion_delta(1, 8, 1, 1),
        ready_insertion_delta(1, 7, 1, 999),
    ];
    for delta in malformed {
        delta.validate_canonical_structure().unwrap();
        let before = state.normalized_signature();
        assert!(state.apply_delta(&delta).is_err());
        assert_eq!(state.normalized_signature(), before);
    }

    let valid = ready_insertion_delta(1, 7, 1, 1);
    let before = state.normalized_signature();
    state.apply_delta(&valid).unwrap();
    state.assert_invariants("valid-ready-insertion").unwrap();
    state.revert_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&valid).unwrap();
    state.revert_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn public_apply_and_revert_preflight_validate_every_present_runtime() {
    let malformed = ready_insertion_delta(1, 7, 999, 1).instances[0]
        .after
        .clone()
        .unwrap();
    let delta = TransitionDelta {
        time: Some(ValueChange::new(Tick::ZERO, Tick::new(1).unwrap())),
        ..TransitionDelta::default()
    };

    let mut apply_state = crate::engine_v2::SchedulerState::default();
    apply_state
        .instances
        .0
        .insert(malformed.id, malformed.clone());
    let before_apply = apply_state.normalized_signature();
    assert!(apply_state.apply_delta(&delta).is_err());
    assert_eq!(apply_state.normalized_signature(), before_apply);

    let mut revert_state = crate::engine_v2::SchedulerState {
        now: Tick::new(1).unwrap(),
        ..crate::engine_v2::SchedulerState::default()
    };
    revert_state.instances.0.insert(malformed.id, malformed);
    let before_revert = revert_state.normalized_signature();
    assert!(revert_state.revert_delta(&delta).is_err());
    assert_eq!(revert_state.normalized_signature(), before_revert);
}

pub(super) fn ready_insertion_delta(
    instance: u64,
    job: i64,
    template: u32,
    work: u128,
) -> TransitionDelta {
    let id = InstanceId(instance);
    let template = TemplateId(template);
    let runtime = RuntimeInstance {
        id,
        identity: LogicalOpId::new(JobId(job), template, 0, 0, 0, instance),
        template,
        status: InstanceStatus::Ready,
        remaining_work: WorkAmount::new(work),
    };
    TransitionDelta {
        instances: vec![InstanceEdit {
            instance: id,
            before: None,
            after: Some(runtime),
        }],
        ..TransitionDelta::default()
    }
}

#[test]
fn enqueue_binding_delta_rejects_runtime_identity_template_status_and_work_rewrites_atomically() {
    let mut state = crate::engine_v2::SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let blocker = ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0));
    fixtures::operation(
        &mut state,
        9,
        vec![blocker.clone()],
        100,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::occupy(&mut state, 90, 90, 9, &[blocker]);
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1)],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    fixtures::ready(&mut state, 1, 7, 1);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(7)),
    ));
    state.next_sequence = SequenceId(1);

    let valid = Kernel::step(&mut state).unwrap();
    state.revert_delta(&valid).unwrap();
    let before = state.normalized_signature();
    let malformed = [
        mutate_enqueue_after(&valid, |runtime| runtime.id = InstanceId(999)),
        mutate_enqueue_after(&valid, |runtime| {
            runtime.identity.template = TemplateId(999)
        }),
        mutate_enqueue_after(&valid, |runtime| runtime.identity.iteration = 1),
        mutate_enqueue_after(&valid, |runtime| runtime.template = TemplateId(999)),
        mutate_enqueue_after(&valid, |runtime| {
            runtime.remaining_work = WorkAmount::new(999)
        }),
        mutate_enqueue_after(&valid, |runtime| runtime.status = InstanceStatus::Completed),
    ];
    for delta in malformed {
        assert!(delta.validate_canonical_structure().is_err());
        assert!(state.apply_delta(&delta).is_err());
        assert_eq!(state.normalized_signature(), before);
    }

    let original = state.instances.0[&InstanceId(1)].clone();
    for mutate in [
        (|runtime: &mut RuntimeInstance| runtime.identity.template = TemplateId(999))
            as fn(&mut RuntimeInstance),
        |runtime| runtime.identity.instance = 999,
        |runtime| runtime.remaining_work = WorkAmount::new(999),
    ] {
        *state.instances.0.get_mut(&InstanceId(1)).unwrap() = original.clone();
        mutate(state.instances.0.get_mut(&InstanceId(1)).unwrap());
        assert!(state.assert_invariants("malformed-runtime").is_err());
    }
    *state.instances.0.get_mut(&InstanceId(1)).unwrap() = original;
    state.assert_invariants("restored-runtime").unwrap();
}

pub(super) fn mutate_enqueue_after(
    delta: &TransitionDelta,
    mutate: impl FnOnce(&mut RuntimeInstance),
) -> TransitionDelta {
    let mut malformed = delta.clone();
    let after = malformed
        .instances
        .iter_mut()
        .find(|edit| {
            edit.instance == InstanceId(1)
                && edit
                    .after
                    .as_ref()
                    .is_some_and(|runtime| runtime.status == InstanceStatus::Queued)
        })
        .and_then(|edit| edit.after.as_mut())
        .expect("generated enqueue delta contains the queued endpoint");
    mutate(after);
    malformed
}

#[test]
fn generated_enqueue_admission_and_completion_lifecycle_deltas_round_trip_exactly() {
    let mut state = crate::engine_v2::SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1)],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    fixtures::ready(&mut state, 1, 7, 1);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(7)),
    ));
    state.next_sequence = SequenceId(1);

    let before_start = state.normalized_signature();
    let start = Kernel::step(&mut state).unwrap();
    start.validate_canonical_structure().unwrap();
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Running
    );
    state.revert_delta(&start).unwrap();
    assert_eq!(state.normalized_signature(), before_start);
    state.apply_delta(&start).unwrap();

    let before_completion = state.normalized_signature();
    let completion = Kernel::step(&mut state).unwrap();
    completion.validate_canonical_structure().unwrap();
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Completed
    );
    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), before_completion);
    state.apply_delta(&completion).unwrap();
    state.assert_invariants("completed-lifecycle").unwrap();
}

#[test]
fn completion_removes_instance_binding_and_later_nonsticky_task_rebinds() {
    let mut state = crate::engine_v2::SchedulerState::default();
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
    for template in [1, 2] {
        fixtures::eligible_operation(
            &mut state,
            template,
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            eligibility.clone(),
            10,
            ResourceClass::Cpu,
        );
    }
    state
        .program
        .insert(
            TemplateId(3),
            crate::engine_v2::NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
            ])),
        )
        .unwrap();
    state.program.set_root(JobId(7), TemplateId(3)).unwrap();
    fixtures::ready(&mut state, 1, 7, 1);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Materialize(InstanceId(1)),
    ));
    state.next_sequence = SequenceId(1);

    Kernel::step(&mut state).unwrap();
    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
    let before_completion = state.normalized_signature();
    let completion = Kernel::step(&mut state).unwrap();
    assert_eq!(state.bound_instance_resource(InstanceId(1)), None);
    assert_eq!(completion.instance_bindings.len(), 1);
    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), before_completion);
    state.apply_delta(&completion).unwrap();

    let blocker = ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0));
    fixtures::operation(
        &mut state,
        9,
        vec![blocker.clone()],
        100,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::occupy(&mut state, 90, 90, 9, &[blocker]);
    fixtures::ready(&mut state, 2, 7, 2);
    let materialize_sequence = state.next_sequence;
    state.events.push(ScheduledEvent::new(
        Tick::new(11).unwrap(),
        materialize_sequence,
        EventPayload::Materialize(InstanceId(2)),
    ));
    state.next_sequence = SequenceId(materialize_sequence.0 + 1);

    Kernel::step(&mut state).unwrap();
    assert_eq!(
        state.bound_instance_resource(InstanceId(2)),
        Some(ResourceId(2))
    );
    assert_eq!(
        state.running.0[&InstanceId(2)].allocations[0].resource,
        ResourceId(2)
    );
}

#[test]
fn binding_delta_rejects_stale_jobs_unrelated_bases_wrong_resources_and_nonsticky_contracts() {
    let mut sticky = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2), ResourceId(3)] {
        sticky
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut sticky,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        10,
        ResourceClass::Cpu,
    );
    sticky
        .program
        .set_root(crate::engine_v2::JobId(7), TemplateId(1))
        .unwrap();

    for (job, base, resource) in [
        (crate::engine_v2::JobId(999), "CPU", ResourceId(1)),
        (crate::engine_v2::JobId(7), "GPU", ResourceId(1)),
        (crate::engine_v2::JobId(7), "CPU", ResourceId(3)),
    ] {
        let before = sticky.normalized_signature();
        let delta = TransitionDelta {
            resource_bindings: vec![ResourceBindingEdit {
                key: ResourceBindingKey::new(job, base),
                before: None,
                after: Some(resource),
            }],
            ..TransitionDelta::default()
        };
        assert!(state_apply_rejected_without_signature_change(
            &mut sticky,
            &delta,
            &before
        ));
    }

    let mut nonsticky = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        nonsticky
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut nonsticky,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    nonsticky
        .program
        .set_root(crate::engine_v2::JobId(7), TemplateId(1))
        .unwrap();
    let before = nonsticky.normalized_signature();
    let delta = TransitionDelta {
        resource_bindings: vec![ResourceBindingEdit {
            key: ResourceBindingKey::new(crate::engine_v2::JobId(7), "CPU"),
            before: None,
            after: Some(ResourceId(1)),
        }],
        ..TransitionDelta::default()
    };
    assert!(state_apply_rejected_without_signature_change(
        &mut nonsticky,
        &delta,
        &before
    ));
}

#[test]
fn sticky_binding_creation_requires_its_matching_enqueue_and_concrete_binding() {
    let mut state = sticky_ready_state(10);
    let valid = Kernel::step(&mut state).unwrap();
    let applied = state.normalized_signature();
    assert_eq!(valid.resource_bindings.len(), 1);
    assert!(valid.instance_bindings.iter().any(|edit| {
        edit.instance == InstanceId(1) && edit.before.is_none() && edit.after == Some(ResourceId(1))
    }));
    state.revert_delta(&valid).unwrap();
    let before = state.normalized_signature();

    let detached = TransitionDelta {
        resource_bindings: valid.resource_bindings.clone(),
        ..TransitionDelta::default()
    };
    assert!(detached.validate_canonical_structure().is_err());
    assert!(state_apply_rejected_without_signature_change(
        &mut state, &detached, &before
    ));

    let mut wrong_base = valid.clone();
    wrong_base.resource_bindings[0].key.base = "GPU".to_string();
    assert!(state_apply_rejected_without_signature_change(
        &mut state,
        &wrong_base,
        &before
    ));

    let mut wrong_resource = valid.clone();
    wrong_resource.resource_bindings[0].after = Some(ResourceId(2));
    assert!(state_apply_rejected_without_signature_change(
        &mut state,
        &wrong_resource,
        &before
    ));

    state.apply_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), applied);
    state.revert_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), before);

    let mut unrelated = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        unrelated
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    for (template, sticky) in [(1, true), (2, false)] {
        fixtures::eligible_operation(
            &mut unrelated,
            template,
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![ResourceId(1), ResourceId(2)],
                sticky,
            },
            10,
            ResourceClass::Cpu,
        );
    }
    unrelated
        .program
        .insert(
            TemplateId(3),
            crate::engine_v2::NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
            ])),
        )
        .unwrap();
    unrelated.program.set_root(JobId(7), TemplateId(3)).unwrap();
    fixtures::ready(&mut unrelated, 2, 7, 2);
    unrelated.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Materialize(InstanceId(2)),
    ));
    unrelated.next_sequence = SequenceId(1);
    let mut unrelated_enqueue = Kernel::step(&mut unrelated).unwrap();
    unrelated.revert_delta(&unrelated_enqueue).unwrap();
    let unrelated_before = unrelated.normalized_signature();
    let selected = unrelated_enqueue
        .instance_bindings
        .iter()
        .find_map(|edit| (edit.before.is_none()).then_some(edit.after).flatten())
        .unwrap();
    unrelated_enqueue
        .resource_bindings
        .push(ResourceBindingEdit {
            key: ResourceBindingKey::new(JobId(7), "CPU"),
            before: None,
            after: Some(selected),
        });
    unrelated_enqueue.validate_canonical_structure().unwrap();
    assert!(state_apply_rejected_without_signature_change(
        &mut unrelated,
        &unrelated_enqueue,
        &unrelated_before
    ));
}

#[test]
fn sticky_zero_duration_merged_chain_is_closed_and_round_trips_exactly() {
    let mut state = sticky_ready_state(0);
    let before = state.normalized_signature();
    let valid = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();
    assert_eq!(valid.resource_bindings.len(), 1);
    assert!(valid.instance_bindings.iter().any(|edit| {
        edit.instance == InstanceId(1) && edit.before.is_none() && edit.after == Some(ResourceId(1))
    }));
    assert!(valid.instance_bindings.iter().any(|edit| {
        edit.instance == InstanceId(1) && edit.before == Some(ResourceId(1)) && edit.after.is_none()
    }));
    assert_eq!(
        state.instances.0[&InstanceId(1)].status,
        InstanceStatus::Completed
    );
    state
        .assert_invariants("valid-sticky-zero-duration")
        .unwrap();
    state.revert_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), before);

    let mut mismatched = valid.clone();
    mismatched.resource_bindings[0].after = Some(ResourceId(2));
    assert!(mismatched.validate_canonical_structure().is_err());
    assert!(state_apply_rejected_without_signature_change(
        &mut state,
        &mismatched,
        &before
    ));

    state.apply_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), after);
    state.revert_delta(&valid).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn full_invariants_reject_detached_sticky_binding_without_materialized_runtime() {
    let mut state = sticky_ready_state(10);
    state.instances.0.clear();
    state.events = Default::default();
    state
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(7), "CPU"), ResourceId(1));

    assert!(state.assert_invariants("detached-sticky-binding").is_err());
}

#[test]
fn ready_only_runtime_cannot_own_a_retained_sticky_binding() {
    let mut state = sticky_ready_state(10);
    state
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(7), "CPU"), ResourceId(1));

    assert!(state.assert_invariants("ready-only-sticky-owner").is_err());
}

#[test]
fn unrelated_apply_and_revert_reject_unedited_ready_only_binding_atomically() {
    let delta = TransitionDelta {
        time: Some(ValueChange::new(Tick::ZERO, Tick::new(1).unwrap())),
        ..TransitionDelta::default()
    };

    let mut apply_state = sticky_ready_state(10);
    apply_state.events = Default::default();
    apply_state
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(7), "CPU"), ResourceId(1));
    let before_apply = apply_state.normalized_signature();
    assert!(apply_state.apply_delta(&delta).is_err());
    assert_eq!(apply_state.normalized_signature(), before_apply);

    let mut revert_state = sticky_ready_state(10);
    revert_state.events = Default::default();
    revert_state.now = Tick::new(1).unwrap();
    revert_state
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(7), "CPU"), ResourceId(1));
    let before_revert = revert_state.normalized_signature();
    assert!(revert_state.revert_delta(&delta).is_err());
    assert_eq!(revert_state.normalized_signature(), before_revert);
}

#[test]
fn queued_running_and_completed_sticky_owners_survive_unrelated_round_trips() {
    let mut queued = sticky_queued_state(10);
    queued.assert_invariants("queued-sticky-owner").unwrap();
    assert_unrelated_time_round_trip(&mut queued);

    let mut running = sticky_queued_state(10);
    Kernel::dispatch_to_fixed_point(&mut running).unwrap();
    assert_eq!(
        running.instances.0[&InstanceId(1)].status,
        InstanceStatus::Running
    );
    running.assert_invariants("running-sticky-owner").unwrap();
    assert_unrelated_time_round_trip(&mut running);

    let mut completed = sticky_queued_state(10);
    Kernel::dispatch_to_fixed_point(&mut completed).unwrap();
    Kernel::step(&mut completed).unwrap();
    assert_eq!(
        completed.instances.0[&InstanceId(1)].status,
        InstanceStatus::Completed
    );
    assert_eq!(completed.bound_instance_resource(InstanceId(1)), None);
    assert_eq!(
        completed.bound_resource(JobId(7), "CPU"),
        Some(ResourceId(1))
    );
    completed
        .assert_invariants("completed-sticky-owner")
        .unwrap();
    assert_unrelated_time_round_trip(&mut completed);
}

pub(super) fn sticky_queued_state(duration: i128) -> crate::engine_v2::SchedulerState {
    let mut state = sticky_ready_state(duration);
    state.instances.0.clear();
    state.events = Default::default();
    state.resource_bindings.clear();
    state.instance_bindings.clear();
    state.next_sequence = SequenceId(0);
    fixtures::queue(&mut state, 1, 7, 1, 0);
    state
}

pub(super) fn assert_unrelated_time_round_trip(state: &mut crate::engine_v2::SchedulerState) {
    let before = state.normalized_signature();
    let after_tick = Tick::new(state.now.raw().checked_add(1).unwrap()).unwrap();
    let delta = TransitionDelta {
        time: Some(ValueChange::new(state.now, after_tick)),
        resource_operations: vec![state.resources.plan_advance_to(after_tick).unwrap()],
        ..TransitionDelta::default()
    };
    state.apply_delta(&delta).unwrap();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

pub(super) fn sticky_ready_state(duration: i128) -> crate::engine_v2::SchedulerState {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        duration,
        ResourceClass::Cpu,
    );
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    fixtures::ready(&mut state, 1, 7, 1);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(7)),
    ));
    state.next_sequence = SequenceId(1);
    state
}

#[test]
fn instance_binding_delta_rejects_stale_wrong_contract_and_sticky_mismatch_atomically() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2), ResourceId(3)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        10,
        ResourceClass::Cpu,
    );
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    fixtures::ready(&mut state, 1, 7, 1);

    let cases = [
        (InstanceId(999), ResourceId(1)),
        (InstanceId(1), ResourceId(3)),
    ];
    for (instance, resource) in cases {
        let before = state.normalized_signature();
        let delta = TransitionDelta {
            instance_bindings: vec![InstanceBindingEdit {
                instance,
                before: None,
                after: Some(resource),
            }],
            ..TransitionDelta::default()
        };
        assert!(state.apply_delta(&delta).is_err());
        assert_eq!(state.normalized_signature(), before);
    }

    let before = state.normalized_signature();
    let mismatched = TransitionDelta {
        resource_bindings: vec![ResourceBindingEdit {
            key: ResourceBindingKey::new(JobId(7), "CPU"),
            before: None,
            after: Some(ResourceId(1)),
        }],
        instance_bindings: vec![InstanceBindingEdit {
            instance: InstanceId(1),
            before: None,
            after: Some(ResourceId(2)),
        }],
        ..TransitionDelta::default()
    };
    assert!(state.apply_delta(&mismatched).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn active_instance_binding_cannot_be_rewritten_to_another_valid_replica() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: false,
        },
        10,
        ResourceClass::Cpu,
    );
    fixtures::queue(&mut state, 1, 7, 1, 0);
    assert_eq!(
        state.bound_instance_resource(InstanceId(1)),
        Some(ResourceId(1))
    );
    let before = state.normalized_signature();
    let migration = TransitionDelta {
        instance_bindings: vec![InstanceBindingEdit {
            instance: InstanceId(1),
            before: Some(ResourceId(1)),
            after: Some(ResourceId(2)),
        }],
        ..TransitionDelta::default()
    };

    assert!(state.apply_delta(&migration).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn sticky_job_binding_cannot_be_removed_between_sequential_instances() {
    let mut state = crate::engine_v2::SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::eligible_operation(
        &mut state,
        1,
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "DQC_CTRL".to_string(),
            candidates: vec![ResourceId(1), ResourceId(2)],
            sticky: true,
        },
        10,
        ResourceClass::DqcCtrl,
    );
    state.program.set_root(JobId(7), TemplateId(1)).unwrap();
    let key = ResourceBindingKey::new(JobId(7), "DQC_CTRL");
    state.resource_bindings.insert(key.clone(), ResourceId(1));
    let before = state.normalized_signature();
    let removal = TransitionDelta {
        resource_bindings: vec![ResourceBindingEdit {
            key,
            before: Some(ResourceId(1)),
            after: None,
        }],
        ..TransitionDelta::default()
    };

    assert!(state.apply_delta(&removal).is_err());
    assert_eq!(state.normalized_signature(), before);
}

pub(super) fn state_apply_rejected_without_signature_change(
    state: &mut crate::engine_v2::SchedulerState,
    delta: &TransitionDelta,
    before: &[u8],
) -> bool {
    state.apply_delta(delta).is_err() && state.normalized_signature() == before
}
