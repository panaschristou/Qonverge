use super::*;

#[test]
fn route_transfer_holds_each_link_releases_successor_and_round_trips() {
    let mut state = fixtures::two_hop_transfer_program();
    let before = state.normalized_signature();

    let first = Kernel::step(&mut state).unwrap();
    let active = state.normalized_signature();
    assert_eq!(state.resources.allocation_count(), 1);
    let route = state.running.0.values().next().unwrap().allocations[0].id;
    assert_eq!(
        state.resources.route_path(route).unwrap(),
        vec![
            crate::engine_v2::RouteLinkId(1),
            crate::engine_v2::RouteLinkId(2)
        ]
    );
    state.revert_delta(&first).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&first).unwrap();
    assert_eq!(state.normalized_signature(), active);

    fixtures::run_microsteps(&mut state);
    assert_eq!(state.resources.allocation_count(), 0);
    assert_eq!(state.accounting.stage_count()["SEND_DQC"], 1);
    assert_eq!(
        state.instances.0[&InstanceId(2)].status,
        InstanceStatus::Completed
    );
    use crate::engine_v2::TraceSink;
    assert_eq!(
        state.trace.retained_records()[0].route_path,
        vec![
            crate::engine_v2::RouteLinkId(1),
            crate::engine_v2::RouteLinkId(2)
        ]
    );
}

#[test]
fn monolithic_exclusive_reserves_the_whole_backend() {
    let device = ResourceId(1);
    let ownership = |qubits| crate::engine_v2::OwnershipTemplate::DqcExclusive { device, qubits };
    let mut state =
        fixtures::dqc_ownership_case(&[(1, 0, 5, ownership(2)), (2, 0, 5, ownership(2))]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();

    fixtures::run_microsteps(&mut state);
    assert_eq!(
        fixtures::dqc_service_rows(&state),
        vec![(1, 0, 5, None), (2, 5, 10, None)]
    );
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
    assert!(!state.accounting.stage_count().contains_key("DQC_ACQUIRE"));
    assert!(!state.accounting.stage_count().contains_key("DQC_RELEASE"));
    use crate::engine_v2::TraceSink;
    assert!(state
        .trace
        .retained_records()
        .iter()
        .all(|record| record.stage != "DQC_ACQUIRE" && record.stage != "DQC_RELEASE"));
}

#[test]
fn dqc_service_without_exact_active_ownership_is_rejected() {
    let mut state = SchedulerState::default();
    fixtures::operation(
        &mut state,
        1,
        vec![],
        5,
        ResourceClass::Dqc,
        CandidateClass::Regular,
    );
    let NodeTemplate::Operation(mut dqc) = state.program.template(TemplateId(1)).unwrap().clone()
    else {
        unreachable!()
    };
    dqc.name = "DQC".to_string();
    state
        .program
        .replace(TemplateId(1), NodeTemplate::Operation(dqc))
        .unwrap();
    fixtures::queue(&mut state, 1, 1, 1, 0);
    let before = state.normalized_signature();

    assert!(Kernel::dispatch_to_fixed_point(&mut state).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn ownership_creation_with_a_different_job_is_rejected_atomically() {
    let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
        device: ResourceId(1),
        qubits: 2,
    };
    let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership)]);
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    let valid = Kernel::step(&mut state).unwrap();
    let applied = state.normalized_signature();
    let mut malformed_revert = valid.clone();
    malformed_revert.ownerships[0]
        .after
        .as_mut()
        .unwrap()
        .service_templates = vec![TemplateId(999)];
    assert!(state.revert_delta(&malformed_revert).is_err());
    assert_eq!(state.normalized_signature(), applied);

    state.revert_delta(&valid).unwrap();
    let before = state.normalized_signature();
    let mut wrong_job = valid.clone();
    wrong_job.ownerships[0].key.job = JobId(99);
    wrong_job.ownerships[0].after.as_mut().unwrap().key.job = JobId(99);
    let mut wrong_resource = valid.clone();
    wrong_resource.ownerships[0]
        .after
        .as_mut()
        .unwrap()
        .allocations[0]
        .resource = ResourceId(99);
    let mut wrong_capacity = valid.clone();
    wrong_capacity.ownerships[0]
        .after
        .as_mut()
        .unwrap()
        .allocations[0]
        .capacity = CapacityVector::new(0, 0, 0, 0, 2);
    let mut wrong_service = valid.clone();
    wrong_service.ownerships[0]
        .after
        .as_mut()
        .unwrap()
        .service_templates = vec![TemplateId(999)];
    for malformed in [wrong_job, wrong_resource, wrong_capacity, wrong_service] {
        assert!(state.apply_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }
}

#[test]
fn public_source_queue_aliases_are_typed_exact_and_rejected_atomically_when_malformed() {
    let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
        device: ResourceId(1),
        qubits: 2,
    };
    let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership)]);
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    let transition = Kernel::step(&mut state).unwrap();
    state.assert_invariants("valid-public-aliases").unwrap();

    let record = state.ownerships.0.values().next().unwrap();
    let queue = *record.service_queues.values().next().unwrap();
    assert!(
        transition
            .running
            .iter()
            .flat_map(|edit| [edit.before.as_ref(), edit.after.as_ref()])
            .flatten()
            .any(|running| running.public_queue == Some(queue))
            || transition
                .ready
                .iter()
                .flat_map(|edit| [edit.before.as_ref(), edit.after.as_ref()])
                .flatten()
                .any(|ready| ready.public_queue == Some(queue))
    );

    let record = state.ownerships.0.values_mut().next().unwrap();
    let queue = record.service_queues.values_mut().next().unwrap();
    let crate::engine_v2::PublicQueueOrigin::Source(origin) = &mut queue.origin else {
        panic!("DQC source alias did not retain a source origin");
    };
    origin.template = TemplateId(origin.template.0 + 1);
    let signature = state.normalized_signature();
    assert!(state.assert_invariants("malformed-public-alias").is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

pub(super) fn protected_live_source_alias_state() -> SchedulerState {
    let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
        device: ResourceId(1),
        qubits: 2,
    };
    let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership)]);
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    for _ in 0..8 {
        let transition = Kernel::step(&mut state).unwrap();
        let protected = transition.running.iter().find_map(|edit| {
            let running = edit.before.as_ref()?;
            let runtime = transition
                .instances
                .iter()
                .filter_map(|instance| instance.before.as_ref())
                .find(|runtime| {
                    runtime.id == running.instance && runtime.status == InstanceStatus::Running
                })?;
            matches!(
                state.program.template(runtime.template).ok()?,
                NodeTemplate::Operation(operation) if operation.scheduling.demands.is_empty()
            )
            .then_some(running.instance)
        });
        if let Some(instance) = protected {
            state.revert_delta(&transition).unwrap();
            assert!(state.running.0[&instance].public_queue.is_some());
            state
                .assert_invariants("canonical-protected-source-alias")
                .unwrap();
            return state;
        }
    }
    panic!("fixture never exposed a protected running source alias");
}

#[test]
fn loaded_state_rejects_duplicate_live_aliases_of_one_source_atomically() {
    let mut state = protected_live_source_alias_state();
    state.assert_invariants("one-live-source-alias").unwrap();
    let original = state.running.0.values().next().unwrap().clone();
    let original_runtime = state.instances.0[&original.instance].clone();
    let duplicate_id = InstanceId(state.instances.0.keys().next_back().unwrap().0 + 1);
    let mut duplicate_runtime = original_runtime;
    duplicate_runtime.id = duplicate_id;
    duplicate_runtime.identity.instance = duplicate_id.0;
    let mut duplicate = original;
    duplicate.instance = duplicate_id;
    state.instances.0.insert(duplicate_id, duplicate_runtime);
    state.running.0.insert(duplicate_id, duplicate);
    let signature = state.normalized_signature();

    assert!(state
        .assert_invariants("duplicate-live-source-alias")
        .is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

pub(super) fn protected_ready_source_alias_state() -> SchedulerState {
    let mut state = protected_live_source_alias_state();
    let instance = *state.running.0.keys().next().unwrap();
    let running = state.running.0.remove(&instance).unwrap();
    assert!(running.allocations.is_empty());
    let queue = running.public_queue.unwrap();
    state.instances.0.get_mut(&instance).unwrap().status = InstanceStatus::Queued;
    let queue_sequence = state.next_sequence;
    state.next_sequence = SequenceId(queue_sequence.0 + 1);
    state.ready.0.insert(
        instance,
        ReadyEntry::new(instance, queue.enqueued_at, queue_sequence),
    );
    state.rebuild_executable_indexes_for_setup();
    state
        .assert_invariants("canonical-protected-ready-source-alias")
        .unwrap();
    state
}

#[test]
fn source_origin_role_cardinality_rejects_ready_running_and_coordinate_duplicates() {
    fn duplicate_runtime(state: &SchedulerState, original: InstanceId) -> RuntimeInstance {
        let mut runtime = state.instances.0[&original].clone();
        runtime.id = InstanceId(state.instances.0.keys().next_back().unwrap().0 + 1);
        runtime.identity.instance = runtime.id.0;
        runtime
    }

    let mut duplicate_ready = protected_ready_source_alias_state();
    let original = *duplicate_ready.ready.0.keys().next().unwrap();
    let duplicate = duplicate_runtime(&duplicate_ready, original);
    let duplicate_id = duplicate.id;
    duplicate_ready.instances.0.insert(duplicate_id, duplicate);
    let sequence = duplicate_ready.next_sequence;
    duplicate_ready.next_sequence = SequenceId(sequence.0 + 1);
    duplicate_ready.ready.0.insert(
        duplicate_id,
        ReadyEntry::new(
            duplicate_id,
            duplicate_ready.ready.0[&original].enqueued_at,
            sequence,
        ),
    );
    assert!(duplicate_ready
        .assert_invariants("duplicate-ready-source-claimants")
        .is_err());

    let mut ready_running = protected_ready_source_alias_state();
    let original = *ready_running.ready.0.keys().next().unwrap();
    let queue = *ready_running
        .ownerships
        .0
        .values()
        .next()
        .unwrap()
        .service_queues
        .values()
        .next()
        .unwrap();
    let mut duplicate = duplicate_runtime(&ready_running, original);
    duplicate.status = InstanceStatus::Running;
    let duplicate_id = duplicate.id;
    ready_running.instances.0.insert(duplicate_id, duplicate);
    let mut running = crate::engine_v2::RunningEntry::new(duplicate_id, Vec::new());
    running.public_queue = Some(queue);
    ready_running.running.0.insert(duplicate_id, running);
    assert!(ready_running
        .assert_invariants("ready-running-source-claimants")
        .is_err());

    let mut wrong_coordinate = protected_live_source_alias_state();
    let original = *wrong_coordinate.running.0.keys().next().unwrap();
    wrong_coordinate
        .instances
        .0
        .get_mut(&original)
        .unwrap()
        .identity
        .iteration += 1;
    let signature = wrong_coordinate.normalized_signature();
    assert!(wrong_coordinate
        .assert_invariants("wrong-source-lifecycle-coordinate")
        .is_err());
    assert!(wrong_coordinate
        .apply_delta(&TransitionDelta::default())
        .is_err());
    assert_eq!(wrong_coordinate.normalized_signature(), signature);
    assert!(wrong_coordinate
        .revert_delta(&TransitionDelta::default())
        .is_err());
    assert_eq!(wrong_coordinate.normalized_signature(), signature);
}

#[test]
fn closed_dqc_lifecycle_rejects_service_release_migration_and_detachment() {
    let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
        device: ResourceId(1),
        qubits: 2,
    };
    let make_state = || {
        let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership.clone())]);
        state
            .resources
            .insert_capacity(ResourceId(1), CapacityVector::new(0, 0, 0, 0, 10))
            .unwrap();
        state
            .resources
            .insert_capacity(ResourceId(2), CapacityVector::new(0, 0, 0, 0, 10))
            .unwrap();
        state
    };

    let mut service_migration = make_state();
    let NodeTemplate::Operation(mut service) = service_migration
        .program
        .template(TemplateId(2))
        .unwrap()
        .clone()
    else {
        unreachable!()
    };
    service.scheduling.demands.push(ResourceDemand::new(
        ResourceId(2),
        CapacityVector::new(0, 0, 0, 0, 2),
    ));
    service_migration
        .program
        .replace(TemplateId(2), NodeTemplate::Operation(service))
        .unwrap();
    let before = service_migration.normalized_signature();
    assert!(Kernel::step(&mut service_migration).is_err());
    assert_eq!(service_migration.normalized_signature(), before);

    let mut release_migration = make_state();
    let NodeTemplate::Release(mut release) = release_migration
        .program
        .template(TemplateId(3))
        .unwrap()
        .clone()
    else {
        unreachable!()
    };
    release.ownership = release.ownership.with_device(ResourceId(2));
    release_migration
        .program
        .replace(TemplateId(3), NodeTemplate::Release(release))
        .unwrap();
    let before = release_migration.normalized_signature();
    assert!(Kernel::step(&mut release_migration).is_err());
    assert_eq!(release_migration.normalized_signature(), before);

    let mut detached = make_state();
    detached.events = Default::default();
    let id = InstanceId(99);
    detached.instances.0.insert(
        id,
        RuntimeInstance {
            id,
            identity: LogicalOpId::new(JobId(1), TemplateId(3), 0, 0, 0, 99),
            template: TemplateId(3),
            status: InstanceStatus::Queued,
            remaining_work: WorkAmount::ZERO,
        },
    );
    detached.ready.0.insert(
        id,
        crate::engine_v2::ReadyEntry::new(id, Tick::ZERO, SequenceId(0)),
    );
    let before = detached.normalized_signature();
    assert!(Kernel::dispatch_to_fixed_point(&mut detached).is_err());
    assert_eq!(detached.normalized_signature(), before);
}

#[test]
fn future_reachable_protected_dqc_service_requires_a_closed_lifecycle_on_load() {
    let mut state = SchedulerState::default();
    fixtures::operation(
        &mut state,
        1,
        vec![],
        5,
        ResourceClass::Dqc,
        CandidateClass::Regular,
    );
    state.program.set_root(JobId(1), TemplateId(1)).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::new(10).unwrap(),
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    state.next_sequence = SequenceId(1);

    let before = state.normalized_signature();
    assert!(state.assert_invariants("future-program-load").is_err());
    assert_eq!(state.normalized_signature(), before);
}

pub(super) fn multi_service_lifecycle_state(children: Vec<TemplateId>) -> SchedulerState {
    let mut state = SchedulerState::default();
    let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
        device: ResourceId(1),
        qubits: 2,
    };
    state
        .program
        .insert(
            TemplateId(1),
            NodeTemplate::Acquire(crate::engine_v2::AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    for service in [2, 3] {
        fixtures::operation(
            &mut state,
            service,
            vec![],
            1,
            ResourceClass::Dqc,
            CandidateClass::Regular,
        );
    }
    state
        .program
        .insert(
            TemplateId(4),
            NodeTemplate::Release(crate::engine_v2::ReleaseTemplate { ownership }),
        )
        .unwrap();
    state
        .program
        .register_dqc_lifecycle(crate::engine_v2::DqcOwnershipLifecycle {
            acquire: TemplateId(1),
            services: vec![TemplateId(2), TemplateId(3)],
            release: TemplateId(4),
        })
        .unwrap();
    state
        .program
        .insert(
            TemplateId(5),
            NodeTemplate::Sequence(SequenceTemplate::new(children)),
        )
        .unwrap();
    state.program.set_root(JobId(1), TemplateId(5)).unwrap();
    state
}

#[test]
fn lifecycle_validation_is_bidirectional_ordered_and_public_delta_closed() {
    let valid = multi_service_lifecycle_state(vec![
        TemplateId(1),
        TemplateId(2),
        TemplateId(3),
        TemplateId(4),
    ]);
    valid.assert_invariants("valid-multi-service").unwrap();

    for mut malformed in [
        multi_service_lifecycle_state(vec![
            TemplateId(1),
            TemplateId(3),
            TemplateId(2),
            TemplateId(4),
        ]),
        multi_service_lifecycle_state(Vec::new()),
    ] {
        let before = malformed.normalized_signature();
        assert!(malformed.assert_invariants("malformed-lifecycle").is_err());
        assert!(malformed.apply_delta(&TransitionDelta::default()).is_err());
        assert_eq!(malformed.normalized_signature(), before);
        assert!(malformed.revert_delta(&TransitionDelta::default()).is_err());
        assert_eq!(malformed.normalized_signature(), before);
    }

    let mut wrong_resource = multi_service_lifecycle_state(vec![
        TemplateId(1),
        TemplateId(2),
        TemplateId(3),
        TemplateId(4),
    ]);
    let NodeTemplate::Operation(mut service) = wrong_resource
        .program
        .template(TemplateId(2))
        .unwrap()
        .clone()
    else {
        unreachable!()
    };
    service.scheduling.resource = ResourceClass::Cpu;
    wrong_resource
        .program
        .replace(TemplateId(2), NodeTemplate::Operation(service))
        .unwrap();
    assert!(wrong_resource
        .assert_invariants("wrong-lifecycle-resource")
        .is_err());

    let mut wrong_acquire = multi_service_lifecycle_state(vec![
        TemplateId(1),
        TemplateId(2),
        TemplateId(3),
        TemplateId(4),
    ]);
    fixtures::operation(
        &mut wrong_acquire,
        6,
        vec![],
        1,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    let replacement = wrong_acquire
        .program
        .template(TemplateId(6))
        .unwrap()
        .clone();
    wrong_acquire
        .program
        .replace(TemplateId(1), replacement)
        .unwrap();
    assert!(wrong_acquire
        .assert_invariants("wrong-lifecycle-acquire-kind")
        .is_err());

    let mut duplicate = multi_service_lifecycle_state(vec![
        TemplateId(1),
        TemplateId(2),
        TemplateId(3),
        TemplateId(4),
    ]);
    let ownership = crate::engine_v2::OwnershipTemplate::DqcExclusive {
        device: ResourceId(1),
        qubits: 2,
    };
    duplicate
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Acquire(crate::engine_v2::AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    duplicate
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Release(crate::engine_v2::ReleaseTemplate { ownership }),
        )
        .unwrap();
    assert!(duplicate
        .program
        .register_dqc_lifecycle(crate::engine_v2::DqcOwnershipLifecycle {
            acquire: TemplateId(6),
            services: vec![TemplateId(2)],
            release: TemplateId(7),
        })
        .is_err());
}

#[test]
fn multiple_due_controller_groups_ignore_duplicate_timeout_identity_and_round_trip() {
    let mut state = SchedulerState::default();
    for controller in [ResourceId(9), ResourceId(10)] {
        state
            .resources
            .insert_capacity(controller, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    state
        .resources
        .insert_fixed_batch(ResourceId(20), 4, DurationTick::ZERO, WorkAmount::new(1))
        .unwrap();
    for (template, instance, controller, sequence) in
        [(1, 1, ResourceId(9), 0), (2, 2, ResourceId(10), 1)]
    {
        fixtures::operation(
            &mut state,
            template,
            vec![
                ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(20), CapacityVector::ZERO).with_batch(
                    crate::engine_v2::BatchDemand::new(CohortId(u64::from(controller.0))),
                ),
            ],
            99,
            ResourceClass::DqcCtrl,
            CandidateClass::Batch,
        );
        fixtures::queue(&mut state, instance, instance as i64, template, sequence);
    }
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let timeouts = state
        .events
        .iter()
        .filter_map(|event| match event.payload {
            EventPayload::BatchTimeout(timeout) => Some(timeout),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(timeouts.len(), 1);
    let stale = timeouts[0];
    state.events.push(ScheduledEvent::new(
        stale.at,
        state.next_sequence,
        EventPayload::BatchTimeout(stale),
    ));
    state.next_sequence = SequenceId(state.next_sequence.0 + 1);

    let before = state.normalized_signature();
    let formation = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), before);

    let batch_ids = formation
        .running
        .iter()
        .filter_map(|edit| edit.after.as_ref())
        .filter_map(|running| running.batch_trace.as_ref())
        .map(|trace| match trace.queue.origin {
            crate::engine_v2::PublicQueueOrigin::Batch(origin) => origin.batch,
            crate::engine_v2::PublicQueueOrigin::Source(_) => {
                panic!("independent batch trace has a source origin")
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(batch_ids.len(), 2);
    assert_ne!(batch_ids[0], batch_ids[1]);
    let mut forged = formation.clone();
    let first_trace = forged
        .running
        .iter_mut()
        .filter_map(|edit| edit.after.as_mut())
        .find_map(|running| running.batch_trace.as_mut())
        .expect("first independent batch trace");
    let crate::engine_v2::PublicQueueOrigin::Batch(mut origin) = first_trace.queue.origin else {
        panic!("independent batch trace has a source origin")
    };
    origin.batch = batch_ids[1];
    first_trace.queue.origin = crate::engine_v2::PublicQueueOrigin::Batch(origin);
    let forged_error = state.apply_delta(&forged).unwrap_err();
    assert!(matches!(
        forged_error,
        crate::engine_v2::EngineV2Error::KernelInvariant {
            phase: "transition-delta",
            ref message,
        } if message == "batch running member diverges from formation provenance"
    ));
    assert_eq!(state.normalized_signature(), before);

    state.apply_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), after);
    assert!(state.events.iter().all(|event| event.key.at >= state.now));
    fixtures::run_microsteps(&mut state);
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 2);
}

#[test]
fn public_delta_rejects_timeout_key_identity_mismatch_without_mutation() {
    let mut state = SchedulerState {
        now: Tick::new(10).unwrap(),
        ..SchedulerState::default()
    };
    let mut delta = TransitionDelta::default();
    delta.scheduled.push(ScheduledEvent::new(
        Tick::new(10).unwrap(),
        SequenceId(0),
        EventPayload::BatchTimeout(crate::engine_v2::BatchTimeoutEvent {
            resource: ResourceId(20),
            compatibility: CohortId(9),
            head: crate::engine_v2::AllocationId(1),
            at: Tick::new(9).unwrap(),
        }),
    ));
    delta.sequence = Some(ValueChange::new(SequenceId(0), SequenceId(1)));
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn lifecycle_cardinality_rejects_endpoints_repeated_by_a_counted_loop() {
    let mut state = multi_service_lifecycle_state(vec![TemplateId(6), TemplateId(4)]);
    state
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
                TemplateId(3),
            ])),
        )
        .unwrap();
    state
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Loop(crate::engine_v2::LoopTemplate::new(TemplateId(7), 2)),
        )
        .unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::new(10).unwrap(),
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    state.next_sequence = SequenceId(1);
    let before = state.normalized_signature();

    assert!(state.program.validate().is_err());
    assert!(state.assert_invariants("counted-lifecycle").is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), before);
}

pub(super) fn assert_lifecycle_program_rejected(mut state: SchedulerState) {
    let before = state.normalized_signature();
    assert!(state.program.validate().is_err());
    assert!(state.assert_invariants("lifecycle-cardinality").is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn lifecycle_cardinality_closes_loops_conditionals_retries_and_nested_sequences() {
    let mut service_loop = multi_service_lifecycle_state(vec![TemplateId(1), TemplateId(6)]);
    service_loop
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(2),
                TemplateId(3),
                TemplateId(4),
            ])),
        )
        .unwrap();
    service_loop
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Loop(crate::engine_v2::LoopTemplate::new(TemplateId(7), 2)),
        )
        .unwrap();
    assert_lifecycle_program_rejected(service_loop);

    for bound in [Some(0), None] {
        let mut looped = multi_service_lifecycle_state(vec![TemplateId(6)]);
        looped
            .program
            .insert(
                TemplateId(7),
                NodeTemplate::Sequence(SequenceTemplate::new(vec![
                    TemplateId(1),
                    TemplateId(2),
                    TemplateId(3),
                    TemplateId(4),
                ])),
            )
            .unwrap();
        let template = match bound {
            Some(count) => crate::engine_v2::LoopTemplate::new(TemplateId(7), count),
            None => crate::engine_v2::LoopTemplate::runtime(TemplateId(7)),
        };
        looped
            .program
            .insert(TemplateId(6), NodeTemplate::Loop(template))
            .unwrap();
        assert_lifecycle_program_rejected(looped);
    }

    let mut conditional =
        multi_service_lifecycle_state(vec![TemplateId(1), TemplateId(6), TemplateId(4)]);
    conditional
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(2), TemplateId(3)])),
        )
        .unwrap();
    conditional
        .program
        .insert(
            TemplateId(8),
            NodeTemplate::Sequence(SequenceTemplate::new(Vec::new())),
        )
        .unwrap();
    conditional
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Conditional(crate::engine_v2::ConditionalTemplate::new(vec![
                TemplateId(7),
                TemplateId(8),
            ])),
        )
        .unwrap();
    assert_lifecycle_program_rejected(conditional);

    let mut extra_branch = multi_service_lifecycle_state(vec![TemplateId(6)]);
    extra_branch
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
                TemplateId(3),
                TemplateId(4),
            ])),
        )
        .unwrap();
    extra_branch
        .program
        .insert(
            TemplateId(8),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(7), TemplateId(7)])),
        )
        .unwrap();
    extra_branch
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Conditional(crate::engine_v2::ConditionalTemplate::new(vec![
                TemplateId(7),
                TemplateId(8),
            ])),
        )
        .unwrap();
    assert_lifecycle_program_rejected(extra_branch);

    let mut retry = multi_service_lifecycle_state(vec![TemplateId(6)]);
    retry
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
                TemplateId(3),
                TemplateId(4),
            ])),
        )
        .unwrap();
    retry
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
                body: TemplateId(7),
                max_attempts: 2,
            }),
        )
        .unwrap();
    assert_lifecycle_program_rejected(retry);

    for (root, body) in [
        (
            vec![TemplateId(6), TemplateId(4)],
            vec![TemplateId(1), TemplateId(2), TemplateId(3)],
        ),
        (
            vec![TemplateId(1), TemplateId(6)],
            vec![TemplateId(2), TemplateId(3), TemplateId(4)],
        ),
    ] {
        let mut split_retry = multi_service_lifecycle_state(root);
        split_retry
            .program
            .insert(
                TemplateId(7),
                NodeTemplate::Sequence(SequenceTemplate::new(body)),
            )
            .unwrap();
        split_retry
            .program
            .insert(
                TemplateId(6),
                NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
                    body: TemplateId(7),
                    max_attempts: 2,
                }),
            )
            .unwrap();
        assert_lifecycle_program_rejected(split_retry);
    }

    let make_exact = |wrapper: NodeTemplate| {
        let mut state = multi_service_lifecycle_state(vec![TemplateId(6)]);
        state
            .program
            .insert(
                TemplateId(7),
                NodeTemplate::Sequence(SequenceTemplate::new(vec![
                    TemplateId(1),
                    TemplateId(2),
                    TemplateId(3),
                    TemplateId(4),
                ])),
            )
            .unwrap();
        state.program.insert(TemplateId(6), wrapper).unwrap();
        state
    };
    make_exact(NodeTemplate::Loop(crate::engine_v2::LoopTemplate::new(
        TemplateId(7),
        1,
    )))
    .program
    .validate()
    .unwrap();
    make_exact(NodeTemplate::Conditional(
        crate::engine_v2::ConditionalTemplate::new(vec![TemplateId(7), TemplateId(7)]),
    ))
    .program
    .validate()
    .unwrap();

    let mut distinct_conditional = multi_service_lifecycle_state(vec![TemplateId(6)]);
    for (template, children) in [
        (
            TemplateId(7),
            vec![TemplateId(1), TemplateId(2), TemplateId(3), TemplateId(4)],
        ),
        (TemplateId(8), vec![TemplateId(1), TemplateId(9)]),
        (
            TemplateId(9),
            vec![TemplateId(2), TemplateId(3), TemplateId(4)],
        ),
    ] {
        distinct_conditional
            .program
            .insert(
                template,
                NodeTemplate::Sequence(SequenceTemplate::new(children)),
            )
            .unwrap();
    }
    distinct_conditional
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Conditional(crate::engine_v2::ConditionalTemplate::new(vec![
                TemplateId(7),
                TemplateId(8),
            ])),
        )
        .unwrap();
    distinct_conditional.program.validate().unwrap();
    make_exact(NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
        body: TemplateId(7),
        max_attempts: 1,
    }))
    .program
    .validate()
    .unwrap();

    let mut nested = multi_service_lifecycle_state(vec![TemplateId(6)]);
    nested
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(1), TemplateId(8)])),
        )
        .unwrap();
    nested
        .program
        .insert(
            TemplateId(8),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(2),
                TemplateId(3),
                TemplateId(4),
            ])),
        )
        .unwrap();
    nested
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(7)])),
        )
        .unwrap();
    nested.program.validate().unwrap();
}

#[test]
fn retry_zero_cannot_hide_lifecycle_endpoints_and_public_validation_is_atomic() {
    let exact = vec![TemplateId(1), TemplateId(2), TemplateId(3), TemplateId(4)];
    for (retry_body, root) in [
        (Vec::new(), vec![TemplateId(7), TemplateId(8)]),
        (exact.clone(), vec![TemplateId(7), TemplateId(8)]),
        (
            vec![TemplateId(1), TemplateId(2)],
            vec![TemplateId(8), TemplateId(7)],
        ),
        (
            vec![TemplateId(3), TemplateId(4)],
            vec![TemplateId(7), TemplateId(8)],
        ),
    ] {
        let mut state = multi_service_lifecycle_state(vec![TemplateId(6)]);
        state
            .program
            .insert(
                TemplateId(7),
                NodeTemplate::Sequence(SequenceTemplate::new(exact.clone())),
            )
            .unwrap();
        state
            .program
            .insert(
                TemplateId(9),
                NodeTemplate::Sequence(SequenceTemplate::new(retry_body)),
            )
            .unwrap();
        state
            .program
            .insert(
                TemplateId(8),
                NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
                    body: TemplateId(9),
                    max_attempts: 0,
                }),
            )
            .unwrap();
        state
            .program
            .insert(
                TemplateId(6),
                NodeTemplate::Sequence(SequenceTemplate::new(root)),
            )
            .unwrap();
        state.events.push(ScheduledEvent::new(
            Tick::new(10).unwrap(),
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        ));
        state.next_sequence = SequenceId(1);
        assert_lifecycle_program_rejected(state);
    }

    for attempts in [1, 2] {
        let mut empty = multi_service_lifecycle_state(vec![TemplateId(7), TemplateId(6)]);
        empty
            .program
            .insert(
                TemplateId(8),
                NodeTemplate::Sequence(SequenceTemplate::new(Vec::new())),
            )
            .unwrap();
        empty
            .program
            .insert(
                TemplateId(7),
                NodeTemplate::Sequence(SequenceTemplate::new(vec![
                    TemplateId(1),
                    TemplateId(2),
                    TemplateId(3),
                    TemplateId(4),
                ])),
            )
            .unwrap();
        empty
            .program
            .insert(
                TemplateId(6),
                NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
                    body: TemplateId(8),
                    max_attempts: attempts,
                }),
            )
            .unwrap();
        empty.program.validate().unwrap();
    }

    let mut once = multi_service_lifecycle_state(vec![TemplateId(6)]);
    once.program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
                TemplateId(3),
                TemplateId(4),
            ])),
        )
        .unwrap();
    once.program
        .insert(
            TemplateId(6),
            NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
                body: TemplateId(7),
                max_attempts: 1,
            }),
        )
        .unwrap();
    once.program.validate().unwrap();

    let mut repeated = multi_service_lifecycle_state(vec![TemplateId(6)]);
    repeated
        .program
        .insert(
            TemplateId(7),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TemplateId(1),
                TemplateId(2),
                TemplateId(3),
                TemplateId(4),
            ])),
        )
        .unwrap();
    repeated
        .program
        .insert(
            TemplateId(6),
            NodeTemplate::Retry(crate::engine_v2::RetryTemplate {
                body: TemplateId(7),
                max_attempts: 2,
            }),
        )
        .unwrap();
    assert_lifecycle_program_rejected(repeated);
}

#[test]
fn public_delta_rejects_timeout_for_detached_resource_without_mutation() {
    let mut state = SchedulerState::default();
    let timeout = crate::engine_v2::BatchTimeoutEvent {
        resource: ResourceId(99),
        compatibility: CohortId(9),
        head: crate::engine_v2::AllocationId(1),
        at: Tick::new(10).unwrap(),
    };
    let mut delta = TransitionDelta::default();
    delta.scheduled.push(ScheduledEvent::new(
        timeout.at,
        SequenceId(0),
        EventPayload::BatchTimeout(timeout),
    ));
    delta.sequence = Some(ValueChange::new(SequenceId(0), SequenceId(1)));
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

pub(super) fn timeout_state_with_issued_token(
) -> (SchedulerState, crate::engine_v2::BatchTimeoutEvent) {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let timeout = state
        .events
        .iter()
        .find_map(|event| match event.payload {
            EventPayload::BatchTimeout(timeout) => Some(timeout),
            _ => None,
        })
        .unwrap();
    (state, timeout)
}

pub(super) fn timeout_schedule_delta(
    state: &SchedulerState,
    timeout: crate::engine_v2::BatchTimeoutEvent,
) -> TransitionDelta {
    let mut delta = TransitionDelta::default();
    delta.scheduled.push(ScheduledEvent::new(
        timeout.at,
        state.next_sequence,
        EventPayload::BatchTimeout(timeout),
    ));
    delta.sequence = Some(ValueChange::new(
        state.next_sequence,
        SequenceId(state.next_sequence.0 + 1),
    ));
    delta
}

#[test]
fn timeout_identity_is_closed_against_projected_batch_journals() {
    for mutate in [
        |mut timeout: crate::engine_v2::BatchTimeoutEvent| {
            timeout.head = crate::engine_v2::AllocationId(999);
            timeout
        },
        |mut timeout: crate::engine_v2::BatchTimeoutEvent| {
            timeout.compatibility = CohortId(timeout.compatibility.0 + 1);
            timeout
        },
        |mut timeout: crate::engine_v2::BatchTimeoutEvent| {
            timeout.at = timeout
                .at
                .checked_add(DurationTick::new(1).unwrap())
                .unwrap();
            timeout
        },
    ] {
        let (mut state, issued) = timeout_state_with_issued_token();
        let delta = timeout_schedule_delta(&state, mutate(issued));
        let before = state.normalized_signature();
        assert!(state.apply_delta(&delta).is_err());
        assert_eq!(state.normalized_signature(), before);
    }

    let mut non_batch = SchedulerState::default();
    non_batch
        .resources
        .insert_capacity(ResourceId(20), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let detached = crate::engine_v2::BatchTimeoutEvent {
        resource: ResourceId(20),
        compatibility: CohortId(9),
        head: crate::engine_v2::AllocationId(1),
        at: Tick::new(10).unwrap(),
    };
    let delta = timeout_schedule_delta(&non_batch, detached);
    let before = non_batch.normalized_signature();
    assert!(non_batch.apply_delta(&delta).is_err());
    assert_eq!(non_batch.normalized_signature(), before);

    let (mut loaded, issued) = timeout_state_with_issued_token();
    let mut never_issued = issued;
    never_issued.head = crate::engine_v2::AllocationId(999);
    loaded.events.push(ScheduledEvent::new(
        never_issued.at,
        loaded.next_sequence,
        EventPayload::BatchTimeout(never_issued),
    ));
    loaded.next_sequence = SequenceId(loaded.next_sequence.0 + 1);
    assert!(loaded.assert_invariants("never-issued-timeout").is_err());

    let (mut revert_state, issued) = timeout_state_with_issued_token();
    let mut never_issued = issued;
    never_issued.compatibility = CohortId(999);
    let mut malformed_revert = TransitionDelta::default();
    malformed_revert.consumed.push(ScheduledEvent::new(
        never_issued.at,
        SequenceId(999),
        EventPayload::BatchTimeout(never_issued),
    ));
    let before = revert_state.normalized_signature();
    assert!(revert_state.revert_delta(&malformed_revert).is_err());
    assert_eq!(revert_state.normalized_signature(), before);
}

#[test]
fn issued_obsolete_timeout_duplicates_remain_harmless_and_reversible() {
    let (mut state, issued) = timeout_state_with_issued_token();
    Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, issued.at);
    let delta = timeout_schedule_delta(&state, issued);
    let before = state.normalized_signature();

    state.apply_delta(&delta).unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
    Kernel::step(&mut state).unwrap();
    assert!(state.events.iter().all(|event| event.key.at >= state.now));
}
