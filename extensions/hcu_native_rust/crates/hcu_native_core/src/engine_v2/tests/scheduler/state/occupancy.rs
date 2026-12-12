use super::*;

#[test]
fn bounded_running_queue_recurrence_churn_is_allocation_free_after_warmup() {
    fn queue(sequence: u64) -> QueueIdentity {
        QueueIdentity {
            enqueued_at: Tick::new(i128::from(sequence)).unwrap(),
            sequence: SequenceId(sequence),
            origin: crate::engine_v2::PublicQueueOrigin::Source(
                crate::engine_v2::SourceQueueOrigin {
                    job: JobId(7),
                    template: TemplateId(3),
                    iteration: sequence,
                    branch: 0,
                    attempt: 0,
                    enqueue_instance: InstanceId(sequence),
                },
            ),
        }
    }

    fn running(sequence: u64) -> RunningEntry {
        let mut running = RunningEntry::new(InstanceId(sequence), Vec::new());
        running.public_queue = Some(queue(sequence));
        running
    }

    let mut index = super::super::RunningPublicQueueIndex::default();
    let mut resident = running(1);
    index.transition(resident.instance, None, Some(&resident));

    let before = crate::test_allocator::snapshot();
    for sequence in 2..66_u64 {
        let next = running(sequence);
        index.transition(InstanceId(1), Some(&resident), Some(&next));
        resident = next;
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(
        allocation.allocation_calls, 0,
        "bounded exact public-queue index churn rebuilt heap nodes: {allocation:?}"
    );
    assert!(index.is_occupied(queue(65)));
}

#[test]
fn bounded_scalar_sequence_recurrence_churn_is_allocation_free_after_warmup() {
    let mut occupancy = ScalarSequenceOccupancyIndex::default();
    let mut scheduler = SequenceId(1);
    let mut public = SequenceId(101);
    occupancy
        .transition_claims(&[], &[scheduler], &[], &[public])
        .unwrap();

    let before = crate::test_allocator::snapshot();
    for ordinal in 2..66_u64 {
        let next_scheduler = SequenceId(ordinal);
        let next_public = SequenceId(ordinal + 100);
        occupancy
            .transition_claims(&[scheduler], &[next_scheduler], &[public], &[next_public])
            .unwrap();
        scheduler = next_scheduler;
        public = next_public;
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(
        allocation.allocation_calls, 0,
        "bounded exact scalar-sequence churn rebuilt heap nodes: {allocation:?}"
    );
    assert_eq!(occupancy.scheduler.get(&scheduler), Some(&1));
    assert_eq!(occupancy.public.get(&public), Some(&1));
}

#[test]
fn executable_index_plan_selects_grouped_chain_endpoints_in_both_directions() {
    let keys = [2_u16, 2, 5, 5];

    assert_eq!(
        super::super::executable::final_edit_ordinals_for_test(&keys, true).0,
        vec![1, 3]
    );
    assert_eq!(
        super::super::executable::final_edit_ordinals_for_test(&keys, false).0,
        vec![0, 2]
    );
}

#[test]
fn executable_index_plan_is_direction_exact_and_spills_without_a_cardinality_limit() {
    let mut keys = (0_u16..12).rev().collect::<Vec<_>>();
    keys.extend((0_u16..12).filter(|key| key % 2 == 0));
    keys.extend((0_u16..12).rev().filter(|key| key % 2 == 1));

    let (applying, applying_spilled) =
        super::super::executable::final_edit_ordinals_for_test(&keys, true);
    let (reverting, reverting_spilled) =
        super::super::executable::final_edit_ordinals_for_test(&keys, false);

    assert!(applying_spilled);
    assert!(reverting_spilled);
    assert_eq!(
        applying
            .iter()
            .map(|ordinal| (keys[*ordinal], *ordinal))
            .collect::<Vec<_>>(),
        (0_u16..12)
            .map(|key| {
                let ordinal = keys
                    .iter()
                    .rposition(|candidate| *candidate == key)
                    .expect("every key has an edit");
                (key, ordinal)
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(
        reverting
            .iter()
            .map(|ordinal| (keys[*ordinal], *ordinal))
            .collect::<Vec<_>>(),
        (0_u16..12)
            .map(|key| {
                let ordinal = keys
                    .iter()
                    .position(|candidate| *candidate == key)
                    .expect("every key has an edit");
                (key, ordinal)
            })
            .collect::<Vec<_>>()
    );
}

#[test]
fn scalar_sequence_occupancy_preserves_exact_claim_multiplicity() {
    let scheduler = SequenceId(11);
    let public = SequenceId(17);
    let mut occupancy = ScalarSequenceOccupancyIndex::default();

    occupancy
        .transition_claims(&[], &[scheduler, scheduler], &[], &[public, public])
        .unwrap();
    assert_eq!(occupancy.scheduler.get(&scheduler), Some(&2));
    assert_eq!(occupancy.public.get(&public), Some(&2));

    occupancy
        .transition_claims(&[scheduler], &[], &[public], &[])
        .unwrap();
    assert_eq!(occupancy.scheduler.get(&scheduler), Some(&1));
    assert_eq!(occupancy.public.get(&public), Some(&1));

    occupancy
        .transition_claims(&[scheduler], &[], &[public], &[])
        .unwrap();
    assert!(!occupancy.scheduler.contains_key(&scheduler));
    assert!(!occupancy.public.contains_key(&public));
}

#[test]
fn scalar_sequence_occupancy_preserves_resident_transaction_local_claim_churn() {
    let sequence = SequenceId(23);
    let mut occupancy = ScalarSequenceOccupancyIndex::default();
    occupancy
        .transition_claims(&[], &[sequence], &[], &[])
        .unwrap();

    occupancy
        .transition_claims(&[sequence], &[sequence], &[], &[])
        .unwrap();

    assert_eq!(occupancy.scheduler.get(&sequence), Some(&1));
}

#[test]
#[ignore = "release-only isolated allocation ablation"]
fn scalar_sequence_claim_projection_borrows_heap_backed_endpoints() {
    let instance_id = InstanceId(1);
    let runtime = instance(instance_id);
    let public_sequence = SequenceId(3);
    let public_queue =
        QueueIdentity::source(&runtime, runtime.template, Tick::ZERO, public_sequence);
    let mut running = RunningEntry::new(
        instance_id,
        vec![Allocation {
            id: AllocationId(1),
            resource: ResourceId(2),
            instance: instance_id,
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: None,
            lock: None,
            affinity: None,
            started_at: Tick::ZERO,
        }],
    );
    running.public_queue = Some(public_queue);
    let mut state = SchedulerState::default();
    state.running.0.insert(instance_id, running.clone());
    let delta = TransitionDelta {
        running: vec![RunningEdit {
            instance: instance_id,
            before: Some(running.clone()),
            after: Some(running),
        }],
        ..TransitionDelta::default()
    };
    let (outgoing, incoming) = state.scalar_sequence_claim_transition(&delta, true);
    assert_eq!(outgoing.public.as_slice(), &[public_sequence]);
    assert_eq!(incoming.public.as_slice(), &[public_sequence]);
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        std::hint::black_box(state.scalar_sequence_claim_transition(&delta, true));
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
#[ignore = "release-only executable-index commit allocation guard"]
fn executable_index_commit_does_not_clone_transition_endpoints() {
    const ITERATIONS: usize = 128;

    let runtime = instance(InstanceId(1));
    let ready = ReadyEntry::new(runtime.id, Tick::ZERO, SequenceId(7));
    let delta = TransitionDelta {
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: None,
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: None,
            after: Some(ready.clone()),
        }],
        ..TransitionDelta::default()
    };
    let mut expected = SchedulerState::default();
    install_instance_program_for_setup(&mut expected);
    expected.instances.0.insert(runtime.id, runtime);
    expected.ready.0.insert(ready.instance, ready);
    expected.rebuild_executable_indexes_for_setup();
    let expected_indexes = expected.executable_indexes_for_test();
    let expected_occupancy = expected.scalar_sequence_occupancy.clone();

    let mut states = (0..ITERATIONS)
        .map(|_| {
            let mut state = SchedulerState::default();
            install_instance_program_for_setup(&mut state);
            state
        })
        .collect::<Vec<_>>();
    let before = crate::test_allocator::snapshot();

    for state in &mut states {
        state.commit_executable_indexes(&delta, true).unwrap();
        std::hint::black_box(&state.scalar_sequence_occupancy);
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    for state in &states {
        assert_eq!(state.executable_indexes_for_test(), expected_indexes);
        assert_eq!(state.scalar_sequence_occupancy, expected_occupancy);
    }
    assert!(
        allocation.allocation_calls <= u64::try_from(ITERATIONS * 5).unwrap(),
        "executable-index commit exceeded five allocations per iteration: {allocation:?}"
    );
    assert_eq!(
        allocation.deallocation_calls, 0,
        "executable-index commit created transient allocations: {allocation:?}"
    );
    assert_eq!(
        allocation.deallocated_bytes, 0,
        "executable-index commit moved transient endpoint bytes: {allocation:?}"
    );
}

#[test]
fn scalar_sequence_occupancy_rejects_missing_outgoing_claim_even_when_readded() {
    let sequence = SequenceId(23);
    let occupancy = ScalarSequenceOccupancyIndex::default();

    let error = occupancy
        .preflight_transition_claims(&[sequence], &[sequence], &[], &[])
        .unwrap_err();

    assert!(error.to_string().contains("underflow"), "{error}");
}

#[test]
fn scalar_sequence_occupancy_composes_merged_chains_and_cross_domain_transfers() {
    let first = SequenceId(23);
    let intermediate = SequenceId(24);
    let final_sequence = SequenceId(25);
    let mut occupancy = ScalarSequenceOccupancyIndex::default();
    occupancy
        .transition_claims(&[], &[first], &[], &[])
        .unwrap();

    occupancy
        .transition_claims(&[first], &[final_sequence], &[], &[])
        .unwrap();
    assert!(!occupancy.scheduler.contains_key(&first));
    assert!(!occupancy.scheduler.contains_key(&intermediate));
    assert_eq!(occupancy.scheduler.get(&final_sequence), Some(&1));

    occupancy
        .transition_claims(&[final_sequence], &[], &[], &[final_sequence])
        .unwrap();
    assert!(!occupancy.scheduler.contains_key(&final_sequence));
    assert_eq!(occupancy.public.get(&final_sequence), Some(&1));
}

#[test]
fn scalar_sequence_occupancy_counts_every_canonical_claim_slot() {
    let runtime = instance(InstanceId(1));
    let scheduler = SequenceId(77);
    let public = SequenceId(88);
    let queue = QueueIdentity::source(&runtime, runtime.template, Tick::ZERO, public);
    let event = ScheduledEvent::new(Tick::ZERO, scheduler, EventPayload::Complete(runtime.id));
    let member = BatchMemberView {
        allocation: AllocationId(1),
        instance: runtime.id,
        compatibility: CohortId(1),
        enqueued_at: Tick::ZERO,
        work: WorkAmount::new(1),
    };
    let key = BatchFormationKey::new(ResourceId(9), WindowId(1));
    let logical = runtime.identity.clone();

    let ready = ReadyEntry::new(runtime.id, Tick::ZERO, scheduler).with_public_queue(queue);
    let mut running = RunningEntry::new(runtime.id, Vec::new());
    running.public_queue = Some(queue);
    running.batch_trace = Some(BatchTraceDescriptor {
        source: "batch".to_string(),
        stage_signature: "batch:test".to_string(),
        resource_label: "device".to_string(),
        queue,
        started_at: Tick::ZERO,
        duration: DurationTick::new(1).unwrap(),
        capacity_units: 1,
        queue_area_ticks: 0,
    });
    let ownership = OwnershipRecord {
        key: OwnershipKey::new(JobId(7), ResourceId(9)),
        owner_instance: runtime.id,
        acquire_template: TemplateId(4),
        service_templates: vec![TemplateId(5), TemplateId(6)],
        release_template: TemplateId(7),
        template: OwnershipTemplate::DqcMultiprogrammed {
            device: ResourceId(9),
            qubits: 1,
        },
        allocations: Vec::new(),
        public_lane: LaneId(0),
        service_queues: BTreeMap::from([(TemplateId(5), queue), (TemplateId(6), queue)]),
    };
    let formation = BatchFormationProvenance {
        key,
        compatibility: CohortId(1),
        reason: BatchFormationReason::Capacity,
        evidence: BatchFormationEvidence::Capacity {
            eligible_count: 2,
            max_size: 2,
        },
        leader: runtime.id,
        members: vec![runtime.id, InstanceId(2)],
        member_allocations: vec![AllocationId(1), AllocationId(2)],
        controller: ResourceId(9),
        physical_allocation: Allocation {
            id: AllocationId(3),
            resource: ResourceId(9),
            instance: runtime.id,
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: None,
            lock: None,
            affinity: None,
            started_at: Tick::ZERO,
        },
        formed_at: Tick::ZERO,
        formed_work: WorkAmount::new(1),
        duration: DurationTick::new(1).unwrap(),
        completion_at: Tick::new(1).unwrap(),
        completion_sequences: BTreeMap::from([(runtime.id, scheduler), (InstanceId(2), scheduler)]),
        queue,
        resource_label: "device".to_string(),
        capacity_units: 1,
    };
    let anchor = BatchCompletionAnchor {
        resource: key.resource,
        batch: key.batch,
        eligible_count: 2,
        members: vec![runtime.id, InstanceId(2)],
        events: vec![event.clone(), event.clone()],
    };
    let issuance = BatchCompletionIssuance {
        key,
        members: vec![
            BatchCompletionIssuanceMember {
                member: member.clone(),
                logical: logical.clone(),
                event: event.clone(),
            },
            BatchCompletionIssuanceMember {
                member: member.clone(),
                logical: logical.clone(),
                event: event.clone(),
            },
        ],
    };
    let dependency = BatchCompletionDependency {
        key: BatchCompletionDependencyKey::new(key, 0, member.allocation),
        member,
        logical,
        event: event.clone(),
    };

    let mut claims = ScalarSequenceClaims::default();
    claims.ready(&ready);
    claims.running(&running);
    claims.ownership(&ownership);
    claims.batch_formation(&formation);
    claims.batch_completion_anchor(&anchor);
    claims.batch_completion_issuance(&issuance);
    claims.batch_completion_dependency(&dependency);

    let mut occupancy = ScalarSequenceOccupancyIndex::default();
    occupancy
        .transition_claims(&[], &claims.scheduler, &[], &claims.public)
        .unwrap();
    let mut frontier = EventFrontier::default();
    frontier.push(event);
    assert_eq!(frontier.sequence_count(scheduler), 1);
    assert_eq!(occupancy.scheduler.get(&scheduler), Some(&8));
    assert_eq!(
        frontier.sequence_count(scheduler) + occupancy.scheduler[&scheduler],
        9
    );
    assert_eq!(occupancy.public.get(&public), Some(&6));
}

#[test]
fn canonical_commit_funnel_maintains_scalar_sequence_occupancy_on_replay() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    let runtime = instance(InstanceId(1));
    let event_sequence = SequenceId(7);
    let ready_sequence = SequenceId(8);
    let delta = TransitionDelta {
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            event_sequence,
            EventPayload::Arrive(JobId(7)),
        )],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: None,
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: None,
            after: Some(ReadyEntry::new(runtime.id, Tick::ZERO, ready_sequence)),
        }],
        ..TransitionDelta::default()
    };

    for applying in [true, false, true, false] {
        state.commit_delta(&delta, applying, false);
        state.validate_executable_indexes().unwrap();
        let expected = if applying { Some(&1) } else { None };
        assert_eq!(
            state.events.sequence_count(event_sequence),
            u64::from(applying)
        );
        assert_eq!(
            state
                .scalar_sequence_occupancy
                .scheduler
                .get(&ready_sequence),
            expected
        );
    }
}

#[test]
fn kernel_commit_reuses_preflighted_scalar_occupancy_projection() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    state.next_sequence = SequenceId(8);
    let runtime = instance(InstanceId(1));
    let ready_sequence = SequenceId(8);
    let delta = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(8), SequenceId(9))),
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: None,
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: None,
            after: Some(ReadyEntry::new(runtime.id, Tick::ZERO, ready_sequence)),
        }],
        ..TransitionDelta::default()
    };
    crate::engine_v2::scheduler::state::reset_scheduler_preflight_footprint();
    crate::engine_v2::scheduler::state::set_scalar_claim_projection_tracking(true);

    state.apply_kernel_planned_delta(&delta).unwrap();

    crate::engine_v2::scheduler::state::set_scalar_claim_projection_tracking(false);
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .scalar_claim_projection_calls,
        1,
        "commit must consume the exact projection certified by preflight"
    );
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .running_allocation_projections,
        1,
        "commit must consume the running-allocation projection certified by preflight"
    );
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .ownership_allocation_projections,
        1,
        "commit must consume the ownership-allocation projection certified by preflight"
    );
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .executable_index_plan_compilations,
        1,
        "preflight must compile one exact executable-index transition plan"
    );
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .executable_index_commit_rescans,
        0,
        "commit must consume compiled transition ordinals without rescanning the delta"
    );
    state.validate_executable_indexes().unwrap();

    crate::engine_v2::scheduler::state::reset_scheduler_preflight_footprint();
    crate::engine_v2::scheduler::state::set_scalar_claim_projection_tracking(true);
    state.revert_known_applied_delta(&delta).unwrap();

    crate::engine_v2::scheduler::state::set_scalar_claim_projection_tracking(false);
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .scalar_claim_projection_calls,
        1,
        "rollback commit must consume the exact projection certified by preflight"
    );
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .executable_index_plan_compilations,
        1,
        "rollback preflight must compile one exact reverse transition plan"
    );
    assert_eq!(
        crate::engine_v2::scheduler::state::scheduler_preflight_footprint()
            .executable_index_commit_rescans,
        0,
        "rollback commit must consume compiled reverse ordinals without rescanning the delta"
    );
    state.validate_executable_indexes().unwrap();
}

#[test]
fn scalar_occupancy_overflow_is_rejected_before_any_kernel_commit() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    state.next_sequence = SequenceId(8);
    let runtime = instance(InstanceId(1));
    let ready_sequence = SequenceId(8);
    let delta = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(8), SequenceId(9))),
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: None,
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: None,
            after: Some(ReadyEntry::new(runtime.id, Tick::ZERO, ready_sequence)),
        }],
        ..TransitionDelta::default()
    };
    state
        .scalar_sequence_occupancy
        .scheduler
        .insert(ready_sequence, u64::MAX);
    let before = state.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    let error = state.apply_kernel_planned_delta(&delta).unwrap_err();

    assert!(error.to_string().contains("sequence occupancy"), "{error}");
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(
        state.scalar_sequence_occupancy.scheduler[&ready_sequence],
        u64::MAX
    );
}

#[test]
fn cumulative_event_index_overflow_is_rejected_before_any_kernel_commit() {
    let mut state = SchedulerState::default();
    let resource = ResourceId(9);
    state
        .events
        .set_batch_timeout_generation_for_test(resource, u128::MAX - 1);
    let timeout = |head, at| BatchTimeoutEvent {
        resource,
        compatibility: CohortId(1),
        head: AllocationId(head),
        at,
    };
    let delta = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(2))),
        scheduled: vec![
            ScheduledEvent::new(
                Tick::new(1).unwrap(),
                SequenceId(0),
                EventPayload::BatchTimeout(timeout(1, Tick::new(1).unwrap())),
            ),
            ScheduledEvent::new(
                Tick::new(2).unwrap(),
                SequenceId(1),
                EventPayload::BatchTimeout(timeout(2, Tick::new(2).unwrap())),
            ),
        ],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    let error = state.apply_kernel_planned_delta(&delta).unwrap_err();

    assert!(error.to_string().contains("generation"), "{error}");
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(
        state.events.batch_timeout_generation(resource),
        u128::MAX - 1
    );
}

#[test]
fn scalar_occupancy_underflow_is_rejected_before_any_rollback_commit() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    state.next_sequence = SequenceId(8);
    let runtime = instance(InstanceId(1));
    let ready_sequence = SequenceId(8);
    let delta = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(8), SequenceId(9))),
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: None,
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: None,
            after: Some(ReadyEntry::new(runtime.id, Tick::ZERO, ready_sequence)),
        }],
        ..TransitionDelta::default()
    };
    state.commit_delta(&delta, true, false);
    state
        .scalar_sequence_occupancy
        .scheduler
        .remove(&ready_sequence);
    let before = state.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    let error = state.revert_known_applied_delta(&delta).unwrap_err();

    assert!(error.to_string().contains("sequence occupancy"), "{error}");
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert!(!state
        .scalar_sequence_occupancy
        .scheduler
        .contains_key(&ready_sequence));
}

#[test]
fn executable_index_validation_rejects_scalar_occupancy_corruption() {
    let mut state = SchedulerState::default();
    state
        .scalar_sequence_occupancy
        .scheduler
        .insert(SequenceId(99), 1);

    let error = state.validate_executable_indexes().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("scalar sequence occupancy index diverges"),
        "{error}"
    );
}
