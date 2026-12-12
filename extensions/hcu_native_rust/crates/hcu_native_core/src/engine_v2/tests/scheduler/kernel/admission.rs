use super::*;
use crate::engine_v2::{
    AcquireTemplate, DqcOwnershipLifecycle, JobId, LaneId, LogicalOpId,
    OperationIterationPartition, OperationTemplate, OwnershipRecord, QueueIdentity,
    ReleaseTemplate, ResourceId, SequenceId, SequenceTemplate, TemplateId, Tick, WorkAmount,
};

fn disjoint_ready_state() -> SchedulerState {
    disjoint_ready_state_with_population(2)
}

fn disjoint_ready_state_with_population(population: u32) -> SchedulerState {
    let mut state = SchedulerState::default();
    for ordinal in 1..=population {
        let resource = ResourceId(ordinal);
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
        let template = TemplateId(ordinal);
        state
            .program
            .insert(
                template,
                NodeTemplate::Operation(
                    OperationTemplate::new("parallel-op", WorkAmount::new(1)).with_scheduling(
                        OperationScheduling {
                            demands: vec![ResourceDemand::new(
                                resource,
                                CapacityVector::new(1, 0, 0, 0, 0),
                            )],
                            duration: DurationTick::new(10).unwrap(),
                            resource: ResourceClass::Cpu,
                            class: CandidateClass::Regular,
                            task_device_workload: DurationTick::new(10).unwrap(),
                            ..OperationScheduling::default()
                        },
                    ),
                ),
            )
            .unwrap();
        let job = JobId(i64::from(ordinal));
        state.program.set_root(job, template).unwrap();
        let instance = InstanceId(u64::from(ordinal));
        state.instances.0.insert(
            instance,
            RuntimeInstance {
                id: instance,
                identity: LogicalOpId::new(job, template, 0, 0, 0, instance.0),
                template,
                status: InstanceStatus::Queued,
                remaining_work: WorkAmount::new(1),
            },
        );
        state.ready.0.insert(
            instance,
            ReadyEntry::new(instance, Tick::ZERO, SequenceId(instance.0)),
        );
        state.next_sequence = SequenceId(state.next_sequence.0.max(instance.0 + 1));
    }
    state.rebuild_executable_indexes_for_setup();
    state
}

fn partitioned_ready_state() -> SchedulerState {
    let mut state = SchedulerState::default();
    let resource = ResourceId(1);
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let template = TemplateId(1);
    let operation = OperationTemplate::new(
        "cold-operation-name-must-not-enter-candidate-projection",
        WorkAmount::new(17),
    )
    .with_scheduling(OperationScheduling {
        demands: vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        duration: DurationTick::new(10).unwrap(),
        resource: ResourceClass::Cpu,
        class: CandidateClass::Regular,
        task_device_workload: DurationTick::new(11).unwrap(),
        next_node_workload: DurationTick::new(8).unwrap(),
        feeds_qa: true,
        feeds_dqc: true,
        qec_drain_overage: 7,
        ..OperationScheduling::default()
    })
    .with_iteration_partition(OperationIterationPartition::dqc_with_next_node(3).unwrap())
    .unwrap();
    state
        .program
        .insert(template, NodeTemplate::Operation(operation))
        .unwrap();
    let job = JobId(1);
    state.program.set_root(job, template).unwrap();
    let instance = InstanceId(1);
    state.instances.0.insert(
        instance,
        RuntimeInstance {
            id: instance,
            identity: LogicalOpId::new(job, template, 1, 0, 0, instance.0),
            template,
            status: InstanceStatus::Queued,
            remaining_work: WorkAmount::new(1),
        },
    );
    state.ready.0.insert(
        instance,
        ReadyEntry::new(instance, Tick::ZERO, SequenceId(instance.0)),
    );
    state.next_sequence = SequenceId(2);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn blocked_dqc_acquire_state() -> SchedulerState {
    const ACQUIRE: TemplateId = TemplateId(10);
    const SERVICE: TemplateId = TemplateId(11);
    const RELEASE: TemplateId = TemplateId(12);
    const ROOT: TemplateId = TemplateId(13);
    const DEVICE: ResourceId = ResourceId(10);

    let mut state = SchedulerState::default();
    let ownership = OwnershipTemplate::DqcExclusive {
        device: DEVICE,
        qubits: 2,
    };
    state
        .resources
        .insert_capacity(DEVICE, CapacityVector::new(0, 0, 0, 0, 2))
        .unwrap();
    state
        .program
        .insert(
            ACQUIRE,
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    state
        .program
        .insert(
            SERVICE,
            NodeTemplate::Operation(
                OperationTemplate::new("DQC", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        duration: DurationTick::new(5).unwrap(),
                        resource: ResourceClass::Dqc,
                        task_device_workload: DurationTick::new(5).unwrap(),
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    state
        .program
        .insert(
            RELEASE,
            NodeTemplate::Release(ReleaseTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    state
        .program
        .register_dqc_lifecycle(DqcOwnershipLifecycle {
            acquire: ACQUIRE,
            services: vec![SERVICE],
            release: RELEASE,
        })
        .unwrap();
    state
        .program
        .insert(
            ROOT,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![ACQUIRE, SERVICE, RELEASE])),
        )
        .unwrap();
    state.program.set_root(JobId(1), ROOT).unwrap();

    let instance = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), ACQUIRE, 0, 0, 0, 1),
        template: ACQUIRE,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::ZERO,
    };
    let public_queue = QueueIdentity::source(&instance, SERVICE, Tick::ZERO, SequenceId(1));
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)).with_public_queue(public_queue),
    );
    state.next_sequence = SequenceId(1);
    state.next_queue_sequence = SequenceId(2);
    state.rebuild_executable_indexes_for_setup();

    let blocker = state
        .resources
        .plan_admit_atomic(
            InstanceId(99),
            &[ResourceDemand::new(
                DEVICE,
                CapacityVector::new(0, 0, 0, 0, 2),
            )],
            Tick::ZERO,
        )
        .unwrap();
    state.resources.apply_bundle_operation(&blocker).unwrap();
    state
}

fn install_matching_ownership_for_test(state: &mut SchedulerState) -> OwnershipKey {
    let device = ResourceId(9);
    let key = OwnershipKey::new(JobId(1), device);
    state.ownerships.0.insert(
        key.clone(),
        OwnershipRecord {
            key: key.clone(),
            owner_instance: InstanceId(99),
            acquire_template: TemplateId(2),
            service_templates: vec![TemplateId(1)],
            release_template: TemplateId(3),
            template: OwnershipTemplate::DqcMultiprogrammed { device, qubits: 1 },
            allocations: Vec::new(),
            public_lane: LaneId(0),
            service_queues: BTreeMap::new(),
        },
    );
    state.rebuild_executable_indexes_for_setup();
    key
}

#[test]
#[ignore = "release-only admission allocation guard; run exact with --test-threads=1"]
fn candidate_projection_does_not_allocate_cold_operation_payloads() {
    let state = partitioned_ready_state();
    let ready = state.ready.0.get(&InstanceId(1)).unwrap();
    let candidate = candidate_from_ready(&state, ready).unwrap();
    assert_eq!(candidate.duration, DurationTick::new(3).unwrap());
    assert_eq!(
        candidate.task_device_workload,
        DurationTick::new(4).unwrap()
    );
    assert_eq!(candidate.next_node_workload, DurationTick::new(3).unwrap());
    assert_eq!(candidate.resource, ResourceClass::Cpu);
    assert_eq!(candidate.class, CandidateClass::Regular);
    assert!(candidate.feeds_qa);
    assert!(candidate.feeds_dqc);
    assert_eq!(candidate.qec_drain_overage, 7);

    let before = crate::test_allocator::snapshot();
    for _ in 0..128 {
        std::hint::black_box(candidate_from_ready(
            std::hint::black_box(&state),
            std::hint::black_box(ready),
        ))
        .unwrap();
    }
    let allocations = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(
        allocations.allocation_calls, 0,
        "candidate projection cloned cold heap payloads: {allocations:?}"
    );
    assert_eq!(
        allocations.allocated_bytes, 0,
        "candidate projection moved cold heap bytes: {allocations:?}"
    );
}

#[test]
#[ignore = "release-only ownership-continuation projection allocation guard; run exact with --test-threads=1"]
fn ownership_continuation_candidate_projection_borrows_the_exact_index() {
    const ITERATIONS: usize = 128;

    let mut state = partitioned_ready_state();
    install_matching_ownership_for_test(&mut state);
    let ready = state.ready.0.get(&InstanceId(1)).unwrap();
    let candidate = candidate_from_ready(&state, ready).unwrap();
    assert_eq!(candidate.class, CandidateClass::OwnershipContinuation);

    let before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        let candidate =
            candidate_from_ready(std::hint::black_box(&state), std::hint::black_box(ready))
                .unwrap();
        assert_eq!(candidate.class, CandidateClass::OwnershipContinuation);
        std::hint::black_box(candidate);
    }
    let allocations = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(
        allocations.allocation_calls, 0,
        "ownership presence projection cloned index storage: {allocations:?}"
    );
    assert_eq!(
        allocations.allocated_bytes, 0,
        "ownership presence projection moved index bytes: {allocations:?}"
    );
}

#[test]
#[ignore = "release-only acquire candidate allocation guard; run exact with --test-threads=1"]
fn acquire_candidate_projection_validates_without_materializing_rich_scheduling() {
    const ITERATIONS: usize = 128;

    let state = blocked_dqc_acquire_state();
    let ready = state.ready.0.get(&InstanceId(1)).unwrap();
    let candidate = candidate_from_ready(&state, ready).unwrap();
    assert_eq!(candidate.resource, ResourceClass::Dqc);
    assert_eq!(candidate.class, CandidateClass::Regular);
    assert_eq!(candidate.duration, DurationTick::ZERO);

    let before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        let candidate =
            candidate_from_ready(std::hint::black_box(&state), std::hint::black_box(ready))
                .unwrap();
        assert_eq!(candidate.resource, ResourceClass::Dqc);
        std::hint::black_box(candidate);
    }
    let allocations = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(
        allocations.allocation_calls, 0,
        "acquire candidate projection materialized rich scheduling: {allocations:?}"
    );
    assert_eq!(
        allocations.allocated_bytes, 0,
        "acquire candidate projection moved rich scheduling bytes: {allocations:?}"
    );
}

#[test]
fn ownership_continuation_candidate_projection_rejects_a_dangling_index_record() {
    let mut state = partitioned_ready_state();
    let key = install_matching_ownership_for_test(&mut state);
    state.ownerships.0.remove(&key);

    let error = candidate_from_ready(&state, state.ready.0.get(&InstanceId(1)).unwrap())
        .expect_err("a dangling ownership index must remain a hard invariant failure");
    assert!(
        error
            .to_string()
            .contains("ownership index references a missing record"),
        "{error}"
    );
}

#[test]
#[ignore = "release-only admission allocation guard; run exact with --test-threads=1"]
fn admission_intent_clones_only_the_mutable_scheduling_payload() {
    let state = partitioned_ready_state();
    let ready = state.ready.0.get(&InstanceId(1)).unwrap();
    let candidate = candidate(&state, ready).unwrap();
    let intent = prepare_intent(&state, &candidate).unwrap();
    let NodeTemplate::Operation(operation) = state.program.template(TemplateId(1)).unwrap() else {
        panic!("partitioned admission fixture must retain its operation template");
    };
    assert_eq!(
        intent.scheduling,
        operation.effective_at(1).unwrap().scheduling
    );

    let before = crate::test_allocator::snapshot();
    for _ in 0..128 {
        std::hint::black_box(prepare_intent(
            std::hint::black_box(&state),
            std::hint::black_box(&candidate),
        ))
        .unwrap();
    }
    let allocations = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(
        allocations.allocation_calls, 128,
        "admission intent cloned immutable template or guard payloads: {allocations:?}"
    );
}

#[test]
#[ignore = "release-only admission allocation guard; run exact with --test-threads=1"]
fn small_admission_order_does_not_allocate_liveness_tree_nodes() {
    const ITERATIONS: usize = 128;

    let state = partitioned_ready_state();
    let before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        std::hint::black_box(AdmissionOrder::new(std::hint::black_box(&state)).unwrap());
    }
    let allocations = crate::test_allocator::snapshot().delta_since(before);

    assert!(
        allocations.allocation_calls <= u64::try_from(ITERATIONS * 3).unwrap(),
        "small admission epochs must retain candidate/rank storage without allocating a separate liveness tree: {allocations:?}"
    );
}

#[test]
fn qec_ready_index_reuses_ordered_buckets_without_losing_arbitrary_cardinality() {
    let mut index = QecReadyByJob::default();
    index.begin_rebuild();
    for instance in 1..=9 {
        index.push(JobId(7), InstanceId(instance));
    }
    index.push(JobId(3), InstanceId(30));
    index.push(JobId(11), InstanceId(110));
    index.finish_rebuild();

    assert_eq!(
        index.get(&JobId(7)).unwrap(),
        (1..=9).map(InstanceId).collect::<Vec<_>>()
    );
    assert_eq!(index.get(&JobId(3)).unwrap(), &[InstanceId(30)]);
    assert_eq!(index.get(&JobId(11)).unwrap(), &[InstanceId(110)]);
    let high_water_capacity = index.buckets.capacity();

    index.begin_rebuild();
    index.push(JobId(11), InstanceId(111));
    index.push(JobId(5), InstanceId(50));
    index.finish_rebuild();

    assert!(index.get(&JobId(3)).is_none());
    assert!(index.get(&JobId(7)).is_none());
    assert_eq!(index.get(&JobId(5)).unwrap(), &[InstanceId(50)]);
    assert_eq!(index.get(&JobId(11)).unwrap(), &[InstanceId(111)]);
    assert_eq!(
        index.buckets.capacity(),
        high_water_capacity,
        "epoch rebuild must retain storage bounded by peak concurrent jobs",
    );
}

#[test]
fn fifo_admission_order_rebuild_reuses_compact_handle_storage_and_exact_order() {
    let mut state = disjoint_ready_state_with_population(12);
    state.now = Tick::new(20).unwrap();
    let queue_sequences = [12_u64, 3, 9, 1, 8, 5, 11, 2, 10, 7, 6, 4];
    let enqueued_at = [8_i128, 0, 8, 0, 5, 5, 8, 0, 8, 5, 5, 0];
    for ordinal in 1..=12_u64 {
        let ready = state.ready.0.get_mut(&InstanceId(ordinal)).unwrap();
        ready.queue_sequence = SequenceId(queue_sequences[usize::try_from(ordinal - 1).unwrap()]);
        ready.enqueued_at = Tick::new(enqueued_at[usize::try_from(ordinal - 1).unwrap()]).unwrap();
    }
    state.next_sequence = SequenceId(13);
    state.rebuild_executable_indexes_for_setup();

    let mut order = AdmissionOrder::new(&state).unwrap();
    assert_eq!(
        order.ordered_instances_for_test(),
        vec![
            InstanceId(4),
            InstanceId(8),
            InstanceId(2),
            InstanceId(12),
            InstanceId(6),
            InstanceId(11),
            InstanceId(10),
            InstanceId(5),
            InstanceId(3),
            InstanceId(9),
            InstanceId(7),
            InstanceId(1),
        ],
        "compact handles must preserve the exact FIFO rank, including enqueue time and queue sequence",
    );
    let storage = order.ranking_storage_identity_for_test();

    order.rebuild(&state).unwrap();

    assert_eq!(
        order.ranking_storage_identity_for_test(),
        storage,
        "a same-shape admission rebuild must reuse candidate and rank-handle storage",
    );
    assert_eq!(
        order.ordered_instances_for_test(),
        vec![
            InstanceId(4),
            InstanceId(8),
            InstanceId(2),
            InstanceId(12),
            InstanceId(6),
            InstanceId(11),
            InstanceId(10),
            InstanceId(5),
            InstanceId(3),
            InstanceId(9),
            InstanceId(7),
            InstanceId(1),
        ],
    );
}

#[test]
fn admission_liveness_stays_inline_through_its_storage_bound() {
    let state =
        disjoint_ready_state_with_population(u32::try_from(INLINE_ADMISSION_LIVENESS).unwrap());
    let order = AdmissionOrder::new(&state).unwrap();

    assert!(matches!(
        &order.live,
        AdmissionLiveness::Inline(live) if live.len() == INLINE_ADMISSION_LIVENESS
    ));
    for ordinal in 1..=INLINE_ADMISSION_LIVENESS {
        assert!(order
            .live
            .contains(&InstanceId(u64::try_from(ordinal).unwrap())));
    }
}

#[test]
fn admission_liveness_spills_without_population_or_membership_limits() {
    let state =
        disjoint_ready_state_with_population(u32::try_from(INLINE_ADMISSION_LIVENESS + 4).unwrap());
    let mut order = AdmissionOrder::new(&state).unwrap();

    assert!(matches!(
        &order.live,
        AdmissionLiveness::Tree(live) if live.len() == INLINE_ADMISSION_LIVENESS + 4
    ));
    for ordinal in 1..=INLINE_ADMISSION_LIVENESS + 4 {
        let instance = InstanceId(u64::try_from(ordinal).unwrap());
        assert!(order.live.contains(&instance));
        assert!(order.live.remove(&instance));
        assert!(!order.live.contains(&instance));
        assert!(!order.live.remove(&instance));
    }
}

#[test]
fn compact_admission_liveness_rejects_duplicate_identities() {
    let state = disjoint_ready_state();
    let order = AdmissionOrder::new(&state).unwrap();
    let mut candidates = order.storage.candidates.clone();
    candidates.push(candidates[0].clone());

    let error = AdmissionLiveness::new(&candidates)
        .err()
        .expect("duplicate admission identities must remain invalid");

    match error {
        EngineV2Error::KernelInvariant { phase, message } => {
            assert_eq!(phase, "admission-order");
            assert_eq!(
                message,
                "ready population contains duplicate candidate identities"
            );
        }
        other => panic!("unexpected duplicate-admission error: {other:?}"),
    }
}

#[test]
fn admission_order_uses_its_generation_guard_without_reprojecting_candidates() {
    let state = partitioned_ready_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    reset_candidate_projection_count_for_test();

    let selected = order.select(&state, None, None).unwrap();

    assert!(selected.is_some());
    assert_eq!(
        candidate_projection_count_for_test(),
        0,
        "a current generational admission order must not rebuild a certified candidate",
    );
}

#[test]
fn admission_order_candidate_reprojection_control_restores_the_exact_legacy_check() {
    struct ReprojectionControlReset;

    impl Drop for ReprojectionControlReset {
        fn drop(&mut self) {
            set_legacy_admission_candidate_reprojection_control_for_test(false);
        }
    }

    set_legacy_admission_candidate_reprojection_control_for_test(true);
    let _reset = ReprojectionControlReset;
    let state = partitioned_ready_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    reset_candidate_projection_count_for_test();

    let selected = order.select(&state, None, None).unwrap();

    assert!(selected.is_some());
    assert_eq!(
        candidate_projection_count_for_test(),
        1,
        "the same-binary control must restore one exact legacy candidate reconstruction",
    );
}

#[test]
fn admission_order_rejects_a_stale_generation_before_candidate_projection() {
    let mut state = partitioned_ready_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    state.rebuild_executable_indexes_for_setup();
    reset_candidate_projection_count_for_test();

    let error = match order.select(&state, None, None) {
        Err(error) => error,
        Ok(_) => panic!("a stale scheduler-choice generation must reject the admission order"),
    };

    match error {
        EngineV2Error::KernelInvariant { phase, message } => {
            assert_eq!(phase, "admission-order");
            assert_eq!(message, "scheduler choice authority is stale");
        }
        other => panic!("unexpected stale-admission-order error: {other:?}"),
    }
    assert_eq!(
        candidate_projection_count_for_test(),
        0,
        "stale generation rejection must precede candidate projection",
    );
}

#[test]
fn disjoint_ready_resources_produce_parallel_admission_results() {
    let state = disjoint_ready_state();
    let order = AdmissionOrder::new(&state).unwrap();

    let cache = order.evaluate_disjoint_admissions(&state);

    assert_eq!(cache.entries.len(), 2);
    let frontiers = cache
        .entries
        .values()
        .map(|output| output.planned.operation.allocation_frontier())
        .collect::<Vec<_>>();
    assert_eq!(frontiers[0].0, state.resources.next_allocation_frontier());
    assert_eq!(frontiers[0].1, frontiers[1].0);
}

#[test]
fn ordered_parallel_admissions_match_serial_fixed_point_dispatch() {
    let mut serial = disjoint_ready_state();
    let mut parallel = disjoint_ready_state();

    let serial_delta = super::super::dispatch::run(&mut serial).unwrap();
    reset_admission_intent_preparation_count_for_test();
    let parallel_delta = super::super::dispatch::run_with_parallel_domains(&mut parallel).unwrap();

    assert_eq!(parallel_delta, serial_delta);
    assert_eq!(
        parallel.normalized_signature(),
        serial.normalized_signature()
    );
    assert_eq!(parallel_delta.started.len(), 2);
    assert_eq!(
        admission_intent_preparation_count_for_test(),
        2,
        "each certified disjoint candidate must construct its admission intent exactly once"
    );
}

#[test]
fn stale_parallel_admission_runtime_authority_rebuilds_the_intent() {
    let mut state = disjoint_ready_state();
    let mut order = AdmissionOrder::new(&state).unwrap();
    reset_admission_intent_preparation_count_for_test();
    let mut cache = order.evaluate_disjoint_admissions(&state);
    assert_eq!(admission_intent_preparation_count_for_test(), 2);

    state
        .instances
        .0
        .get_mut(&InstanceId(1))
        .unwrap()
        .identity
        .attempt = 1;
    let selected = order.select(&state, Some(&mut cache), None).unwrap();

    assert!(selected.is_some());
    assert_eq!(
        admission_intent_preparation_count_for_test(),
        3,
        "stale runtime authority must fall back to exact admission-intent reconstruction"
    );
}

#[test]
fn rejected_static_demand_intent_is_reused_under_exact_authority() {
    let mut state = disjoint_ready_state_with_population(1);
    let blocker = state
        .resources
        .plan_admit_atomic(
            InstanceId(99),
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap();
    state.resources.apply_bundle_operation(&blocker).unwrap();

    let mut cache = AdmissionIntentCache::default();
    reset_admission_intent_preparation_count_for_test();
    let mut first_order = AdmissionOrder::new(&state).unwrap();
    assert!(first_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());
    assert_eq!(admission_intent_preparation_count_for_test(), 1);

    let mut next_order = AdmissionOrder::new(&state).unwrap();
    assert!(next_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());
    assert_eq!(
        admission_intent_preparation_count_for_test(),
        1,
        "an unchanged ready candidate must reuse its sealed static-demand intent"
    );
}

#[test]
fn blocked_acquire_certificate_reuses_only_an_unchanged_resource_generation() {
    use crate::engine_v2::resource::{
        catalog_hot_path_footprint, reset_catalog_hot_path_footprint,
    };

    const DEVICE: ResourceId = ResourceId(10);
    let mut state = blocked_dqc_acquire_state();
    let mut cache = AdmissionIntentCache::default();
    reset_admission_intent_preparation_count_for_test();
    reset_catalog_hot_path_footprint();

    let mut first_order = AdmissionOrder::new(&state).unwrap();
    assert!(first_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());
    let after_first = catalog_hot_path_footprint();
    assert_eq!(after_first.admission_planning_calls, 1);

    let mut second_order = AdmissionOrder::new(&state).unwrap();
    assert!(second_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());
    let after_second = catalog_hot_path_footprint();
    assert_eq!(
        after_second.admission_planning_calls, after_first.admission_planning_calls,
        "an exact unchanged negative certificate must skip resource planning"
    );
    assert_eq!(admission_intent_preparation_count_for_test(), 1);

    state
        .resources
        .replace_resource_entry_with_equal_clone_for_test(DEVICE)
        .unwrap();
    let mut stale_order = AdmissionOrder::new(&state).unwrap();
    assert!(stale_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());
    let after_stale = catalog_hot_path_footprint();
    assert_eq!(
        after_stale.admission_planning_calls,
        after_second.admission_planning_calls + 1,
        "a distinct resource generation must invalidate the negative certificate"
    );
    let footprint = admission_intent_cache_footprint_for_test();
    assert_eq!(footprint.behavior_hits, 1);
    assert_eq!(footprint.behavior_stale, 1);
}

#[test]
fn behavior_control_replans_without_disabling_the_intent_cache() {
    use crate::engine_v2::resource::{
        catalog_hot_path_footprint, reset_catalog_hot_path_footprint,
    };

    struct BehaviorControlReset;

    impl Drop for BehaviorControlReset {
        fn drop(&mut self) {
            set_legacy_admission_behavior_cache_control_for_test(false);
        }
    }

    let state = blocked_dqc_acquire_state();
    let mut cache = AdmissionIntentCache::default();
    let _reset = BehaviorControlReset;
    reset_admission_intent_preparation_count_for_test();
    reset_catalog_hot_path_footprint();

    let mut first_order = AdmissionOrder::new(&state).unwrap();
    assert!(first_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());
    set_legacy_admission_behavior_cache_control_for_test(true);
    let mut control_order = AdmissionOrder::new(&state).unwrap();
    assert!(control_order
        .select(&state, None, Some(&mut cache))
        .unwrap()
        .is_none());

    assert_eq!(
        admission_intent_preparation_count_for_test(),
        1,
        "the isolated control must preserve authoritative intent reuse"
    );
    assert_eq!(catalog_hot_path_footprint().admission_planning_calls, 2);
    assert_eq!(admission_intent_cache_footprint_for_test().behavior_hits, 0);
}
