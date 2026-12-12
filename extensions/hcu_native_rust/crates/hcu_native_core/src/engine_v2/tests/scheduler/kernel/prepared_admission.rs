use std::collections::BTreeMap;

use super::reusable::apply_admission_and_append as apply_reusable_admission_and_append;
use super::{
    Kernel, PreparedAdmissionReceipt, PreparedScalarAdmissionForTest, ReusableKernelExecution,
};
use crate::engine_v2::foundation::performance_instrumentation::{
    performance_footprint, reset_performance_footprint,
};
use crate::engine_v2::resource::{catalog_hot_path_footprint, reset_catalog_hot_path_footprint};
use crate::engine_v2::scheduler::state::{
    reset_scheduler_preflight_footprint, scheduler_preflight_footprint,
    set_generic_prepared_admission_executable_index_control_for_test,
};
use crate::engine_v2::{
    AcquireTemplate, BatchDemand, BatchTimeoutEvent, CandidateClass, CapacityVector, CohortId,
    DqcOwnershipLifecycle, DurationTick, EventFrontier, EventPayload, InstanceId, InstanceStatus,
    JobId, LaneId, LogicalOpId, NodeTemplate, OperationScheduling, OperationTemplate,
    OwnershipEdit, OwnershipKey, OwnershipRecord, OwnershipTemplate, PlanningAuthority,
    QueueIdentity, ReadyEntry, ReleaseTemplate, ResourceBindingKey, ResourceClass, ResourceDemand,
    ResourceEligibility, ResourceId, RuntimeInstance, ScheduledEvent, SchedulerState, SequenceId,
    SequenceTemplate, ServiceDemand, ServiceModel, TemplateId, Tick, TraceSink, TransitionDelta,
    ValueChange, WorkAmount, WorkRate,
};

const DQC_ACQUIRE: TemplateId = TemplateId(10);
const DQC_SERVICE: TemplateId = TemplateId(11);
const DQC_RELEASE: TemplateId = TemplateId(12);
const DQC_ROOT: TemplateId = TemplateId(13);
const DQC_SECOND_SERVICE: TemplateId = TemplateId(14);
const DQC_MULTI_SERVICE_ROOT: TemplateId = TemplateId(15);
const DQC_DEVICE: ResourceId = ResourceId(10);

fn queued_instance(id: u64, job: i64, template: u32) -> RuntimeInstance {
    RuntimeInstance {
        id: InstanceId(id),
        identity: LogicalOpId::new(JobId(job), TemplateId(template), 0, 0, 0, id),
        template: TemplateId(template),
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::new(1),
    }
}

fn insert_operation(
    state: &mut SchedulerState,
    demand: ResourceDemand,
    eligibility: ResourceEligibility,
) {
    state
        .program
        .insert(
            TemplateId(1),
            NodeTemplate::Operation(
                OperationTemplate::new("prepared-scalar", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands: vec![demand],
                        eligibility,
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
    state.program.set_root(JobId(1), TemplateId(1)).unwrap();
}

pub(super) fn prepared_scalar_state() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let placeholder = LogicalOpId::new(JobId(0), TemplateId(1), 0, 0, 0, 0);
    insert_operation(
        &mut state,
        ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .with_service(ServiceDemand::new(placeholder, WorkAmount::new(10))),
        ResourceEligibility::StaticDemands,
    );
    let instance = queued_instance(1, 1, 1);
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );
    state.next_sequence = SequenceId(1);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn prepared_batch_state() -> SchedulerState {
    let controller = ResourceId(9);
    let batch = ResourceId(20);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(controller, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(batch, 4, DurationTick::new(10).unwrap(), WorkAmount::new(1))
        .unwrap();
    state
        .program
        .insert(
            TemplateId(1),
            NodeTemplate::Operation(
                OperationTemplate::new("prepared-batch", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands: vec![
                            ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                            ResourceDemand::new(batch, CapacityVector::ZERO)
                                .with_batch(BatchDemand::new(CohortId(9))),
                        ],
                        duration: DurationTick::new(99).unwrap(),
                        resource: ResourceClass::DqcCtrl,
                        class: CandidateClass::Batch,
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    state.program.set_root(JobId(1), TemplateId(1)).unwrap();
    let instance = queued_instance(1, 1, 1);
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );
    state.next_sequence = SequenceId(1);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn zero_duration_scalar_state() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .program
        .insert(
            TemplateId(1),
            NodeTemplate::Operation(
                OperationTemplate::new("zero-duration-scalar", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            resource,
                            CapacityVector::new(1, 0, 0, 0, 0),
                        )],
                        eligibility: ResourceEligibility::StaticDemands,
                        duration: DurationTick::ZERO,
                        resource: ResourceClass::Cpu,
                        class: CandidateClass::Regular,
                        task_device_workload: DurationTick::ZERO,
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    state.program.set_root(JobId(1), TemplateId(1)).unwrap();
    let instance = queued_instance(1, 1, 1);
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );
    state.next_sequence = SequenceId(1);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn bound_scalar_state() -> SchedulerState {
    let first = ResourceId(1);
    let second = ResourceId(2);
    let mut state = SchedulerState::default();
    for resource in [first, second] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    insert_operation(
        &mut state,
        ResourceDemand::new(first, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![first, second],
            sticky: false,
        },
    );
    let instance = queued_instance(1, 1, 1);
    state.instances.0.insert(instance.id, instance);
    state.instance_bindings.insert(InstanceId(1), first);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );
    state.next_sequence = SequenceId(1);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn two_compact_scalar_admission_state() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    insert_operation(
        &mut state,
        ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::StaticDemands,
    );
    for (instance_id, sequence) in [
        (InstanceId(1), SequenceId(0)),
        (InstanceId(2), SequenceId(1)),
    ] {
        let instance = queued_instance(instance_id.0, 1, 1);
        state.instances.0.insert(instance.id, instance);
        state.ready.0.insert(
            instance_id,
            ReadyEntry::new(instance_id, Tick::ZERO, sequence),
        );
    }
    state.next_sequence = SequenceId(2);
    state.rebuild_executable_indexes_for_setup();
    state
}

pub(super) fn two_zero_duration_scalar_admission_state() -> SchedulerState {
    let mut state = zero_duration_scalar_state();
    let second = queued_instance(2, 1, 1);
    state.instances.0.insert(second.id, second);
    state.ready.0.insert(
        InstanceId(2),
        ReadyEntry::new(InstanceId(2), Tick::ZERO, SequenceId(1)),
    );
    state.next_sequence = SequenceId(2);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn sticky_bound_scalar_state() -> SchedulerState {
    let first = ResourceId(1);
    let second = ResourceId(2);
    let mut state = SchedulerState::default();
    for resource in [first, second] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    insert_operation(
        &mut state,
        ResourceDemand::new(first, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![first, second],
            sticky: true,
        },
    );
    let instance = queued_instance(1, 1, 1);
    state.instances.0.insert(instance.id, instance);
    state.instance_bindings.insert(InstanceId(1), first);
    state
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(1), "CPU"), first);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)),
    );
    state.next_sequence = SequenceId(1);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn install_dqc_program(state: &mut SchedulerState) -> OwnershipTemplate {
    let ownership = OwnershipTemplate::DqcExclusive {
        device: DQC_DEVICE,
        qubits: 2,
    };
    state
        .program
        .insert(
            DQC_ACQUIRE,
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    state
        .program
        .insert(
            DQC_SERVICE,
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
            DQC_RELEASE,
            NodeTemplate::Release(ReleaseTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    state
        .program
        .register_dqc_lifecycle(DqcOwnershipLifecycle {
            acquire: DQC_ACQUIRE,
            services: vec![DQC_SERVICE],
            release: DQC_RELEASE,
        })
        .unwrap();
    state
        .program
        .insert(
            DQC_ROOT,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                DQC_ACQUIRE,
                DQC_SERVICE,
                DQC_RELEASE,
            ])),
        )
        .unwrap();
    state.program.set_root(JobId(1), DQC_ROOT).unwrap();
    ownership
}

fn dqc_acquire_state() -> SchedulerState {
    let mut state = SchedulerState::default();
    install_dqc_program(&mut state);
    state
        .resources
        .insert_capacity(DQC_DEVICE, CapacityVector::new(0, 0, 0, 0, 2))
        .unwrap();
    let instance = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), DQC_ACQUIRE, 0, 0, 0, 1),
        template: DQC_ACQUIRE,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::ZERO,
    };
    state.instances.0.insert(instance.id, instance);
    let public_queue = QueueIdentity::source(
        state.instances.0.get(&InstanceId(1)).unwrap(),
        DQC_SERVICE,
        Tick::ZERO,
        SequenceId(1),
    );
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)).with_public_queue(public_queue),
    );
    state.next_sequence = SequenceId(1);
    state.next_queue_sequence = SequenceId(2);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn dqc_service_state() -> SchedulerState {
    let mut state = SchedulerState::default();
    let ownership = install_dqc_program(&mut state);
    state
        .resources
        .insert_capacity(DQC_DEVICE, CapacityVector::new(0, 0, 0, 0, 2))
        .unwrap();
    let owner = RuntimeInstance {
        id: InstanceId(100),
        identity: LogicalOpId::new(JobId(1), DQC_ACQUIRE, 0, 0, 0, 100),
        template: DQC_ACQUIRE,
        status: InstanceStatus::Completed,
        remaining_work: WorkAmount::ZERO,
    };
    let service = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), DQC_SERVICE, 0, 0, 0, 1),
        template: DQC_SERVICE,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::new(1),
    };
    let key = OwnershipKey::new(JobId(1), DQC_DEVICE);
    let public_queue = QueueIdentity::source(&service, DQC_SERVICE, Tick::ZERO, SequenceId(1));
    let ownership_operation = state
        .resources
        .plan_admit_atomic(
            owner.id,
            &[
                ResourceDemand::new(DQC_DEVICE, CapacityVector::new(0, 0, 0, 0, 2))
                    .with_affinity(owner.identity.clone()),
            ],
            Tick::ZERO,
        )
        .unwrap();
    let ownership_allocations = ownership_operation.allocations().to_vec();
    state
        .resources
        .apply_bundle_operation(&ownership_operation)
        .unwrap();
    state.instances.0.insert(owner.id, owner.clone());
    state.instances.0.insert(service.id, service);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)).with_public_queue(public_queue),
    );
    state.ownerships.0.insert(
        key.clone(),
        OwnershipRecord {
            key,
            owner_instance: owner.id,
            acquire_template: DQC_ACQUIRE,
            service_templates: vec![DQC_SERVICE],
            release_template: DQC_RELEASE,
            template: ownership,
            allocations: ownership_allocations,
            public_lane: LaneId(0),
            service_queues: BTreeMap::from([(DQC_SERVICE, public_queue)]),
        },
    );
    state.next_sequence = SequenceId(1);
    state.next_queue_sequence = SequenceId(2);
    state.ownership_allocation_count = 1;
    state.rebuild_executable_indexes_for_setup();
    state
}

fn dqc_new_service_alias_state() -> SchedulerState {
    let mut state = dqc_service_state();
    state
        .program
        .insert(
            DQC_SECOND_SERVICE,
            NodeTemplate::Operation(
                OperationTemplate::new("DQC-SECOND", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        duration: DurationTick::ZERO,
                        resource: ResourceClass::Dqc,
                        task_device_workload: DurationTick::ZERO,
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    state
        .program
        .insert(
            DQC_MULTI_SERVICE_ROOT,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                DQC_ACQUIRE,
                DQC_SERVICE,
                DQC_SECOND_SERVICE,
                DQC_RELEASE,
            ])),
        )
        .unwrap();
    state
        .program
        .set_root(JobId(1), DQC_MULTI_SERVICE_ROOT)
        .unwrap();
    let lifecycle = DqcOwnershipLifecycle {
        acquire: DQC_ACQUIRE,
        services: vec![DQC_SERVICE, DQC_SECOND_SERVICE],
        release: DQC_RELEASE,
    };
    for template in [DQC_ACQUIRE, DQC_SERVICE, DQC_SECOND_SERVICE, DQC_RELEASE] {
        state
            .program
            .replace_dqc_lifecycle_for_test(template, lifecycle.clone());
    }

    state.instances.0.remove(&InstanceId(1));
    state.ready.0.remove(&InstanceId(1));
    let first_service = RuntimeInstance {
        id: InstanceId(2),
        identity: LogicalOpId::new(JobId(1), DQC_SERVICE, 0, 0, 0, 2),
        template: DQC_SERVICE,
        status: InstanceStatus::Completed,
        remaining_work: WorkAmount::ZERO,
    };
    let second_service = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), DQC_SECOND_SERVICE, 0, 0, 0, 1),
        template: DQC_SECOND_SERVICE,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::new(1),
    };
    let first_queue = QueueIdentity::source(&first_service, DQC_SERVICE, Tick::ZERO, SequenceId(1));
    let second_queue = QueueIdentity::source(
        &second_service,
        DQC_SECOND_SERVICE,
        Tick::ZERO,
        SequenceId(2),
    );
    state.instances.0.insert(first_service.id, first_service);
    state.instances.0.insert(second_service.id, second_service);
    state.ready.0.insert(
        InstanceId(1),
        ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0)).with_public_queue(second_queue),
    );
    let ownership = state
        .ownerships
        .0
        .get_mut(&OwnershipKey::new(JobId(1), DQC_DEVICE))
        .unwrap();
    ownership.service_templates = lifecycle.services;
    ownership.service_queues = BTreeMap::from([(DQC_SERVICE, first_queue)]);
    state.next_sequence = SequenceId(1);
    state.next_queue_sequence = SequenceId(3);
    state.rebuild_executable_indexes_for_setup();
    state
}

fn assert_reusable_admission_boundary_matches_owned(
    name: &str,
    fixture: fn() -> SchedulerState,
) -> ReusableKernelExecution {
    let mut owned_state = fixture();
    expose_ready_admission_as_boundary(&mut owned_state);
    let boundary = Kernel::peek_next_boundary(&owned_state).unwrap();
    let owned_delta = Kernel::apply_boundary_forced_scalar_for_test(&mut owned_state, boundary)
        .unwrap_or_else(|error| panic!("{name} owned admission failed: {error}"));
    let owned_scheduler = owned_state.normalized_signature();
    let owned_resources = owned_state.resources.normalized_signature();
    let owned_accounting = owned_state.accounting.clone();
    let owned_trace = owned_state.trace.retained_records().to_vec();

    let mut reused_state = fixture();
    expose_ready_admission_as_boundary(&mut reused_state);
    let mut execution = ReusableKernelExecution::default();
    let reused_delta = Kernel::apply_boundary_forced_scalar_reusing_for_test(
        &mut reused_state,
        boundary,
        &mut execution,
    )
    .unwrap_or_else(|error| panic!("{name} reusable admission failed: {error}"));

    assert_eq!(reused_delta, &owned_delta);
    assert_eq!(reused_state.normalized_signature(), owned_scheduler);
    assert_eq!(
        reused_state.resources.normalized_signature(),
        owned_resources
    );
    assert_eq!(reused_state.accounting, owned_accounting);
    assert_eq!(reused_state.trace.retained_records(), owned_trace);
    execution
}

pub(super) fn expose_ready_admission_as_boundary(state: &mut SchedulerState) {
    assert!(Kernel::peek_next_boundary(state).is_none());
    state.events.push(ScheduledEvent::new(
        state.now,
        SequenceId(0),
        EventPayload::AccountingCheckpoint,
    ));
}

fn assert_stale_receipt_rejected_atomically(
    state: &mut SchedulerState,
    prepared: PreparedScalarAdmissionForTest,
    expected_message: &str,
) {
    state.validate_executable_indexes().unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let indexes_before = state.executable_indexes_for_test();

    let error = Kernel::commit_prepared_scalar_admission_for_test(state, prepared).unwrap_err();

    assert!(error.to_string().contains(expected_message), "{error}");
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.executable_indexes_for_test(), indexes_before);
    state.validate_executable_indexes().unwrap();
}

#[test]
fn prepared_receipt_rejects_delta_mismatch_atomically() {
    let mut state = prepared_scalar_state();
    let mut prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    prepared.delta.started[0].instance = InstanceId(99);
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    assert!(Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_receipt_does_not_embed_a_transition_delta_snapshot() {
    let receipt_size = std::mem::size_of::<PreparedAdmissionReceipt>();
    let delta_size = std::mem::size_of::<TransitionDelta>();
    assert!(
        receipt_size < delta_size * 2,
        "a prepared receipt must authorize its owned delta without retaining a duplicate delta: receipt={receipt_size}, delta={delta_size}"
    );
}

#[test]
fn prepared_receipt_does_not_retain_a_duplicate_resource_transaction() {
    let state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();

    assert_eq!(
        prepared.receipt.retained_resource_operation_count(),
        0,
        "the sealed delta must be the sole owner of the prepared resource transaction"
    );
}

#[test]
fn prepared_receipt_shares_exact_immutable_program_authority() {
    let scalar = prepared_scalar_state();
    let scalar_prepared = Kernel::prepare_single_scalar_admission_for_test(&scalar).unwrap();
    assert!(
        std::ptr::eq(
            scalar_prepared.receipt.template_snapshot(),
            scalar.program.template(TemplateId(1)).unwrap(),
        ),
        "prepared scalar admission deep-cloned its immutable template"
    );

    let acquire = dqc_acquire_state();
    let acquire_prepared = Kernel::prepare_single_scalar_admission_for_test(&acquire).unwrap();
    assert!(
        std::ptr::eq(
            acquire_prepared.receipt.template_snapshot(),
            acquire.program.template(DQC_ACQUIRE).unwrap(),
        ),
        "prepared DQC acquisition deep-cloned its immutable template"
    );
    assert!(
        std::ptr::eq(
            acquire_prepared.receipt.lifecycle_snapshot().unwrap(),
            acquire.program.dqc_lifecycle(DQC_ACQUIRE).unwrap(),
        ),
        "prepared DQC acquisition deep-cloned its immutable lifecycle"
    );
}

#[test]
fn prepared_scalar_admission_does_not_rewalk_a_validated_program_graph() {
    let mut state = prepared_scalar_state();
    state.validate_program_if_changed().unwrap();
    reset_performance_footprint();

    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();

    assert_eq!(performance_footprint().program_reachability_traversals, 0);
}

#[test]
fn reusable_admission_frame_preserves_general_prepared_admission_semantics() {
    for (name, fixture) in [
        (
            "prepared scalar",
            prepared_scalar_state as fn() -> SchedulerState,
        ),
        ("prepared batch", prepared_batch_state),
        ("bound scalar", bound_scalar_state),
        ("sticky bound scalar", sticky_bound_scalar_state),
    ] {
        assert_reusable_admission_boundary_matches_owned(name, fixture);
    }
}

#[test]
fn segmented_scalar_admission_uses_one_authoritative_compact_transaction() {
    let mut canonical = bound_scalar_state();
    expose_ready_admission_as_boundary(&mut canonical);
    let boundary = Kernel::peek_next_boundary(&canonical).unwrap();
    let canonical_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut canonical, boundary).unwrap();
    let canonical_scheduler = canonical.normalized_signature();
    let canonical_resources = canonical.resources.normalized_signature();
    let canonical_accounting = canonical.accounting.clone();
    let canonical_trace = canonical.trace.retained_records().to_vec();

    let mut compact = bound_scalar_state();
    expose_ready_admission_as_boundary(&mut compact);
    let mut execution = ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    reset_scheduler_preflight_footprint();
    reset_catalog_hot_path_footprint();
    Kernel::apply_boundary_segmented_reusing(&mut compact, boundary, &mut execution, &mut journal)
        .unwrap();

    assert_eq!(
        journal.compact_admission_segment_count_for_test(),
        1,
        "the production segmented path must execute the pre-existing admission plan directly"
    );
    assert_eq!(
        scheduler_preflight_footprint().compact_scalar_admission_commits,
        1
    );
    assert_eq!(
        catalog_hot_path_footprint().before_endpoint_validations,
        0,
        "both the independent B8 resource advance and the sealed admission must commit from stable typed resource authority without rich endpoint reconstruction",
    );
    assert_eq!(compact.normalized_signature(), canonical_scheduler);
    assert_eq!(
        compact.resources.normalized_signature(),
        canonical_resources
    );
    assert_eq!(compact.accounting, canonical_accounting);
    assert_eq!(compact.trace.retained_records(), canonical_trace);
    assert_eq!(
        journal.merged_for_test(&compact).unwrap(),
        canonical_delta,
        "the compact transaction must materialize the exact public delta on demand"
    );
    compact.validate_executable_indexes().unwrap();
}

#[test]
fn segmented_scalar_admission_compacts_zero_and_internally_timed_transactions() {
    for (name, fixture) in [
        (
            "zero-duration",
            zero_duration_scalar_state as fn() -> SchedulerState,
        ),
        ("internally-timed", prepared_scalar_state),
    ] {
        let mut canonical = fixture();
        expose_ready_admission_as_boundary(&mut canonical);
        let boundary = Kernel::peek_next_boundary(&canonical).unwrap();
        let canonical_delta =
            Kernel::apply_boundary_forced_scalar_for_test(&mut canonical, boundary).unwrap();

        let mut compact = fixture();
        expose_ready_admission_as_boundary(&mut compact);
        let mut execution = ReusableKernelExecution::default();
        let mut journal = super::SegmentedBoundaryJournal::default();
        Kernel::apply_boundary_segmented_reusing(
            &mut compact,
            boundary,
            &mut execution,
            &mut journal,
        )
        .unwrap_or_else(|error| panic!("{name} compact admission failed: {error}"));

        assert_eq!(
            journal.compact_admission_segment_count_for_test(),
            1,
            "{name} admission must execute from one authoritative compact transaction"
        );
        assert_eq!(
            journal.merged_for_test(&compact).unwrap(),
            canonical_delta,
            "{name} compact admission must preserve the exact public transaction"
        );
        assert_eq!(
            compact.normalized_signature(),
            canonical.normalized_signature(),
            "{name} compact admission changed scheduler semantics"
        );
        assert_eq!(
            compact.resources.normalized_signature(),
            canonical.resources.normalized_signature(),
            "{name} compact admission changed resource semantics"
        );
        assert_eq!(compact.accounting, canonical.accounting);
        assert_eq!(
            compact.trace.retained_records(),
            canonical.trace.retained_records()
        );
        compact.validate_executable_indexes().unwrap();
    }
}

#[test]
fn segmented_ownership_guarded_service_uses_one_authoritative_compact_transaction() {
    let mut canonical = dqc_service_state();
    expose_ready_admission_as_boundary(&mut canonical);
    let boundary = Kernel::peek_next_boundary(&canonical).unwrap();
    let canonical_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut canonical, boundary).unwrap();

    let mut compact = dqc_service_state();
    expose_ready_admission_as_boundary(&mut compact);
    let mut execution = ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    Kernel::apply_boundary_segmented_reusing(&mut compact, boundary, &mut execution, &mut journal)
        .unwrap();

    assert_eq!(
        journal.compact_admission_segment_count_for_test(),
        1,
        "ownership authority must be an operand of the compact transaction"
    );
    assert_eq!(
        journal.merged_for_test(&compact).unwrap(),
        canonical_delta,
        "the ownership-guarded compact transaction changed the canonical public delta"
    );
    assert_eq!(
        compact.normalized_signature(),
        canonical.normalized_signature()
    );
    assert_eq!(
        compact.resources.normalized_signature(),
        canonical.resources.normalized_signature()
    );
    assert_eq!(compact.accounting, canonical.accounting);
    assert_eq!(
        compact.trace.retained_records(),
        canonical.trace.retained_records()
    );
    compact.validate_executable_indexes().unwrap();
}

#[test]
fn compact_ownership_alias_creation_is_exact_and_rolls_back_after_a_later_failure() {
    let mut canonical = dqc_new_service_alias_state();
    expose_ready_admission_as_boundary(&mut canonical);
    let boundary = Kernel::peek_next_boundary(&canonical).unwrap();
    let canonical_delta =
        Kernel::apply_boundary_forced_scalar_for_test(&mut canonical, boundary).unwrap();
    assert_eq!(
        canonical_delta.ownerships.len(),
        1,
        "the fixture must exercise ownership queue-alias creation"
    );

    let mut successful = dqc_new_service_alias_state();
    expose_ready_admission_as_boundary(&mut successful);
    let mut successful_execution = ReusableKernelExecution::default();
    let mut successful_journal = super::SegmentedBoundaryJournal::default();
    Kernel::apply_boundary_segmented_reusing(
        &mut successful,
        boundary,
        &mut successful_execution,
        &mut successful_journal,
    )
    .unwrap();
    assert_eq!(
        successful_journal.merged_for_test(&successful).unwrap(),
        canonical_delta
    );
    assert_eq!(
        successful.normalized_signature(),
        canonical.normalized_signature()
    );
    assert_eq!(
        successful.resources.normalized_signature(),
        canonical.resources.normalized_signature()
    );
    assert_eq!(successful.accounting, canonical.accounting);
    assert_eq!(
        successful.trace.retained_records(),
        canonical.trace.retained_records()
    );
    let compact_segment = successful_journal
        .first_compact_admission_segment_index_for_test()
        .expect("the ownership alias fixture must use a compact transaction");
    let failure_segment = compact_segment + 1;
    assert!(
        failure_segment < successful_journal.segment_count_for_test(),
        "zero-duration protected service must have a later completion segment"
    );

    let mut state = dqc_new_service_alias_state();
    expose_ready_admission_as_boundary(&mut state);
    state.validate_executable_indexes().unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let checkpoints_before = state.trace.test_checkpoint_shape();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    journal.fail_before_segment_for_test(Some(failure_segment));
    let error = match Kernel::apply_boundary_segmented_reusing(
        &mut state,
        boundary,
        &mut execution,
        &mut journal,
    ) {
        Ok(_) => panic!("the injected failure unexpectedly committed the completion"),
        Err(error) => error,
    };

    assert!(
        error.to_string().contains(&format!(
            "injected failure before segment {failure_segment}"
        )),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(state.trace.test_checkpoint_shape(), checkpoints_before);
    state.validate_executable_indexes().unwrap();
}

#[test]
fn compact_admission_rolls_back_every_domain_after_a_later_segment_fails() {
    let mut successful = two_compact_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut successful);
    let boundary = Kernel::peek_next_boundary(&successful).unwrap();
    let mut successful_execution = ReusableKernelExecution::default();
    let mut successful_journal = super::SegmentedBoundaryJournal::default();
    Kernel::apply_boundary_segmented_reusing(
        &mut successful,
        boundary,
        &mut successful_execution,
        &mut successful_journal,
    )
    .unwrap();
    assert_eq!(
        successful_journal.compact_admission_segment_count_for_test(),
        2
    );
    let second_compact_segment = successful_journal
        .first_compact_admission_segment_index_for_test()
        .unwrap()
        + 1;

    let mut state = two_compact_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut state);
    state.validate_executable_indexes().unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let checkpoints_before = state.trace.test_checkpoint_shape();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    journal.fail_before_segment_for_test(Some(second_compact_segment));

    let error = match Kernel::apply_boundary_segmented_reusing(
        &mut state,
        boundary,
        &mut execution,
        &mut journal,
    ) {
        Ok(_) => panic!("the injected failure unexpectedly committed the second admission"),
        Err(error) => error,
    };

    assert!(
        error.to_string().contains(&format!(
            "injected failure before segment {second_compact_segment}"
        )),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(state.trace.test_checkpoint_shape(), checkpoints_before);
    state.validate_executable_indexes().unwrap();
}

#[test]
fn completed_zero_duration_compact_admission_rolls_back_after_a_later_failure() {
    let mut successful = two_zero_duration_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut successful);
    let boundary = Kernel::peek_next_boundary(&successful).unwrap();
    let mut successful_execution = ReusableKernelExecution::default();
    let mut successful_journal = super::SegmentedBoundaryJournal::default();
    Kernel::apply_boundary_segmented_reusing(
        &mut successful,
        boundary,
        &mut successful_execution,
        &mut successful_journal,
    )
    .unwrap();
    let compact_segments = successful_journal.compact_admission_segment_indices_for_test();
    assert_eq!(compact_segments.len(), 2);
    let second_compact_segment = compact_segments[1];

    let mut state = two_zero_duration_scalar_admission_state();
    expose_ready_admission_as_boundary(&mut state);
    state.validate_executable_indexes().unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let checkpoints_before = state.trace.test_checkpoint_shape();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = super::SegmentedBoundaryJournal::default();
    journal.fail_before_segment_for_test(Some(second_compact_segment));

    let error = match Kernel::apply_boundary_segmented_reusing(
        &mut state,
        boundary,
        &mut execution,
        &mut journal,
    ) {
        Ok(_) => panic!("the injected late failure unexpectedly committed"),
        Err(error) => error,
    };

    assert!(
        error.to_string().contains(&format!(
            "injected failure before segment {second_compact_segment}"
        )),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(state.trace.test_checkpoint_shape(), checkpoints_before);
    state.validate_executable_indexes().unwrap();
}

#[test]
fn prepared_admission_direct_executable_plan_matches_generic_control() {
    struct ControlReset;

    impl Drop for ControlReset {
        fn drop(&mut self) {
            set_generic_prepared_admission_executable_index_control_for_test(false);
        }
    }

    let _control_reset = ControlReset;
    for (name, fixture) in [
        (
            "prepared scalar",
            prepared_scalar_state as fn() -> SchedulerState,
        ),
        ("prepared batch", prepared_batch_state),
        ("bound scalar", bound_scalar_state),
        ("sticky bound scalar", sticky_bound_scalar_state),
        ("DQC acquire", dqc_acquire_state),
    ] {
        set_generic_prepared_admission_executable_index_control_for_test(false);
        let mut direct = fixture();
        expose_ready_admission_as_boundary(&mut direct);
        let boundary = Kernel::peek_next_boundary(&direct)
            .unwrap_or_else(|| panic!("{name} direct path has no boundary"));
        let direct_delta = Kernel::apply_boundary_forced_scalar_for_test(&mut direct, boundary)
            .unwrap_or_else(|error| panic!("{name} direct path failed: {error}"));
        direct.validate_executable_indexes().unwrap();

        set_generic_prepared_admission_executable_index_control_for_test(true);
        let mut generic = fixture();
        expose_ready_admission_as_boundary(&mut generic);
        let generic_boundary = Kernel::peek_next_boundary(&generic)
            .unwrap_or_else(|| panic!("{name} generic control has no boundary"));
        assert_eq!(generic_boundary, boundary, "{name} boundary diverged");
        let generic_delta =
            Kernel::apply_boundary_forced_scalar_for_test(&mut generic, generic_boundary)
                .unwrap_or_else(|error| panic!("{name} generic control failed: {error}"));
        generic.validate_executable_indexes().unwrap();

        assert_eq!(direct_delta, generic_delta, "{name} delta diverged");
        assert_eq!(
            direct.normalized_signature(),
            generic.normalized_signature(),
            "{name} scheduler state diverged"
        );
        assert_eq!(
            direct.resources.normalized_signature(),
            generic.resources.normalized_signature(),
            "{name} resources diverged"
        );
        assert_eq!(
            direct.executable_indexes_for_test(),
            generic.executable_indexes_for_test(),
            "{name} executable indexes diverged"
        );
        assert_eq!(
            direct.accounting, generic.accounting,
            "{name} accounting diverged"
        );
        assert_eq!(
            direct.trace.retained_records(),
            generic.trace.retained_records(),
            "{name} trace diverged"
        );
    }
}

#[test]
fn reusable_admission_frame_retains_caller_owned_vector_storage() {
    let mut execution =
        assert_reusable_admission_boundary_matches_owned("prepared scalar", prepared_scalar_state);
    let first_storage = execution.admission_storage_identity_for_test();
    assert!(
        first_storage.iter().any(|(_, capacity)| *capacity != 0),
        "the prepared scalar admission must exercise caller-owned vector storage"
    );

    let mut second_state = prepared_scalar_state();
    expose_ready_admission_as_boundary(&mut second_state);
    let boundary = Kernel::peek_next_boundary(&second_state).unwrap();
    Kernel::apply_boundary_forced_scalar_reusing_for_test(
        &mut second_state,
        boundary,
        &mut execution,
    )
    .unwrap();

    assert_eq!(
        execution.admission_storage_identity_for_test(),
        first_storage
    );
}

#[test]
fn reusable_admission_rejects_a_mismatched_receipt_atomically() {
    let PreparedScalarAdmissionForTest {
        mut delta,
        receipt,
        sealed_delta: _,
    } = Kernel::prepare_single_scalar_admission_for_test(&prepared_scalar_state()).unwrap();
    delta.started[0].instance = InstanceId(99);

    let mut state = prepared_scalar_state();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let indexes_before = state.executable_indexes_for_test();
    let mut total = Some(TransitionDelta::default());
    let total_before = total.clone();

    let error = {
        let mut journal = super::BoundaryJournal::merged(&mut total);
        apply_reusable_admission_and_append(&mut state, &mut journal, &mut delta, receipt)
            .unwrap_err()
    };

    assert!(
        error
            .to_string()
            .contains("prepared admission receipt does not match its delta"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(state.executable_indexes_for_test(), indexes_before);
    assert_eq!(total, total_before);
    state.validate_executable_indexes().unwrap();
}

#[test]
fn prepared_batch_receipt_rejects_stale_timeout_frontier_atomically() {
    let mut state = prepared_batch_state();
    let prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    let expected = prepared
        .receipt
        .newly_issued_batch_timeouts()
        .first()
        .copied()
        .unwrap();
    let stale = BatchTimeoutEvent {
        compatibility: CohortId(expected.compatibility.0 + 1),
        ..expected
    };
    state.events.push(ScheduledEvent::new(
        stale.at,
        SequenceId(999),
        EventPayload::BatchTimeout(stale),
    ));
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("timeout event frontier is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_batch_receipt_rejects_rekeyed_timeout_event_atomically() {
    let mut state = prepared_batch_state();
    let first = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_batch_admission_for_test(&mut state, first).unwrap();
    state.program.set_root(JobId(2), TemplateId(1)).unwrap();
    let instance = queued_instance(2, 2, 1);
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(2),
        ReadyEntry::new(InstanceId(2), Tick::ZERO, state.next_sequence),
    );
    state.next_sequence = SequenceId(state.next_sequence.0 + 1);
    state.rebuild_executable_indexes_for_setup();

    let prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    let original = state
        .events
        .iter()
        .find(|event| matches!(event.payload, EventPayload::BatchTimeout(_)))
        .cloned()
        .unwrap();
    assert!(state.events.remove_exact(&original));
    state.events.push(ScheduledEvent::new(
        original.key.at,
        SequenceId(original.key.sequence.0 + 1_000),
        original.payload.clone(),
    ));
    state.validate_executable_indexes().unwrap();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("timeout event frontier is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_batch_receipt_rejects_replaced_frontier_with_same_generation_atomically() {
    let mut state = prepared_batch_state();
    let first = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_batch_admission_for_test(&mut state, first).unwrap();
    state.program.set_root(JobId(2), TemplateId(1)).unwrap();
    let instance = queued_instance(2, 2, 1);
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(2),
        ReadyEntry::new(InstanceId(2), Tick::ZERO, state.next_sequence),
    );
    state.next_sequence = SequenceId(state.next_sequence.0 + 1);
    state.rebuild_executable_indexes_for_setup();

    let prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    let original = state
        .events
        .iter()
        .find(|event| matches!(event.payload, EventPayload::BatchTimeout(_)))
        .cloned()
        .unwrap();
    let mut replacement = EventFrontier::default();
    replacement.push(ScheduledEvent::new(
        original.key.at,
        SequenceId(original.key.sequence.0 + 1_000),
        original.payload.clone(),
    ));
    state.events = replacement;
    state.validate_executable_indexes().unwrap();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("timeout event frontier is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_batch_receipt_rejects_diverged_frontier_clone_with_same_generation_atomically() {
    let mut state = prepared_batch_state();
    let first = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_batch_admission_for_test(&mut state, first).unwrap();
    state.program.set_root(JobId(2), TemplateId(1)).unwrap();
    let instance = queued_instance(2, 2, 1);
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(2),
        ReadyEntry::new(InstanceId(2), Tick::ZERO, state.next_sequence),
    );
    state.next_sequence = SequenceId(state.next_sequence.0 + 1);
    state.rebuild_executable_indexes_for_setup();

    let original = state
        .events
        .iter()
        .find(|event| matches!(event.payload, EventPayload::BatchTimeout(_)))
        .cloned()
        .unwrap();
    let mut alternate = state.events.clone();
    assert!(state.events.remove_exact(&original));
    state.events.push(ScheduledEvent::new(
        original.key.at,
        SequenceId(original.key.sequence.0 + 1_000),
        original.payload.clone(),
    ));
    assert!(alternate.remove_exact(&original));
    alternate.push(ScheduledEvent::new(
        original.key.at,
        SequenceId(original.key.sequence.0 + 2_000),
        original.payload.clone(),
    ));
    state.validate_executable_indexes().unwrap();
    alternate.validate_indexes().unwrap();

    let prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    state.events = alternate;
    state.validate_executable_indexes().unwrap();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("timeout event frontier is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_batch_receipt_rejects_timeout_payload_forgery_atomically() {
    let mut state = prepared_batch_state();
    let mut prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    let EventPayload::BatchTimeout(timeout) = prepared.delta.scheduled[0].payload else {
        panic!("prepared batch admission omitted its timeout event");
    };
    prepared.delta.scheduled[0].payload = EventPayload::BatchTimeout(BatchTimeoutEvent {
        compatibility: CohortId(timeout.compatibility.0 + 1),
        ..timeout
    });
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error.to_string().contains("sealed delta is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_batch_receipt_rejects_rekeyed_scheduled_timeout_atomically() {
    let mut state = prepared_batch_state();
    let mut prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    prepared.delta.scheduled[0].key.sequence =
        SequenceId(prepared.delta.scheduled[0].key.sequence.0 + 1_000);
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error.to_string().contains("sealed delta is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn prepared_receipt_rejects_unsealed_ownership_edit_atomically() {
    let mut state = prepared_scalar_state();
    let mut prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    let key = OwnershipKey::new(JobId(99), ResourceId(1));
    prepared.delta.ownerships.push(OwnershipEdit {
        key,
        before: None,
        after: None,
    });
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();

    assert!(Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
}

#[test]
fn prepared_receipt_rejects_forbidden_instance_frontier_before_direct_commit() {
    let mut state = prepared_scalar_state();
    let mut prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    prepared.delta.instance_frontier = Some(ValueChange::new(InstanceId(2), InstanceId(3)));
    prepared.sealed_delta.clone_from(&prepared.delta);

    reset_scheduler_preflight_footprint();
    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission delta is not a standalone canonical start",
    );
    let footprint = scheduler_preflight_footprint();
    assert_eq!(footprint.prepared_admission_direct_commits, 0);
    assert_eq!(footprint.prepared_admission_generic_commit_controls, 0);
}

#[test]
fn prepared_receipt_rejects_post_seal_accounting_mutation_atomically() {
    let mut state = prepared_scalar_state();
    let mut prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    prepared
        .delta
        .accounting
        .stage_count
        .insert("forged-start".to_string(), 1);

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission sealed delta is stale",
    );
}

#[test]
fn malformed_completion_endpoint_rejects_every_journal_atomically() {
    let mut state = bound_scalar_state();
    let mut prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    prepared.delta.scheduled[0].key.at = Tick::new(11).unwrap();
    let scheduler_before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let accounting_before = state.accounting.clone();
    let trace_before = state.trace.retained_records().to_vec();
    let checkpoints_before = state.trace.test_checkpoint_shape();

    assert!(Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), scheduler_before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.accounting, accounting_before);
    assert_eq!(state.trace.retained_records(), trace_before);
    assert_eq!(state.trace.test_checkpoint_shape(), checkpoints_before);
}

#[test]
fn prepared_commit_touches_only_the_receipted_resource() {
    let mut state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();

    reset_catalog_hot_path_footprint();
    let delta = Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    let footprint = catalog_hot_path_footprint();

    assert_eq!(delta.started.len(), 1);
    assert_eq!(delta.resource_operations.len(), 1);
    assert_eq!(footprint.before_endpoint_validations, 1);
    assert_eq!(
        footprint.after_endpoint_validations, 0,
        "the sealed preflight proof must make a second rich endpoint scan unnecessary"
    );
    assert_eq!(footprint.full_catalog_scans, 0);
    assert_eq!(footprint.arbiter_clones, 0);
}

#[test]
fn prepared_commit_bypasses_generic_scheduler_preflight() {
    let mut state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();

    reset_scheduler_preflight_footprint();
    crate::engine_v2::scheduler::state::set_scalar_claim_projection_tracking(true);
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    crate::engine_v2::scheduler::state::set_scalar_claim_projection_tracking(false);
    let footprint = scheduler_preflight_footprint();

    assert_eq!(footprint.generic_delta_preflights, 0);
    assert_eq!(footprint.full_invariant_entries, 0);
    assert_eq!(footprint.event_preflight_entries, 0);
    assert_eq!(footprint.projected_invariant_entries, 0);
    assert_eq!(footprint.sequence_domain_entries, 0);
    assert_eq!(footprint.event_store_visits, 0);
    assert_eq!(footprint.instance_store_visits, 0);
    assert_eq!(footprint.ready_store_visits, 0);
    assert_eq!(footprint.running_store_visits, 0);
    assert_eq!(footprint.ownership_store_visits, 0);
    assert_eq!(footprint.resource_binding_store_visits, 0);
    assert_eq!(footprint.instance_binding_store_visits, 0);
    assert_eq!(footprint.scalar_claim_projection_calls, 1);
    assert_eq!(footprint.scalar_claim_heap_projections, 0);
    assert_eq!(footprint.scalar_claim_key_heap_indexes, 0);
    assert_eq!(
        footprint.executable_index_plan_compilations, 0,
        "prepared admission must not rediscover its sealed executable-index shape"
    );
    assert_eq!(
        footprint.prepared_admission_executable_index_plan_compilations, 1,
        "prepared admission must compile exactly one direct executable-index plan"
    );
    assert_eq!(
        footprint.prepared_admission_direct_commits, 1,
        "prepared admission must commit exactly one sealed direct state projection"
    );
    assert_eq!(
        footprint.prepared_admission_generic_commit_controls, 0,
        "production prepared admission must not enter the generic commit funnel"
    );
    assert_eq!(footprint.projected_allocation_heap_indexes, 0);
}

#[test]
fn prepared_choice_receipt_retains_no_ranked_prefix_endpoints() {
    let state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();

    assert_eq!(
        prepared.receipt.retained_scheduler_choice_endpoint_count(),
        0
    );
}

#[test]
fn prepared_receipt_rejects_unvisited_candidate_that_overtakes_selected_choice_atomically() {
    let mut state = prepared_scalar_state();
    state.program.set_root(JobId(2), TemplateId(1)).unwrap();
    let second = queued_instance(2, 2, 1);
    state.instances.0.insert(second.id, second);
    state
        .ready
        .0
        .get_mut(&InstanceId(1))
        .unwrap()
        .queue_sequence = SequenceId(20);
    state.ready.0.insert(
        InstanceId(2),
        ReadyEntry::new(InstanceId(2), Tick::ZERO, SequenceId(30)),
    );
    state.next_sequence = SequenceId(31);
    state.rebuild_executable_indexes_for_setup();

    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    assert_eq!(prepared.delta.started[0].instance, InstanceId(1));

    state
        .ready
        .0
        .get_mut(&InstanceId(2))
        .unwrap()
        .queue_sequence = SequenceId(10);
    state.rebuild_executable_indexes_for_setup();
    let fresh = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    assert_eq!(fresh.delta.started[0].instance, InstanceId(2));

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission scheduler choice frontier is stale",
    );
}

#[test]
fn prepared_receipt_rejects_replaced_scheduler_frontier_with_same_generation_atomically() {
    let mut state = prepared_scalar_state();
    let prepared_generation = state.scheduler_choice_frontier_generation();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();

    state.scheduler_choice_frontier = Default::default();
    state.rebuild_executable_indexes_for_setup();
    assert_eq!(
        state.scheduler_choice_frontier_generation(),
        prepared_generation
    );

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission scheduler choice frontier is stale",
    );
}

#[test]
fn replayable_delta_uses_ordinary_exact_apply() {
    let mut state = bound_scalar_state();
    let delta = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&delta).unwrap();

    reset_catalog_hot_path_footprint();
    state.apply_delta(&delta).unwrap();
    let footprint = catalog_hot_path_footprint();

    assert_eq!(state.normalized_signature(), after);
    assert!(footprint.full_catalog_scans >= 2);
    assert!(footprint.arbiter_clones > 0);
}

#[test]
fn stale_resource_receipt_rejects_atomically() {
    let mut state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    let resource = ResourceId(1);
    let stale_revision = state
        .resources
        .bump_resource_revision_for_test(resource)
        .unwrap();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error =
        Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(error
        .to_string()
        .contains("resource revision does not match operation endpoint"));
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
    assert_eq!(
        state.resources.resource_revision(resource).unwrap(),
        stale_revision
    );
}

#[test]
fn compact_resource_authority_rejects_revision_and_equal_storage_replacements() {
    for replacement in ["revision", "equal-storage"] {
        let mut state = prepared_scalar_state();
        let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
        let operation = &prepared.delta.resource_operations[0];
        let authority = state
            .resources
            .prepare_resource_admission_authority(operation)
            .unwrap();
        match replacement {
            "revision" => {
                state
                    .resources
                    .bump_resource_revision_for_test(ResourceId(1))
                    .unwrap();
            }
            "equal-storage" => {
                state
                    .resources
                    .replace_resource_entry_with_equal_clone_for_test(ResourceId(1))
                    .unwrap();
            }
            _ => unreachable!(),
        }

        let error = state
            .resources
            .validate_resource_admission_authority(operation, &authority)
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("resource generation does not match prepared admission authority"),
            "{replacement}: {error}",
        );
    }
}

#[test]
fn prepared_resource_post_commit_rejection_rolls_back_atomically() {
    let mut state = prepared_scalar_state();
    let mut prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    let stale_boundary = Some(Tick::MAX);
    prepared.delta.resource_operations[0].set_outcome_next_boundary_for_test(stale_boundary);
    prepared.sealed_delta = prepared.delta.clone();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    reset_catalog_hot_path_footprint();
    let error =
        Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap_err();
    let footprint = catalog_hot_path_footprint();

    assert!(
        error
            .to_string()
            .contains("resource operation global next boundary is stale"),
        "{error}"
    );
    assert_eq!(footprint.before_endpoint_validations, 1);
    assert_eq!(
        footprint.after_endpoint_validations, 0,
        "the exact global-boundary postcondition must not repeat rich endpoint validation"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn stale_instance_binding_receipt_rejects_atomically() {
    let mut state = bound_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state.instance_bindings.insert(InstanceId(1), ResourceId(2));
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    assert!(Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}

#[test]
fn stale_scheduler_planning_authority_receipt_rejects_atomically() {
    let mut state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state.planning_authority = PlanningAuthority::testing_manifest(JobId(1));

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission planning authority is stale",
    );
}

#[test]
fn stale_program_planning_authority_receipt_rejects_atomically() {
    let mut state = prepared_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state
        .program
        .replace_planning_authority_binding_for_test(Some(PlanningAuthority::Disabled));

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission planning authority is stale",
    );
}

#[test]
fn stale_sticky_binding_receipt_rejects_atomically() {
    let mut state = sticky_bound_scalar_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state
        .resource_bindings
        .insert(ResourceBindingKey::new(JobId(1), "CPU"), ResourceId(2));

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission sticky binding is stale",
    );
}

#[test]
fn stale_protected_ownership_receipt_rejects_atomically() {
    let mut state = dqc_service_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state
        .ownerships
        .0
        .get_mut(&OwnershipKey::new(JobId(1), DQC_DEVICE))
        .unwrap()
        .public_lane = LaneId(1);
    state.rebuild_executable_indexes_for_setup();

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission ownership endpoint is stale",
    );
}

#[test]
fn stale_dqc_lifecycle_receipt_rejects_atomically() {
    let mut state = dqc_acquire_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state.program.replace_dqc_lifecycle_for_test(
        DQC_ACQUIRE,
        DqcOwnershipLifecycle {
            acquire: DQC_ACQUIRE,
            services: vec![TemplateId(99)],
            release: DQC_RELEASE,
        },
    );

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission lifecycle authority is stale",
    );
}

#[test]
fn stale_acquire_eligibility_receipt_rejects_atomically() {
    let mut state = dqc_acquire_state();
    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    state.program.replace_acquire_eligibility_for_test(
        DQC_ACQUIRE,
        ResourceEligibility::SameBase {
            base: "DQC".to_string(),
            candidates: vec![DQC_DEVICE, ResourceId(11)],
            sticky: false,
        },
    );
    state.rebuild_executable_indexes_for_setup();

    assert_stale_receipt_rejected_atomically(
        &mut state,
        prepared,
        "prepared admission acquire eligibility is stale",
    );
}
