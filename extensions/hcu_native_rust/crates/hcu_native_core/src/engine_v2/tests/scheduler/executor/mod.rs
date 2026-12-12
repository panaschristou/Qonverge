use super::*;
use std::collections::BTreeMap;

use crate::engine_v2::scheduler::{
    BatchCompletionAnchorEdit, BatchCompletionDependencyEdit, BatchCompletionIssuanceEdit,
    BatchFormationEdit, BoundaryReason, CompletedAllocation, CursorEdit, InstanceBindingEdit,
    InstanceEdit, OwnershipEdit, ReadyEdit, ResourceBindingEdit, ResourceBindingKey, RunningEdit,
    StartedAllocation, TransitionDelta,
};
use crate::engine_v2::{
    AccountingDelta, Allocation, AllocationId, BatchCompletionAnchor, BatchCompletionDependency,
    BatchCompletionDependencyKey, BatchCompletionIssuance, BatchCompletionIssuanceMember,
    BatchFormationEvidence, BatchFormationKey, BatchFormationProvenance, BatchFormationReason,
    BatchMemberView, BufferOverflowPolicy, CandidateClass, CapacityVector, CohortId, CursorId,
    CursorState, DurationTick, EventPayload, EventPhase, InstanceId, InstanceStatus, JobId, LaneId,
    LogicalOpId, NodeTemplate, OperationScheduling, OperationTemplate, OwnershipKey,
    OwnershipRecord, OwnershipTemplate, Probability, Program, QecBinding, QecBufferBinding,
    QecBufferTokenEdit, QecCodeGeometry, QecFaultPolicy, QecProcessTemplate, QecProfile, QecStore,
    QecTiming, QecTransitionKind, QueueIdentity, ReadyEntry, ResourceClass, ResourceDemand,
    ResourceEligibility, ResourceId, RetryLockPolicy, RetryPolicy, RetryScope, RunningEntry,
    RuntimeInstance, ScheduledEvent, SchedulerState, SequenceId, SequenceRange, TemplateId, Tick,
    TokenId, ValueChange, WindowId, WindowPolicy, WorkAmount,
};

mod dense;
mod effect;
mod interner;
mod proof;
mod tape;
mod validator;

fn materialization_fixture() -> (SchedulerState, TransitionDelta) {
    let state = SchedulerState::default();
    let template = TemplateId(11);
    let instance = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(7), template, 0, 0, 0, 1),
        template,
        status: InstanceStatus::Ready,
        remaining_work: WorkAmount::new(13),
    };
    let delta = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        diagnostic_boundaries: vec![BoundaryReason::Materialization],
        time: Some(ValueChange::new(Tick::ZERO, Tick::new(5).unwrap())),
        instance_frontier: Some(ValueChange::new(InstanceId(1), InstanceId(2))),
        instances: vec![InstanceEdit {
            instance: instance.id,
            before: None,
            after: Some(instance),
        }],
        cursors: vec![CursorEdit {
            cursor: CursorId(3),
            before: None,
            after: Some(CursorState::at_root(TemplateId(17))),
        }],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn ready_policy_fixture() -> (SchedulerState, TransitionDelta) {
    let (state, mut delta) = materialization_fixture();
    delta.sequence = Some(ValueChange::new(SequenceId(0), SequenceId(2)));
    delta.queue_sequence = Some(ValueChange::new(SequenceId(1), SequenceId(3)));
    delta.ready.push(ReadyEdit {
        instance: InstanceId(1),
        before: None,
        after: Some(ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(1))),
    });
    (state, delta)
}

fn resource_lifecycle_fixture() -> (SchedulerState, TransitionDelta) {
    let mut state = SchedulerState::default();
    let acquire = TemplateId(21);
    let service = TemplateId(22);
    let release = TemplateId(23);
    let mut runtime = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(7), acquire, 0, 0, 0, 1),
        template: acquire,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::new(13),
    };
    let public_queue = QueueIdentity::source(&runtime, acquire, Tick::ZERO, SequenceId(1));
    let ready =
        ReadyEntry::new(runtime.id, Tick::ZERO, SequenceId(0)).with_public_queue(public_queue);
    state.instances.0.insert(runtime.id, runtime.clone());
    state.ready.0.insert(runtime.id, ready.clone());

    for resource in [ResourceId(3), ResourceId(5)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
            .unwrap();
    }
    let operation = state
        .resources
        .plan_admit_atomic(
            runtime.id,
            &[
                ResourceDemand::new(ResourceId(5), CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(3), CapacityVector::new(1, 0, 0, 0, 0)),
            ],
            state.now,
        )
        .unwrap();
    let allocations = operation.allocations().to_vec();
    let ownership_key = OwnershipKey::new(runtime.identity.job, ResourceId(3));
    let ownership = OwnershipRecord {
        key: ownership_key.clone(),
        owner_instance: runtime.id,
        acquire_template: acquire,
        service_templates: vec![service],
        release_template: release,
        template: OwnershipTemplate::DqcMultiprogrammed {
            device: ResourceId(3),
            qubits: 1,
        },
        allocations,
        public_lane: LaneId(0),
        service_queues: BTreeMap::from([(service, public_queue)]),
    };
    let mut running = RunningEntry::new(runtime.id, Vec::new());
    running.public_queue = Some(public_queue);
    let before = runtime.clone();
    runtime.status = InstanceStatus::Running;

    let delta = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        diagnostic_boundaries: vec![BoundaryReason::PolicyDecision],
        resource_operations: vec![operation],
        started: vec![StartedAllocation {
            instance: runtime.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: Some(before),
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: Some(ready),
            after: None,
        }],
        running: vec![RunningEdit {
            instance: runtime.id,
            before: None,
            after: Some(running),
        }],
        ownerships: vec![OwnershipEdit {
            key: ownership_key,
            before: None,
            after: Some(ownership),
        }],
        resource_bindings: vec![ResourceBindingEdit {
            key: ResourceBindingKey::new(runtime.identity.job, "shared"),
            before: None,
            after: Some(ResourceId(3)),
        }],
        instance_bindings: vec![InstanceBindingEdit {
            instance: runtime.id,
            before: None,
            after: Some(ResourceId(3)),
        }],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn completion_lifecycle_fixture() -> (SchedulerState, TransitionDelta) {
    let mut state = SchedulerState::default();
    let instance = InstanceId(1);
    let template = TemplateId(31);
    state
        .resources
        .insert_capacity(ResourceId(7), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let allocations = state
        .resources
        .admit_atomic(
            instance,
            &[ResourceDemand::new(
                ResourceId(7),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap();
    let runtime = RuntimeInstance {
        id: instance,
        identity: LogicalOpId::new(JobId(4), template, 0, 0, 0, instance.0),
        template,
        status: InstanceStatus::Running,
        remaining_work: WorkAmount::new(5),
    };
    state.instances.0.insert(instance, runtime.clone());
    state.insert_running_for_setup(RunningEntry::new(instance, allocations.clone()));
    let operation = state
        .resources
        .plan_complete_atomic(instance, &allocations, Tick::ZERO)
        .unwrap();
    let mut completed = runtime.clone();
    completed.status = InstanceStatus::Completed;
    completed.remaining_work = WorkAmount::ZERO;
    let delta = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
        resource_operations: vec![operation],
        completed: vec![CompletedAllocation {
            instance,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance,
            before: Some(runtime),
            after: Some(completed),
        }],
        running: vec![RunningEdit {
            instance,
            before: Some(RunningEntry::new(instance, allocations)),
            after: None,
        }],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn cancellation_lifecycle_fixture() -> (SchedulerState, TransitionDelta) {
    let (state, mut delta) = completion_lifecycle_fixture();
    let running = delta.running[0].before.as_ref().unwrap();
    delta.boundary = BoundaryReason::PolicyDecision;
    delta.diagnostic_boundaries = vec![BoundaryReason::PolicyDecision];
    delta.resource_operations = vec![state
        .resources
        .plan_cancel_atomic(running.instance, &running.allocations, state.now)
        .unwrap()];
    delta.completed.clear();
    let after = delta.instances[0].after.as_mut().unwrap();
    after.status = InstanceStatus::Cancelled;
    (state, delta)
}

fn qec_profile() -> QecProfile {
    QecProfile {
        source_ordinal: 0,
        rounds: 2,
        binding: QecBinding::new(
            ResourceId(1),
            "controller",
            ResourceId(2),
            "decoder",
            ResourceClass::Gpu,
        )
        .with_buffers(
            QecBufferBinding::new(ResourceId(4), 4),
            QecBufferBinding::new(ResourceId(5), 4),
        ),
        timing: QecTiming {
            readout: DurationTick::new(1).unwrap(),
            syndrome_transfer: DurationTick::new(1).unwrap(),
            decode_first: DurationTick::new(2).unwrap(),
            decode_steady: DurationTick::new(1).unwrap(),
            feedback_transfer: DurationTick::new(1).unwrap(),
            apply: DurationTick::new(1).unwrap(),
            commit: DurationTick::ZERO,
        },
        window: WindowPolicy::new(1, 1, 0).unwrap(),
        parallel_windows: 1,
        syndrome_bytes: 1,
        feedback_bytes: 1,
        fault_policy: QecFaultPolicy::default(),
        code: QecCodeGeometry {
            family: "test".to_string(),
            distance: 3,
            data_qubits: 1,
            checks: 1,
        },
    }
}

fn qec_state() -> (SchedulerState, QecProcessTemplate) {
    qec_state_with_profile(qec_profile())
}

fn qec_state_with_profile(profile: QecProfile) -> (SchedulerState, QecProcessTemplate) {
    let mut program = Program::new();
    let dqc_round = TemplateId(1);
    program
        .insert(
            dqc_round,
            NodeTemplate::Operation(
                OperationTemplate::new("DQC", WorkAmount::new(100)).with_scheduling(
                    OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            ResourceId(0),
                            CapacityVector::new(0, 0, 0, 0, 1),
                        )],
                        eligibility: ResourceEligibility::Exact(ResourceId(0)),
                        duration: DurationTick::new(100).unwrap(),
                        resource: ResourceClass::Dqc,
                        class: CandidateClass::Regular,
                        task_device_workload: DurationTick::new(100).unwrap(),
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    let mut next_template = 2;
    let process = QecProcessTemplate::lower_into(
        &mut program,
        &mut next_template,
        JobId(9),
        dqc_round,
        profile,
    )
    .unwrap();
    program.set_root(process.job, process.root).unwrap();
    let qec = QecStore::from_program(&program).unwrap();
    (
        SchedulerState {
            program,
            qec,
            ..SchedulerState::default()
        },
        process,
    )
}

fn qec_process_fixture() -> (SchedulerState, TransitionDelta) {
    let (state, process) = qec_state();
    let identity = LogicalOpId::new(process.job, process.readout, 0, 0, 0, 1);
    let edit = state
        .qec
        .plan_phase_completion(&state.program, &identity)
        .unwrap()
        .unwrap();
    (
        state,
        TransitionDelta {
            boundary: BoundaryReason::ResourceInternal,
            diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
            qec_processes: vec![edit],
            ..TransitionDelta::default()
        },
    )
}

fn qec_retry_fixture() -> (SchedulerState, TransitionDelta) {
    let retry = RetryPolicy::new(
        RetryScope::FullSegment,
        3,
        DurationTick::new(2).unwrap(),
        RetryLockPolicy::Preserve,
    )
    .unwrap();
    let mut profile = qec_profile();
    profile.fault_policy = QecFaultPolicy::new(
        Probability::from_units(Probability::DENOMINATOR).unwrap(),
        Probability::from_units(0).unwrap(),
        Probability::from_units(0).unwrap(),
        retry.fault_action(),
    )
    .unwrap()
    .with_retry_policy(retry)
    .unwrap();
    let (state, process) = qec_state_with_profile(profile);
    let identity = LogicalOpId::new(process.job, process.readout, 0, 0, 0, 1);
    let completion = state
        .qec
        .plan_phase_completion_with_seed(&state.program, &identity, 11)
        .unwrap()
        .unwrap();
    let retry = state
        .qec
        .plan_retry_after(&state.program, &completion)
        .unwrap();
    (
        state,
        TransitionDelta {
            boundary: BoundaryReason::RandomDraw,
            diagnostic_boundaries: vec![BoundaryReason::RandomDraw],
            qec_processes: vec![completion, retry],
            ..TransitionDelta::default()
        },
    )
}

fn qec_buffer_handoff_fixture() -> (SchedulerState, TransitionDelta) {
    let (mut state, process) = qec_state();
    let readout = LogicalOpId::new(process.job, process.readout, 0, 0, 0, 1);
    let readout_edit = state
        .qec
        .plan_phase_completion(&state.program, &readout)
        .unwrap()
        .unwrap();
    state
        .qec
        .preflight_edits(&state.program, std::slice::from_ref(&readout_edit), true)
        .unwrap();
    state
        .qec
        .commit_preflighted(std::slice::from_ref(&readout_edit), true);

    let service_resource = ResourceId(8);
    let buffer_resource = ResourceId(4);
    let token = TokenId(17);
    state
        .resources
        .insert_capacity(service_resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_buffer(buffer_resource, 4, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let producer = LogicalOpId::new(process.job, process.syndrome_transfer, 0, 0, 0, 2);
    let allocations = state
        .resources
        .admit_atomic(
            InstanceId(producer.instance),
            &[
                ResourceDemand::new(service_resource, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(buffer_resource, CapacityVector::ZERO).with_token(token),
            ],
            Tick::ZERO,
        )
        .unwrap();
    let service_allocation = allocations
        .iter()
        .find(|allocation| allocation.resource == service_resource)
        .unwrap()
        .clone();
    let buffer_allocation = allocations
        .iter()
        .find(|allocation| allocation.resource == buffer_resource)
        .unwrap()
        .clone();
    let runtime = RuntimeInstance {
        id: InstanceId(producer.instance),
        identity: producer.clone(),
        template: producer.template,
        status: InstanceStatus::Running,
        remaining_work: WorkAmount::new(1),
    };
    state.instances.0.insert(runtime.id, runtime.clone());
    state.insert_running_for_setup(RunningEntry::new(runtime.id, allocations.clone()));
    state.rebuild_executable_indexes_for_setup();
    let operation = state
        .resources
        .plan_complete_atomic(runtime.id, &[service_allocation], Tick::ZERO)
        .unwrap();
    let token_handoff = state
        .qec
        .plan_buffer_token_handoff(&state.program, &producer, token, buffer_allocation)
        .unwrap();
    let process_edit = state
        .qec
        .plan_phase_completion(&state.program, &producer)
        .unwrap()
        .unwrap();
    let mut completed = runtime.clone();
    completed.status = InstanceStatus::Completed;
    completed.remaining_work = WorkAmount::ZERO;
    let delta = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
        resource_operations: vec![operation],
        completed: vec![CompletedAllocation {
            instance: runtime.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: Some(runtime.clone()),
            after: Some(completed),
        }],
        running: vec![RunningEdit {
            instance: runtime.id,
            before: Some(RunningEntry::new(runtime.id, allocations)),
            after: None,
        }],
        qec_processes: vec![process_edit],
        qec_buffer_tokens: vec![token_handoff],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn qec_buffer_drain_fixture() -> (SchedulerState, TransitionDelta) {
    let (mut state, handoff) = qec_buffer_handoff_fixture();
    let token = handoff.qec_buffer_tokens[0].after().unwrap().clone();
    state.apply_delta(&handoff).unwrap();
    let operation = state
        .resources
        .plan_buffer_claim(
            token.resource(),
            &[token.token()],
            &[token.token()],
            state.now,
        )
        .unwrap();
    let delta = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        diagnostic_boundaries: vec![BoundaryReason::PolicyDecision],
        resource_operations: vec![operation],
        qec_buffer_tokens: vec![QecBufferTokenEdit::remove(token)],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn batch_lifecycle_fixture() -> (SchedulerState, TransitionDelta) {
    let state = SchedulerState::default();
    let instance = InstanceId(1);
    let template = TemplateId(41);
    let runtime = RuntimeInstance {
        id: instance,
        identity: LogicalOpId::new(JobId(6), template, 0, 0, 0, instance.0),
        template,
        status: InstanceStatus::Running,
        remaining_work: WorkAmount::new(1),
    };
    let sequence = SequenceId(11);
    let queue = QueueIdentity::source(&runtime, template, Tick::ZERO, SequenceId(12));
    let event = ScheduledEvent::new(Tick::ZERO, sequence, EventPayload::Complete(instance));
    let member = BatchMemberView {
        allocation: AllocationId(1),
        instance,
        compatibility: CohortId(2),
        enqueued_at: Tick::ZERO,
        work: WorkAmount::new(1),
    };
    let key = BatchFormationKey::new(ResourceId(9), WindowId(3));
    let formation = BatchFormationProvenance {
        key,
        compatibility: CohortId(2),
        reason: BatchFormationReason::Capacity,
        evidence: BatchFormationEvidence::Capacity {
            eligible_count: 1,
            max_size: 1,
        },
        leader: instance,
        members: vec![instance],
        member_allocations: vec![member.allocation],
        controller: ResourceId(9),
        physical_allocation: Allocation {
            id: AllocationId(2),
            resource: ResourceId(9),
            instance,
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
        completion_sequences: BTreeMap::from([(instance, sequence)]),
        queue,
        resource_label: "batch-resource".to_string(),
        capacity_units: 1,
    };
    let anchor = BatchCompletionAnchor {
        resource: key.resource,
        batch: key.batch,
        eligible_count: 1,
        members: vec![instance],
        events: vec![event.clone()],
    };
    let issuance = BatchCompletionIssuance {
        key,
        members: vec![BatchCompletionIssuanceMember {
            member: member.clone(),
            logical: runtime.identity.clone(),
            event: event.clone(),
        }],
    };
    let dependency_key = BatchCompletionDependencyKey::new(key, 0, member.allocation);
    let dependency = BatchCompletionDependency {
        key: dependency_key,
        member,
        logical: runtime.identity,
        event,
    };
    let delta = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        diagnostic_boundaries: vec![BoundaryReason::PolicyDecision],
        batch_formations: vec![BatchFormationEdit {
            key,
            before: None,
            after: Some(formation),
        }],
        batch_completion_anchors: vec![BatchCompletionAnchorEdit {
            key,
            before: None,
            after: Some(anchor),
        }],
        batch_completion_issuances: vec![BatchCompletionIssuanceEdit {
            key,
            before: None,
            after: Some(issuance),
        }],
        batch_completion_dependencies: vec![BatchCompletionDependencyEdit {
            key: dependency_key,
            before: None,
            after: Some(dependency),
        }],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn canonical_lifecycle_span_fixture() -> (SchedulerState, TransitionDelta) {
    let (state, mut delta) = materialization_fixture();
    delta
        .merge(TransitionDelta {
            boundary: BoundaryReason::PolicyDecision,
            ..TransitionDelta::default()
        })
        .unwrap();
    (state, delta)
}

fn event_authority_fixture() -> (SchedulerState, TransitionDelta) {
    let mut state = SchedulerState {
        next_sequence: SequenceId(1),
        ..SchedulerState::default()
    };
    let consumed = ScheduledEvent::new(Tick::ZERO, SequenceId(0), EventPayload::Arrive(JobId(3)));
    state.events.push(consumed.clone());
    let scheduled = ScheduledEvent::new(
        Tick::new(4).unwrap(),
        SequenceId(1),
        EventPayload::Dispatch(ResourceId(7)),
    );
    let delta = TransitionDelta {
        boundary: BoundaryReason::ExternalArrival,
        diagnostic_boundaries: vec![
            BoundaryReason::ExternalArrival,
            BoundaryReason::PolicyDecision,
        ],
        sequence: Some(ValueChange::new(SequenceId(1), SequenceId(3))),
        topology_epoch: Some(ValueChange::new(0, 1)),
        scheduled: vec![scheduled],
        consumed: vec![consumed],
        compact_event_sequences: vec![SequenceRange::new(SequenceId(2), 1).unwrap()],
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn accounting_trace_fixture() -> (SchedulerState, TransitionDelta) {
    let state = SchedulerState::default();
    let delta = TransitionDelta {
        boundary: BoundaryReason::Event(EventPhase::Accounting),
        accounting: AccountingDelta {
            elapsed: DurationTick::new(5).unwrap(),
            stage_service: BTreeMap::from([("decode".to_string(), 3)]),
            stage_wait: BTreeMap::from([("decode".to_string(), 2)]),
            resource_busy: BTreeMap::from([(ResourceId(9), 3)]),
            queue_area: BTreeMap::from([(ResourceId(9), 2)]),
            stage_count: BTreeMap::from([("decode".to_string(), 1)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    (state, delta)
}

fn structural_family_fixture() -> (SchedulerState, TransitionDelta) {
    use crate::engine_v2::tests::structural_family_tests::{
        descriptor, family_program, insert_delta, state_for,
    };

    let program = family_program();
    let source = descriptor(&program, 0, 4, 1, 0, 1);
    (state_for(program), insert_delta(source))
}

fn validation_error(
    state: &SchedulerState,
    delta: &TransitionDelta,
    program: &EffectProgram,
) -> String {
    validate_shadow_effects(state, delta, program)
        .unwrap_err()
        .to_string()
}
