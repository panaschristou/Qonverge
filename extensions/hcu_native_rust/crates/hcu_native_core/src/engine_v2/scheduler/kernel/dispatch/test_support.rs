use super::super::super::{
    BoundaryReason, EngineV2Error, EventPayload, InstanceEdit, InstanceStatus, NodeTemplate,
    OwnershipEdit, OwnershipKey, OwnershipRecord, ReadyEdit, ResourceClass, RunningEdit,
    RunningEntry, ScheduledEvent, SchedulerState, SequenceId, StartedAllocation, ValueChange,
};
use super::super::{
    action_delta, admission, admission::AdmissionLifecycle, PreparedScalarAdmissionForTest,
};
use super::{append_structural_start, qec_decoder_lane, structural_binding_provenance};

fn select(
    state: &SchedulerState,
) -> Result<Option<(admission::AdmissionCandidate, admission::AdmissionPlan)>, EngineV2Error> {
    let mut order = admission::AdmissionOrder::new(state)?;
    order.select(state, None, None)
}

pub(in crate::engine_v2::scheduler::kernel) fn prepare_single_scalar_admission_for_test(
    state: &SchedulerState,
) -> Result<PreparedScalarAdmissionForTest, EngineV2Error> {
    prepare_single_admission_for_test(state, false)
}

pub(in crate::engine_v2::scheduler::kernel) fn prepare_single_batch_admission_for_test(
    state: &SchedulerState,
) -> Result<PreparedScalarAdmissionForTest, EngineV2Error> {
    prepare_single_admission_for_test(state, true)
}

fn prepare_single_admission_for_test(
    state: &SchedulerState,
    expected_batch: bool,
) -> Result<PreparedScalarAdmissionForTest, EngineV2Error> {
    let Some((candidate, plan)) = select(state)? else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "prepared-admission-test",
            message: "test fixture has no admissible candidate".to_string(),
        });
    };
    let receipt = plan.receipt.ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "prepared-admission-test",
        message: "test fixture candidate omitted its prepared admission receipt".to_string(),
    })?;
    if receipt.is_batch() != expected_batch {
        return Err(EngineV2Error::KernelInvariant {
            phase: "prepared-admission-test",
            message: "test fixture candidate produced the wrong admission receipt kind".to_string(),
        });
    }
    let instance_id = admission::instance(&candidate);
    let before = state
        .instances
        .0
        .get(&instance_id)
        .cloned()
        .ok_or(EngineV2Error::UnknownInstance(instance_id.0))?;
    let mut after = before.clone();
    after.status = InstanceStatus::Running;
    let job = before.identity.job;
    let identity = before.identity.clone();
    let scope = before.identity.scope.clone();
    let template = before.template;
    let allocations = plan.operation.allocations().to_vec();
    let running_allocations = if matches!(plan.lifecycle, AdmissionLifecycle::Acquire(_)) {
        Vec::new()
    } else {
        allocations.clone()
    };
    let mut delta = action_delta(BoundaryReason::PolicyDecision);
    let decoder_lane = qec_decoder_lane(state, &identity, &allocations)?;
    if let Some(edit) = state
        .qec
        .plan_phase_admission(&state.program, &identity, decoder_lane)?
    {
        delta.qec_processes.push(edit);
    }
    let mut sequence = state.next_sequence;
    let structural_binding = structural_binding_provenance(
        state,
        instance_id,
        &plan.lifecycle,
        &plan.guard,
        &allocations,
        &running_allocations,
    )?;
    if !plan.internally_timed {
        let completion_at = state.now.checked_add(plan.duration)?;
        delta.scheduled.push(ScheduledEvent::new(
            completion_at,
            sequence,
            EventPayload::Complete(instance_id),
        ));
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    for timeout in receipt.newly_issued_batch_timeouts() {
        delta.scheduled.push(ScheduledEvent::new(
            timeout.at,
            sequence,
            EventPayload::BatchTimeout(*timeout),
        ));
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    if sequence != state.next_sequence {
        delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    }
    delta.resource_operations.push(plan.operation.into_rich()?);
    delta.started.push(StartedAllocation {
        instance: instance_id,
        operation_index: 0,
    });
    delta.instances.push(InstanceEdit {
        instance: instance_id,
        before: Some(before),
        after: Some(after),
    });
    delta.ready.push(ReadyEdit {
        instance: instance_id,
        before: Some(candidate.ready.clone()),
        after: None,
    });
    let mut running = RunningEntry::new(instance_id, running_allocations);
    running.public_queue = candidate.ready.public_queue;
    if !plan.defer_internal_boundary {
        running.service_started_at = Some(state.now);
        running.active_since = Some(state.now);
    }
    if let AdmissionLifecycle::Acquire(ownership) = &plan.lifecycle {
        let lifecycle = state.program.dqc_lifecycle(template)?;
        let source_queue =
            candidate
                .ready
                .public_queue
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "prepared-admission-test",
                    message: "DQC acquire test fixture has no source queue identity".to_string(),
                })?;
        let key = OwnershipKey::in_scope(job, scope, ownership.device());
        let guard =
            plan.guard
                .ownership
                .as_ref()
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "prepared-admission-test",
                    message: "DQC acquire test fixture omitted its ownership guard".to_string(),
                })?;
        if guard.key != key || guard.expected.is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "prepared-admission-test",
                message: "DQC acquire test fixture has a noncanonical ownership guard".to_string(),
            });
        }
        let public_lane = if let Some(lane) = allocations.first().and_then(|entry| entry.lane) {
            lane
        } else {
            state.next_public_ownership_lane(key.device)?
        };
        delta.ownerships.push(OwnershipEdit {
            key: key.clone(),
            before: None,
            after: Some(OwnershipRecord {
                key,
                owner_instance: instance_id,
                acquire_template: lifecycle.acquire,
                service_templates: lifecycle.services.clone(),
                release_template: lifecycle.release,
                template: ownership.clone(),
                allocations,
                public_lane,
                service_queues: std::collections::BTreeMap::from([(
                    lifecycle.services[0],
                    source_queue,
                )]),
            }),
        });
    } else if matches!(plan.lifecycle, AdmissionLifecycle::Service)
        && matches!(
            state.program.template(template)?,
            NodeTemplate::Operation(operation)
                if operation.scheduling.resource == ResourceClass::Dqc
                    && operation.scheduling.demands.is_empty()
        )
    {
        let lifecycle = state.program.dqc_lifecycle(template)?;
        let before = plan
            .guard
            .ownership
            .as_ref()
            .and_then(|guard| guard.expected.clone())
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "prepared-admission-test",
                message: "protected service test fixture omitted its ownership guard".to_string(),
            })?;
        if !before.key.authorizes_service_identity(&identity)
            || before.acquire_template != lifecycle.acquire
            || before.service_templates != lifecycle.services
            || before.release_template != lifecycle.release
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "prepared-admission-test",
                message: "protected service test fixture has a noncanonical ownership guard"
                    .to_string(),
            });
        }
        let mut after = before.clone();
        let queue = after
            .service_queues
            .get(&template)
            .copied()
            .or(candidate.ready.public_queue)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "prepared-admission-test",
                message: "protected service test fixture has no source queue identity".to_string(),
            })?;
        running.public_queue = Some(queue);
        if after.service_queues.insert(template, queue).is_none() {
            delta.ownerships.push(OwnershipEdit {
                key: after.key.clone(),
                before: Some(before),
                after: Some(after),
            });
        }
    }
    delta.running.push(RunningEdit {
        instance: instance_id,
        before: None,
        after: Some(running),
    });
    append_structural_start(state, &mut delta, instance_id, structural_binding)?;
    Ok(PreparedScalarAdmissionForTest {
        sealed_delta: delta.clone(),
        delta,
        receipt,
    })
}
