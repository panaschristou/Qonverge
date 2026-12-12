#[cfg(test)]
use super::CANDIDATE_PROJECTION_COUNT;
use super::{
    operation_scheduling_scalars, AdmissionCandidate, Candidate, CandidateClass, EngineV2Error,
    NodeTemplate, OperationScheduling, OperationSchedulingScalars, OwnershipTemplate, ReadyEntry,
    ResourceClass, ResourceEligibility, RuntimeInstance, SchedulerState,
};

pub(super) fn resolve_resource_eligibility(
    state: &SchedulerState,
    instance: &RuntimeInstance,
    scheduling: &mut OperationScheduling,
) -> Result<(), EngineV2Error> {
    scheduling.eligibility.validate(&scheduling.demands)?;
    let resource = match &scheduling.eligibility {
        ResourceEligibility::StaticDemands => return Ok(()),
        ResourceEligibility::Exact(resource) => *resource,
        ResourceEligibility::SameBase {
            base,
            candidates,
            sticky,
        } => {
            let existing = state.bound_instance_resource(instance.id).ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "admission",
                    message: "same-base instance was not bound at ready insertion".to_string(),
                }
            })?;
            if !candidates.contains(&existing) || !state.resources.contains(existing) {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "admission",
                    message: "instance binding is outside the executable candidate set".to_string(),
                });
            }
            if *sticky
                && state.bound_resource_in_scope(
                    instance.identity.job,
                    &instance.identity.scope,
                    base,
                ) != Some(existing)
            {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "admission",
                    message: "sticky instance and job/base bindings disagree".to_string(),
                });
            }
            existing
        }
    };
    let demand = scheduling.demands.get_mut(0).ok_or_else(|| {
        EngineV2Error::ModelValidation("resource eligibility has no principal demand".to_string())
    })?;
    demand.resource = resource;
    if let Some(capacity) = state.resources.capacity(resource)? {
        demand.capacity.memory_bytes = if capacity.memory_bytes == 0 {
            0
        } else {
            demand.capacity.memory_bytes.min(capacity.memory_bytes)
        };
    }
    Ok(())
}

pub(super) fn candidate(
    state: &SchedulerState,
    ready: &ReadyEntry,
) -> Result<AdmissionCandidate, EngineV2Error> {
    let instance = state
        .instances
        .0
        .get(&ready.instance)
        .ok_or(EngineV2Error::UnknownInstance(ready.instance.0))?;
    let candidate = projected_candidate_from_ready(state, ready, instance)?;
    Ok(AdmissionCandidate {
        candidate,
        ready: ready.clone(),
        job: instance.identity.job,
    })
}

fn candidate_scheduling_scalars(
    state: &SchedulerState,
    instance: &RuntimeInstance,
) -> Result<(OperationSchedulingScalars, bool), EngineV2Error> {
    match state.program.template(instance.template)? {
        NodeTemplate::Operation(operation) => Ok((
            operation_scheduling_scalars(operation, instance.identity.iteration)?,
            true,
        )),
        NodeTemplate::Transfer(transfer) => {
            state
                .resources
                .route_resource(transfer.source, transfer.destination)?;
            Ok((
                OperationSchedulingScalars::from_scheduling(&OperationScheduling::default()),
                true,
            ))
        }
        NodeTemplate::Acquire(acquire) => {
            let selected = match state
                .program
                .configured_acquire_eligibility(instance.template)?
            {
                Some(ResourceEligibility::SameBase { .. }) => state
                    .bound_instance_resource(instance.id)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "admission",
                        message: "same-base DQC acquire was not bound at enqueue".to_string(),
                    })?,
                Some(ResourceEligibility::Exact(resource)) => *resource,
                Some(ResourceEligibility::StaticDemands) => {
                    return Err(EngineV2Error::ModelValidation(
                        "DQC acquire cannot use static eligibility".to_string(),
                    ));
                }
                None => acquire.ownership.device(),
            };
            match &acquire.ownership {
                OwnershipTemplate::DqcExclusive { .. } => {
                    state.resources.capacity(selected)?.ok_or_else(|| {
                        EngineV2Error::ModelValidation(format!(
                            "exclusive DQC {} is not capacity-backed",
                            selected.0
                        ))
                    })?;
                }
                OwnershipTemplate::DqcCohort { .. } => {
                    state.resources.cohort_resource(selected)?;
                }
                OwnershipTemplate::DqcMultiprogrammed { .. }
                | OwnershipTemplate::DqcPartition { .. } => {}
            }
            let mut scheduling =
                OperationSchedulingScalars::from_scheduling(&OperationScheduling::default());
            scheduling.resource = ResourceClass::Dqc;
            Ok((scheduling, false))
        }
        NodeTemplate::Release(_) => {
            let mut scheduling =
                OperationSchedulingScalars::from_scheduling(&OperationScheduling::default());
            scheduling.resource = ResourceClass::Dqc;
            Ok((scheduling, true))
        }
        _ => Err(EngineV2Error::KernelInvariant {
            phase: "admission",
            message: format!("ready instance {} is not executable", instance.id.0),
        }),
    }
}

#[cfg(test)]
pub(super) fn candidate_from_ready(
    state: &SchedulerState,
    ready: &ReadyEntry,
) -> Result<Candidate, EngineV2Error> {
    let instance = state
        .instances
        .0
        .get(&ready.instance)
        .ok_or(EngineV2Error::UnknownInstance(ready.instance.0))?;
    projected_candidate_from_ready(state, ready, instance)
}

fn projected_candidate_from_ready(
    state: &SchedulerState,
    ready: &ReadyEntry,
    instance: &RuntimeInstance,
) -> Result<Candidate, EngineV2Error> {
    #[cfg(test)]
    if super::candidate_projection_tracking_enabled_for_test() {
        CANDIDATE_PROJECTION_COUNT.with(|count| {
            count.set(
                count
                    .get()
                    .checked_add(1)
                    .expect("candidate projection count overflowed"),
            );
        });
    }
    let (mut scheduling, can_continue_ownership) = candidate_scheduling_scalars(state, instance)?;
    let ownership_continuation =
        can_continue_ownership && state.has_ownership_for_identity(&instance.identity)?;
    if ownership_continuation {
        scheduling.class = CandidateClass::OwnershipContinuation;
    }
    Ok(Candidate {
        instance: ready.instance,
        queue_sequence: ready.queue_sequence,
        resource: scheduling.resource,
        class: scheduling.class,
        enqueued_at: ready.enqueued_at,
        duration: scheduling.duration,
        task_device_workload: scheduling.task_device_workload,
        next_node_workload: scheduling.next_node_workload,
        feeds_qa: scheduling.feeds_qa,
        feeds_dqc: scheduling.feeds_dqc,
        qec_drain_overage: scheduling.qec_drain_overage,
    })
}
