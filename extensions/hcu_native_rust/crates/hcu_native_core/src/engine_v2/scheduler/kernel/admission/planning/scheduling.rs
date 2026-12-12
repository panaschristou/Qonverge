use super::{
    AdmissionLifecycle, BatchDemand, CapacityVector, DurationTick, EngineV2Error, NodeTemplate,
    OperationScheduling, OperationSchedulingScalars, OperationTemplate, OwnershipTemplate,
    ResourceClass, ResourceDemand, ResourceEligibility, RouteDemand, RouteEndpointId,
    RuntimeInstance, SchedulerState, TokenId,
};

fn effective_operation_scheduling(
    operation: &OperationTemplate,
    iteration: u64,
) -> Result<OperationScheduling, EngineV2Error> {
    let scalars = operation_scheduling_scalars(operation, iteration)?;
    let mut scheduling = operation.scheduling.clone();
    scheduling.duration = scalars.duration;
    scheduling.task_device_workload = scalars.task_device_workload;
    scheduling.next_node_workload = scalars.next_node_workload;
    Ok(scheduling)
}

pub(in crate::engine_v2::scheduler::kernel::admission) fn operation_scheduling_scalars(
    operation: &OperationTemplate,
    iteration: u64,
) -> Result<OperationSchedulingScalars, EngineV2Error> {
    let mut scheduling = OperationSchedulingScalars::from_scheduling(&operation.scheduling);
    let Some(partition) = operation.iteration_partition else {
        return Ok(scheduling);
    };
    if iteration >= partition.count {
        return Err(EngineV2Error::ModelValidation(format!(
            "operation iteration {iteration} exceeds partition count {}",
            partition.count
        )));
    }
    if partition.duration {
        scheduling.duration = exact_duration_part(scheduling.duration, partition.count, iteration)?;
    }
    if partition.task_device_workload {
        scheduling.task_device_workload =
            exact_duration_part(scheduling.task_device_workload, partition.count, iteration)?;
    }
    if partition.next_node_workload {
        scheduling.next_node_workload =
            exact_duration_part(scheduling.next_node_workload, partition.count, iteration)?;
    }
    Ok(scheduling)
}

fn exact_duration_part(
    total: DurationTick,
    count: u64,
    iteration: u64,
) -> Result<DurationTick, EngineV2Error> {
    let count = i128::from(count);
    let quotient = total.raw() / count;
    let remainder = total.raw() % count;
    DurationTick::new(quotient + i128::from(i128::from(iteration) < remainder))
}

pub(in crate::engine_v2::scheduler::kernel::admission) fn scheduling(
    state: &SchedulerState,
    instance: &RuntimeInstance,
) -> Result<(OperationScheduling, AdmissionLifecycle), EngineV2Error> {
    match state.program.template(instance.template)? {
        NodeTemplate::Operation(operation) => Ok((
            effective_operation_scheduling(operation, instance.identity.iteration)?,
            AdmissionLifecycle::Service,
        )),
        NodeTemplate::Transfer(transfer) => {
            let route = state
                .resources
                .route_resource(transfer.source, transfer.destination)?;
            let route_demand = ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                RouteDemand::new(
                    RouteEndpointId(transfer.source.0),
                    RouteEndpointId(transfer.destination.0),
                )
                .with_transfer(transfer.payload_bytes, transfer.route_policy)
                .with_duration_override(transfer.duration_override),
            );
            let mut demands = vec![route_demand];
            if let Some(buffer) = transfer.persistent_output_buffer {
                demands.push(
                    ResourceDemand::new(buffer, CapacityVector::ZERO)
                        .with_token(TokenId(instance.identity.instance)),
                );
            }
            Ok((
                OperationScheduling {
                    demands,
                    duration: DurationTick::ZERO,
                    resource: ResourceClass::Other,
                    task_device_workload: DurationTick::ZERO,
                    ..OperationScheduling::default()
                },
                AdmissionLifecycle::Service,
            ))
        }
        NodeTemplate::Acquire(acquire) => {
            let eligibility = state.program.acquire_eligibility(instance.template)?;
            let selected = match &eligibility {
                ResourceEligibility::SameBase { .. } => state
                    .bound_instance_resource(instance.id)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "admission",
                        message: "same-base DQC acquire was not bound at enqueue".to_string(),
                    })?,
                ResourceEligibility::Exact(resource) => *resource,
                ResourceEligibility::StaticDemands => {
                    return Err(EngineV2Error::ModelValidation(
                        "DQC acquire cannot use static eligibility".to_string(),
                    ));
                }
            };
            let ownership = acquire.ownership.with_device(selected);
            let device = ownership.device();
            let capacity = match &ownership {
                OwnershipTemplate::DqcExclusive { .. } => {
                    state.resources.capacity(device)?.ok_or_else(|| {
                        EngineV2Error::ModelValidation(format!(
                            "exclusive DQC {} is not capacity-backed",
                            device.0
                        ))
                    })?
                }
                _ => CapacityVector::new(0, 0, 0, 0, ownership.qubits()),
            };
            let mut demands = vec![
                ResourceDemand::new(device, capacity).with_affinity(instance.identity.clone())
            ];
            if let OwnershipTemplate::DqcCohort { cohort, .. } = ownership {
                let batch = state.resources.cohort_resource(device)?;
                demands.push(
                    ResourceDemand::new(batch, CapacityVector::ZERO)
                        .with_batch(BatchDemand::new(cohort)),
                );
            }
            Ok((
                OperationScheduling {
                    demands,
                    eligibility: ResourceEligibility::StaticDemands,
                    duration: DurationTick::ZERO,
                    resource: ResourceClass::Dqc,
                    ..OperationScheduling::default()
                },
                AdmissionLifecycle::Acquire(ownership),
            ))
        }
        NodeTemplate::Release(_) => Ok((
            OperationScheduling {
                duration: DurationTick::ZERO,
                resource: ResourceClass::Dqc,
                ..OperationScheduling::default()
            },
            AdmissionLifecycle::Release,
        )),
        _ => Err(EngineV2Error::KernelInvariant {
            phase: "admission",
            message: format!("ready instance {} is not executable", instance.id.0),
        }),
    }
}
