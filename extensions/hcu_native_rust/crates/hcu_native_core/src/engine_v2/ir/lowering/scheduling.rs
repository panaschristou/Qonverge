use super::{
    BTreeMap, BTreeSet, BatchDemand, CandidateClass, CapacityVector, CohortId, DeviceProfile,
    DqcAllocationProfile, DurationTick, EngineV2Error, JobArrival, LoweringMappings, NativeConfig,
    NodeTemplate, OperationScheduling, OperationTemplate, OperationTraceDescriptor,
    OwnershipTemplate, PlanningAuthority, ProfileCatalog, Program, ResourceClass, ResourceDemand,
    ResourceEligibility, ResourceId, RouteMode, SourceCatalog, SourceF64, TaskRouteDescriptor,
    TaskSourceContract, TemplateId, Value, WorkAmount, ARRAY_CONTRACT_KEYS, REPEAT_COUNT_KEYS,
};

pub(super) fn route_resource_id(
    profile: &ProfileCatalog,
) -> Result<Option<ResourceId>, EngineV2Error> {
    if profile.routes.is_empty() {
        Ok(None)
    } else {
        next_synthetic_resource(profile).map(Some)
    }
}

pub(super) fn expected_resource_ids(
    profile: &ProfileCatalog,
) -> Result<BTreeSet<ResourceId>, EngineV2Error> {
    let mut expected = profile
        .devices
        .values()
        .map(|device| device.resource)
        .collect::<BTreeSet<_>>();
    let mut next = next_synthetic_resource(profile)?;
    if !profile.routes.is_empty() {
        expected.insert(next);
        next = increment_resource(next)?;
    }
    if profile.dqc_allocation == DqcAllocationProfile::MonolithicCohort {
        for _ in profile
            .devices
            .values()
            .filter(|device| device.base == "DQC")
        {
            expected.insert(next);
            next = increment_resource(next)?;
        }
    }
    if controller_batch_enabled(profile) {
        expected.insert(next);
    }
    Ok(expected)
}

pub(super) fn ownership_contract(
    source: &TaskSourceContract,
    device: ResourceId,
    profile: DqcAllocationProfile,
) -> OwnershipTemplate {
    match profile {
        DqcAllocationProfile::MonolithicExclusive => OwnershipTemplate::DqcExclusive {
            device,
            qubits: source.qubits,
        },
        DqcAllocationProfile::MonolithicCohort => OwnershipTemplate::DqcCohort {
            device,
            cohort: CohortId(0),
            qubits: source.qubits,
        },
        DqcAllocationProfile::MonolithicMultiprogramming => OwnershipTemplate::DqcMultiprogrammed {
            device,
            qubits: source.qubits,
        },
        DqcAllocationProfile::PartitionedExclusive => OwnershipTemplate::DqcPartition {
            device,
            qubits: source.qubits,
        },
    }
}

pub(super) fn dqc_service_contract(mut operation: OperationTemplate) -> OperationTemplate {
    operation.scheduling.demands.clear();
    operation.scheduling.eligibility = ResourceEligibility::StaticDemands;
    operation
}

pub(super) fn next_synthetic_resource(
    profile: &ProfileCatalog,
) -> Result<ResourceId, EngineV2Error> {
    let max = profile
        .devices
        .values()
        .map(|device| device.resource.0)
        .max()
        .unwrap_or(0);
    max.checked_add(1)
        .map(ResourceId)
        .ok_or(EngineV2Error::IdentityOverflow("synthetic resource"))
}

pub(super) fn increment_resource(resource: ResourceId) -> Result<ResourceId, EngineV2Error> {
    resource
        .0
        .checked_add(1)
        .map(ResourceId)
        .ok_or(EngineV2Error::IdentityOverflow("synthetic resource"))
}

pub(super) fn checked_bandwidth(value: SourceF64) -> Result<u64, EngineV2Error> {
    let value = value.to_f64();
    if value.fract() != 0.0 || value > u64::MAX as f64 {
        return Err(EngineV2Error::ModelValidation(
            "route bandwidth must be an integer byte rate that fits u64".to_string(),
        ));
    }
    Ok(value as u64)
}

pub(super) fn controller_batch_enabled(profile: &ProfileCatalog) -> bool {
    profile
        .policy_name
        .trim()
        .eq_ignore_ascii_case("timeout_batch")
}

pub(super) fn controller_batch_size(profile: &ProfileCatalog) -> Result<usize, EngineV2Error> {
    let raw = profile
        .policy_params
        .get("dqc_max_batch_tasks")
        .or_else(|| profile.policy_params.get("batch_size"));
    let value = match raw {
        Some(value) => value.as_u64().ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "controller batch size must be a nonnegative integer".to_string(),
            )
        })?,
        None => 32,
    };
    let value = usize::try_from(value)
        .map_err(|_| EngineV2Error::IdentityOverflow("controller batch size"))?;
    if value == 0 {
        return Err(EngineV2Error::ModelValidation(
            "controller batch size must be positive".to_string(),
        ));
    }
    Ok(value)
}

pub(super) fn controller_batch_timeout(
    profile: &ProfileCatalog,
) -> Result<DurationTick, EngineV2Error> {
    let seconds = match profile.policy_params.get("dqc_max_wait_s") {
        Some(value) => value.as_f64().ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "controller batch timeout must be numeric seconds".to_string(),
            )
        })?,
        None => 0.050,
    };
    DurationTick::from_seconds(seconds)
}

pub(super) fn controller_batch_cost(profile: &ProfileCatalog) -> Result<WorkAmount, EngineV2Error> {
    let seconds = match profile.config_metadata.get("dqc_subjob_overhead_s") {
        Some(value) => value.as_f64().ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "controller batch service cost must be numeric seconds".to_string(),
            )
        })?,
        None => 2.0,
    };
    let ticks = DurationTick::from_seconds(seconds)?;
    Ok(WorkAmount::new(
        u128::try_from(ticks.raw()).map_err(|_| EngineV2Error::WorkOverflow)?,
    ))
}

pub(super) fn validate_partition_footprint(
    source: &TaskSourceContract,
    device: ResourceId,
    profile: &ProfileCatalog,
) -> Result<(), EngineV2Error> {
    if profile.dqc_allocation != DqcAllocationProfile::PartitionedExclusive {
        return Ok(());
    }
    let device = profile
        .devices
        .values()
        .find(|candidate| candidate.resource == device)
        .ok_or_else(|| EngineV2Error::UnknownResource(device.0.to_string()))?;
    let partition = effective_partition_qubits(profile, device)?;
    if source.qubits > partition {
        return Err(EngineV2Error::ModelValidation(format!(
            "DQC task footprint {} exceeds partition capacity {partition}",
            source.qubits
        )));
    }
    Ok(())
}

pub(super) fn effective_partition_qubits(
    profile: &ProfileCatalog,
    device: &DeviceProfile,
) -> Result<u32, EngineV2Error> {
    let count = u32::try_from(profile.dqc_partition_count)
        .map_err(|_| EngineV2Error::IdentityOverflow("DQC partition count"))?;
    let qubits = if profile.dqc_partition_qubits == 0 {
        device.qubits / count
    } else {
        profile.dqc_partition_qubits
    };
    if qubits == 0
        || u64::from(qubits)
            .checked_mul(u64::from(count))
            .is_none_or(|total| total > u64::from(device.qubits))
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "DQC partitions exceed device {} qubits",
            device.source_id
        )));
    }
    Ok(qubits)
}

pub(super) fn source_task_demand(
    device: &DeviceProfile,
    source: &TaskSourceContract,
) -> Result<ResourceDemand, EngineV2Error> {
    let (lanes, memory_bytes, qubits) = match device.base.as_str() {
        "QA" | "DQC" if device.qubits > 0 => (0, 0, source.qubits),
        _ => (
            1,
            if device.memory_bytes > 0 {
                source.memory_bytes.min(device.memory_bytes)
            } else {
                0
            },
            0,
        ),
    };
    let capacity = CapacityVector::new(lanes, 0, memory_bytes, 0, qubits);
    let total = CapacityVector::new(
        device.lane_capacity,
        0,
        device.memory_bytes,
        0,
        device.qubits,
    );
    if !total.can_fit(CapacityVector::ZERO, capacity) {
        return Err(EngineV2Error::ModelValidation(format!(
            "task demand exceeds device {} capacity",
            device.source_id
        )));
    }
    Ok(ResourceDemand::new(device.resource, capacity))
}

pub(super) fn derive_operation_contract(
    source: &TaskSourceContract,
    next: Option<&TaskSourceContract>,
    profiles: &ProfileCatalog,
) -> Result<OperationTemplate, EngineV2Error> {
    let source_device = profiles
        .devices
        .get(&source.device)
        .ok_or_else(|| EngineV2Error::UnknownResource(source.device.clone()))?;
    let effective_base = source
        .metadata
        .get("bind_base")
        .and_then(Value::as_str)
        .filter(|base| !base.is_empty())
        .unwrap_or(&source_device.base);
    let exact = optional_bool(&source.metadata, "bind_exact_device")?.unwrap_or(false);
    let candidates = profiles
        .devices
        .values()
        .filter(|profile| profile.base == effective_base)
        .map(|profile| profile.resource)
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        return Err(EngineV2Error::ModelValidation(format!(
            "bind_base {effective_base} has no graph resources"
        )));
    }
    let selected_resource = if exact {
        if !candidates.contains(&source_device.resource) {
            return Err(EngineV2Error::ModelValidation(format!(
                "exact device {} disagrees with bind_base {effective_base}",
                source.device
            )));
        }
        source_device.resource
    } else {
        candidates[0]
    };
    let selected_device = profiles
        .devices
        .values()
        .find(|profile| profile.resource == selected_resource)
        .ok_or_else(|| EngineV2Error::UnknownResource(selected_resource.0.to_string()))?;
    let resource_labels = candidates
        .iter()
        .map(|resource| {
            profiles
                .devices
                .values()
                .find(|profile| profile.resource == *resource)
                .map(|profile| (*resource, profile.source_id.clone()))
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let eligibility = if exact || candidates.len() == 1 {
        ResourceEligibility::Exact(selected_resource)
    } else {
        ResourceEligibility::SameBase {
            base: effective_base.to_string(),
            candidates,
            sticky: is_sticky_base(effective_base),
        }
    };
    let next_profile = next
        .map(|next| {
            profiles
                .devices
                .get(&next.device)
                .ok_or_else(|| EngineV2Error::UnknownResource(next.device.clone()))
        })
        .transpose()?;
    let work = WorkAmount::new(
        u128::try_from(source.duration.raw())
            .map_err(|_| EngineV2Error::IdentityOverflow("operation work"))?,
    );
    let mut demands = vec![source_task_demand(selected_device, source)?];
    let principal_capacity = demands[0].capacity;
    let (capacity_units, capacity_scale) = match selected_device.base.as_str() {
        "CPU" | "GPU" => (u128::from(principal_capacity.memory_bytes), 1_000_000_000),
        "QA" | "DQC" => (u128::from(principal_capacity.qubits), 1),
        _ => (1, 1),
    };
    if source.stage == "DQC_CTRL_STAGE" && controller_batch_enabled(profiles) {
        let batch = controller_batch_resource_id(profiles)?;
        demands.push(ResourceDemand::new(batch, CapacityVector::ZERO).with_batch(
            BatchDemand::new(CohortId(u64::from(selected_resource.0))).with_work(work),
        ));
    }
    let resource = resource_class(effective_base);
    let scheduling = OperationScheduling {
        demands,
        eligibility,
        duration: source.duration,
        resource,
        class: candidate_class(&source.stage),
        task_device_workload: source.duration,
        next_node_workload: next.map_or(DurationTick::ZERO, |next| next.duration),
        feeds_qa: next_profile.is_some_and(|profile| profile.base == "QA"),
        feeds_dqc: next_profile.is_some_and(|profile| profile.base == "DQC"),
        qec_drain_overage: optional_u64(&source.metadata, "qec_drain_overage")?.unwrap_or(0),
        public_trace: Some(Box::new(OperationTraceDescriptor {
            source: "stage".to_string(),
            stage_signature: format!("stage:{}", source.stage),
            resource_label: selected_device.source_id.clone(),
            resource_labels,
            task_index: u64::from(source.ordinal),
            capacity_units,
            capacity_scale,
            queue_area_ticks: None,
        })),
    };
    Ok(OperationTemplate::new(source.stage.clone(), work).with_scheduling(scheduling))
}

pub(super) fn controller_batch_resource_id(
    profile: &ProfileCatalog,
) -> Result<ResourceId, EngineV2Error> {
    let mut next = next_synthetic_resource(profile)?;
    if !profile.routes.is_empty() {
        next = increment_resource(next)?;
    }
    if profile.dqc_allocation == DqcAllocationProfile::MonolithicCohort {
        for _ in profile
            .devices
            .values()
            .filter(|device| device.base == "DQC")
        {
            next = increment_resource(next)?;
        }
    }
    Ok(next)
}

pub(super) fn is_sticky_base(base: &str) -> bool {
    matches!(
        base,
        "QA" | "DQC" | "QA_CTRL" | "DQC_CTRL" | "QEC_DEDICATED"
    )
}

pub(super) fn parse_task_route(
    config: &NativeConfig,
    resource_ids: &BTreeMap<String, ResourceId>,
    metadata: &BTreeMap<String, Value>,
    job_id: i64,
    ordinal: usize,
) -> Result<Option<TaskRouteDescriptor>, EngineV2Error> {
    let present = ["route_src", "route_dst", "route_mode"]
        .iter()
        .filter(|key| metadata.contains_key(**key))
        .count();
    if present == 0 {
        return Ok(None);
    }
    let source_name = metadata
        .get("route_src")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {job_id} task {ordinal} route endpoint pair must be complete strings"
            ))
        })?;
    let destination_name = metadata
        .get("route_dst")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {job_id} task {ordinal} route endpoint pair must be complete strings"
            ))
        })?;
    let mode = match metadata.get("route_mode") {
        Some(value) => RouteMode::parse(value.as_str().ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {job_id} task {ordinal} route mode must be a string"
            ))
        })?)?,
        None => RouteMode::ShortestPathLatency,
    };
    let source = *resource_ids.get(source_name).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!("unknown route endpoint {source_name}"))
    })?;
    let destination = *resource_ids.get(destination_name).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!("unknown route endpoint {destination_name}"))
    })?;
    if !has_directed_path(config, source_name, destination_name) {
        return Err(EngineV2Error::ModelValidation(format!(
            "route {source_name} -> {destination_name} is unreachable"
        )));
    }
    Ok(Some(TaskRouteDescriptor {
        source,
        destination,
        source_name: source_name.to_string(),
        destination_name: destination_name.to_string(),
        mode,
    }))
}

pub(super) fn has_directed_path(config: &NativeConfig, source: &str, destination: &str) -> bool {
    if source == destination {
        return true;
    }
    let mut frontier = vec![source];
    let mut visited = BTreeSet::from([source]);
    while let Some(current) = frontier.pop() {
        for next in config
            .graph
            .edges
            .iter()
            .filter(|edge| edge.src == current)
            .map(|edge| edge.dst.as_str())
        {
            if next == destination {
                return true;
            }
            if visited.insert(next) {
                frontier.push(next);
            }
        }
    }
    false
}

pub(super) fn set_followup_scheduling(
    program: &mut Program,
    children: &[TemplateId],
    profiles: &ProfileCatalog,
    sources: &SourceCatalog,
) -> Result<(), EngineV2Error> {
    for (index, current) in children.iter().copied().enumerate() {
        let source = sources.tasks.get(&current).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("missing source for template {}", current.0))
        })?;
        let next = children
            .get(
                index
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("follow-up task index"))?,
            )
            .and_then(|next| sources.tasks.get(next));
        let existing_partition = match program.template(current)? {
            NodeTemplate::Operation(operation) => operation.iteration_partition,
            _ => None,
        };
        let mut operation = derive_operation_contract(source, next, profiles)?;
        operation.iteration_partition = existing_partition;
        if source.route.is_some() {
            continue;
        }
        let operation = if operation.scheduling.resource == ResourceClass::Dqc {
            dqc_service_contract(operation)
        } else {
            operation
        };
        program.replace(current, NodeTemplate::Operation(operation))?;
    }
    Ok(())
}

pub(super) fn allocate_template_id(next: &mut u32) -> Result<TemplateId, EngineV2Error> {
    let id = *next;
    *next = next
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow("template"))?;
    Ok(TemplateId(id))
}

pub(super) fn validate_arrivals(
    arrivals: &[JobArrival],
    program: &Program,
    planning: &PlanningAuthority,
) -> Result<(), EngineV2Error> {
    let mut previous = None;
    let mut jobs = BTreeSet::new();
    for arrival in arrivals {
        program.root(arrival.job)?;
        if !jobs.insert(arrival.job) {
            return Err(EngineV2Error::ModelValidation(format!(
                "duplicate arrival for job {}",
                arrival.job.0
            )));
        }
        let key = (
            arrival.at,
            planning.rank(arrival.job).unwrap_or(u64::MAX),
            arrival.job,
        );
        if previous.is_some_and(|prior| prior > key) {
            return Err(EngineV2Error::ModelValidation(
                "arrivals are not canonically ordered".to_string(),
            ));
        }
        previous = Some(key);
    }
    if jobs.len() != program.job_count() {
        return Err(EngineV2Error::ModelValidation(
            "arrival count does not match program job count".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn validate_route_descriptor(
    route: &TaskRouteDescriptor,
    mappings: &LoweringMappings,
    profiles: &ProfileCatalog,
) -> Result<(), EngineV2Error> {
    if mappings.resources.get(&route.source_name) != Some(&route.source)
        || mappings.resources.get(&route.destination_name) != Some(&route.destination)
    {
        return Err(EngineV2Error::ModelValidation(
            "task route names disagree with resource IDs".to_string(),
        ));
    }
    let mut frontier = vec![route.source];
    let mut visited = BTreeSet::from([route.source]);
    while let Some(current) = frontier.pop() {
        if current == route.destination {
            return Ok(());
        }
        for next in profiles
            .routes
            .iter()
            .filter(|edge| edge.source == current)
            .map(|edge| edge.destination)
        {
            if visited.insert(next) {
                frontier.push(next);
            }
        }
    }
    Err(EngineV2Error::ModelValidation(format!(
        "task route {} -> {} is unreachable",
        route.source_name, route.destination_name
    )))
}

pub(super) fn validate_route_metadata(source: &TaskSourceContract) -> Result<(), EngineV2Error> {
    let raw_source = source.metadata.get("route_src");
    let raw_destination = source.metadata.get("route_dst");
    let raw_mode = source.metadata.get("route_mode");
    match &source.route {
        None => {
            if raw_source.is_some() || raw_destination.is_some() || raw_mode.is_some() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task {} route metadata lacks a typed descriptor",
                    source.template.0
                )));
            }
        }
        Some(route) => {
            let metadata_mode = match raw_mode {
                None => RouteMode::ShortestPathLatency,
                Some(Value::String(mode)) => RouteMode::parse(mode)?,
                Some(_) => {
                    return Err(EngineV2Error::ModelValidation(
                        "task route mode metadata must be a string".to_string(),
                    ))
                }
            };
            if raw_source.and_then(Value::as_str) != Some(route.source_name.as_str())
                || raw_destination.and_then(Value::as_str) != Some(route.destination_name.as_str())
                || metadata_mode != route.mode
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task {} typed route disagrees with source metadata",
                    source.template.0
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn resource_class(base: &str) -> ResourceClass {
    match base {
        "CPU" => ResourceClass::Cpu,
        "GPU" => ResourceClass::Gpu,
        "QA" => ResourceClass::Qa,
        "DQC" => ResourceClass::Dqc,
        "QA_CTRL" => ResourceClass::QaCtrl,
        "DQC_CTRL" => ResourceClass::DqcCtrl,
        _ => ResourceClass::Other,
    }
}

pub(super) fn candidate_class(stage: &str) -> CandidateClass {
    if stage == "DQC_CTRL_STAGE" {
        CandidateClass::DqcControlStage
    } else if stage.ends_with("_BATCH") {
        CandidateClass::Batch
    } else {
        CandidateClass::Regular
    }
}

pub(super) fn extract_repeat_counts(
    metadata: &BTreeMap<String, Value>,
    owner: &str,
) -> Result<BTreeMap<String, u64>, EngineV2Error> {
    let mut counts = BTreeMap::new();
    for key in REPEAT_COUNT_KEYS {
        let Some(value) = metadata.get(*key) else {
            continue;
        };
        let count = value.as_u64().ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "{owner} source contract {key} must be a nonnegative integer"
            ))
        })?;
        counts.insert((*key).to_string(), count);
    }
    Ok(counts)
}

pub(super) fn optional_u64(
    metadata: &BTreeMap<String, Value>,
    key: &str,
) -> Result<Option<u64>, EngineV2Error> {
    metadata
        .get(key)
        .map(|value| {
            value.as_u64().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "source metadata {key} must be a nonnegative integer"
                ))
            })
        })
        .transpose()
}

pub(super) fn optional_bool(
    metadata: &BTreeMap<String, Value>,
    key: &str,
) -> Result<Option<bool>, EngineV2Error> {
    metadata
        .get(key)
        .map(|value| {
            value.as_bool().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!("source metadata {key} must be boolean"))
            })
        })
        .transpose()
}

pub(super) fn validate_array_contracts(
    metadata: &BTreeMap<String, Value>,
    owner: &str,
) -> Result<(), EngineV2Error> {
    for key in ARRAY_CONTRACT_KEYS {
        if metadata.get(*key).is_some_and(|value| !value.is_array()) {
            return Err(EngineV2Error::ModelValidation(format!(
                "{owner} source contract {key} must be an array"
            )));
        }
    }
    Ok(())
}
