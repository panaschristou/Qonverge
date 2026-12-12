use super::{
    checked_bandwidth, compilation_chain_ordinals, controller_batch_cost, controller_batch_enabled,
    controller_batch_size, controller_batch_timeout, cutting_source_is_active,
    cutting_spawn_child_count, derive_operation_contract, effective_partition_qubits,
    fragmented_cutting_active, increment_resource, next_synthetic_resource, ownership_contract,
    probability_from_f64, qec_enabled, qec_full_stage_runtime, qec_replaces_flat_stage_source,
    qem_calibration_groups, quality_continuation_start, source_template_ordinal,
    spawn_child_jobs_cutting_active, validate_cutting_derived_facts_against_authority,
    validate_partition_footprint, AcquireTemplate, AdaptivePredicate, BTreeMap, BTreeSet,
    BranchResolver, CapacityVector, CircuitCuttingSchedulingMode, DecisionSiteId,
    DqcAllocationProfile, EngineV2Error, JobSourceContract, LaneId, NativeRuntimeConfig,
    NodeTemplate, OwnershipTemplate, PartitionSpec, Probability, ProfileCatalog, Program,
    ReleaseTemplate, ResourceCatalog, RouteEndpointId, RouteLink, RouteLinkId, SourceCatalog,
    SourceF64, SpawnSpec, TaskSourceContract, TemplateId, Value, CUTTING_RUNTIME_AUTHORITY_KEY,
};

pub(super) fn build_resources(profile: &ProfileCatalog) -> Result<ResourceCatalog, EngineV2Error> {
    let mut resources = ResourceCatalog::new();
    for device in profile.devices.values() {
        if device.base == "DQC"
            && profile.dqc_allocation == DqcAllocationProfile::PartitionedExclusive
        {
            let count = u16::try_from(profile.dqc_partition_count)
                .map_err(|_| EngineV2Error::IdentityOverflow("DQC partition count"))?;
            let qubits = effective_partition_qubits(profile, device)?;
            let partitions = (0..count)
                .map(|lane| {
                    PartitionSpec::new(LaneId(lane), CapacityVector::new(0, 0, 0, 0, qubits))
                })
                .collect();
            resources.insert_partitioned(device.resource, partitions, 1)?;
        } else {
            resources.insert_capacity(
                device.resource,
                CapacityVector::new(
                    device.lane_capacity,
                    0,
                    device.memory_bytes,
                    0,
                    device.qubits,
                ),
            )?;
        }
    }
    let mut next = next_synthetic_resource(profile)?;
    if !profile.routes.is_empty() {
        let endpoints = profile
            .devices
            .values()
            .map(|device| RouteEndpointId(device.resource.0))
            .collect();
        let links = profile
            .routes
            .iter()
            .enumerate()
            .map(|(index, route)| {
                let id = u32::try_from(index + 1)
                    .map_err(|_| EngineV2Error::IdentityOverflow("route link"))?;
                let bandwidth = checked_bandwidth(route.bandwidth_bytes_per_s)?;
                Ok(RouteLink::new(
                    RouteLinkId(id),
                    RouteEndpointId(route.source.0),
                    RouteEndpointId(route.destination.0),
                    CapacityVector::new(0, 0, 0, bandwidth, 0),
                )
                .with_latency(route.latency))
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        resources.insert_route_with_endpoints(next, 1, endpoints, links)?;
        next = increment_resource(next)?;
    }
    if profile.dqc_allocation == DqcAllocationProfile::MonolithicCohort {
        for device in profile
            .devices
            .values()
            .filter(|device| device.base == "DQC")
        {
            resources.insert_cohort_batch(next, device.resource)?;
            next = increment_resource(next)?;
        }
    }
    if controller_batch_enabled(profile) {
        resources.insert_fixed_batch(
            next,
            controller_batch_size(profile)?,
            controller_batch_timeout(profile)?,
            controller_batch_cost(profile)?,
        )?;
    }
    resources.validate()?;
    Ok(resources)
}

pub(super) fn source_is_dqc(source: &TaskSourceContract, profiles: &ProfileCatalog) -> bool {
    if source.route.is_some() {
        return false;
    }
    let Some(device) = profiles.devices.get(&source.device) else {
        return false;
    };
    source
        .metadata
        .get("bind_base")
        .and_then(Value::as_str)
        .filter(|base| !base.is_empty())
        .unwrap_or(&device.base)
        == "DQC"
}

pub(super) fn dqc_release_after(
    tasks: &[TemplateId],
    sources: &SourceCatalog,
    dqc_index: usize,
    qec_enabled: bool,
) -> Result<usize, EngineV2Error> {
    let Some(next_template) = tasks.get(dqc_index.saturating_add(1)) else {
        return Ok(dqc_index);
    };
    let next = sources.tasks.get(next_template).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!("missing source task {}", next_template.0))
    })?;
    if !qec_enabled || (next.stage != "DQC_CTRL_READOUT" && !next.stage.starts_with("QEC_")) {
        return Ok(dqc_index);
    }
    for (index, template) in tasks.iter().enumerate().skip(dqc_index + 1) {
        let source = sources.tasks.get(template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("missing source task {}", template.0))
        })?;
        if source.stage == "DQC_CTRL_READOUT" {
            return Ok(index);
        }
    }
    tasks
        .len()
        .checked_sub(1)
        .ok_or(EngineV2Error::IdentityOverflow("DQC release endpoint"))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct DqcSourceSegment {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) services: Vec<usize>,
}

pub(super) fn same_dqc_segment_mode(left: &OwnershipTemplate, right: &OwnershipTemplate) -> bool {
    match (left, right) {
        (OwnershipTemplate::DqcExclusive { .. }, OwnershipTemplate::DqcExclusive { .. })
        | (
            OwnershipTemplate::DqcMultiprogrammed { .. },
            OwnershipTemplate::DqcMultiprogrammed { .. },
        )
        | (OwnershipTemplate::DqcPartition { .. }, OwnershipTemplate::DqcPartition { .. }) => true,
        (
            OwnershipTemplate::DqcCohort { cohort: left, .. },
            OwnershipTemplate::DqcCohort { cohort: right, .. },
        ) => left == right,
        _ => false,
    }
}

pub(super) fn dqc_source_segments(
    tasks: &[TemplateId],
    sources: &SourceCatalog,
    profiles: &ProfileCatalog,
    qec_enabled: bool,
) -> Result<Vec<DqcSourceSegment>, EngineV2Error> {
    let mut segments = Vec::new();
    let mut covered_through = None;
    for (index, template) in tasks.iter().copied().enumerate() {
        let source = sources.tasks.get(&template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("missing source task {}", template.0))
        })?;
        if !source_is_dqc(source, profiles)
            || covered_through.is_some_and(|covered| index <= covered)
        {
            continue;
        }
        let end = dqc_release_after(tasks, sources, index, qec_enabled)?;
        let mut services = Vec::new();
        for (service_index, service_template) in
            tasks.iter().copied().enumerate().take(end + 1).skip(index)
        {
            let service = sources.tasks.get(&service_template).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing source task {}",
                    service_template.0
                ))
            })?;
            if source_is_dqc(service, profiles) {
                services.push(service_index);
            }
        }
        segments.push(DqcSourceSegment {
            start: index,
            end,
            services,
        });
        covered_through = Some(end);
    }
    Ok(segments)
}

pub(super) fn apply_compilation_expansions_for_validation(
    program: &Program,
    job: &JobSourceContract,
    sources: &SourceCatalog,
    profiles: &ProfileCatalog,
    expanded_by_source: &mut [Vec<TemplateId>],
) -> Result<(), EngineV2Error> {
    let compilation = profiles
        .runtime
        .get("compilation")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "profile runtime lacks compilation authority".to_string(),
            )
        })?;
    let enabled = compilation
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let cache_enabled = compilation
        .get("cache_enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let chains = compilation_chain_ordinals(&job.tasks, sources)?;
    let expected_count = if enabled && cache_enabled {
        chains.len()
    } else {
        0
    };
    if job.compilation_cache_decisions.len() != expected_count {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} compilation decision count disagrees with runtime authority",
            job.job.0
        )));
    }
    if expected_count == 0 {
        return Ok(());
    }
    let probability = probability_from_f64(
        compilation
            .get("cache_hit_rate")
            .and_then(Value::as_f64)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "profile compilation cache-hit rate is missing".to_string(),
                )
            })?,
        "runtime.compilation.cache_hit_rate",
    )?;
    let miss_probability = Probability::from_units(
        Probability::DENOMINATOR
            .checked_sub(probability.units())
            .ok_or(EngineV2Error::IdentityOverflow(
                "compilation miss probability",
            ))?,
    )?;
    let factor = SourceF64::positive(
        compilation
            .get("cache_hit_factor")
            .and_then(Value::as_f64)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "profile compilation cache-hit factor is missing".to_string(),
                )
            })?,
        "runtime.compilation.cache_hit_factor",
    )?;

    for (ordinals, contract) in chains.iter().zip(&job.compilation_cache_decisions) {
        if contract.source_tasks != ordinals.map(|ordinal| job.tasks[ordinal])
            || contract.cache_hit_probability != probability
            || contract.cache_hit_factor != factor
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation decision disagrees with source or runtime authority",
                job.job.0
            )));
        }
        let NodeTemplate::Conditional(conditional) = program.template(contract.conditional)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation conditional changed node type",
                job.job.0
            )));
        };
        let expected_resolver = BranchResolver::KeyedRandom {
            site: DecisionSiteId(u64::from(contract.conditional.0)),
            probabilities: vec![probability, miss_probability],
        };
        if conditional.branches != [contract.hit_branch, contract.miss_branch]
            || conditional.resolver.as_ref() != Some(&expected_resolver)
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation conditional disagrees with its source contract",
                job.job.0
            )));
        }
        let NodeTemplate::Sequence(hit) = program.template(contract.hit_branch)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation hit branch is not a sequence",
                job.job.0
            )));
        };
        let NodeTemplate::Sequence(miss) = program.template(contract.miss_branch)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation miss branch is not a sequence",
                job.job.0
            )));
        };
        let expected_miss = ordinals
            .iter()
            .flat_map(|ordinal| expanded_by_source[*ordinal].iter().copied())
            .collect::<Vec<_>>();
        if hit.children != contract.hit_tasks || miss.children != expected_miss {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation branches changed authenticated work",
                job.job.0
            )));
        }
        expanded_by_source[ordinals[0]] = vec![contract.conditional];
        expanded_by_source[ordinals[1]].clear();
        expanded_by_source[ordinals[2]].clear();
    }
    Ok(())
}

pub(super) fn apply_qem_expansions_for_validation(
    program: &Program,
    job: &JobSourceContract,
    sources: &SourceCatalog,
    profiles: &ProfileCatalog,
    expanded_by_source: &mut [Vec<TemplateId>],
) -> Result<(), EngineV2Error> {
    let qem = profiles
        .runtime
        .get("qem")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation("profile runtime lacks QEM authority".to_string())
        })?;
    let enabled = qem.get("enabled").and_then(Value::as_bool).unwrap_or(false);
    let calibrate_once = qem
        .get("calibrate_once")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let groups = if enabled {
        qem_calibration_groups(&job.tasks, sources, calibrate_once)?
    } else {
        Vec::new()
    };
    if job.qem_calibration_decisions.len() != groups.len() {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} QEM decision count disagrees with runtime authority",
            job.job.0
        )));
    }
    if groups.is_empty() {
        return Ok(());
    }

    let failure_probability = probability_from_f64(
        qem.get("calibration_failure_rate")
            .and_then(Value::as_f64)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "profile QEM calibration failure rate is missing".to_string(),
                )
            })?,
        "runtime.qem.calibration_failure_rate",
    )?;
    let success_probability = Probability::from_units(
        Probability::DENOMINATOR
            .checked_sub(failure_probability.units())
            .ok_or(EngineV2Error::IdentityOverflow(
                "QEM calibration success probability",
            ))?,
    )?;

    for (group, contract) in groups.iter().zip(&job.qem_calibration_decisions) {
        let expected_source = job.tasks[group.start..=group.end].to_vec();
        let expected_calibration = [job.tasks[group.start], job.tasks[group.start + 1]];
        let expected_applies = group
            .apply_ordinals
            .iter()
            .map(|ordinal| job.tasks[*ordinal])
            .collect::<Vec<_>>();
        if contract.source_tasks != expected_source
            || contract.calibration_tasks != expected_calibration
            || contract.apply_tasks != expected_applies
            || contract.calibration_failure_probability != failure_probability
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM decision disagrees with source or runtime authority",
                job.job.0
            )));
        }
        let NodeTemplate::Conditional(conditional) = program.template(contract.conditional)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM conditional changed node type",
                job.job.0
            )));
        };
        let expected_resolver = BranchResolver::KeyedRandom {
            site: DecisionSiteId(u64::from(contract.conditional.0)),
            probabilities: vec![success_probability, failure_probability],
        };
        if conditional.branches != [contract.success_branch, contract.failure_branch]
            || conditional.resolver.as_ref() != Some(&expected_resolver)
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM conditional disagrees with its source contract",
                job.job.0
            )));
        }
        let expected_success = expanded_by_source[group.start..=group.end]
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let expected_failure = (group.start..=group.end)
            .filter(|ordinal| sources.tasks[&job.tasks[*ordinal]].stage != "QEM_APPLY")
            .flat_map(|ordinal| expanded_by_source[ordinal].iter().copied())
            .collect::<Vec<_>>();
        let NodeTemplate::Sequence(success) = program.template(contract.success_branch)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM success branch is not a sequence",
                job.job.0
            )));
        };
        let NodeTemplate::Sequence(failure) = program.template(contract.failure_branch)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM failure branch is not a sequence",
                job.job.0
            )));
        };
        if success.children != expected_success || failure.children != expected_failure {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM branches changed authenticated work",
                job.job.0
            )));
        }
        expanded_by_source[group.start] = vec![contract.conditional];
        for expansion in &mut expanded_by_source[group.start + 1..=group.end] {
            expansion.clear();
        }
    }
    Ok(())
}

pub(super) fn fragmented_loop_candidates(
    program: &Program,
    root_children: &[TemplateId],
    job: &JobSourceContract,
) -> Result<Vec<TemplateId>, EngineV2Error> {
    let mut candidates = root_children.to_vec();
    if let Some(quality) = &job.quality_load_shedding {
        let NodeTemplate::Conditional(conditional) = program.template(quality.conditional)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} quality conditional changed node type",
                job.job.0
            )));
        };
        let execute = *conditional.branches.first().ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} quality conditional has no execute branch",
                job.job.0
            ))
        })?;
        let NodeTemplate::Sequence(execute) = program.template(execute)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} quality execute branch is not a sequence",
                job.job.0
            )));
        };
        candidates.extend(execute.children.iter().copied());
    }
    Ok(candidates)
}

pub(super) fn apply_cutting_expansions_for_validation(
    program: &Program,
    root_children: &[TemplateId],
    job: &JobSourceContract,
    profiles: &ProfileCatalog,
    expanded_by_source: &mut [Vec<TemplateId>],
) -> Result<(), EngineV2Error> {
    let contract = job.circuit_cutting.as_ref();
    let fragmented = fragmented_cutting_active(contract, qec_full_stage_runtime(&profiles.runtime));
    let spawn_child_jobs = spawn_child_jobs_cutting_active(contract);
    if !fragmented && !spawn_child_jobs {
        return Ok(());
    }
    let contract = contract.expect("active structural cutting has a source contract");
    let candidates = fragmented_loop_candidates(program, root_children, job)?;
    let mut used = BTreeSet::new();

    for segment in &contract.segments {
        let controller = source_template_ordinal(&job.tasks, segment.controller, "controller")?;
        let dqc = source_template_ordinal(&job.tasks, segment.dqc, "DQC")?;
        let readout = source_template_ordinal(&job.tasks, segment.readout, "readout")?;
        let expected_next = controller
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow(
                "fragmented cutting source ordinal",
            ))?;
        if dqc != expected_next || readout <= dqc {
            return Err(EngineV2Error::ModelValidation(
                "fragmented cutting source segment is not canonically ordered".to_string(),
            ));
        }
        let expected_body = expanded_by_source[controller..=readout]
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let child_count = cutting_spawn_child_count(controller, readout)?;

        let matches = candidates
            .iter()
            .copied()
            .filter(|candidate| !used.contains(candidate))
            .filter(|candidate| {
                if fragmented {
                    let Ok(NodeTemplate::Loop(fragment_loop)) = program.template(*candidate) else {
                        return false;
                    };
                    return fragment_loop.bound
                        == crate::engine_v2::LoopBound::Count(contract.scheduler_fragments)
                        && matches!(
                            program.template(fragment_loop.body),
                            Ok(NodeTemplate::Sequence(body)) if body.children == expected_body
                        );
                }
                let Ok(NodeTemplate::Spawn(spawn)) = program.template(*candidate) else {
                    return false;
                };
                spawn.count.is_none()
                    && spawn.spec
                        == Some(SpawnSpec::CuttingFragments {
                            count: child_count,
                            max_in_flight: u32::try_from(child_count)
                                .expect("raw spawn bound fits u32"),
                        })
                    && matches!(
                        program.template(spawn.child),
                        Ok(NodeTemplate::Sequence(body)) if body.children == expected_body
                    )
            })
            .collect::<Vec<_>>();
        let [structural_template] = matches.as_slice() else {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} {} cutting segment has no unique authenticated structural template",
                job.job.0,
                if fragmented {
                    "fragmented"
                } else {
                    "spawn-child"
                }
            )));
        };
        used.insert(*structural_template);
        expanded_by_source[controller] = vec![*structural_template];
        for expansion in &mut expanded_by_source[expected_next..=readout] {
            expansion.clear();
        }
    }
    Ok(())
}

pub(super) fn validate_cutting_runtime_authority(
    job: &JobSourceContract,
    sources: &SourceCatalog,
    profiles: &ProfileCatalog,
) -> Result<(), EngineV2Error> {
    let cutting = profiles
        .runtime
        .get("cutting")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "profile runtime lacks circuit-cutting authority".to_string(),
            )
        })?;
    let enabled = cutting
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match (enabled, &job.circuit_cutting) {
        (false, None) => {
            if cutting_source_is_active(&job.tasks, sources, &job.metadata) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} has active circuit-cutting structure while runtime cutting is disabled",
                    job.job.0
                )));
            }
            Ok(())
        }
        (false, Some(_)) => Err(EngineV2Error::ModelValidation(format!(
            "job {} has circuit-cutting facts while runtime cutting is disabled",
            job.job.0
        ))),
        (true, None) => Err(EngineV2Error::ModelValidation(format!(
            "job {} lacks circuit-cutting facts while runtime cutting is enabled",
            job.job.0
        ))),
        (true, Some(contract)) => {
            let runtime_authority = Value::Object(cutting.clone());
            if job.metadata.get(CUTTING_RUNTIME_AUTHORITY_KEY) != Some(&runtime_authority) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} circuit-cutting contract disagrees with runtime authority",
                    job.job.0
                )));
            }
            let mode = cutting
                .get("scheduling_mode")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "profile cutting scheduling mode is missing".to_string(),
                    )
                })?;
            let variant = cutting
                .get("variant")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation("profile cutting variant is missing".to_string())
                })?;
            let execution_model = cutting
                .get("execution_model")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "profile cutting execution model is missing".to_string(),
                    )
                })?;
            if contract.scheduling_mode != CircuitCuttingSchedulingMode::parse(mode)?
                || !contract.variant.trim().eq_ignore_ascii_case(variant.trim())
                || !contract
                    .execution_model
                    .trim()
                    .eq_ignore_ascii_case(execution_model.trim())
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} circuit-cutting contract disagrees with runtime authority",
                    job.job.0
                )));
            }
            let runtime: NativeRuntimeConfig = serde_json::from_value(profiles.runtime.clone())
                .map_err(|error| {
                    EngineV2Error::ModelValidation(format!(
                        "profile runtime cannot reconstruct cutting authority: {error}"
                    ))
                })?;
            validate_cutting_derived_facts_against_authority(job, contract, &runtime)?;
            Ok(())
        }
    }
}

pub(super) fn validate_expanded_job_sequence(
    program: &Program,
    children: &[TemplateId],
    job: &JobSourceContract,
    sources: &SourceCatalog,
    profiles: &ProfileCatalog,
) -> Result<(), EngineV2Error> {
    validate_cutting_runtime_authority(job, sources, profiles)?;
    let qec_enabled = qec_enabled(profiles);
    let segments = dqc_source_segments(&job.tasks, sources, profiles, qec_enabled)?;
    let segment_by_service = segments
        .iter()
        .enumerate()
        .flat_map(|(segment, contract)| {
            contract
                .services
                .iter()
                .copied()
                .map(move |index| (index, segment))
        })
        .collect::<BTreeMap<_, _>>();
    let mut expanded_by_source = Vec::with_capacity(job.tasks.len());
    for (index, template) in job.tasks.iter().enumerate() {
        let mut expanded = Vec::with_capacity(3);
        let source = sources.tasks.get(template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("missing source task {}", template.0))
        })?;
        if source_is_dqc(source, profiles) {
            let operation = derive_operation_contract(source, None, profiles)?;
            let segment = &segments[segment_by_service[&index]];
            let acquire_template = job.tasks[segment.services[0]];
            let acquire_source = sources.tasks.get(&acquire_template).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing source task {}",
                    acquire_template.0
                ))
            })?;
            let acquire_operation = derive_operation_contract(acquire_source, None, profiles)?;
            let acquire_ownership = ownership_contract(
                acquire_source,
                acquire_operation.scheduling.demands[0].resource,
                profiles.dqc_allocation,
            );
            validate_partition_footprint(
                source,
                operation.scheduling.demands[0].resource,
                profiles,
            )?;
            let lifecycle = program.dqc_lifecycle(*template)?;
            let service_ownership = ownership_contract(
                source,
                operation.scheduling.demands[0].resource,
                profiles.dqc_allocation,
            );
            if lifecycle.services
                != segment
                    .services
                    .iter()
                    .map(|service| job.tasks[*service])
                    .collect::<Vec<_>>()
                || program.template(lifecycle.acquire)?
                    != &NodeTemplate::Acquire(AcquireTemplate {
                        ownership: acquire_ownership.clone(),
                    })
                || program.acquire_eligibility(lifecycle.acquire)?
                    != acquire_operation.scheduling.eligibility
                || operation.scheduling.eligibility != acquire_operation.scheduling.eligibility
                || !same_dqc_segment_mode(&service_ownership, &acquire_ownership)
                || program.template(lifecycle.release)?
                    != &NodeTemplate::Release(ReleaseTemplate {
                        ownership: acquire_ownership,
                    })
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} DQC lifecycle disagrees with its source contract",
                    job.job.0
                )));
            }
            if index == segment.start {
                expanded.push(lifecycle.acquire);
            }
            if qec_enabled {
                let process = program
                    .qec_process_for_dqc_round(*template)
                    .ok_or_else(|| {
                        EngineV2Error::ModelValidation(format!(
                            "job {} DQC source {} has no QEC process",
                            job.job.0, template.0
                        ))
                    })?;
                if process.job != job.job || process.dqc_round != *template {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "job {} DQC source {} has contradictory QEC authority",
                        job.job.0, template.0
                    )));
                }
                expanded.push(process.root);
            } else {
                expanded.push(*template);
            }
        } else {
            if !qec_replaces_flat_stage_source(qec_enabled, index, source, &segments) {
                expanded.push(*template);
            }
        }
        if let Some(segment) = segments.iter().find(|segment| segment.end == index) {
            let lifecycle = program.dqc_lifecycle(job.tasks[segment.services[0]])?;
            expanded.push(lifecycle.release);
        }
        expanded_by_source.push(expanded);
    }
    apply_compilation_expansions_for_validation(
        program,
        job,
        sources,
        profiles,
        &mut expanded_by_source,
    )?;
    apply_qem_expansions_for_validation(program, job, sources, profiles, &mut expanded_by_source)?;
    apply_cutting_expansions_for_validation(
        program,
        children,
        job,
        profiles,
        &mut expanded_by_source,
    )?;
    let expected = expanded_by_source
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    let Some(quality) = &job.quality_load_shedding else {
        if expected != children {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} sequence disagrees with its protected DQC lifecycle",
                job.job.0
            )));
        }
        return Ok(());
    };

    let recv_qa_ordinal = job
        .tasks
        .iter()
        .position(|template| *template == quality.qa_source_tasks[3])
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} quality RECV_QA source is detached",
                job.job.0
            ))
        })?;
    let dqc_service_ordinal = job
        .tasks
        .iter()
        .position(|template| *template == quality.dqc_source_tasks[2])
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} quality DQC source is detached",
                job.job.0
            ))
        })?;
    let protected_segment = segments
        .iter()
        .find(|segment| segment.services.contains(&dqc_service_ordinal))
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} quality DQC source has no protected segment",
                job.job.0
            ))
        })?;
    let mut expected_root = expanded_by_source[..=recv_qa_ordinal]
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    expected_root.push(quality.conditional);
    if expected_root != children {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality root does not end at its signed conditional",
            job.job.0
        )));
    }

    let NodeTemplate::Conditional(conditional) = program.template(quality.conditional)? else {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality conditional changed node type",
            job.job.0
        )));
    };
    let expected_resolver = BranchResolver::Adaptive {
        site: DecisionSiteId(u64::from(quality.conditional.0)),
        predicate: AdaptivePredicate::QualityLoadShedding(quality.decision.clone()),
    };
    if conditional.branches != [quality.execute_branch, quality.shed_branch]
        || conditional.resolver.as_ref() != Some(&expected_resolver)
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality conditional disagrees with its source contract",
            job.job.0
        )));
    }
    let NodeTemplate::Sequence(execute) = program.template(quality.execute_branch)? else {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality execute branch is not a sequence",
            job.job.0
        )));
    };
    let expected_execute = expanded_by_source[recv_qa_ordinal + 1..]
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    if execute.children != expected_execute {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality execute branch changed source work",
            job.job.0
        )));
    }
    let continuation_start = quality_continuation_start(&job.tasks, protected_segment, sources)?;
    let retained = expanded_by_source[continuation_start..]
        .iter()
        .flatten()
        .copied();
    let expected_shed = quality
        .decision
        .generated_tasks
        .iter()
        .copied()
        .chain(retained)
        .collect::<Vec<_>>();
    let NodeTemplate::Sequence(shed) = program.template(quality.shed_branch)? else {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality shed branch is not a sequence",
            job.job.0
        )));
    };
    if shed.children != expected_shed {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} quality shed branch changed generated or retained work",
            job.job.0
        )));
    }
    Ok(())
}
