use super::{
    append_bytes, append_string, append_usize, apply_fragmented_operation_contract,
    apply_spawn_child_jobs_operation_contract, derive_operation_contract, dqc_service_contract,
    dqc_source_segments, expected_resource_ids, fragmented_cutting_active, gb_to_bytes,
    optional_bool, qec_enabled, qec_full_stage_runtime, route_resource_id, source_is_dqc,
    spawn_child_jobs_cutting_active, validate_arrivals, validate_expanded_job_sequence,
    validate_route_descriptor, validate_route_metadata, ArrivalAuthority, BTreeMap, BTreeSet,
    BaseKind, CapacityVector, DqcAllocationProfile, EngineV2Error, JobArrival, JobId, NodeTemplate,
    OperationIterationPartition, PlanningAuthority, ProfileCatalog, Program, ResourceCatalog,
    ResourceClass, ResourceEligibility, ResourceId, RoutePolicy, SourceCatalog, SpawnSpec,
    StageKind, TemplateId, TransferTemplate, Value,
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LoweringMappings {
    pub job_roots: BTreeMap<JobId, TemplateId>,
    pub task_templates: BTreeMap<(JobId, u32), TemplateId>,
    pub resources: BTreeMap<String, ResourceId>,
}

impl LoweringMappings {
    fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"MAP1");
        append_usize(bytes, self.job_roots.len());
        for (job, root) in &self.job_roots {
            bytes.extend_from_slice(&job.0.to_le_bytes());
            bytes.extend_from_slice(&root.0.to_le_bytes());
        }
        append_usize(bytes, self.task_templates.len());
        for ((job, ordinal), template) in &self.task_templates {
            bytes.extend_from_slice(&job.0.to_le_bytes());
            bytes.extend_from_slice(&ordinal.to_le_bytes());
            bytes.extend_from_slice(&template.0.to_le_bytes());
        }
        append_usize(bytes, self.resources.len());
        for (name, resource) in &self.resources {
            append_string(bytes, name);
            bytes.extend_from_slice(&resource.0.to_le_bytes());
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LoweredProgram {
    pub program: Program,
    pub arrival_authority: ArrivalAuthority,
    pub planning_authority: PlanningAuthority,
    pub arrivals: Vec<JobArrival>,
    pub resources: ResourceCatalog,
    pub profile_catalog: ProfileCatalog,
    pub source_catalog: SourceCatalog,
    pub mappings: LoweringMappings,
}

impl LoweredProgram {
    pub const fn materialized_instance_count(&self) -> usize {
        0
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        self.program.validate()?;
        self.resources.validate()?;
        self.profile_catalog.validate()?;
        self.source_catalog.validate()?;
        validate_arrivals(&self.arrivals, &self.program, &self.planning_authority)?;
        self.arrival_authority.validate(
            &self.arrivals,
            &self.source_catalog,
            &self.profile_catalog,
        )?;
        self.planning_authority.validate(
            &self.program,
            &self.source_catalog,
            &self.profile_catalog,
        )?;

        if self.mappings.resources.len() != self.profile_catalog.devices.len() {
            return Err(EngineV2Error::ModelValidation(
                "resource mappings and device profiles differ in size".to_string(),
            ));
        }
        let mut mapped_resources = BTreeSet::new();
        for (name, resource) in &self.mappings.resources {
            let profile = self.profile_catalog.devices.get(name).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "resource mapping {name} has no device profile"
                ))
            })?;
            if profile.resource != *resource
                || !mapped_resources.insert(*resource)
                || !self.resources.contains(*resource)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource mapping {name} is inconsistent"
                )));
            }
        }
        let mut expected_resources = expected_resource_ids(&self.profile_catalog)?;
        let mut qec_buffer_resources = BTreeSet::new();
        for process in self.program.qec_processes() {
            for buffer in [
                process.profile.binding.syndrome_buffer,
                process.profile.binding.feedback_buffer,
            ]
            .into_iter()
            .flatten()
            {
                if !qec_buffer_resources.insert(buffer.resource) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "public QEC processes alias buffer resource {}",
                        buffer.resource.0
                    )));
                }
                let expected_capacity = usize::try_from(buffer.capacity_tokens)
                    .map_err(|_| EngineV2Error::IdentityOverflow("QEC buffer capacity"))?;
                if self.resources.buffer_capacity(buffer.resource)? != expected_capacity {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "QEC buffer resource {} capacity disagrees with its process binding",
                        buffer.resource.0
                    )));
                }
                expected_resources.insert(buffer.resource);
            }
        }
        let catalog_resources = self.resources.resource_ids().collect::<BTreeSet<_>>();
        if catalog_resources != expected_resources {
            return Err(EngineV2Error::ModelValidation(
                "resource catalog does not equal device and lifecycle resources".to_string(),
            ));
        }
        for profile in self.profile_catalog.devices.values() {
            let expected = CapacityVector::new(
                profile.lane_capacity,
                0,
                profile.memory_bytes,
                0,
                profile.qubits,
            );
            let actual = self.resources.capacity(profile.resource)?;
            let partitioned = profile.base == "DQC"
                && self.profile_catalog.dqc_allocation
                    == DqcAllocationProfile::PartitionedExclusive;
            if (!partitioned && actual != Some(expected)) || (partitioned && actual.is_some()) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource {} capacity disagrees with device profile",
                    profile.resource.0
                )));
            }
        }
        if let Some(route_resource) = route_resource_id(&self.profile_catalog)? {
            for route in &self.profile_catalog.routes {
                if self
                    .resources
                    .route_resource(route.source, route.destination)?
                    != route_resource
                {
                    return Err(EngineV2Error::ModelValidation(
                        "route profile is not owned by the canonical route arbiter".to_string(),
                    ));
                }
            }
        }
        if self.profile_catalog.dqc_allocation == DqcAllocationProfile::MonolithicCohort {
            for device in self
                .profile_catalog
                .devices
                .values()
                .filter(|device| device.base == "DQC")
            {
                self.resources.cohort_resource(device.resource)?;
            }
        }

        if self.mappings.job_roots.len() != self.source_catalog.jobs.len()
            || self.mappings.task_templates.len() != self.source_catalog.tasks.len()
        {
            return Err(EngineV2Error::ModelValidation(
                "lowering mappings have incomplete job or task coverage".to_string(),
            ));
        }
        let qec_enabled = qec_enabled(&self.profile_catalog);
        let dqc_segment_count = self
            .source_catalog
            .jobs
            .values()
            .map(|job| {
                dqc_source_segments(
                    &job.tasks,
                    &self.source_catalog,
                    &self.profile_catalog,
                    qec_enabled,
                )
                .map(|segments| segments.len())
            })
            .try_fold(0_usize, |total, count| {
                total
                    .checked_add(count?)
                    .ok_or(EngineV2Error::IdentityOverflow("DQC segment count"))
            })?;
        let qec_full_stage = qec_full_stage_runtime(&self.profile_catalog.runtime);
        let structural_cutting_segment_count = self
            .source_catalog
            .jobs
            .values()
            .filter_map(|job| {
                let contract = job.circuit_cutting.as_ref()?;
                (fragmented_cutting_active(Some(contract), qec_full_stage)
                    || spawn_child_jobs_cutting_active(Some(contract)))
                .then_some(contract.segments.len())
            })
            .try_fold(0_usize, |total, count| {
                total
                    .checked_add(count)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "structural cutting segment count",
                    ))
            })?;
        let qec_scoped_job_count = if qec_enabled {
            self.source_catalog
                .jobs
                .values()
                .filter(|job| {
                    job.tasks.iter().any(|template| {
                        self.source_catalog
                            .tasks
                            .get(template)
                            .is_some_and(|source| source_is_dqc(source, &self.profile_catalog))
                    })
                })
                .count()
        } else {
            0
        };
        let expected_templates = self
            .source_catalog
            .tasks
            .len()
            .checked_add(self.source_catalog.compilation_generated_tasks.len())
            .and_then(|count| count.checked_add(self.source_catalog.quality_generated_tasks.len()))
            .and_then(|count| {
                count.checked_add(
                    self.source_catalog
                        .jobs
                        .values()
                        .map(|job| job.compilation_cache_decisions.len())
                        .sum::<usize>()
                        .checked_mul(3)?,
                )
            })
            .and_then(|count| {
                count.checked_add(
                    self.source_catalog
                        .jobs
                        .values()
                        .map(|job| job.qem_calibration_decisions.len())
                        .sum::<usize>()
                        .checked_mul(3)?,
                )
            })
            .and_then(|count| {
                count.checked_add(
                    self.source_catalog
                        .jobs
                        .values()
                        .filter(|job| job.quality_load_shedding.is_some())
                        .count()
                        .checked_mul(3)?,
                )
            })
            .and_then(|count| count.checked_add(self.source_catalog.jobs.len()))
            .and_then(|count| count.checked_add(qec_scoped_job_count))
            .and_then(|count| count.checked_add(dqc_segment_count.checked_mul(2)?))
            .and_then(|count| count.checked_add(self.program.qec_process_count().checked_mul(15)?))
            .and_then(|count| count.checked_add(structural_cutting_segment_count.checked_mul(2)?))
            .ok_or(EngineV2Error::IdentityOverflow("lowered template count"))?;
        if self.program.template_count() != expected_templates {
            return Err(EngineV2Error::ModelValidation(
                "program contains templates outside the source catalog closure".to_string(),
            ));
        }
        for (job, source) in &self.source_catalog.jobs {
            let root = *self.mappings.job_roots.get(job).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!("job {} has no root mapping", job.0))
            })?;
            if self.program.root(*job)? != root {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} root mapping disagrees with program",
                    job.0
                )));
            }
            let has_qec_scope = qec_enabled
                && source.tasks.iter().any(|template| {
                    self.source_catalog
                        .tasks
                        .get(template)
                        .is_some_and(|task| source_is_dqc(task, &self.profile_catalog))
                });
            let sequence_root = if has_qec_scope {
                let NodeTemplate::Spawn(spawn) = self.program.template(root)? else {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "job {} QEC root is not a protected single-generation scope",
                        job.0
                    )));
                };
                if spawn.count.is_some()
                    || !matches!(
                        &spawn.spec,
                        Some(SpawnSpec::CuttingFragments {
                            count: 1,
                            max_in_flight: 1
                        })
                    )
                {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "job {} QEC root has a noncanonical protected scope",
                        job.0
                    )));
                }
                spawn.child
            } else {
                root
            };
            let NodeTemplate::Sequence(sequence) = self.program.template(sequence_root)? else {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} root is not a sequence",
                    job.0
                )));
            };
            validate_expanded_job_sequence(
                &self.program,
                &sequence.children,
                source,
                &self.source_catalog,
                &self.profile_catalog,
            )?;
        }
        let executable_sources = self
            .source_catalog
            .tasks
            .iter()
            .map(|(template, source)| (template, source, 0_u8))
            .chain(
                self.source_catalog
                    .compilation_generated_tasks
                    .iter()
                    .map(|(template, generated)| (template, &generated.task, 1_u8)),
            )
            .chain(
                self.source_catalog
                    .quality_generated_tasks
                    .iter()
                    .map(|(template, generated)| (template, &generated.task, 2_u8)),
            );
        for (template, source, source_kind) in executable_sources {
            if source_kind == 0
                && self
                    .mappings
                    .task_templates
                    .get(&(source.job, source.ordinal))
                    != Some(template)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task {} mapping disagrees with its source identity",
                    template.0
                )));
            }
            let device = self
                .profile_catalog
                .devices
                .get(&source.device)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "task {} names unknown source device {}",
                        template.0, source.device
                    ))
                })?;
            let effective_base = source
                .metadata
                .get("bind_base")
                .and_then(Value::as_str)
                .filter(|base| !base.is_empty())
                .unwrap_or(&device.base);
            let expected_stage = StageKind::from_name(&source.stage).id();
            if expected_stage != source.stage_id
                || BaseKind::from_name(effective_base).id() != source.device_base_id
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task {} canonical stage/base identity is stale",
                    template.0
                )));
            }
            let next_ordinal = usize::try_from(source.ordinal)
                .map_err(|_| EngineV2Error::IdentityOverflow("task ordinal"))?
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("task ordinal"))?;
            let next = match source_kind {
                0 => self
                    .source_catalog
                    .jobs
                    .get(&source.job)
                    .and_then(|job| job.tasks.get(next_ordinal))
                    .and_then(|template| self.source_catalog.tasks.get(template)),
                1 => self
                    .source_catalog
                    .jobs
                    .get(&source.job)
                    .and_then(|job| {
                        job.compilation_cache_decisions
                            .iter()
                            .find(|decision| decision.hit_tasks.contains(template))
                    })
                    .and_then(|decision| decision.hit_tasks.get(next_ordinal))
                    .and_then(|template| {
                        self.source_catalog
                            .compilation_generated_tasks
                            .get(template)
                    })
                    .map(|generated| &generated.task),
                2 => self
                    .source_catalog
                    .jobs
                    .get(&source.job)
                    .and_then(|job| job.quality_load_shedding.as_ref())
                    .and_then(|quality| quality.decision.generated_tasks.get(next_ordinal))
                    .and_then(|template| self.source_catalog.quality_generated_tasks.get(template))
                    .map(|generated| &generated.task),
                _ => unreachable!("executable source kind is closed"),
            };
            let mut expected_operation =
                derive_operation_contract(source, next, &self.profile_catalog)?;
            if let Some(process) = self.program.qec_process_for_dqc_round(*template) {
                expected_operation = expected_operation
                    .with_iteration_partition(OperationIterationPartition::dqc(process.rounds)?)?;
            }
            if source_kind == 0 {
                let job = self.source_catalog.jobs.get(&source.job).ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "task {} has no source job contract",
                        template.0
                    ))
                })?;
                apply_fragmented_operation_contract(
                    job.circuit_cutting.as_ref(),
                    &job.tasks,
                    *template,
                    &self.source_catalog,
                    qec_full_stage,
                    &mut expected_operation,
                )?;
                apply_spawn_child_jobs_operation_contract(
                    job.circuit_cutting.as_ref(),
                    &job.tasks,
                    *template,
                    &self.source_catalog,
                    &mut expected_operation,
                )?;
            }
            let expected_node = if let Some(route) = &source.route {
                NodeTemplate::Transfer(TransferTemplate {
                    stage: source.stage.clone(),
                    source: route.source,
                    destination: route.destination,
                    payload_bytes: source.payload_bytes,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: None,
                    persistent_output_buffer: None,
                })
            } else if expected_operation.scheduling.resource == ResourceClass::Dqc {
                NodeTemplate::Operation(dqc_service_contract(expected_operation.clone()))
            } else {
                NodeTemplate::Operation(expected_operation.clone())
            };
            if self.program.template(*template)? != &expected_node
                || gb_to_bytes(source.memory_gb.to_f64(), "task source memory")?
                    != source.memory_bytes
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task {} executable contract disagrees with its source",
                    template.0
                )));
            }
            let binding = &expected_operation.scheduling.eligibility;
            let demand_resource = expected_operation.scheduling.demands[0].resource;
            if !self.resources.contains(demand_resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task {} demand references unknown resource {}",
                    template.0, demand_resource.0
                )));
            }
            match binding {
                ResourceEligibility::StaticDemands => {}
                ResourceEligibility::Exact(resource) => {
                    if *resource != demand_resource {
                        return Err(EngineV2Error::ModelValidation(
                            "exact task binding disagrees with demand".to_string(),
                        ));
                    }
                    let exact_profile = self
                        .profile_catalog
                        .devices
                        .values()
                        .find(|profile| profile.resource == *resource)
                        .ok_or_else(|| {
                            EngineV2Error::ModelValidation(
                                "exact binding has no device profile".to_string(),
                            )
                        })?;
                    if exact_profile.base != effective_base {
                        return Err(EngineV2Error::ModelValidation(
                            "exact binding has the wrong canonical base".to_string(),
                        ));
                    }
                    if optional_bool(&source.metadata, "bind_exact_device")?.unwrap_or(false)
                        && *resource != device.resource
                    {
                        return Err(EngineV2Error::ModelValidation(
                            "explicit exact-device binding disagrees with source device"
                                .to_string(),
                        ));
                    }
                }
                ResourceEligibility::SameBase {
                    base, candidates, ..
                } => {
                    if base != effective_base {
                        return Err(EngineV2Error::ModelValidation(
                            "same-base task binding disagrees with source bind_base".to_string(),
                        ));
                    }
                    let expected_candidates = self
                        .profile_catalog
                        .devices
                        .values()
                        .filter(|profile| profile.base == *base)
                        .map(|profile| profile.resource)
                        .collect::<Vec<_>>();
                    if *candidates != expected_candidates {
                        return Err(EngineV2Error::ModelValidation(
                            "same-base candidates do not equal the canonical replica set"
                                .to_string(),
                        ));
                    }
                    for candidate in candidates {
                        let profile = self
                            .profile_catalog
                            .devices
                            .values()
                            .find(|profile| profile.resource == *candidate)
                            .ok_or_else(|| {
                                EngineV2Error::ModelValidation(format!(
                                    "eligible resource {} has no device profile",
                                    candidate.0
                                ))
                            })?;
                        if profile.base != *base || !self.resources.contains(*candidate) {
                            return Err(EngineV2Error::ModelValidation(
                                "eligible resource has the wrong base".to_string(),
                            ));
                        }
                    }
                }
            }
            if let Some(route) = &source.route {
                validate_route_descriptor(route, &self.mappings, &self.profile_catalog)?;
            }
            validate_route_metadata(source)?;
        }
        Ok(())
    }

    pub fn normalized_signature(&self) -> Result<Vec<u8>, EngineV2Error> {
        self.validate()?;
        let mut bytes = b"LWP2".to_vec();
        let program = self.program.normalized_signature();
        append_bytes(&mut bytes, &program);
        self.arrival_authority.append_signature(&mut bytes);
        self.planning_authority.append_signature(&mut bytes);
        append_usize(&mut bytes, self.arrivals.len());
        for arrival in &self.arrivals {
            bytes.extend_from_slice(&arrival.at.raw().to_le_bytes());
            bytes.extend_from_slice(&arrival.job.0.to_le_bytes());
        }
        append_bytes(&mut bytes, &self.resources.normalized_signature().0);
        append_bytes(&mut bytes, &self.profile_catalog.normalized_signature());
        self.source_catalog.append_signature(&mut bytes);
        self.mappings.append_signature(&mut bytes);
        Ok(bytes)
    }
}
