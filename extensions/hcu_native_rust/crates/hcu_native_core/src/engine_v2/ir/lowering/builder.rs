use super::{
    allocate_qec_buffer_resources, allocate_template_id, build_resources, canonical_arrival_mode,
    derive_operation_contract, dqc_service_contract, dqc_source_segments, extract_repeat_counts,
    gb_to_bytes, lower_compilation_cache_decisions, lower_cutting_source_contract,
    lower_fragmented_cutting, lower_qec_profile, lower_qem_calibration_decisions,
    lower_spawn_child_jobs_cutting, next_unallocated_resource, order_planning_batches, ordered_map,
    ownership_contract, parse_legacy_arrival_tick, parse_task_route, plan_batches_ffd,
    planning_ranks, qec_replaces_flat_stage_source, quality_continuation_start,
    same_dqc_segment_mode, set_followup_scheduling, task_source_contract, validate_array_contracts,
    validate_partition_footprint, AcquireTemplate, AdaptivePredicate, AllocatedQualityLoadShedding,
    Arc, ArrivalAuthority, ArrivalProcessV1, BTreeMap, BTreeSet, BaseKind, BranchResolver,
    CompilationCacheLowering, ConditionalTemplate, DecisionSiteId, DqcOwnershipLifecycle,
    DurationTick, EngineV2Error, JobArrival, JobId, JobSourceContract, KeyedArrivalProcessV1,
    LegacyArrivalReplayV1, LoweredProgram, LoweringMappings, Mmpp2ArrivalParamsV1, NativeConfig,
    NativeJobSpec, NativePlanningJobFact, NativePlanningManifest, NativeRuntimeConfig,
    NativeStageTask, NodeTemplate, OperationIterationPartition, PlanningAuthority, PlanningCaps,
    PlanningJobFact, PlanningManifest, PlanningRule, PlanningSourceAuthority,
    PoissonArrivalParamsV1, PreparedJob, PreparedQualityLoadShedding, PreparedTask, ProfileCatalog,
    Program, QecProcessTemplate, QualityGeneratedRole, QualityGeneratedTaskSourceContract,
    QualityLoadSheddingDecision, QualityLoadSheddingSourceContract, ReleaseTemplate, ResourceClass,
    ResourceId, RoutePolicy, SequenceTemplate, SourceCatalog, SourceF64, SpawnSpec, SpawnTemplate,
    StageKind, Tick, TransferTemplate, Value,
};

pub fn lower_native_jobs(
    config: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
) -> Result<LoweredProgram, EngineV2Error> {
    let native_jobs = jobs
        .iter()
        .cloned()
        .map(|job| (JobId(job.job_id), job))
        .collect::<BTreeMap<_, _>>();
    let mappings = LoweringMappings {
        resources: assign_resource_ids(config)?,
        ..LoweringMappings::default()
    };
    let profile_catalog = ProfileCatalog::from_native(config, &mappings.resources)?;
    let mut prepared = prepare_jobs(config, &mappings.resources, jobs)?;
    let arrival_authority = resolve_arrival_authority(config, &mut prepared)?;
    let mut resources = build_resources(&profile_catalog)?;
    let mut next_qec_resource = next_unallocated_resource(&resources)?;
    let mut program = Program::new();
    let mut source_catalog = SourceCatalog::default();
    let mut mappings = mappings;
    let mut next_template = 1_u32;

    for job in prepared {
        let PreparedJob {
            job: job_id,
            arrival,
            workload,
            metadata,
            repeat_counts,
            tasks,
            quality_load_shedding,
        } = job;
        let native_job = native_jobs.get(&job_id).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "prepared job {} has no native QEC source authority",
                job_id.0
            ))
        })?;
        let mut source_templates = Vec::with_capacity(tasks.len());
        for (ordinal, task) in tasks.into_iter().enumerate() {
            let ordinal = u32::try_from(ordinal)
                .map_err(|_| EngineV2Error::IdentityOverflow("task ordinal"))?;
            let template = allocate_template_id(&mut next_template)?;
            let source = task_source_contract(template, job_id, ordinal, task);
            mappings.task_templates.insert((job_id, ordinal), template);
            source_catalog.tasks.insert(template, source);
            source_templates.push(template);
        }
        let circuit_cutting = lower_cutting_source_contract(
            config,
            job_id,
            &source_templates,
            &source_catalog,
            &metadata,
        )?;

        let quality_load_shedding = quality_load_shedding
            .map(|quality| {
                let mut generated_templates = Vec::with_capacity(quality.generated_tasks.len());
                for (index, task) in quality.generated_tasks.into_iter().enumerate() {
                    let role = *QualityGeneratedRole::ALL.get(index).ok_or_else(|| {
                        EngineV2Error::ModelValidation(
                            "quality generated task cardinality exceeds four".to_string(),
                        )
                    })?;
                    let ordinal = u32::try_from(index).map_err(|_| {
                        EngineV2Error::IdentityOverflow("quality generated task ordinal")
                    })?;
                    let template = allocate_template_id(&mut next_template)?;
                    let source_template = source_templates[quality.qa_source_ordinals[index]];
                    let source = task_source_contract(template, job_id, ordinal, task);
                    source_catalog.quality_generated_tasks.insert(
                        template,
                        QualityGeneratedTaskSourceContract {
                            template,
                            job: job_id,
                            role,
                            source_template,
                            task: source,
                        },
                    );
                    generated_templates.push(template);
                }
                Ok(AllocatedQualityLoadShedding {
                    qa_source_ordinals: quality.qa_source_ordinals,
                    dqc_source_ordinals: quality.dqc_source_ordinals,
                    first_pending_pre_dqc_probe_ordinal: quality
                        .first_pending_pre_dqc_probe_ordinal,
                    generated_templates,
                    extra_reads: quality.extra_reads,
                    size_gate_exceeded: quality.size_gate_exceeded,
                    relative_amplification_gate_exceeded: quality
                        .relative_amplification_gate_exceeded,
                    time_advantage_factor_bits: quality.time_advantage_factor_bits,
                })
            })
            .transpose()?;

        let dqc_segments = dqc_source_segments(
            &source_templates,
            &source_catalog,
            &profile_catalog,
            config.runtime.qec.enabled,
        )?;
        let segment_by_service = dqc_segments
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
        let mut lifecycles = BTreeMap::<usize, DqcOwnershipLifecycle>::new();
        let mut children = Vec::with_capacity(source_templates.len().saturating_mul(3));
        let mut expanded_by_source = Vec::with_capacity(source_templates.len());
        for (index, template) in source_templates.iter().copied().enumerate() {
            let expanded_start = children.len();
            let source = source_catalog.tasks.get(&template).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!("missing source task {}", template.0))
            })?;
            let operation = derive_operation_contract(source, None, &profile_catalog)?;
            let omit_flat_stage_qec = qec_replaces_flat_stage_source(
                config.runtime.qec.enabled,
                index,
                source,
                &dqc_segments,
            );
            if let Some(route) = &source.route {
                program.insert(
                    template,
                    NodeTemplate::Transfer(TransferTemplate {
                        stage: source.stage.clone(),
                        source: route.source,
                        destination: route.destination,
                        payload_bytes: source.payload_bytes,
                        route_policy: RoutePolicy::ShortestPathLatency,
                        duration_override: None,
                        persistent_output_buffer: None,
                    }),
                )?;
                if !omit_flat_stage_qec {
                    children.push(template);
                }
            } else if operation.scheduling.resource == ResourceClass::Dqc {
                let segment_index = *segment_by_service.get(&index).ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "DQC source task {} has no protected segment",
                        template.0
                    ))
                })?;
                let segment = &dqc_segments[segment_index];
                let ownership = ownership_contract(
                    source,
                    operation.scheduling.demands[0].resource,
                    profile_catalog.dqc_allocation,
                );
                validate_partition_footprint(
                    source,
                    operation.scheduling.demands[0].resource,
                    &profile_catalog,
                )?;
                if index == segment.start {
                    for service_index in &segment.services {
                        let service_template = source_templates[*service_index];
                        let service_source =
                            source_catalog.tasks.get(&service_template).ok_or_else(|| {
                                EngineV2Error::ModelValidation(format!(
                                    "missing source task {}",
                                    service_template.0
                                ))
                            })?;
                        let service_operation =
                            derive_operation_contract(service_source, None, &profile_catalog)?;
                        let service_ownership = ownership_contract(
                            service_source,
                            service_operation.scheduling.demands[0].resource,
                            profile_catalog.dqc_allocation,
                        );
                        validate_partition_footprint(
                            service_source,
                            service_operation.scheduling.demands[0].resource,
                            &profile_catalog,
                        )?;
                        if !same_dqc_segment_mode(&service_ownership, &ownership)
                            || service_operation.scheduling.eligibility
                                != operation.scheduling.eligibility
                        {
                            return Err(EngineV2Error::ModelValidation(format!(
                                "job {} protected DQC segment changes ownership contract",
                                job_id.0
                            )));
                        }
                    }
                    let acquire = allocate_template_id(&mut next_template)?;
                    let release = allocate_template_id(&mut next_template)?;
                    program.insert(
                        acquire,
                        NodeTemplate::Acquire(AcquireTemplate {
                            ownership: ownership.clone(),
                        }),
                    )?;
                    program.set_acquire_eligibility(
                        acquire,
                        operation.scheduling.eligibility.clone(),
                    )?;
                    program.insert(
                        release,
                        NodeTemplate::Release(ReleaseTemplate {
                            ownership: ownership.clone(),
                        }),
                    )?;
                    let lifecycle = DqcOwnershipLifecycle {
                        acquire,
                        services: segment
                            .services
                            .iter()
                            .map(|service| source_templates[*service])
                            .collect(),
                        release,
                    };
                    children.push(acquire);
                    lifecycles.insert(segment_index, lifecycle);
                }
                let qec_profile = config
                    .runtime
                    .qec
                    .enabled
                    .then(|| {
                        let buffers = allocate_qec_buffer_resources(
                            &profile_catalog,
                            &mut resources,
                            &mut next_qec_resource,
                        )?;
                        lower_qec_profile(
                            config,
                            native_job,
                            index,
                            source,
                            &profile_catalog,
                            buffers,
                        )
                    })
                    .transpose()?;
                let operation = if let Some(profile) = &qec_profile {
                    operation.with_iteration_partition(OperationIterationPartition::dqc(
                        profile.rounds,
                    )?)?
                } else {
                    operation
                };
                program.insert(
                    template,
                    NodeTemplate::Operation(dqc_service_contract(operation)),
                )?;
                if let Some(profile) = qec_profile {
                    let process = QecProcessTemplate::lower_into(
                        &mut program,
                        &mut next_template,
                        job_id,
                        template,
                        profile,
                    )?;
                    children.push(process.root);
                } else {
                    children.push(template);
                }
            } else {
                program.insert(template, NodeTemplate::Operation(operation))?;
                if !omit_flat_stage_qec {
                    children.push(template);
                }
            }
            if let Some((segment_index, _)) = dqc_segments
                .iter()
                .enumerate()
                .find(|(_, segment)| segment.end == index)
            {
                children.push(lifecycles[&segment_index].release);
            }
            expanded_by_source.push(children[expanded_start..].to_vec());
        }
        for lifecycle in lifecycles.into_values() {
            program.register_dqc_lifecycle(lifecycle)?;
        }
        set_followup_scheduling(
            &mut program,
            &source_templates,
            &profile_catalog,
            &source_catalog,
        )?;
        let compilation_cache_decisions =
            lower_compilation_cache_decisions(CompilationCacheLowering::new(
                config,
                job_id,
                (&source_templates, &profile_catalog),
                (&mut source_catalog, &mut program),
                (&mut expanded_by_source, &mut next_template),
            ))?;
        let qem_calibration_decisions = lower_qem_calibration_decisions(
            config,
            &source_templates,
            &source_catalog,
            &mut program,
            &mut expanded_by_source,
            &mut next_template,
        )?;
        lower_fragmented_cutting(
            circuit_cutting.as_ref(),
            &source_templates,
            &source_catalog,
            &profile_catalog,
            &mut program,
            &mut expanded_by_source,
            &mut next_template,
        )?;
        lower_spawn_child_jobs_cutting(
            circuit_cutting.as_ref(),
            &source_templates,
            &source_catalog,
            &mut program,
            &mut expanded_by_source,
            &mut next_template,
        )?;
        children = expanded_by_source.iter().flatten().copied().collect();
        if let Some(quality) = &quality_load_shedding {
            for (index, template) in quality.generated_templates.iter().copied().enumerate() {
                let generated = source_catalog
                    .quality_generated_tasks
                    .get(&template)
                    .ok_or_else(|| {
                        EngineV2Error::ModelValidation(format!(
                            "missing generated quality source {}",
                            template.0
                        ))
                    })?;
                let next = quality
                    .generated_templates
                    .get(index + 1)
                    .and_then(|next| source_catalog.quality_generated_tasks.get(next))
                    .map(|next| &next.task);
                let node = if let Some(route) = &generated.task.route {
                    NodeTemplate::Transfer(TransferTemplate {
                        stage: generated.task.stage.clone(),
                        source: route.source,
                        destination: route.destination,
                        payload_bytes: generated.task.payload_bytes,
                        route_policy: RoutePolicy::ShortestPathLatency,
                        duration_override: None,
                        persistent_output_buffer: None,
                    })
                } else {
                    NodeTemplate::Operation(derive_operation_contract(
                        &generated.task,
                        next,
                        &profile_catalog,
                    )?)
                };
                program.insert(template, node)?;
            }
        }

        let quality_source_contract = if let Some(quality) = &quality_load_shedding {
            let recv_qa_ordinal = quality.qa_source_ordinals[3];
            let prefix = expanded_by_source[..=recv_qa_ordinal]
                .iter()
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            let execute_children = expanded_by_source[recv_qa_ordinal + 1..]
                .iter()
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            let protected_segment = dqc_segments
                .iter()
                .find(|segment| segment.services.contains(&quality.dqc_source_ordinals[2]))
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "job {} quality DQC service has no ownership lifecycle",
                        job_id.0
                    ))
                })?;
            let continuation_start =
                quality_continuation_start(&source_templates, protected_segment, &source_catalog)?;
            let retained_continuation = expanded_by_source[continuation_start..]
                .iter()
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            let mut shed_children = quality.generated_templates.clone();
            shed_children.extend(retained_continuation);

            let execute_branch = allocate_template_id(&mut next_template)?;
            let shed_branch = allocate_template_id(&mut next_template)?;
            let conditional = allocate_template_id(&mut next_template)?;
            let qa_source_tasks = quality
                .qa_source_ordinals
                .map(|ordinal| source_templates[ordinal]);
            let dqc_source_tasks = quality
                .dqc_source_ordinals
                .map(|ordinal| source_templates[ordinal]);
            let decision = QualityLoadSheddingDecision {
                extra_reads: quality.extra_reads,
                size_gate_exceeded: quality.size_gate_exceeded,
                relative_amplification_gate_exceeded: quality.relative_amplification_gate_exceeded,
                time_advantage_factor_bits: quality.time_advantage_factor_bits,
                generated_tasks: quality.generated_templates.clone(),
                first_pending_pre_dqc_probe: quality
                    .first_pending_pre_dqc_probe_ordinal
                    .map(|ordinal| source_templates[ordinal]),
                send_dqc: dqc_source_tasks[0],
                dqc_controller: dqc_source_tasks[1],
                dqc_service: dqc_source_tasks[2],
            };
            program.insert(
                execute_branch,
                NodeTemplate::Sequence(SequenceTemplate::new(execute_children)),
            )?;
            program.insert(
                shed_branch,
                NodeTemplate::Sequence(SequenceTemplate::new(shed_children)),
            )?;
            program.insert(
                conditional,
                NodeTemplate::Conditional(ConditionalTemplate::with_resolver(
                    vec![execute_branch, shed_branch],
                    BranchResolver::Adaptive {
                        site: DecisionSiteId(u64::from(conditional.0)),
                        predicate: AdaptivePredicate::QualityLoadShedding(decision.clone()),
                    },
                )?),
            )?;
            children = prefix;
            children.push(conditional);
            Some(QualityLoadSheddingSourceContract {
                conditional,
                execute_branch,
                shed_branch,
                qa_source_tasks,
                dqc_source_tasks,
                decision,
            })
        } else {
            None
        };
        let sequence_root = allocate_template_id(&mut next_template)?;
        program.insert(
            sequence_root,
            NodeTemplate::Sequence(SequenceTemplate::new(children.clone())),
        )?;
        let root = if config.runtime.qec.enabled && !dqc_segments.is_empty() {
            let scoped_root = allocate_template_id(&mut next_template)?;
            program.insert(
                scoped_root,
                NodeTemplate::Spawn(SpawnTemplate::with_spec(
                    sequence_root,
                    SpawnSpec::CuttingFragments {
                        count: 1,
                        max_in_flight: 1,
                    },
                )?),
            )?;
            scoped_root
        } else {
            sequence_root
        };
        program.set_root(job_id, root)?;
        mappings.job_roots.insert(job_id, root);
        source_catalog.jobs.insert(
            job_id,
            JobSourceContract {
                job: job_id,
                arrival,
                workload,
                metadata,
                repeat_counts,
                tasks: source_templates,
                circuit_cutting,
                compilation_cache_decisions,
                qem_calibration_decisions,
                quality_load_shedding: quality_source_contract,
            },
        );
    }

    let planning_authority = authenticate_planning_authority(
        &config.runtime,
        &profile_catalog.config_metadata,
        &source_catalog,
    )?;
    if planning_authority.is_enabled() {
        program.bind_planning_authority(planning_authority.clone())?;
    }
    let mut arrivals = source_catalog
        .jobs
        .values()
        .map(|job| JobArrival {
            at: job.arrival,
            job: job.job,
        })
        .collect::<Vec<_>>();
    arrivals.sort_by_key(|arrival| {
        (
            arrival.at,
            planning_authority.rank(arrival.job).unwrap_or(u64::MAX),
            arrival.job,
        )
    });

    let lowered = LoweredProgram {
        program,
        arrival_authority,
        planning_authority,
        arrivals,
        resources,
        profile_catalog,
        source_catalog,
        mappings,
    };
    lowered.validate()?;
    Ok(lowered)
}

pub(super) fn resolve_arrival_authority(
    config: &NativeConfig,
    prepared: &mut [PreparedJob],
) -> Result<ArrivalAuthority, EngineV2Error> {
    let job_count = u64::try_from(prepared.len())
        .map_err(|_| EngineV2Error::IdentityOverflow("arrival job count"))?;
    let authority = arrival_authority_from_source(
        &config.runtime,
        config.sim.seed,
        DurationTick::from_seconds(config.sim.horizon_s)?,
        job_count,
    )?;
    let jobs = prepared.iter().map(|job| job.job).collect::<Vec<_>>();
    let arrivals = match &authority {
        ArrivalAuthority::Static => None,
        ArrivalAuthority::KeyedProcessV1(keyed) => Some(keyed.generate(&jobs)?),
        ArrivalAuthority::LegacyReplayV1(replay) => Some(replay.assignments(&jobs)?),
    };
    if let Some(arrivals) = arrivals {
        for (job, generated) in prepared.iter_mut().zip(arrivals) {
            if job.job != generated.job {
                return Err(EngineV2Error::ModelValidation(
                    "prepared jobs are not canonically ordered".to_string(),
                ));
            }
            job.arrival = generated.at;
        }
    }
    Ok(authority)
}

pub(super) fn arrival_authority_from_source(
    runtime: &NativeRuntimeConfig,
    simulation_seed: u64,
    simulation_horizon: DurationTick,
    job_count: u64,
) -> Result<ArrivalAuthority, EngineV2Error> {
    match canonical_arrival_mode(&runtime.arrival.mode)? {
        "static" => Ok(ArrivalAuthority::Static),
        "poisson" => {
            let arrival = &runtime.arrival;
            let horizon = if arrival.horizon_s == 0.0 {
                Tick::new(simulation_horizon.raw())?
            } else {
                Tick::from_seconds(arrival.horizon_s)?
            };
            if horizon == Tick::ZERO {
                return Err(EngineV2Error::ModelValidation(
                    "keyed arrival horizon must be positive".to_string(),
                ));
            }
            let rate_per_s = SourceF64::positive(arrival.rate_per_s, "arrival rate_per_s")?;
            let job_count_bound = if arrival.job_count_bound == 0 {
                job_count
            } else {
                arrival.job_count_bound
            };
            Ok(ArrivalAuthority::KeyedProcessV1(KeyedArrivalProcessV1 {
                seed_authority: arrival.seed_authority.unwrap_or(simulation_seed),
                stream: arrival.stream,
                job_count_bound,
                horizon,
                process: ArrivalProcessV1::Poisson(PoissonArrivalParamsV1 { rate_per_s }),
            }))
        }
        "mmpp2" => {
            let arrival = &runtime.arrival;
            let horizon = if arrival.horizon_s == 0.0 {
                Tick::new(simulation_horizon.raw())?
            } else {
                Tick::from_seconds(arrival.horizon_s)?
            };
            if horizon == Tick::ZERO {
                return Err(EngineV2Error::ModelValidation(
                    "keyed arrival horizon must be positive".to_string(),
                ));
            }
            let params = Mmpp2ArrivalParamsV1 {
                lambda0_per_s: SourceF64::nonnegative(
                    arrival.mmpp_lambda0,
                    "arrival mmpp_lambda0",
                )?,
                lambda1_per_s: SourceF64::nonnegative(
                    arrival.mmpp_lambda1,
                    "arrival mmpp_lambda1",
                )?,
                q01_per_s: SourceF64::positive(arrival.mmpp_q01, "arrival mmpp_q01")?,
                q10_per_s: SourceF64::positive(arrival.mmpp_q10, "arrival mmpp_q10")?,
            };
            let job_count_bound = if arrival.job_count_bound == 0 {
                job_count
            } else {
                arrival.job_count_bound
            };
            Ok(ArrivalAuthority::KeyedProcessV1(KeyedArrivalProcessV1 {
                seed_authority: arrival.seed_authority.unwrap_or(simulation_seed),
                stream: arrival.stream,
                job_count_bound,
                horizon,
                process: ArrivalProcessV1::Mmpp2(params),
            }))
        }
        "legacy_replay" | "legacy_replay_v1" => {
            let arrival = &runtime.arrival;
            let horizon = if arrival.horizon_s == 0.0 {
                Tick::new(simulation_horizon.raw())?
            } else {
                Tick::from_seconds(arrival.horizon_s)?
            };
            if horizon == Tick::ZERO {
                return Err(EngineV2Error::ModelValidation(
                    "arrival replay horizon must be positive".to_string(),
                ));
            }
            let job_count_bound = if arrival.job_count_bound == 0 {
                job_count
            } else {
                arrival.job_count_bound
            };
            let mut arrivals = arrival
                .legacy_replay
                .iter()
                .map(|entry| {
                    Ok(JobArrival {
                        at: parse_legacy_arrival_tick(entry.job_id, &entry.arrival_tick)?,
                        job: JobId(entry.job_id),
                    })
                })
                .collect::<Result<Vec<_>, EngineV2Error>>()?;
            arrivals.sort_by_key(|entry| entry.job);
            Ok(ArrivalAuthority::LegacyReplayV1(LegacyArrivalReplayV1 {
                job_count_bound,
                horizon,
                arrivals,
            }))
        }
        _ => unreachable!("canonical arrival modes are exhaustively matched"),
    }
}

pub(super) fn parse_planning_f64_bits(
    source: &str,
    field: &str,
) -> Result<SourceF64, EngineV2Error> {
    if source.len() != 16
        || !source
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "{field} must be 16 lowercase hexadecimal digits"
        )));
    }
    let bits = u64::from_str_radix(source, 16)
        .map_err(|error| EngineV2Error::ModelValidation(format!("{field} is invalid: {error}")))?;
    if bits == (-0.0_f64).to_bits() {
        return Err(EngineV2Error::ModelValidation(format!(
            "{field} must encode zero as positive zero"
        )));
    }
    SourceF64::nonnegative(f64::from_bits(bits), field)
}

pub(super) fn planning_metadata_u64(
    source: &JobSourceContract,
    key: &str,
) -> Result<u64, EngineV2Error> {
    source
        .metadata
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "planning source job {} lacks nonnegative integer {key}",
                source.job.0
            ))
        })
}

pub(super) fn planning_metadata_f64(
    source: &JobSourceContract,
    key: &str,
) -> Result<SourceF64, EngineV2Error> {
    let bits = source
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "planning source job {} lacks exact bits {key}",
                source.job.0
            ))
        })?;
    parse_planning_f64_bits(bits, key)
}

pub(super) fn planning_model_f64(
    config_metadata: &BTreeMap<String, Value>,
    key: &str,
) -> Result<SourceF64, EngineV2Error> {
    let value = config_metadata
        .get("dqc_model")
        .and_then(Value::as_object)
        .and_then(|model| model.get(key))
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "planning requires numeric dqc_model.{key} source authority"
            ))
        })?;
    let canonical = if value == 0.0 { 0.0 } else { value };
    SourceF64::nonnegative(canonical, &format!("dqc_model.{key}"))
}

pub(super) fn source_job_uses_dqc(
    source: &JobSourceContract,
    catalog: &SourceCatalog,
) -> Result<bool, EngineV2Error> {
    for template in &source.tasks {
        let task = catalog.tasks.get(template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "planning source job {} names missing task {}",
                source.job.0, template.0
            ))
        })?;
        if task.stage == "DQC" {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn planning_job_fact_from_source(
    source: &JobSourceContract,
    rep_delay_us: SourceF64,
) -> Result<PlanningJobFact, EngineV2Error> {
    let num_circuits = planning_metadata_u64(source, "planning_num_circuits")?;
    let shots = planning_metadata_u64(source, "planning_shots")?;
    let circuit_len_us = planning_metadata_f64(source, "planning_circuit_len_us_f64_bits")?;
    let per_circuit_overhead_us =
        planning_metadata_f64(source, "planning_per_circuit_overhead_us_f64_bits")?;
    let per_shot_overhead_us =
        planning_metadata_f64(source, "planning_per_shot_overhead_us_f64_bits")?;
    let execution_count = num_circuits
        .checked_mul(shots)
        .ok_or(EngineV2Error::IdentityOverflow("planning execution count"))?;
    let per_exec_s =
        (rep_delay_us.to_f64() + circuit_len_us.to_f64() + per_shot_overhead_us.to_f64()) * 1.0e-6;
    let predicted_work_s = execution_count as f64 * per_exec_s
        + num_circuits as f64 * (per_circuit_overhead_us.to_f64() * 1.0e-6);
    Ok(PlanningJobFact {
        job: source.job,
        num_circuits,
        shots,
        circuit_len_us,
        per_circuit_overhead_us,
        per_shot_overhead_us,
        execution_count,
        predicted_work_s: SourceF64::nonnegative(predicted_work_s, "planning predicted work")?,
    })
}

pub(super) fn planning_job_fact_from_wire(
    wire: &NativePlanningJobFact,
) -> Result<PlanningJobFact, EngineV2Error> {
    Ok(PlanningJobFact {
        job: JobId(wire.job_id),
        num_circuits: wire.num_circuits,
        shots: wire.shots,
        circuit_len_us: parse_planning_f64_bits(
            &wire.circuit_len_us_f64_bits,
            "planning circuit length",
        )?,
        per_circuit_overhead_us: parse_planning_f64_bits(
            &wire.per_circuit_overhead_us_f64_bits,
            "planning per-circuit overhead",
        )?,
        per_shot_overhead_us: parse_planning_f64_bits(
            &wire.per_shot_overhead_us_f64_bits,
            "planning per-shot overhead",
        )?,
        execution_count: wire.execution_count,
        predicted_work_s: parse_planning_f64_bits(
            &wire.predicted_work_s_f64_bits,
            "planning predicted work",
        )?,
    })
}

pub(super) fn planning_source_authority(
    runtime: &NativeRuntimeConfig,
    config_metadata: &BTreeMap<String, Value>,
    source_catalog: &SourceCatalog,
) -> Result<PlanningSourceAuthority, EngineV2Error> {
    let rule = PlanningRule::parse(&runtime.planning.rule)?;
    let max_tasks = u64::try_from(runtime.planning.max_tasks).map_err(|_| {
        EngineV2Error::ModelValidation("planning max_tasks must be positive".to_string())
    })?;
    let max_total_exec = u64::try_from(runtime.planning.max_total_exec).map_err(|_| {
        EngineV2Error::ModelValidation("planning max_total_exec must be positive".to_string())
    })?;
    let caps = PlanningCaps {
        max_tasks,
        max_total_exec,
        max_batch_pred_time_s: SourceF64::positive(
            runtime.planning.max_batch_pred_time_s,
            "planning predicted-time cap",
        )?,
    };
    let subjob_overhead_s = planning_model_f64(config_metadata, "subjob_overhead_s")?;
    let rep_delay_us = planning_model_f64(config_metadata, "rep_delay_us")?;
    let mut source_job_ids = Vec::new();
    let mut job_facts = Vec::new();
    for source in source_catalog.jobs.values() {
        if source_job_uses_dqc(source, source_catalog)? {
            source_job_ids.push(source.job);
            job_facts.push(planning_job_fact_from_source(source, rep_delay_us)?);
        }
    }
    Ok(PlanningSourceAuthority {
        source_job_ids,
        job_facts,
        rule,
        caps,
        subjob_overhead_s,
        rep_delay_us,
    })
}

pub(super) fn planning_manifest_from_sources(
    source: &PlanningSourceAuthority,
) -> Result<PlanningManifest, EngineV2Error> {
    let batches = plan_batches_ffd(&source.job_facts, &source.caps, source.subjob_overhead_s)?;
    let batch_order = order_planning_batches(
        &source.job_facts,
        &batches,
        source.rule,
        source.subjob_overhead_s,
    )?;
    let ranks = planning_ranks(&batches, &batch_order)?;
    let manifest = PlanningManifest {
        schema_version: 1,
        source_job_ids: source.source_job_ids.clone(),
        job_facts: source.job_facts.clone(),
        batches,
        batch_order,
        ranks,
        rule: source.rule,
        caps: source.caps.clone(),
        subjob_overhead_s: source.subjob_overhead_s,
        rep_delay_us: source.rep_delay_us,
    };
    manifest.validate_intrinsic()?;
    manifest.validate_source_authority(source)?;
    Ok(manifest)
}

pub(super) fn planning_manifest_from_wire(
    wire: &NativePlanningManifest,
    source: &PlanningSourceAuthority,
) -> Result<PlanningManifest, EngineV2Error> {
    let rule = PlanningRule::parse(&wire.rule)?;
    if rule != source.rule {
        return Err(EngineV2Error::ModelValidation(
            "planning manifest rule disagrees with runtime authority".to_string(),
        ));
    }
    let max_batch_pred_time_s = parse_planning_f64_bits(
        &wire.max_batch_pred_time_s_f64_bits,
        "planning predicted-time cap",
    )?;
    if wire.max_tasks != source.caps.max_tasks
        || wire.max_total_exec != source.caps.max_total_exec
        || max_batch_pred_time_s != source.caps.max_batch_pred_time_s
    {
        return Err(EngineV2Error::ModelValidation(
            "planning manifest caps disagree with runtime authority".to_string(),
        ));
    }
    let subjob_overhead_s =
        parse_planning_f64_bits(&wire.subjob_overhead_s_f64_bits, "planning subjob overhead")?;
    let rep_delay_us =
        parse_planning_f64_bits(&wire.rep_delay_us_f64_bits, "planning repetition delay")?;
    if subjob_overhead_s != source.subjob_overhead_s || rep_delay_us != source.rep_delay_us {
        return Err(EngineV2Error::ModelValidation(
            "planning manifest model facts disagree with DQC source authority".to_string(),
        ));
    }

    let source_job_ids = wire
        .source_job_ids
        .iter()
        .copied()
        .map(JobId)
        .collect::<Vec<_>>();
    if source_job_ids != source.source_job_ids {
        return Err(EngineV2Error::ModelValidation(
            "planning manifest does not cover exactly the DQC source jobs".to_string(),
        ));
    }
    if wire.job_facts.len() != source.job_facts.len() {
        return Err(EngineV2Error::ModelValidation(
            "planning manifest has the wrong fact cardinality".to_string(),
        ));
    }
    let job_facts = wire
        .job_facts
        .iter()
        .map(planning_job_fact_from_wire)
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    if job_facts != source.job_facts {
        return Err(EngineV2Error::ModelValidation(
            "planning facts disagree with source authority".to_string(),
        ));
    }
    let batches = wire
        .batches
        .iter()
        .map(|batch| batch.iter().copied().map(JobId).collect())
        .collect::<Vec<Vec<JobId>>>();
    let ranks = planning_ranks(&batches, &wire.batch_order)?;
    let manifest = PlanningManifest {
        schema_version: wire.schema_version,
        source_job_ids,
        job_facts,
        batches,
        batch_order: wire.batch_order.clone(),
        ranks,
        rule,
        caps: PlanningCaps {
            max_tasks: wire.max_tasks,
            max_total_exec: wire.max_total_exec,
            max_batch_pred_time_s,
        },
        subjob_overhead_s,
        rep_delay_us,
    };
    manifest.validate_intrinsic()?;
    manifest.validate_source_authority(source)?;
    Ok(manifest)
}

pub(super) fn authenticate_planning_authority(
    runtime: &NativeRuntimeConfig,
    config_metadata: &BTreeMap<String, Value>,
    source_catalog: &SourceCatalog,
) -> Result<PlanningAuthority, EngineV2Error> {
    if !runtime.planning.enabled {
        if runtime.planning.manifest.is_some() {
            return Err(EngineV2Error::ModelValidation(
                "disabled planning must not carry a manifest".to_string(),
            ));
        }
        return Ok(PlanningAuthority::Disabled);
    }
    let Some(wire) = runtime.planning.manifest.as_ref() else {
        return Err(EngineV2Error::ModelValidation(
            "enabled planning requires a signed planning manifest".to_string(),
        ));
    };
    let source = planning_source_authority(runtime, config_metadata, source_catalog)?;
    let canonical = planning_manifest_from_sources(&source)?;
    let supplied = planning_manifest_from_wire(wire, &source)?;
    if supplied != canonical {
        return Err(EngineV2Error::ModelValidation(
            "planning manifest disagrees with canonical source authority".to_string(),
        ));
    }
    Ok(PlanningAuthority::ManifestV1(Arc::new(canonical)))
}

pub(super) fn assign_resource_ids(
    config: &NativeConfig,
) -> Result<BTreeMap<String, ResourceId>, EngineV2Error> {
    let mut names = BTreeSet::new();
    for node in &config.graph.nodes {
        if node.id.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "device id must not be empty".to_string(),
            ));
        }
        if !names.insert(node.id.clone()) {
            return Err(EngineV2Error::ModelValidation(format!(
                "duplicate device {}",
                node.id
            )));
        }
    }
    let mut resources = BTreeMap::new();
    for (index, name) in names.into_iter().enumerate() {
        let raw =
            u32::try_from(index + 1).map_err(|_| EngineV2Error::IdentityOverflow("resource"))?;
        resources.insert(name, ResourceId(raw));
    }
    Ok(resources)
}

pub(super) fn prepare_jobs(
    config: &NativeConfig,
    resource_ids: &BTreeMap<String, ResourceId>,
    jobs: Vec<NativeJobSpec>,
) -> Result<Vec<PreparedJob>, EngineV2Error> {
    let mut seen = BTreeSet::new();
    let mut prepared = Vec::with_capacity(jobs.len());
    for job in jobs {
        job.validate_quality_load_shedding().map_err(|error| {
            EngineV2Error::ModelValidation(format!(
                "job {} quality contract is invalid: {error}",
                job.job_id
            ))
        })?;
        if let Some(contract) = &job.quality_load_shedding {
            config
                .runtime
                .quality
                .validate_load_shedding_contract(contract)
                .map_err(|error| {
                    EngineV2Error::ModelValidation(format!(
                        "job {} quality runtime authority is invalid: {error}",
                        job.job_id
                    ))
                })?;
        }
        let NativeJobSpec {
            job_id: raw_job_id,
            arrive_time_s,
            workload,
            tasks: source_tasks,
            meta,
            quality_load_shedding,
        } = job;
        let job_id = JobId(raw_job_id);
        if !seen.insert(job_id) {
            return Err(EngineV2Error::ModelValidation(format!(
                "duplicate job id {}",
                raw_job_id
            )));
        }
        let arrival = Tick::from_seconds(arrive_time_s)?;
        let metadata = ordered_map(&meta);
        validate_array_contracts(&metadata, &format!("job {raw_job_id}"))?;
        let repeat_counts = extract_repeat_counts(&metadata, &format!("job {raw_job_id}"))?;
        let tasks = source_tasks
            .into_iter()
            .enumerate()
            .map(|(ordinal, source)| {
                prepare_native_task(config, resource_ids, raw_job_id, ordinal, source)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let quality_load_shedding = quality_load_shedding
            .map(|contract| {
                let qa_source_ordinals = contract
                    .qa_source_task_ordinals
                    .map(|ordinal| {
                        usize::try_from(ordinal).map_err(|_| {
                            EngineV2Error::IdentityOverflow("quality QA source ordinal")
                        })
                    })
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?
                    .try_into()
                    .map_err(|_| {
                        EngineV2Error::ModelValidation(
                            "quality QA source cardinality changed".to_string(),
                        )
                    })?;
                let dqc_source_ordinals = contract
                    .dqc_source_task_ordinals
                    .map(|ordinal| {
                        usize::try_from(ordinal).map_err(|_| {
                            EngineV2Error::IdentityOverflow("quality DQC source ordinal")
                        })
                    })
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?
                    .try_into()
                    .map_err(|_| {
                        EngineV2Error::ModelValidation(
                            "quality DQC source cardinality changed".to_string(),
                        )
                    })?;
                let first_pending_pre_dqc_probe_ordinal = contract
                    .first_pending_pre_dqc_probe_ordinal
                    .map(|ordinal| {
                        usize::try_from(ordinal).map_err(|_| {
                            EngineV2Error::IdentityOverflow("quality probe source ordinal")
                        })
                    })
                    .transpose()?;
                let generated_tasks = contract
                    .generated_tasks
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, source)| {
                        prepare_native_task(config, resource_ids, raw_job_id, ordinal, source)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let extra_reads = u64::try_from(contract.derived_facts.extra_reads)
                    .map_err(|_| EngineV2Error::IdentityOverflow("quality extra reads"))?;
                let time_advantage_factor_bits =
                    u64::from_str_radix(&contract.raw_facts.time_advantage_factor_f64_bits, 16)
                        .map_err(|error| {
                            EngineV2Error::ModelValidation(format!(
                                "quality time-advantage factor bits are invalid: {error}"
                            ))
                        })?;
                Ok(PreparedQualityLoadShedding {
                    qa_source_ordinals,
                    dqc_source_ordinals,
                    first_pending_pre_dqc_probe_ordinal,
                    generated_tasks,
                    extra_reads,
                    size_gate_exceeded: contract.derived_facts.size_gate_exceeded,
                    relative_amplification_gate_exceeded: contract
                        .derived_facts
                        .relative_amplification_gate_exceeded,
                    time_advantage_factor_bits,
                })
            })
            .transpose()?;
        prepared.push(PreparedJob {
            job: job_id,
            arrival,
            workload,
            metadata,
            repeat_counts,
            tasks,
            quality_load_shedding,
        });
    }
    prepared.sort_by_key(|job| job.job);
    Ok(prepared)
}

pub(super) fn prepare_native_task(
    config: &NativeConfig,
    resource_ids: &BTreeMap<String, ResourceId>,
    job_id: i64,
    ordinal: usize,
    mut source: NativeStageTask,
) -> Result<PreparedTask, EngineV2Error> {
    let duration = DurationTick::from_seconds(source.duration_s)?;
    let memory_gb = SourceF64::nonnegative(
        source.mem_gb,
        &format!("job {job_id} task {ordinal} memory"),
    )?;
    let memory_bytes = gb_to_bytes(
        source.mem_gb,
        &format!("job {job_id} task {ordinal} memory"),
    )?;
    let qubits = u32::try_from(source.qubits).map_err(|_| {
        EngineV2Error::ModelValidation(format!(
            "job {job_id} task {ordinal} qubits must be nonnegative and fit u32"
        ))
    })?;
    let payload_bytes = u64::try_from(source.payload_bytes).map_err(|_| {
        EngineV2Error::ModelValidation(format!(
            "job {job_id} task {ordinal} payload must be nonnegative"
        ))
    })?;
    let metadata = ordered_map(&source.meta);
    validate_array_contracts(&metadata, &format!("job {job_id} task {ordinal}"))?;
    let repeat_counts = extract_repeat_counts(&metadata, &format!("job {job_id} task {ordinal}"))?;
    let stage = StageKind::from_name(&source.stage);
    let expected = stage.id();
    if source.stage_id == 0 {
        source.stage_id = expected;
    } else if source.stage_id != expected {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {job_id} task {ordinal} stage id {} disagrees with {}",
            source.stage_id, expected
        )));
    }
    let graph_base = config
        .graph
        .nodes
        .iter()
        .find(|node| node.id == source.device)
        .map(|node| node.base.as_str())
        .ok_or_else(|| EngineV2Error::UnknownResource(source.device.clone()))?;
    let effective_base = match metadata.get("bind_base") {
        Some(Value::String(base)) if !base.is_empty() => base.clone(),
        Some(Value::String(_)) => graph_base.to_string(),
        Some(_) => {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {job_id} task {ordinal} bind_base must be a string"
            )))
        }
        None => graph_base.to_string(),
    };
    let base = BaseKind::from_name(&effective_base);
    if !config
        .graph
        .nodes
        .iter()
        .any(|node| node.base == effective_base)
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {job_id} task {ordinal} bind_base {effective_base} is not a canonical graph base"
        )));
    }
    let expected_base = base.id();
    if expected_base == 0 && source.device_base_id != 0 {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {job_id} task {ordinal} base id {} is nonzero for custom base {effective_base}",
            source.device_base_id
        )));
    } else if source.device_base_id == 0 {
        source.device_base_id = expected_base;
    } else if source.device_base_id != expected_base {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {job_id} task {ordinal} base id {} disagrees with {expected_base} for {effective_base}",
            source.device_base_id
        )));
    }
    let route = parse_task_route(config, resource_ids, &metadata, job_id, ordinal)?;
    Ok(PreparedTask {
        source,
        duration,
        memory_gb,
        memory_bytes,
        qubits,
        payload_bytes,
        metadata,
        repeat_counts,
        route,
    })
}
