use super::{
    allocate_template_id, compilation_hit_duration, derive_operation_contract,
    probability_from_f64, BranchResolver, CompilationCacheSourceContract,
    CompilationGeneratedTaskSourceContract, ConditionalTemplate, DecisionSiteId, EngineV2Error,
    JobId, NativeConfig, NodeTemplate, Probability, ProfileCatalog, Program, RoutePolicy,
    SequenceTemplate, SourceCatalog, SourceF64, TemplateId, TransferTemplate, COMPILATION_STAGES,
};

pub(crate) fn compilation_chain_ordinals(
    source_templates: &[TemplateId],
    sources: &SourceCatalog,
) -> Result<Vec<[usize; 3]>, EngineV2Error> {
    let mut chains = Vec::new();
    let mut index = 0_usize;
    while index < source_templates.len() {
        let source = &sources.tasks[&source_templates[index]];
        if source.stage == COMPILATION_STAGES[0] {
            let end = index
                .checked_add(COMPILATION_STAGES.len())
                .ok_or(EngineV2Error::IdentityOverflow("compilation chain end"))?;
            let window = source_templates.get(index..end).ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "compilation chain ends before its canonical boundary".to_string(),
                )
            })?;
            for (template, expected_stage) in window.iter().zip(COMPILATION_STAGES) {
                if sources.tasks[template].stage != expected_stage {
                    return Err(EngineV2Error::ModelValidation(
                        "compilation stages must form one canonical contiguous chain".to_string(),
                    ));
                }
            }
            chains.push([index, index + 1, index + 2]);
            index = end;
            continue;
        }
        if source.stage.starts_with("COMPILATION_") {
            return Err(EngineV2Error::ModelValidation(format!(
                "compilation task {} is outside a canonical chain",
                source.template.0
            )));
        }
        index += 1;
    }
    Ok(chains)
}

pub(crate) struct CompilationCacheLowering<'a> {
    config: &'a NativeConfig,
    job: JobId,
    source_templates: &'a [TemplateId],
    source_catalog: &'a mut SourceCatalog,
    profile_catalog: &'a ProfileCatalog,
    program: &'a mut Program,
    expanded_by_source: &'a mut [Vec<TemplateId>],
    next_template: &'a mut u32,
}

impl<'a> CompilationCacheLowering<'a> {
    pub(crate) fn new(
        config: &'a NativeConfig,
        job: JobId,
        sources: (&'a [TemplateId], &'a ProfileCatalog),
        output: (&'a mut SourceCatalog, &'a mut Program),
        expansion: (&'a mut [Vec<TemplateId>], &'a mut u32),
    ) -> Self {
        Self {
            config,
            job,
            source_templates: sources.0,
            source_catalog: output.0,
            profile_catalog: sources.1,
            program: output.1,
            expanded_by_source: expansion.0,
            next_template: expansion.1,
        }
    }
}

pub(crate) fn lower_compilation_cache_decisions(
    request: CompilationCacheLowering<'_>,
) -> Result<Vec<CompilationCacheSourceContract>, EngineV2Error> {
    let CompilationCacheLowering {
        config,
        job,
        source_templates,
        source_catalog,
        profile_catalog,
        program,
        expanded_by_source,
        next_template,
    } = request;
    let chains = compilation_chain_ordinals(source_templates, source_catalog)?;
    if chains.is_empty() {
        return Ok(Vec::new());
    }
    if !config.runtime.compilation.enabled {
        return Ok(Vec::new());
    }
    if !config.runtime.compilation.cache_enabled {
        return Ok(Vec::new());
    }

    let probability = probability_from_f64(
        config.runtime.compilation.cache_hit_rate,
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
        config.runtime.compilation.cache_hit_factor,
        "runtime.compilation.cache_hit_factor",
    )?;
    let mut contracts = Vec::with_capacity(chains.len());
    for ordinals in chains {
        let source_tasks = ordinals.map(|ordinal| source_templates[ordinal]);
        let original_sources = source_tasks.map(|template| source_catalog.tasks[&template].clone());
        let mut hit_tasks = [TemplateId(0); 3];
        for (index, source) in original_sources.iter().enumerate() {
            let template = allocate_template_id(next_template)?;
            let mut task = source.clone();
            task.template = template;
            task.ordinal = u32::try_from(index)
                .map_err(|_| EngineV2Error::IdentityOverflow("compilation generated ordinal"))?;
            task.duration = compilation_hit_duration(source, factor)?;
            source_catalog.compilation_generated_tasks.insert(
                template,
                CompilationGeneratedTaskSourceContract {
                    template,
                    job,
                    source_template: source.template,
                    task,
                },
            );
            hit_tasks[index] = template;
        }
        for (index, template) in hit_tasks.iter().copied().enumerate() {
            let generated = &source_catalog.compilation_generated_tasks[&template].task;
            let next = hit_tasks
                .get(index + 1)
                .and_then(|next| source_catalog.compilation_generated_tasks.get(next))
                .map(|generated| &generated.task);
            let node = if let Some(route) = &generated.route {
                NodeTemplate::Transfer(TransferTemplate {
                    stage: generated.stage.clone(),
                    source: route.source,
                    destination: route.destination,
                    payload_bytes: generated.payload_bytes,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: None,
                    persistent_output_buffer: None,
                })
            } else {
                NodeTemplate::Operation(derive_operation_contract(
                    generated,
                    next,
                    profile_catalog,
                )?)
            };
            program.insert(template, node)?;
        }

        let miss_children = ordinals
            .iter()
            .flat_map(|ordinal| expanded_by_source[*ordinal].iter().copied())
            .collect::<Vec<_>>();
        if miss_children != source_tasks {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation chain does not map directly to its source work",
                job.0
            )));
        }
        let hit_branch = allocate_template_id(next_template)?;
        let miss_branch = allocate_template_id(next_template)?;
        let conditional = allocate_template_id(next_template)?;
        program.insert(
            hit_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(hit_tasks.to_vec())),
        )?;
        program.insert(
            miss_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(miss_children)),
        )?;
        program.insert(
            conditional,
            NodeTemplate::Conditional(ConditionalTemplate::with_resolver(
                vec![hit_branch, miss_branch],
                BranchResolver::KeyedRandom {
                    site: DecisionSiteId(u64::from(conditional.0)),
                    probabilities: vec![probability, miss_probability],
                },
            )?),
        )?;
        expanded_by_source[ordinals[0]] = vec![conditional];
        expanded_by_source[ordinals[1]].clear();
        expanded_by_source[ordinals[2]].clear();
        contracts.push(CompilationCacheSourceContract {
            conditional,
            hit_branch,
            miss_branch,
            source_tasks,
            hit_tasks,
            cache_hit_probability: probability,
            cache_hit_factor: factor,
        });
    }
    Ok(contracts)
}
