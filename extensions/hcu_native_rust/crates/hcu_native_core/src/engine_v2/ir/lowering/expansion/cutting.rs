use super::{
    allocate_template_id, apply_fragmented_operation_contract,
    apply_spawn_child_jobs_operation_contract, cutting_spawn_child_count,
    fragmented_cutting_active, qec_full_stage_runtime, source_template_ordinal,
    spawn_child_jobs_cutting_active, CircuitCuttingSourceContract, EngineV2Error, LoopTemplate,
    NodeTemplate, ProfileCatalog, Program, SequenceTemplate, SourceCatalog, SpawnSpec,
    SpawnTemplate, TemplateId,
};

pub(crate) fn lower_fragmented_cutting(
    contract: Option<&CircuitCuttingSourceContract>,
    source_templates: &[TemplateId],
    sources: &SourceCatalog,
    profiles: &ProfileCatalog,
    program: &mut Program,
    expanded_by_source: &mut [Vec<TemplateId>],
    next_template: &mut u32,
) -> Result<(), EngineV2Error> {
    let qec_full_stage = qec_full_stage_runtime(&profiles.runtime);
    if !fragmented_cutting_active(contract, qec_full_stage) {
        return Ok(());
    }
    let contract = contract.expect("active fragmented cutting has a source contract");

    for segment in &contract.segments {
        let controller =
            source_template_ordinal(source_templates, segment.controller, "controller")?;
        let dqc = source_template_ordinal(source_templates, segment.dqc, "DQC")?;
        let readout = source_template_ordinal(source_templates, segment.readout, "readout")?;
        let expected_dqc = controller.checked_add(1).ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "fragmented cutting source ordinal overflowed".to_string(),
            )
        })?;
        if dqc != expected_dqc || readout <= dqc {
            return Err(EngineV2Error::ModelValidation(
                "fragmented cutting source segment is not canonically ordered".to_string(),
            ));
        }

        for template in source_templates[controller..=readout].iter().copied() {
            let NodeTemplate::Operation(mut operation) = program.template(template)?.clone() else {
                if template == segment.controller || template == segment.dqc {
                    return Err(EngineV2Error::ModelValidation(
                        "fragmented cutting controller and DQC sources must be operations"
                            .to_string(),
                    ));
                }
                continue;
            };
            apply_fragmented_operation_contract(
                Some(contract),
                source_templates,
                template,
                sources,
                qec_full_stage,
                &mut operation,
            )?;
            program.replace(template, NodeTemplate::Operation(operation))?;
        }

        let body_children = expanded_by_source[controller..=readout]
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        if body_children.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "fragmented cutting produced an empty fragment body".to_string(),
            ));
        }
        let body = allocate_template_id(next_template)?;
        let fragment_loop = allocate_template_id(next_template)?;
        program.insert(
            body,
            NodeTemplate::Sequence(SequenceTemplate::new(body_children)),
        )?;
        program.insert(
            fragment_loop,
            NodeTemplate::Loop(LoopTemplate::new(body, contract.scheduler_fragments)),
        )?;
        expanded_by_source[controller] = vec![fragment_loop];
        for expansion in &mut expanded_by_source[controller + 1..=readout] {
            expansion.clear();
        }
    }
    Ok(())
}

pub(crate) fn lower_spawn_child_jobs_cutting(
    contract: Option<&CircuitCuttingSourceContract>,
    source_templates: &[TemplateId],
    sources: &SourceCatalog,
    program: &mut Program,
    expanded_by_source: &mut [Vec<TemplateId>],
    next_template: &mut u32,
) -> Result<(), EngineV2Error> {
    if !spawn_child_jobs_cutting_active(contract) {
        return Ok(());
    }
    let contract = contract.expect("active spawn-child cutting has a source contract");

    for segment in &contract.segments {
        let controller =
            source_template_ordinal(source_templates, segment.controller, "controller")?;
        let dqc = source_template_ordinal(source_templates, segment.dqc, "DQC")?;
        let readout = source_template_ordinal(source_templates, segment.readout, "readout")?;
        let expected_dqc = controller.checked_add(1).ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "spawn-child cutting source ordinal overflowed".to_string(),
            )
        })?;
        if dqc != expected_dqc || readout <= dqc {
            return Err(EngineV2Error::ModelValidation(
                "spawn-child cutting source segment is not canonically ordered".to_string(),
            ));
        }
        let child_count = cutting_spawn_child_count(controller, readout)?;

        for template in source_templates[controller..=readout].iter().copied() {
            let NodeTemplate::Operation(mut operation) = program.template(template)?.clone() else {
                if template == segment.controller || template == segment.dqc {
                    return Err(EngineV2Error::ModelValidation(
                        "spawn-child cutting controller and DQC sources must be operations"
                            .to_string(),
                    ));
                }
                continue;
            };
            apply_spawn_child_jobs_operation_contract(
                Some(contract),
                source_templates,
                template,
                sources,
                &mut operation,
            )?;
            program.replace(template, NodeTemplate::Operation(operation))?;
        }

        let child_templates = expanded_by_source[controller..=readout]
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        if child_templates.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "spawn-child cutting produced an empty child body".to_string(),
            ));
        }
        let child = allocate_template_id(next_template)?;
        let spawn = allocate_template_id(next_template)?;
        program.insert(
            child,
            NodeTemplate::Sequence(SequenceTemplate::new(child_templates)),
        )?;
        program.insert(
            spawn,
            NodeTemplate::Spawn(SpawnTemplate::with_spec(
                child,
                SpawnSpec::CuttingFragments {
                    count: child_count,
                    max_in_flight: u32::try_from(child_count).map_err(|_| {
                        EngineV2Error::IdentityOverflow("spawn-child cutting in-flight bound")
                    })?,
                },
            )?),
        )?;
        expanded_by_source[controller] = vec![spawn];
        for expansion in &mut expanded_by_source[expected_dqc..=readout] {
            expansion.clear();
        }
    }
    Ok(())
}
