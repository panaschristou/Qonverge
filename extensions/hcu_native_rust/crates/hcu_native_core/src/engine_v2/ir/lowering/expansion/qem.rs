use super::{
    allocate_template_id, probability_from_f64, BranchResolver, ConditionalTemplate,
    DecisionSiteId, EngineV2Error, NativeConfig, NodeTemplate, Probability, Program,
    QemCalibrationSourceContract, SequenceTemplate, SourceCatalog, TemplateId,
    QEM_CALIBRATION_STAGES,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QemCalibrationGroup {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) apply_ordinals: Vec<usize>,
}

pub(crate) fn qem_calibration_groups(
    source_templates: &[TemplateId],
    sources: &SourceCatalog,
    calibrate_once: bool,
) -> Result<Vec<QemCalibrationGroup>, EngineV2Error> {
    let mut starts = Vec::new();
    let mut index = 0_usize;
    while index < source_templates.len() {
        let source = &sources.tasks[&source_templates[index]];
        match source.stage.as_str() {
            "QEM_CALIBRATE" => {
                let tx = index
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("QEM calibration pair"))?;
                let tx_template = source_templates.get(tx).ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "QEM calibration ends before its transfer stage".to_string(),
                    )
                })?;
                if sources.tasks[tx_template].stage != "QEM_CALIB_TX" {
                    return Err(EngineV2Error::ModelValidation(
                        "QEM calibration and transfer stages must be contiguous".to_string(),
                    ));
                }
                starts.push(index);
                index = tx
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("QEM calibration scan"))?;
            }
            "QEM_CALIB_TX" => {
                return Err(EngineV2Error::ModelValidation(format!(
                    "QEM calibration transfer task {} has no calibration predecessor",
                    source.template.0
                )));
            }
            _ => index += 1,
        }
    }
    if starts.is_empty() {
        return Ok(Vec::new());
    }
    if calibrate_once && starts.len() != 1 {
        return Err(EngineV2Error::ModelValidation(
            "runtime.qem.calibrate_once permits at most one calibration site per job".to_string(),
        ));
    }

    let mut groups = Vec::with_capacity(starts.len());
    for (site, start) in starts.iter().copied().enumerate() {
        let limit = starts
            .get(site + 1)
            .copied()
            .unwrap_or(source_templates.len());
        let apply_ordinals = (start + QEM_CALIBRATION_STAGES.len()..limit)
            .filter(|ordinal| sources.tasks[&source_templates[*ordinal]].stage == "QEM_APPLY")
            .collect::<Vec<_>>();
        let end = apply_ordinals.last().copied().unwrap_or(start + 1);
        groups.push(QemCalibrationGroup {
            start,
            end,
            apply_ordinals,
        });
    }
    Ok(groups)
}

pub(crate) fn lower_qem_calibration_decisions(
    config: &NativeConfig,
    source_templates: &[TemplateId],
    source_catalog: &SourceCatalog,
    program: &mut Program,
    expanded_by_source: &mut [Vec<TemplateId>],
    next_template: &mut u32,
) -> Result<Vec<QemCalibrationSourceContract>, EngineV2Error> {
    if !config.runtime.qem.enabled {
        return Ok(Vec::new());
    }
    let groups = qem_calibration_groups(
        source_templates,
        source_catalog,
        config.runtime.qem.calibrate_once,
    )?;
    if groups.is_empty() {
        return Ok(Vec::new());
    }

    let failure_probability = probability_from_f64(
        config.runtime.qem.calibration_failure_rate,
        "runtime.qem.calibration_failure_rate",
    )?;
    let success_probability = Probability::from_units(
        Probability::DENOMINATOR
            .checked_sub(failure_probability.units())
            .ok_or(EngineV2Error::IdentityOverflow(
                "QEM calibration success probability",
            ))?,
    )?;
    let mut contracts = Vec::with_capacity(groups.len());
    for group in groups.into_iter().rev() {
        let success_children = expanded_by_source[group.start..=group.end]
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let failure_children = (group.start..=group.end)
            .filter(|ordinal| {
                source_catalog.tasks[&source_templates[*ordinal]].stage != "QEM_APPLY"
            })
            .flat_map(|ordinal| expanded_by_source[ordinal].iter().copied())
            .collect::<Vec<_>>();
        let success_branch = allocate_template_id(next_template)?;
        let failure_branch = allocate_template_id(next_template)?;
        let conditional = allocate_template_id(next_template)?;
        program.insert(
            success_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(success_children)),
        )?;
        program.insert(
            failure_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(failure_children)),
        )?;
        program.insert(
            conditional,
            NodeTemplate::Conditional(ConditionalTemplate::with_resolver(
                vec![success_branch, failure_branch],
                BranchResolver::KeyedRandom {
                    site: DecisionSiteId(u64::from(conditional.0)),
                    probabilities: vec![success_probability, failure_probability],
                },
            )?),
        )?;

        let source_tasks = source_templates[group.start..=group.end].to_vec();
        let calibration_tasks = [
            source_templates[group.start],
            source_templates[group.start + 1],
        ];
        let apply_tasks = group
            .apply_ordinals
            .iter()
            .map(|ordinal| source_templates[*ordinal])
            .collect();
        expanded_by_source[group.start] = vec![conditional];
        for expansion in &mut expanded_by_source[group.start + 1..=group.end] {
            expansion.clear();
        }
        contracts.push(QemCalibrationSourceContract {
            conditional,
            success_branch,
            failure_branch,
            source_tasks,
            calibration_tasks,
            apply_tasks,
            calibration_failure_probability: failure_probability,
        });
    }
    contracts.reverse();
    Ok(contracts)
}
