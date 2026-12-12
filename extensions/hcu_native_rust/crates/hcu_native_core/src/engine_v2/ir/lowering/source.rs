use super::{
    append_repeat_counts, append_route_descriptor, append_string, append_usize, append_value_map,
    derive_cutting_facts, optional_bool, BTreeMap, BTreeSet, DurationTick, EngineV2Error, JobId,
    NativeRuntimeConfig, Probability, QualityLoadSheddingDecision, SourceF64, TaskRouteDescriptor,
    TemplateId, Tick, Value, COMPILATION_STAGES, CUTTING_POST_STAGES, CUTTING_PRE_STAGES,
    QEM_CALIBRATION_STAGES, QUALITY_DQC_STAGES, QUALITY_PROBE_STAGES, QUALITY_QA_STAGES,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobSourceContract {
    pub job: JobId,
    pub arrival: Tick,
    pub workload: String,
    pub metadata: BTreeMap<String, Value>,
    pub repeat_counts: BTreeMap<String, u64>,
    pub tasks: Vec<TemplateId>,
    pub circuit_cutting: Option<CircuitCuttingSourceContract>,
    pub compilation_cache_decisions: Vec<CompilationCacheSourceContract>,
    pub qem_calibration_decisions: Vec<QemCalibrationSourceContract>,
    pub quality_load_shedding: Option<QualityLoadSheddingSourceContract>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CircuitCuttingSchedulingMode {
    MultiplierOnly,
    Fragmented,
    SpawnChildJobs,
}

impl CircuitCuttingSchedulingMode {
    pub(super) fn parse(raw: &str) -> Result<Self, EngineV2Error> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "multiplier_only" => Ok(Self::MultiplierOnly),
            "fragmented" => Ok(Self::Fragmented),
            "spawn_child_jobs" => Ok(Self::SpawnChildJobs),
            _ => Err(EngineV2Error::ModelValidation(format!(
                "unsupported circuit-cutting scheduling mode {raw}"
            ))),
        }
    }

    pub(super) const fn tag(self) -> u8 {
        match self {
            Self::MultiplierOnly => 0,
            Self::Fragmented => 1,
            Self::SpawnChildJobs => 2,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CircuitCuttingSegmentSourceContract {
    pub controller: TemplateId,
    pub dqc: TemplateId,
    pub readout: TemplateId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CircuitCuttingSourceContract {
    pub scheduling_mode: CircuitCuttingSchedulingMode,
    pub variant: String,
    pub execution_model: String,
    pub cuts: u64,
    pub fragment_count: u64,
    pub qpd_gamma: SourceF64,
    pub gamma_squared: SourceF64,
    pub sampling_overhead: SourceF64,
    pub exec_multiplier_exact: SourceF64,
    pub exec_multiplier_sampled: SourceF64,
    pub exec_multiplier: SourceF64,
    pub fragment_qubits: u32,
    pub fragment_depth: u64,
    pub scheduler_fragments: u64,
    pub pre_chains: Vec<[TemplateId; 3]>,
    pub post_chains: Vec<[TemplateId; 2]>,
    pub segments: Vec<CircuitCuttingSegmentSourceContract>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompilationCacheSourceContract {
    pub conditional: TemplateId,
    pub hit_branch: TemplateId,
    pub miss_branch: TemplateId,
    pub source_tasks: [TemplateId; 3],
    pub hit_tasks: [TemplateId; 3],
    pub cache_hit_probability: Probability,
    pub cache_hit_factor: SourceF64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompilationGeneratedTaskSourceContract {
    pub template: TemplateId,
    pub job: JobId,
    pub source_template: TemplateId,
    pub task: TaskSourceContract,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QemCalibrationSourceContract {
    pub conditional: TemplateId,
    pub success_branch: TemplateId,
    pub failure_branch: TemplateId,
    pub source_tasks: Vec<TemplateId>,
    pub calibration_tasks: [TemplateId; 2],
    pub apply_tasks: Vec<TemplateId>,
    pub calibration_failure_probability: Probability,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityLoadSheddingSourceContract {
    pub conditional: TemplateId,
    pub execute_branch: TemplateId,
    pub shed_branch: TemplateId,
    pub qa_source_tasks: [TemplateId; 4],
    pub dqc_source_tasks: [TemplateId; 3],
    pub decision: QualityLoadSheddingDecision,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QualityGeneratedRole {
    QaCtrlProgram,
    Qa,
    QaCtrlReadout,
    RecvQa,
}

impl QualityGeneratedRole {
    pub(super) const ALL: [Self; 4] = [
        Self::QaCtrlProgram,
        Self::Qa,
        Self::QaCtrlReadout,
        Self::RecvQa,
    ];

    pub(super) const fn tag(self) -> u8 {
        match self {
            Self::QaCtrlProgram => 0,
            Self::Qa => 1,
            Self::QaCtrlReadout => 2,
            Self::RecvQa => 3,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityGeneratedTaskSourceContract {
    pub template: TemplateId,
    pub job: JobId,
    pub role: QualityGeneratedRole,
    pub source_template: TemplateId,
    pub task: TaskSourceContract,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskSourceContract {
    pub template: TemplateId,
    pub job: JobId,
    pub ordinal: u32,
    pub stage: String,
    pub device: String,
    pub duration: DurationTick,
    pub memory_gb: SourceF64,
    pub memory_bytes: u64,
    pub qubits: u32,
    pub payload_bytes: u64,
    pub stage_id: i32,
    pub device_base_id: i32,
    pub metadata: BTreeMap<String, Value>,
    pub repeat_counts: BTreeMap<String, u64>,
    pub route: Option<TaskRouteDescriptor>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SourceCatalog {
    pub jobs: BTreeMap<JobId, JobSourceContract>,
    pub tasks: BTreeMap<TemplateId, TaskSourceContract>,
    pub compilation_generated_tasks: BTreeMap<TemplateId, CompilationGeneratedTaskSourceContract>,
    pub quality_generated_tasks: BTreeMap<TemplateId, QualityGeneratedTaskSourceContract>,
}

impl SourceCatalog {
    pub fn validate(&self) -> Result<(), EngineV2Error> {
        let mut referenced_tasks = BTreeSet::new();
        let mut referenced_compilation_generated = BTreeSet::new();
        let mut referenced_generated = BTreeSet::new();
        for (job, source) in &self.jobs {
            if source.job != *job {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job source key {} disagrees with embedded id {}",
                    job.0, source.job.0
                )));
            }
            for (ordinal, template) in source.tasks.iter().copied().enumerate() {
                if !referenced_tasks.insert(template) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "task template {} is referenced more than once",
                        template.0
                    )));
                }
                let task = self.tasks.get(&template).ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "job {} references missing task {}",
                        job.0, template.0
                    ))
                })?;
                if task.job != *job
                    || usize::try_from(task.ordinal).ok() != Some(ordinal)
                    || task.template != template
                {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "task {} order or embedded identity is inconsistent",
                        template.0
                    )));
                }
            }
            if let Some(cutting) = &source.circuit_cutting {
                validate_cutting_source_contract(source, cutting, self)?;
            }
            for compilation in &source.compilation_cache_decisions {
                validate_compilation_source_contract(source, compilation, self)?;
                for template in compilation.hit_tasks {
                    if !referenced_compilation_generated.insert(template) {
                        return Err(EngineV2Error::ModelValidation(format!(
                            "generated compilation task {} is referenced more than once",
                            template.0
                        )));
                    }
                }
            }
            for qem in &source.qem_calibration_decisions {
                validate_qem_source_contract(source, qem, self)?;
            }
            if let Some(quality) = &source.quality_load_shedding {
                let (qa_source_tasks, dqc_source_tasks, probe) =
                    quality_source_template_authority(source, self)?;
                if quality.qa_source_tasks != qa_source_tasks
                    || quality.dqc_source_tasks != dqc_source_tasks
                    || quality.decision.first_pending_pre_dqc_probe != probe
                    || quality.decision.send_dqc != dqc_source_tasks[0]
                    || quality.decision.dqc_controller != dqc_source_tasks[1]
                    || quality.decision.dqc_service != dqc_source_tasks[2]
                {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "job {} quality source references are not canonical",
                        job.0
                    )));
                }
                for (index, template) in
                    quality.decision.generated_tasks.iter().copied().enumerate()
                {
                    if !referenced_generated.insert(template) {
                        return Err(EngineV2Error::ModelValidation(format!(
                            "generated quality task {} is referenced more than once",
                            template.0
                        )));
                    }
                    let generated =
                        self.quality_generated_tasks.get(&template).ok_or_else(|| {
                            EngineV2Error::ModelValidation(format!(
                                "job {} references missing generated quality task {}",
                                job.0, template.0
                            ))
                        })?;
                    let expected_role = QualityGeneratedRole::ALL.get(index).ok_or_else(|| {
                        EngineV2Error::ModelValidation(
                            "quality generated task cardinality exceeds four".to_string(),
                        )
                    })?;
                    let source_template = quality.qa_source_tasks[index];
                    let original = self.tasks.get(&source_template).ok_or_else(|| {
                        EngineV2Error::ModelValidation(format!(
                            "generated quality task {} has no original source",
                            template.0
                        ))
                    })?;
                    if generated.template != template
                        || generated.job != *job
                        || generated.role != *expected_role
                        || generated.source_template != source_template
                        || generated.task.template != template
                        || generated.task.job != *job
                        || usize::try_from(generated.task.ordinal).ok() != Some(index)
                        || !quality_generated_matches_source(&generated.task, original)
                    {
                        return Err(EngineV2Error::ModelValidation(format!(
                            "generated quality task {} disagrees with its authenticated source",
                            template.0
                        )));
                    }
                }
                if (quality.decision.extra_reads == 0)
                    != quality.decision.generated_tasks.is_empty()
                    || (!quality.decision.generated_tasks.is_empty()
                        && quality.decision.generated_tasks.len() != 4)
                {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "job {} quality generated task cardinality is invalid",
                        job.0
                    )));
                }
            }
        }
        for (template, task) in &self.tasks {
            if task.template != *template || !referenced_tasks.contains(template) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "task source key {} is inconsistent or unreferenced",
                    template.0
                )));
            }
        }
        for (template, generated) in &self.compilation_generated_tasks {
            if generated.template != *template
                || !referenced_compilation_generated.contains(template)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "generated compilation source key {} is inconsistent or unreferenced",
                    template.0
                )));
            }
        }
        for (template, generated) in &self.quality_generated_tasks {
            if generated.template != *template || !referenced_generated.contains(template) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "generated quality source key {} is inconsistent or unreferenced",
                    template.0
                )));
            }
        }
        Ok(())
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"SRC5");
        append_usize(bytes, self.jobs.len());
        for (job, source) in &self.jobs {
            bytes.extend_from_slice(&job.0.to_le_bytes());
            bytes.extend_from_slice(&source.job.0.to_le_bytes());
            bytes.extend_from_slice(&source.arrival.raw().to_le_bytes());
            append_string(bytes, &source.workload);
            append_value_map(bytes, &source.metadata);
            append_repeat_counts(bytes, &source.repeat_counts);
            append_usize(bytes, source.tasks.len());
            for template in &source.tasks {
                bytes.extend_from_slice(&template.0.to_le_bytes());
            }
            match &source.circuit_cutting {
                Some(cutting) => {
                    bytes.push(1);
                    bytes.push(cutting.scheduling_mode.tag());
                    append_string(bytes, &cutting.variant);
                    append_string(bytes, &cutting.execution_model);
                    bytes.extend_from_slice(&cutting.cuts.to_le_bytes());
                    bytes.extend_from_slice(&cutting.fragment_count.to_le_bytes());
                    cutting.qpd_gamma.append_signature(bytes);
                    cutting.gamma_squared.append_signature(bytes);
                    cutting.sampling_overhead.append_signature(bytes);
                    cutting.exec_multiplier_exact.append_signature(bytes);
                    cutting.exec_multiplier_sampled.append_signature(bytes);
                    cutting.exec_multiplier.append_signature(bytes);
                    bytes.extend_from_slice(&cutting.fragment_qubits.to_le_bytes());
                    bytes.extend_from_slice(&cutting.fragment_depth.to_le_bytes());
                    bytes.extend_from_slice(&cutting.scheduler_fragments.to_le_bytes());
                    append_usize(bytes, cutting.pre_chains.len());
                    for chain in &cutting.pre_chains {
                        for template in chain {
                            bytes.extend_from_slice(&template.0.to_le_bytes());
                        }
                    }
                    append_usize(bytes, cutting.post_chains.len());
                    for chain in &cutting.post_chains {
                        for template in chain {
                            bytes.extend_from_slice(&template.0.to_le_bytes());
                        }
                    }
                    append_usize(bytes, cutting.segments.len());
                    for segment in &cutting.segments {
                        bytes.extend_from_slice(&segment.controller.0.to_le_bytes());
                        bytes.extend_from_slice(&segment.dqc.0.to_le_bytes());
                        bytes.extend_from_slice(&segment.readout.0.to_le_bytes());
                    }
                }
                None => bytes.push(0),
            }
            append_usize(bytes, source.compilation_cache_decisions.len());
            for compilation in &source.compilation_cache_decisions {
                bytes.extend_from_slice(&compilation.conditional.0.to_le_bytes());
                bytes.extend_from_slice(&compilation.hit_branch.0.to_le_bytes());
                bytes.extend_from_slice(&compilation.miss_branch.0.to_le_bytes());
                for template in compilation
                    .source_tasks
                    .iter()
                    .chain(compilation.hit_tasks.iter())
                {
                    bytes.extend_from_slice(&template.0.to_le_bytes());
                }
                bytes.extend_from_slice(&compilation.cache_hit_probability.units().to_le_bytes());
                compilation.cache_hit_factor.append_signature(bytes);
            }
            append_usize(bytes, source.qem_calibration_decisions.len());
            for qem in &source.qem_calibration_decisions {
                bytes.extend_from_slice(&qem.conditional.0.to_le_bytes());
                bytes.extend_from_slice(&qem.success_branch.0.to_le_bytes());
                bytes.extend_from_slice(&qem.failure_branch.0.to_le_bytes());
                append_usize(bytes, qem.source_tasks.len());
                for template in &qem.source_tasks {
                    bytes.extend_from_slice(&template.0.to_le_bytes());
                }
                for template in &qem.calibration_tasks {
                    bytes.extend_from_slice(&template.0.to_le_bytes());
                }
                append_usize(bytes, qem.apply_tasks.len());
                for template in &qem.apply_tasks {
                    bytes.extend_from_slice(&template.0.to_le_bytes());
                }
                bytes.extend_from_slice(&qem.calibration_failure_probability.units().to_le_bytes());
            }
            match &source.quality_load_shedding {
                Some(quality) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&quality.conditional.0.to_le_bytes());
                    bytes.extend_from_slice(&quality.execute_branch.0.to_le_bytes());
                    bytes.extend_from_slice(&quality.shed_branch.0.to_le_bytes());
                    for template in quality
                        .qa_source_tasks
                        .iter()
                        .chain(quality.dqc_source_tasks.iter())
                    {
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                    }
                    append_quality_decision(bytes, &quality.decision);
                }
                None => bytes.push(0),
            }
        }
        append_usize(bytes, self.tasks.len());
        for (template, source) in &self.tasks {
            bytes.extend_from_slice(&template.0.to_le_bytes());
            bytes.extend_from_slice(&source.template.0.to_le_bytes());
            bytes.extend_from_slice(&source.job.0.to_le_bytes());
            bytes.extend_from_slice(&source.ordinal.to_le_bytes());
            append_string(bytes, &source.stage);
            append_string(bytes, &source.device);
            bytes.extend_from_slice(&source.duration.raw().to_le_bytes());
            source.memory_gb.append_signature(bytes);
            bytes.extend_from_slice(&source.memory_bytes.to_le_bytes());
            bytes.extend_from_slice(&source.qubits.to_le_bytes());
            bytes.extend_from_slice(&source.payload_bytes.to_le_bytes());
            bytes.extend_from_slice(&source.stage_id.to_le_bytes());
            bytes.extend_from_slice(&source.device_base_id.to_le_bytes());
            append_value_map(bytes, &source.metadata);
            append_repeat_counts(bytes, &source.repeat_counts);
            append_route_descriptor(bytes, source.route.as_ref());
        }
        append_usize(bytes, self.compilation_generated_tasks.len());
        for (template, generated) in &self.compilation_generated_tasks {
            bytes.extend_from_slice(&template.0.to_le_bytes());
            bytes.extend_from_slice(&generated.template.0.to_le_bytes());
            bytes.extend_from_slice(&generated.job.0.to_le_bytes());
            bytes.extend_from_slice(&generated.source_template.0.to_le_bytes());
            append_task_source(bytes, &generated.task);
        }
        append_usize(bytes, self.quality_generated_tasks.len());
        for (template, generated) in &self.quality_generated_tasks {
            bytes.extend_from_slice(&template.0.to_le_bytes());
            bytes.extend_from_slice(&generated.template.0.to_le_bytes());
            bytes.extend_from_slice(&generated.job.0.to_le_bytes());
            bytes.push(generated.role.tag());
            bytes.extend_from_slice(&generated.source_template.0.to_le_bytes());
            append_task_source(bytes, &generated.task);
        }
    }
}

pub(super) fn required_cutting_string<'a>(
    metadata: &'a BTreeMap<String, Value>,
    key: &str,
) -> Result<&'a str, EngineV2Error> {
    metadata.get(key).and_then(Value::as_str).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "circuit-cutting source metadata {key} must be a string"
        ))
    })
}

pub(super) fn required_cutting_u64(
    metadata: &BTreeMap<String, Value>,
    key: &str,
) -> Result<u64, EngineV2Error> {
    metadata.get(key).and_then(Value::as_u64).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "circuit-cutting source metadata {key} must be a nonnegative integer"
        ))
    })
}

pub(super) fn required_cutting_f64(
    metadata: &BTreeMap<String, Value>,
    key: &str,
) -> Result<SourceF64, EngineV2Error> {
    let value = metadata.get(key).and_then(Value::as_f64).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "circuit-cutting source metadata {key} must be numeric"
        ))
    })?;
    SourceF64::positive(value, &format!("circuit-cutting source metadata {key}"))
}

pub(super) fn cutting_stage_chains<const N: usize>(
    tasks: &[TemplateId],
    sources: &SourceCatalog,
    expected: [&str; N],
) -> Result<Vec<[TemplateId; N]>, EngineV2Error> {
    let mut chains = Vec::new();
    let mut index = 0_usize;
    while index < tasks.len() {
        let source = &sources.tasks[&tasks[index]];
        if source.stage == expected[0] {
            let end = index
                .checked_add(N)
                .ok_or(EngineV2Error::IdentityOverflow("circuit-cutting chain"))?;
            let window = tasks.get(index..end).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "circuit-cutting {} chain ends before its canonical boundary",
                    expected[0]
                ))
            })?;
            if !window
                .iter()
                .zip(expected)
                .all(|(template, stage)| sources.tasks[template].stage == stage)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "circuit-cutting {} stages are not one canonical contiguous chain",
                    expected[0]
                )));
            }
            chains.push(window.try_into().map_err(|_| {
                EngineV2Error::ModelValidation(
                    "circuit-cutting chain cardinality changed".to_string(),
                )
            })?);
            index = end;
            continue;
        }
        if expected.contains(&source.stage.as_str()) {
            return Err(EngineV2Error::ModelValidation(format!(
                "circuit-cutting task {} is outside a canonical {} chain",
                source.template.0, expected[0]
            )));
        }
        index += 1;
    }
    Ok(chains)
}

pub(super) fn cutting_segments(
    tasks: &[TemplateId],
    sources: &SourceCatalog,
) -> Vec<CircuitCuttingSegmentSourceContract> {
    let mut segments = Vec::new();
    for (index, controller) in tasks.iter().copied().enumerate() {
        if sources.tasks[&controller].stage != "DQC_CTRL_STAGE" {
            continue;
        }
        let Some(dqc) = tasks.get(index + 1).copied() else {
            continue;
        };
        if sources.tasks[&dqc].stage != "DQC" {
            continue;
        }
        let Some(readout) = tasks[index + 2..]
            .iter()
            .copied()
            .find(|template| sources.tasks[template].stage == "DQC_CTRL_READOUT")
        else {
            continue;
        };
        segments.push(CircuitCuttingSegmentSourceContract {
            controller,
            dqc,
            readout,
        });
    }
    segments
}

pub(super) fn cutting_source_contract_from_metadata(
    job: JobId,
    tasks: &[TemplateId],
    sources: &SourceCatalog,
    metadata: &BTreeMap<String, Value>,
) -> Result<CircuitCuttingSourceContract, EngineV2Error> {
    let fragment_count = required_cutting_u64(metadata, "cutting_fragment_count")?;
    let fragment_qubits = required_cutting_u64(metadata, "cutting_fragment_qubits")?;
    let fragment_depth = required_cutting_u64(metadata, "cutting_fragment_depth")?;
    let scheduler_fragments = required_cutting_u64(metadata, "cutting_scheduler_fragments")?;
    if fragment_count == 0
        || fragment_qubits == 0
        || fragment_depth == 0
        || scheduler_fragments == 0
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting geometry must be positive",
            job.0
        )));
    }
    Ok(CircuitCuttingSourceContract {
        scheduling_mode: CircuitCuttingSchedulingMode::parse(required_cutting_string(
            metadata,
            "cutting_scheduling_mode",
        )?)?,
        variant: required_cutting_string(metadata, "cutting_variant")?.to_string(),
        execution_model: required_cutting_string(metadata, "cutting_execution_model")?.to_string(),
        cuts: required_cutting_u64(metadata, "cutting_cuts")?,
        fragment_count,
        qpd_gamma: required_cutting_f64(metadata, "cutting_qpd_gamma")?,
        gamma_squared: required_cutting_f64(metadata, "cutting_gamma_squared")?,
        sampling_overhead: required_cutting_f64(metadata, "cutting_sampling_overhead")?,
        exec_multiplier_exact: required_cutting_f64(metadata, "cutting_exec_multiplier_exact")?,
        exec_multiplier_sampled: required_cutting_f64(metadata, "cutting_exec_multiplier_sampled")?,
        exec_multiplier: required_cutting_f64(metadata, "cutting_exec_multiplier")?,
        fragment_qubits: u32::try_from(fragment_qubits)
            .map_err(|_| EngineV2Error::IdentityOverflow("cutting fragment qubits"))?,
        fragment_depth,
        scheduler_fragments,
        pre_chains: cutting_stage_chains(tasks, sources, CUTTING_PRE_STAGES)?,
        post_chains: cutting_stage_chains(tasks, sources, CUTTING_POST_STAGES)?,
        segments: cutting_segments(tasks, sources),
    })
}

pub(super) fn validate_cutting_source_contract(
    job: &JobSourceContract,
    contract: &CircuitCuttingSourceContract,
    sources: &SourceCatalog,
) -> Result<(), EngineV2Error> {
    let expected =
        cutting_source_contract_from_metadata(job.job, &job.tasks, sources, &job.metadata)?;
    if *contract != expected {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting contract disagrees with authenticated source facts",
            job.job.0
        )));
    }
    validate_cutting_derived_facts(job, contract, sources)?;
    Ok(())
}

pub(super) fn validate_cutting_derived_facts(
    job: &JobSourceContract,
    contract: &CircuitCuttingSourceContract,
    sources: &SourceCatalog,
) -> Result<(), EngineV2Error> {
    let expected_gamma_squared = SourceF64::positive(
        contract.qpd_gamma.to_f64() * contract.qpd_gamma.to_f64(),
        "cutting gamma squared",
    )?;
    let expected_exact = SourceF64::positive(
        contract.sampling_overhead.to_f64().clamp(1.0, 1024.0),
        "cutting exact execution multiplier",
    )?;
    let expected_selected = if contract
        .execution_model
        .trim()
        .eq_ignore_ascii_case("exact_qpd")
    {
        contract.exec_multiplier_exact
    } else {
        contract.exec_multiplier_sampled
    };
    if contract.gamma_squared != expected_gamma_squared
        || contract.exec_multiplier_exact != expected_exact
        || !(1.0..=contract.exec_multiplier_exact.to_f64())
            .contains(&contract.exec_multiplier_sampled.to_f64())
        || contract.exec_multiplier != expected_selected
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting selected execution multiplier or derived facts are inconsistent",
            job.job.0
        )));
    }
    if contract.scheduler_fragments > 16 {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting scheduler fragment count exceeds the flat-wire bound",
            job.job.0
        )));
    }
    if contract.scheduling_mode == CircuitCuttingSchedulingMode::Fragmented {
        for segment in &contract.segments {
            let dqc = sources.tasks.get(&segment.dqc).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!("missing source task {}", segment.dqc.0))
            })?;
            if dqc.qubits != contract.fragment_qubits {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} circuit-cutting fragment geometry disagrees with DQC source work",
                    job.job.0
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn validate_cutting_derived_facts_against_authority(
    job: &JobSourceContract,
    contract: &CircuitCuttingSourceContract,
    runtime: &NativeRuntimeConfig,
) -> Result<(), EngineV2Error> {
    let source_i64 = |key: &str| {
        let value = required_cutting_u64(&job.metadata, key)?;
        i64::try_from(value).map_err(|_| EngineV2Error::IdentityOverflow("cutting source fact"))
    };
    let expected = derive_cutting_facts(
        source_i64("dqc_logical_qubits")?,
        source_i64("cutting_cut_search_depth")?,
        source_i64("cutting_source_depth")?,
        source_i64("dqc_shots")?,
        &runtime.cutting,
    );
    let expected_cuts = u64::try_from(expected.cuts)
        .map_err(|_| EngineV2Error::IdentityOverflow("cutting cuts"))?;
    let expected_fragment_count = u64::try_from(expected.fragment_count)
        .map_err(|_| EngineV2Error::IdentityOverflow("cutting fragment count"))?;
    let expected_fragment_qubits = u32::try_from(expected.fragment_qubits)
        .map_err(|_| EngineV2Error::IdentityOverflow("cutting fragment qubits"))?;
    let expected_fragment_depth = u64::try_from(expected.fragment_depth)
        .map_err(|_| EngineV2Error::IdentityOverflow("cutting fragment depth"))?;
    let expected_scheduler_fragments = u64::try_from(expected.scheduler_fragments)
        .map_err(|_| EngineV2Error::IdentityOverflow("cutting scheduler fragments"))?;
    let expected_qpd_gamma = SourceF64::positive(expected.qpd_gamma, "cutting QPD gamma")?;
    let expected_gamma_squared =
        SourceF64::positive(expected.gamma_squared, "cutting gamma squared")?;
    let expected_sampling_overhead =
        SourceF64::positive(expected.sampling_overhead, "cutting sampling overhead")?;
    let expected_exact = SourceF64::positive(
        expected.exec_multiplier_exact,
        "cutting exact execution multiplier",
    )?;
    let expected_sampled = SourceF64::positive(
        expected.exec_multiplier_sampled,
        "cutting sampled execution multiplier",
    )?;
    let expected_selected = SourceF64::positive(
        expected.exec_multiplier,
        "cutting selected execution multiplier",
    )?;

    if contract.cuts != expected_cuts
        || contract.fragment_count != expected_fragment_count
        || contract.qpd_gamma != expected_qpd_gamma
        || contract.gamma_squared != expected_gamma_squared
        || contract.sampling_overhead != expected_sampling_overhead
        || contract.exec_multiplier_exact != expected_exact
        || contract.exec_multiplier_sampled != expected_sampled
        || contract.exec_multiplier != expected_selected
        || contract.fragment_qubits != expected_fragment_qubits
        || contract.fragment_depth != expected_fragment_depth
        || contract.scheduler_fragments != expected_scheduler_fragments
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting derived facts disagree with runtime and source authority",
            job.job.0
        )));
    }
    Ok(())
}

type QualitySourceTemplates = ([TemplateId; 4], [TemplateId; 3], Option<TemplateId>);

pub(super) fn quality_source_template_authority(
    job: &JobSourceContract,
    sources: &SourceCatalog,
) -> Result<QualitySourceTemplates, EngineV2Error> {
    let stage = |template: &TemplateId| sources.tasks.get(template).map(|task| task.stage.as_str());
    let qa_start = job
        .tasks
        .windows(QUALITY_QA_STAGES.len())
        .position(|window| {
            window
                .iter()
                .zip(QUALITY_QA_STAGES)
                .all(|(template, expected)| stage(template) == Some(expected))
        })
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} canonical QA source tasks are missing",
                job.job.0
            ))
        })?;
    let qa_source_tasks = std::array::from_fn(|offset| job.tasks[qa_start + offset]);
    let mut dqc_source_tasks = [TemplateId(0); 3];
    let mut cursor = qa_start
        .checked_add(QUALITY_QA_STAGES.len())
        .ok_or(EngineV2Error::IdentityOverflow("quality source cursor"))?;
    for (slot, expected) in dqc_source_tasks.iter_mut().zip(QUALITY_DQC_STAGES) {
        let offset = job.tasks[cursor..]
            .iter()
            .position(|template| stage(template) == Some(expected))
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "job {} canonical DQC source tasks are missing",
                    job.job.0
                ))
            })?;
        cursor = cursor
            .checked_add(offset)
            .ok_or(EngineV2Error::IdentityOverflow("quality source cursor"))?;
        *slot = job.tasks[cursor];
        cursor = cursor
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("quality source cursor"))?;
    }
    let send_index = job
        .tasks
        .iter()
        .position(|template| *template == dqc_source_tasks[0])
        .ok_or_else(|| {
            EngineV2Error::ModelValidation("quality SEND_DQC source is detached".to_string())
        })?;
    let probe = job.tasks[qa_start + QUALITY_QA_STAGES.len()..send_index]
        .iter()
        .find(|template| stage(template).is_some_and(|name| QUALITY_PROBE_STAGES.contains(&name)))
        .copied();
    Ok((qa_source_tasks, dqc_source_tasks, probe))
}

pub(super) fn quality_generated_matches_source(
    generated: &TaskSourceContract,
    source: &TaskSourceContract,
) -> bool {
    generated.stage == source.stage
        && generated.device == source.device
        && generated.memory_gb == source.memory_gb
        && generated.memory_bytes == source.memory_bytes
        && generated.qubits == source.qubits
        && generated.payload_bytes == source.payload_bytes
        && generated.stage_id == source.stage_id
        && generated.device_base_id == source.device_base_id
        && generated.metadata == source.metadata
        && generated.repeat_counts == source.repeat_counts
        && generated.route == source.route
}

pub(super) fn compilation_generated_matches_source(
    generated: &TaskSourceContract,
    source: &TaskSourceContract,
    expected_duration: DurationTick,
) -> bool {
    generated.stage == source.stage
        && generated.device == source.device
        && generated.duration == expected_duration
        && generated.memory_gb == source.memory_gb
        && generated.memory_bytes == source.memory_bytes
        && generated.qubits == source.qubits
        && generated.payload_bytes == source.payload_bytes
        && generated.stage_id == source.stage_id
        && generated.device_base_id == source.device_base_id
        && generated.metadata == source.metadata
        && generated.repeat_counts == source.repeat_counts
        && generated.route == source.route
}

pub(super) fn compilation_uncached_seconds(
    source: &TaskSourceContract,
) -> Result<f64, EngineV2Error> {
    let value = source
        .metadata
        .get("compilation_uncached_duration_s")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "compilation task {} lacks uncached duration authority",
                source.template.0
            ))
        })?;
    if !value.is_finite() || value < 0.0 {
        return Err(EngineV2Error::ModelValidation(format!(
            "compilation task {} has invalid uncached duration authority",
            source.template.0
        )));
    }
    Ok(value)
}

pub(super) fn compilation_hit_duration(
    source: &TaskSourceContract,
    factor: SourceF64,
) -> Result<DurationTick, EngineV2Error> {
    if source.stage == "COMPILATION_IR_TX" {
        return Ok(source.duration);
    }
    let uncached = compilation_uncached_seconds(source)?;
    if DurationTick::from_seconds(uncached)? != source.duration {
        return Err(EngineV2Error::ModelValidation(format!(
            "compilation task {} duration disagrees with uncached authority",
            source.template.0
        )));
    }
    DurationTick::from_seconds(uncached * factor.to_f64())
}

pub(super) fn compilation_source_ordinals(
    job: &JobSourceContract,
    source_tasks: &[TemplateId; 3],
) -> Result<[usize; 3], EngineV2Error> {
    let start = job
        .tasks
        .windows(COMPILATION_STAGES.len())
        .position(|window| window == source_tasks)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} compilation source chain is detached",
                job.job.0
            ))
        })?;
    Ok([start, start + 1, start + 2])
}

pub(super) fn validate_compilation_source_contract(
    job: &JobSourceContract,
    contract: &CompilationCacheSourceContract,
    sources: &SourceCatalog,
) -> Result<(), EngineV2Error> {
    let ordinals = compilation_source_ordinals(job, &contract.source_tasks)?;
    let mut chain_key = None;
    for (index, (template, expected_stage)) in contract
        .source_tasks
        .iter()
        .zip(COMPILATION_STAGES)
        .enumerate()
    {
        let source = sources.tasks.get(template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} compilation chain references missing task {}",
                job.job.0, template.0
            ))
        })?;
        if source.stage != expected_stage
            || usize::try_from(source.ordinal).ok() != Some(ordinals[index])
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation chain stages or ordinals are not canonical",
                job.job.0
            )));
        }
        let key = source
            .metadata
            .get("compilation_chain_key")
            .and_then(Value::as_i64)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "compilation task {} lacks an integer chain key",
                    template.0
                ))
            })?;
        if chain_key
            .replace(key)
            .is_some_and(|previous| previous != key)
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation chain keys disagree",
                job.job.0
            )));
        }
        let starts = optional_bool(&source.metadata, "compilation_chain_start")?.unwrap_or(false);
        let ends = optional_bool(&source.metadata, "compilation_chain_end")?.unwrap_or(false);
        if starts != (index == 0) || ends != (index == COMPILATION_STAGES.len() - 1) {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} compilation chain boundaries are not canonical",
                job.job.0
            )));
        }
        compilation_uncached_seconds(source)?;
    }

    let factor = contract.cache_hit_factor.to_f64();
    if !factor.is_finite() || factor <= 0.0 {
        return Err(EngineV2Error::ModelValidation(
            "compilation cache-hit factor must be finite and positive".to_string(),
        ));
    }
    for (index, (generated_template, source_template)) in contract
        .hit_tasks
        .iter()
        .zip(contract.source_tasks)
        .enumerate()
    {
        let generated = sources
            .compilation_generated_tasks
            .get(generated_template)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "job {} references missing generated compilation task {}",
                    job.job.0, generated_template.0
                ))
            })?;
        let source = &sources.tasks[&source_template];
        if generated.template != *generated_template
            || generated.job != job.job
            || generated.source_template != source_template
            || generated.task.template != *generated_template
            || generated.task.job != job.job
            || usize::try_from(generated.task.ordinal).ok() != Some(index)
            || !compilation_generated_matches_source(
                &generated.task,
                source,
                compilation_hit_duration(source, contract.cache_hit_factor)?,
            )
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "generated compilation task {} disagrees with its authenticated source",
                generated_template.0
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_qem_source_contract(
    job: &JobSourceContract,
    contract: &QemCalibrationSourceContract,
    sources: &SourceCatalog,
) -> Result<(), EngineV2Error> {
    if contract.source_tasks.len() < QEM_CALIBRATION_STAGES.len() {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} QEM decision has an incomplete source interval",
            job.job.0
        )));
    }
    let start = job
        .tasks
        .windows(contract.source_tasks.len())
        .position(|window| window == contract.source_tasks)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} QEM source interval is detached",
                job.job.0
            ))
        })?;
    if contract.calibration_tasks != [job.tasks[start], job.tasks[start + 1]] {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} QEM calibration sources are not the interval prefix",
            job.job.0
        )));
    }

    let mut expected_apply_tasks = Vec::new();
    for (offset, template) in contract.source_tasks.iter().copied().enumerate() {
        let source = sources.tasks.get(&template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} QEM interval references missing task {}",
                job.job.0, template.0
            ))
        })?;
        if usize::try_from(source.ordinal).ok() != Some(start + offset) {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM interval ordinals are not canonical",
                job.job.0
            )));
        }
        if offset < QEM_CALIBRATION_STAGES.len() {
            if source.stage != QEM_CALIBRATION_STAGES[offset] {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} QEM calibration stages are not canonical",
                    job.job.0
                )));
            }
        } else if source.stage == "QEM_CALIBRATE" || source.stage == "QEM_CALIB_TX" {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} QEM source interval contains a nested calibration site",
                job.job.0
            )));
        }
        if source.stage == "QEM_APPLY" {
            expected_apply_tasks.push(template);
        }
    }
    if contract.apply_tasks != expected_apply_tasks {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} QEM apply sources are not canonical",
            job.job.0
        )));
    }
    Ok(())
}

pub(super) fn append_quality_decision(bytes: &mut Vec<u8>, decision: &QualityLoadSheddingDecision) {
    bytes.extend_from_slice(&decision.extra_reads.to_le_bytes());
    bytes.push(u8::from(decision.size_gate_exceeded));
    bytes.push(u8::from(decision.relative_amplification_gate_exceeded));
    bytes.extend_from_slice(&decision.time_advantage_factor_bits.to_le_bytes());
    append_usize(bytes, decision.generated_tasks.len());
    for template in &decision.generated_tasks {
        bytes.extend_from_slice(&template.0.to_le_bytes());
    }
    match decision.first_pending_pre_dqc_probe {
        Some(template) => {
            bytes.push(1);
            bytes.extend_from_slice(&template.0.to_le_bytes());
        }
        None => bytes.push(0),
    }
    bytes.extend_from_slice(&decision.send_dqc.0.to_le_bytes());
    bytes.extend_from_slice(&decision.dqc_controller.0.to_le_bytes());
    bytes.extend_from_slice(&decision.dqc_service.0.to_le_bytes());
}

pub(super) fn append_task_source(bytes: &mut Vec<u8>, source: &TaskSourceContract) {
    bytes.extend_from_slice(&source.template.0.to_le_bytes());
    bytes.extend_from_slice(&source.job.0.to_le_bytes());
    bytes.extend_from_slice(&source.ordinal.to_le_bytes());
    append_string(bytes, &source.stage);
    append_string(bytes, &source.device);
    bytes.extend_from_slice(&source.duration.raw().to_le_bytes());
    source.memory_gb.append_signature(bytes);
    bytes.extend_from_slice(&source.memory_bytes.to_le_bytes());
    bytes.extend_from_slice(&source.qubits.to_le_bytes());
    bytes.extend_from_slice(&source.payload_bytes.to_le_bytes());
    bytes.extend_from_slice(&source.stage_id.to_le_bytes());
    bytes.extend_from_slice(&source.device_base_id.to_le_bytes());
    append_value_map(bytes, &source.metadata);
    append_repeat_counts(bytes, &source.repeat_counts);
    append_route_descriptor(bytes, source.route.as_ref());
}
