use super::{
    allocate_template_id, compilation_hit_duration, cutting_source_contract_from_metadata,
    derive_operation_contract, BTreeMap, BranchResolver, CircuitCuttingSchedulingMode,
    CircuitCuttingSegmentSourceContract, CircuitCuttingSourceContract,
    CompilationCacheSourceContract, CompilationGeneratedTaskSourceContract, ConditionalTemplate,
    DecisionSiteId, DqcSourceSegment, DurationTick, EngineV2Error, JobId, LoopTemplate,
    NativeConfig, NativeStageTask, NodeTemplate, OperationIterationPartition, OperationTemplate,
    Probability, ProfileCatalog, Program, QemCalibrationSourceContract, RoutePolicy,
    SequenceTemplate, SourceCatalog, SourceF64, SpawnSpec, SpawnTemplate, TaskRouteDescriptor,
    TaskSourceContract, TemplateId, Tick, TransferTemplate, Value, COMPILATION_STAGES,
    CUTTING_RUNTIME_AUTHORITY_KEY, QEM_CALIBRATION_STAGES,
};

mod compilation;
mod cutting;
mod qem;
mod quality;

pub(super) use compilation::{
    compilation_chain_ordinals, lower_compilation_cache_decisions, CompilationCacheLowering,
};
pub(super) use cutting::{lower_fragmented_cutting, lower_spawn_child_jobs_cutting};
pub(super) use qem::{lower_qem_calibration_decisions, qem_calibration_groups};
pub(super) use quality::quality_continuation_start;

pub(super) struct PreparedTask {
    pub(super) source: NativeStageTask,
    pub(super) duration: DurationTick,
    pub(super) memory_gb: SourceF64,
    pub(super) memory_bytes: u64,
    pub(super) qubits: u32,
    pub(super) payload_bytes: u64,
    pub(super) metadata: BTreeMap<String, Value>,
    pub(super) repeat_counts: BTreeMap<String, u64>,
    pub(super) route: Option<TaskRouteDescriptor>,
}

pub(super) struct PreparedJob {
    pub(super) job: JobId,
    pub(super) arrival: Tick,
    pub(super) workload: String,
    pub(super) metadata: BTreeMap<String, Value>,
    pub(super) repeat_counts: BTreeMap<String, u64>,
    pub(super) tasks: Vec<PreparedTask>,
    pub(super) quality_load_shedding: Option<PreparedQualityLoadShedding>,
}

pub(super) struct PreparedQualityLoadShedding {
    pub(super) qa_source_ordinals: [usize; 4],
    pub(super) dqc_source_ordinals: [usize; 3],
    pub(super) first_pending_pre_dqc_probe_ordinal: Option<usize>,
    pub(super) generated_tasks: Vec<PreparedTask>,
    pub(super) extra_reads: u64,
    pub(super) size_gate_exceeded: bool,
    pub(super) relative_amplification_gate_exceeded: bool,
    pub(super) time_advantage_factor_bits: u64,
}

pub(super) struct AllocatedQualityLoadShedding {
    pub(super) qa_source_ordinals: [usize; 4],
    pub(super) dqc_source_ordinals: [usize; 3],
    pub(super) first_pending_pre_dqc_probe_ordinal: Option<usize>,
    pub(super) generated_templates: Vec<TemplateId>,
    pub(super) extra_reads: u64,
    pub(super) size_gate_exceeded: bool,
    pub(super) relative_amplification_gate_exceeded: bool,
    pub(super) time_advantage_factor_bits: u64,
}

pub(super) fn task_source_contract(
    template: TemplateId,
    job: JobId,
    ordinal: u32,
    task: PreparedTask,
) -> TaskSourceContract {
    TaskSourceContract {
        template,
        job,
        ordinal,
        stage: task.source.stage,
        device: task.source.device,
        duration: task.duration,
        memory_gb: task.memory_gb,
        memory_bytes: task.memory_bytes,
        qubits: task.qubits,
        payload_bytes: task.payload_bytes,
        stage_id: task.source.stage_id,
        device_base_id: task.source.device_base_id,
        metadata: task.metadata,
        repeat_counts: task.repeat_counts,
        route: task.route,
    }
}

pub(super) fn probability_from_f64(value: f64, field: &str) -> Result<Probability, EngineV2Error> {
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(EngineV2Error::ModelValidation(format!(
            "{field} must be finite and in [0,1]"
        )));
    }
    let units = u64::try_from(DurationTick::from_seconds(value)?.raw())
        .map_err(|_| EngineV2Error::IdentityOverflow("probability units"))?;
    Probability::from_units(units)
}

pub(super) fn cutting_runtime_authority(config: &NativeConfig) -> Value {
    serde_json::to_value(&config.runtime.cutting).unwrap_or(Value::Null)
}

pub(super) fn cutting_source_is_active(
    source_templates: &[TemplateId],
    source_catalog: &SourceCatalog,
    metadata: &BTreeMap<String, Value>,
) -> bool {
    metadata.contains_key(CUTTING_RUNTIME_AUTHORITY_KEY)
        || metadata.contains_key("cutting_exec_multiplier")
        || source_templates.iter().any(|template| {
            source_catalog
                .tasks
                .get(template)
                .is_some_and(|task| task.stage.starts_with("CUT_"))
        })
}

pub(super) fn lower_cutting_source_contract(
    config: &NativeConfig,
    job: JobId,
    source_templates: &[TemplateId],
    source_catalog: &SourceCatalog,
    metadata: &BTreeMap<String, Value>,
) -> Result<Option<CircuitCuttingSourceContract>, EngineV2Error> {
    if !config.runtime.cutting.enabled {
        if cutting_source_is_active(source_templates, source_catalog, metadata) {
            return Err(EngineV2Error::ModelValidation(format!(
                "job {} has active circuit-cutting structure while runtime cutting is disabled",
                job.0
            )));
        }
        return Ok(None);
    }
    if metadata.get(CUTTING_RUNTIME_AUTHORITY_KEY) != Some(&cutting_runtime_authority(config)) {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting facts disagree with runtime authority",
            job.0
        )));
    }
    let contract =
        cutting_source_contract_from_metadata(job, source_templates, source_catalog, metadata)?;
    let expected_mode =
        CircuitCuttingSchedulingMode::parse(&config.runtime.cutting.scheduling_mode)?;
    if contract.scheduling_mode != expected_mode
        || !contract
            .variant
            .trim()
            .eq_ignore_ascii_case(config.runtime.cutting.variant.trim())
        || !contract
            .execution_model
            .trim()
            .eq_ignore_ascii_case(config.runtime.cutting.execution_model.trim())
    {
        return Err(EngineV2Error::ModelValidation(format!(
            "job {} circuit-cutting facts disagree with runtime authority",
            job.0
        )));
    }
    Ok(Some(contract))
}

pub(super) fn qec_full_stage_runtime(runtime: &Value) -> bool {
    runtime
        .get("qec")
        .and_then(Value::as_object)
        .is_some_and(|qec| {
            qec.get("enabled").and_then(Value::as_bool) == Some(true)
                && qec
                    .get("model")
                    .and_then(Value::as_str)
                    .is_some_and(|model| model.trim().eq_ignore_ascii_case("full_stage"))
        })
}

pub(super) fn fragmented_cutting_active(
    contract: Option<&CircuitCuttingSourceContract>,
    qec_full_stage: bool,
) -> bool {
    contract.is_some_and(|contract| {
        contract.scheduling_mode == CircuitCuttingSchedulingMode::Fragmented
            && contract.scheduler_fragments > 1
            && !qec_full_stage
    })
}

pub(super) fn spawn_child_jobs_cutting_active(
    contract: Option<&CircuitCuttingSourceContract>,
) -> bool {
    contract.is_some_and(|contract| {
        contract.scheduling_mode == CircuitCuttingSchedulingMode::SpawnChildJobs
    })
}

pub(super) fn cutting_spawn_child_count(
    controller: usize,
    readout: usize,
) -> Result<u64, EngineV2Error> {
    let segment_len = readout
        .checked_sub(controller)
        .and_then(|distance| distance.checked_add(1))
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "spawn-child cutting source segment is not canonically ordered".to_string(),
            )
        })?;
    Ok(u64::try_from(segment_len)
        .map_err(|_| EngineV2Error::IdentityOverflow("spawn-child cutting segment length"))?
        .clamp(2, 8))
}

pub(super) fn set_operation_iteration_partition(
    operation: &mut OperationTemplate,
    partition: OperationIterationPartition,
) -> Result<(), EngineV2Error> {
    match operation.iteration_partition {
        None => {
            operation.iteration_partition = Some(partition);
            Ok(())
        }
        Some(existing) if existing == partition => Ok(()),
        Some(_) => Err(EngineV2Error::ModelValidation(
            "cutting operation has conflicting exact iteration partitions".to_string(),
        )),
    }
}

pub(super) fn cutting_iteration_partition(
    source_templates: &[TemplateId],
    segment: &CircuitCuttingSegmentSourceContract,
    template: TemplateId,
    sources: &SourceCatalog,
    count: u64,
) -> Result<Option<OperationIterationPartition>, EngineV2Error> {
    let controller = source_template_ordinal(source_templates, segment.controller, "controller")?;
    let readout = source_template_ordinal(source_templates, segment.readout, "readout")?;
    let ordinal = source_template_ordinal(source_templates, template, "operation")?;
    if ordinal < controller || ordinal > readout {
        return Ok(None);
    }
    let source = sources.tasks.get(&template).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "cutting references missing operation source {}",
            template.0
        ))
    })?;
    let partitions_dqc = source.stage == "DQC";
    let next_ordinal = ordinal
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow(
            "cutting operation successor ordinal",
        ))?;
    let partitions_next_node = source_templates
        .get(next_ordinal)
        .and_then(|next| sources.tasks.get(next))
        .is_some_and(|next| next.stage == "DQC");
    match (partitions_dqc, partitions_next_node) {
        (true, true) => Ok(Some(OperationIterationPartition::dqc_with_next_node(
            count,
        )?)),
        (true, false) => Ok(Some(OperationIterationPartition::dqc(count)?)),
        (false, true) => Ok(Some(OperationIterationPartition::next_node(count)?)),
        (false, false) => Ok(None),
    }
}

pub(super) fn apply_spawn_child_jobs_operation_contract(
    contract: Option<&CircuitCuttingSourceContract>,
    source_templates: &[TemplateId],
    template: TemplateId,
    sources: &SourceCatalog,
    operation: &mut OperationTemplate,
) -> Result<(), EngineV2Error> {
    if !spawn_child_jobs_cutting_active(contract) {
        return Ok(());
    }
    let contract = contract.expect("active spawn-child cutting has a source contract");
    for segment in &contract.segments {
        let controller =
            source_template_ordinal(source_templates, segment.controller, "controller")?;
        let readout = source_template_ordinal(source_templates, segment.readout, "readout")?;
        let child_count = cutting_spawn_child_count(controller, readout)?;
        if let Some(partition) =
            cutting_iteration_partition(source_templates, segment, template, sources, child_count)?
        {
            set_operation_iteration_partition(operation, partition)?;
        }
    }
    Ok(())
}

pub(super) fn apply_fragmented_operation_contract(
    contract: Option<&CircuitCuttingSourceContract>,
    source_templates: &[TemplateId],
    template: TemplateId,
    sources: &SourceCatalog,
    qec_full_stage: bool,
    operation: &mut OperationTemplate,
) -> Result<(), EngineV2Error> {
    if !fragmented_cutting_active(contract, qec_full_stage) {
        return Ok(());
    }
    let contract = contract.expect("active fragmented cutting has a source contract");
    for segment in &contract.segments {
        if let Some(partition) = cutting_iteration_partition(
            source_templates,
            segment,
            template,
            sources,
            contract.scheduler_fragments,
        )? {
            set_operation_iteration_partition(operation, partition)?;
        }
    }
    Ok(())
}

pub(super) fn source_template_ordinal(
    tasks: &[TemplateId],
    template: TemplateId,
    role: &str,
) -> Result<usize, EngineV2Error> {
    tasks
        .iter()
        .position(|candidate| *candidate == template)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "fragmented cutting {role} source {} is detached",
                template.0
            ))
        })
}
