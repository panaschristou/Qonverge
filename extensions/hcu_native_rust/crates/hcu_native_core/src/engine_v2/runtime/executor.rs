use std::collections::{BTreeMap, HashMap};

use crate::api::{NativeConfig, NativeJobSpec, NativeSummary};

use super::super::{
    BoundaryReason, BufferedTraceSink, CursorId, EngineV2Error, EventPhase, JobId, LoweredProgram,
    NativeSchedulerDiagnostics, PolicyKind, PolicyState, ResourceId, ResourceSummaryMetadata,
    SchedulerState, StructuralFallbackReason, Tick, TraceConfig,
};

pub(in crate::engine_v2) fn execute(
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
) -> Result<NativeSummary, EngineV2Error> {
    let mut session = super::session::SimulationSession::new_without_archive_inputs(config, jobs)?;
    session.run_to_completion()?;
    session.into_summary()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ExecutionMode {
    Microstep,
}

impl ExecutionMode {
    pub(super) fn parse(execution: &str) -> Result<Self, EngineV2Error> {
        match execution {
            "microstep" => Ok(Self::Microstep),
            execution => Err(EngineV2Error::ModelValidation(format!(
                "runtime.scheduler.execution must be 'microstep', got '{execution}'"
            ))),
        }
    }

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Microstep => "microstep",
        }
    }
}

pub(super) fn prepare_scheduler_state(
    config: &NativeConfig,
    lowered: LoweredProgram,
) -> Result<SchedulerState, EngineV2Error> {
    let mut state = lowered.into_scheduler_state(config.sim.seed)?;
    state.policy = policy_state(config)?;
    state.trace = BufferedTraceSink::new(TraceConfig::from_env());
    update_resident_high_water(&mut state)?;
    Ok(state)
}

pub(super) fn cursor_id(job: JobId) -> CursorId {
    CursorId(u64::from_ne_bytes(job.0.to_ne_bytes()))
}

fn policy_state(config: &NativeConfig) -> Result<PolicyState, EngineV2Error> {
    let kind = match config.policy.name.trim().to_ascii_lowercase().as_str() {
        "" | "operation_fifo_v1" => PolicyKind::OperationFifoV1,
        "fifo" => PolicyKind::Fifo,
        "hoba" => PolicyKind::Hoba,
        "abo" => PolicyKind::Abo,
        "max_pressure" | "max-pressure" | "maxpressure" => PolicyKind::MaxPressure,
        "gmp" => PolicyKind::Gmp,
        "timeout_batch" | "timeout-batch" | "timeoutbatch" => PolicyKind::TimeoutBatch,
        _ => PolicyKind::Unknown,
    };
    Ok(PolicyState {
        kind,
        params: config
            .policy
            .params
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        version: 0,
    })
}

pub(super) fn summary_metadata(
    lowered: &LoweredProgram,
) -> Result<BTreeMap<ResourceId, ResourceSummaryMetadata>, EngineV2Error> {
    let mut metadata = lowered
        .profile_catalog
        .devices
        .values()
        .map(|profile| {
            let (capacity, scale) = match profile.base.as_str() {
                "CPU" | "GPU" => (u128::from(profile.memory_bytes), 1_000_000_000),
                "QA" | "DQC" => (u128::from(profile.qubits), 1),
                _ => (u128::from(profile.source_num_devices.max(1)), 1),
            };
            Ok((
                profile.resource,
                ResourceSummaryMetadata::new_scaled(
                    profile.source_id.clone(),
                    profile.base.clone(),
                    capacity,
                    scale,
                )?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, EngineV2Error>>()?;
    for resource in lowered.resources.resource_ids() {
        if metadata.contains_key(&resource) {
            continue;
        }
        let name = format!("SYNTHETIC_{}", resource.0);
        metadata.insert(
            resource,
            ResourceSummaryMetadata::internal(name.clone(), name, 1)?,
        );
    }
    Ok(metadata)
}

pub(super) fn base_summary(
    config: &NativeConfig,
    jobs_submitted: usize,
    arrivals: &BTreeMap<JobId, Tick>,
    job_end: &BTreeMap<JobId, Tick>,
    mode: ExecutionMode,
) -> Result<NativeSummary, EngineV2Error> {
    let job_end_s = job_end
        .iter()
        .map(|(job, end)| (job.0.to_string(), end.to_seconds()))
        .collect::<HashMap<_, _>>();
    let mut makespans = job_end
        .iter()
        .map(|(job, end)| {
            let arrival = arrivals.get(job).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "completion has no arrival authority for job {}",
                    job.0
                ))
            })?;
            Ok(end.checked_duration_since(*arrival)?.to_seconds())
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    makespans.sort_by(f64::total_cmp);
    let quantile = |fraction: f64| {
        if makespans.is_empty() {
            0.0
        } else {
            let index = (fraction * (makespans.len() - 1) as f64).floor() as usize;
            makespans[index]
        }
    };
    let makespan_mean_s = if makespans.is_empty() {
        0.0
    } else {
        makespans.iter().sum::<f64>() / makespans.len() as f64
    };

    let mut notes = vec![
        "global_exact_transition_system".to_string(),
        format!("scheduler_execution={}", mode.name()),
    ];
    if config.runtime.scheduler.parallel_domains {
        notes.push("deterministic_parallel_domains".to_string());
    }
    Ok(NativeSummary {
        engine: "rust_transition_v2".to_string(),
        schema_version: config.schema_version,
        jobs_submitted,
        jobs_completed: job_end.len(),
        job_end_s,
        policy: config.policy.name.clone(),
        makespan_mean_s,
        makespan_p50_s: quantile(0.50),
        makespan_p95_s: quantile(0.95),
        makespan_p99_s: quantile(0.99),
        notes,
        ..NativeSummary::default()
    })
}

pub(super) fn assert_terminal_state(state: &SchedulerState) -> Result<(), EngineV2Error> {
    state.assert_invariants("runtime-terminal")?;
    let nonterminal = state
        .instances
        .0
        .values()
        .find(|instance| !instance.status.is_terminal());
    let incomplete_cursor = state
        .cursors
        .0
        .values()
        .find(|cursor| !cursor.is_complete());
    if !state.events.is_empty()
        || !state.ready.0.is_empty()
        || !state.running.0.is_empty()
        || state.resources.allocation_count() != 0
        || nonterminal.is_some()
        || incomplete_cursor.is_some()
    {
        return Err(EngineV2Error::KernelInvariant {
            phase: "runtime-terminal",
            message: "scheduler quiesced with live events, work, or allocations".to_string(),
        });
    }
    Ok(())
}

pub(super) fn update_resident_high_water(state: &mut SchedulerState) -> Result<(), EngineV2Error> {
    let resident = resident_scheduler_objects(state)?;
    state.diagnostics.max_resident_scheduler_objects = state
        .diagnostics
        .max_resident_scheduler_objects
        .max(resident);
    Ok(())
}

pub(super) fn resident_scheduler_objects(state: &SchedulerState) -> Result<u64, EngineV2Error> {
    let resident_trace = state.trace.resident_object_count()?;
    let resident = state
        .events
        .len()
        .checked_add(state.cursors.0.len())
        .and_then(|value| value.checked_add(state.instances.0.len()))
        .and_then(|value| value.checked_add(state.ready.0.len()))
        .and_then(|value| value.checked_add(state.running.0.len()))
        .and_then(|value| value.checked_add(state.ownerships.0.len()))
        .and_then(|value| value.checked_add(state.batch_formations.0.len()))
        .and_then(|value| value.checked_add(state.resources.resource_count()))
        .and_then(|value| value.checked_add(state.resources.allocation_count()))
        .and_then(|value| value.checked_add(state.structural_families.resident_cardinality()))
        .and_then(|value| value.checked_add(state.structural_fallbacks.resident_cardinality()))
        .and_then(|value| value.checked_add(state.structural_recurrence.resident_cardinality()))
        .and_then(|value| value.checked_add(state.qec.buffer_allocation_count()))
        .and_then(|value| value.checked_add(resident_trace))
        .ok_or(EngineV2Error::IdentityOverflow("resident scheduler object"))?;
    u64::try_from(resident)
        .map_err(|_| EngineV2Error::IdentityOverflow("resident scheduler object"))
}

pub(super) fn native_diagnostics(
    state: &SchedulerState,
    mode: ExecutionMode,
) -> NativeSchedulerDiagnostics {
    NativeSchedulerDiagnostics {
        engine: "v2".to_string(),
        execution: mode.name().to_string(),
        explicit_kernel_steps: state.diagnostics.explicit_kernel_steps,
        boundary_reason_count: state
            .diagnostics
            .boundary_reasons
            .iter()
            .map(|(reason, count)| (boundary_name(reason), *count))
            .collect(),
        max_resident_scheduler_objects: state.diagnostics.max_resident_scheduler_objects,
        ..NativeSchedulerDiagnostics::default()
    }
}

fn boundary_name(reason: &BoundaryReason) -> String {
    match reason {
        BoundaryReason::Unspecified => "unspecified".to_string(),
        BoundaryReason::Event(phase) => format!("event:{}", event_phase_name(*phase)),
        BoundaryReason::ExternalArrival => "external_arrival".to_string(),
        BoundaryReason::ResourceInternal => "resource_internal".to_string(),
        BoundaryReason::PolicyDecision => "policy_decision".to_string(),
        BoundaryReason::Materialization => "materialization".to_string(),
        BoundaryReason::TopologyChange => "topology_change".to_string(),
        BoundaryReason::RandomDraw => "random_draw".to_string(),
        BoundaryReason::RateChange => "rate_change".to_string(),
        BoundaryReason::StructuralFallback(reason) => {
            format!("structural_fallback:{}", fallback_name(*reason))
        }
    }
}

fn event_phase_name(phase: EventPhase) -> &'static str {
    match phase {
        EventPhase::Topology => "topology",
        EventPhase::Completion => "completion",
        EventPhase::Materialization => "materialization",
        EventPhase::Arrival => "arrival",
        EventPhase::Admission => "admission",
        EventPhase::Dispatch => "dispatch",
        EventPhase::Accounting => "accounting",
    }
}

fn fallback_name(reason: StructuralFallbackReason) -> &'static str {
    match reason {
        StructuralFallbackReason::NestedCursorRoot => "nested_cursor_root",
        StructuralFallbackReason::PartiallyMaterializedSpawn => "partially_materialized_spawn",
        StructuralFallbackReason::HeterogeneousChild => "heterogeneous_child",
        StructuralFallbackReason::DynamicOwnership => "dynamic_ownership",
        StructuralFallbackReason::BindingHints => "binding_hints",
        StructuralFallbackReason::UnsupportedControlFrame => "unsupported_control_frame",
    }
}

#[cfg(test)]
#[path = "../tests/runtime/execution_modes.rs"]
mod tests;
