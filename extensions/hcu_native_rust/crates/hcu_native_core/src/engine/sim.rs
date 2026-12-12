use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;

use serde_json;
use thiserror::Error;

use crate::engine::signature::{
    quantize_s, CalendarLabel, DenseResourceId, 
    ExactStageSignature, PolicyCandidateSignal, PolicyDecisionSignature, PolicyKind,
    QueueHeadSignature,
};
use crate::engine::dispatch::remove_queued;
use crate::engine::event_queue::{Event, EventKind, EventQueue};
use crate::engine::qec::types::QecTimingProfile;
use crate::engine::qec::{NativeQECConfigFallback, QecDemand, QecJobParams, QecJobState};
use crate::engine::resource_state::{
    init_dqc_cohort_start, init_dqc_partitions, init_dqc_reserved, QecWork, QueuedTask,
    ResourceState,
};
use crate::engine::resources::{EdgeTimingCache, ResourceRegistry};
use crate::engine::stages::{BaseKind, StageKind};
use crate::model::types::{
    NativeConfig, NativeJobSpec, NativeReservationTraceRow, NativeStageTask, NativeSummary,
};
use crate::policies;

mod accounting;
mod cutting;
mod event_loop;
mod invariants;
mod lifecycle;
mod qec_experimental_fluid;
mod qec_explicit;
mod qec_runtime;
mod routing;
mod support;
mod task_execution;
mod trace_sink;

use trace_sink::{ReservationTraceAggregate, ReservationTraceMode};

#[derive(Debug, Error)]
pub enum SimError {
    #[error("failed to parse config json: {0}")]
    ConfigParse(String),
    #[error("failed to parse jobs json: {0}")]
    JobsParse(String),
    #[error("unknown device '{device}' in job {job_id}")]
    UnknownDevice { device: String, job_id: i64 },
    #[error("unsupported DQC allocation mode '{0}'")]
    UnsupportedDqcMode(String),
    #[error("done event missing task index")]
    MissingTaskIndex,
    #[error("simulator invariant violation at {phase}: {message}")]
    InvariantViolation { phase: String, message: String },
    #[error("native schema validation failed: {0}")]
    SchemaValidation(String),
}

pub fn simulate_once_from_json(config_json: &str, jobs_json: &str) -> Result<String, SimError> {
    let config: NativeConfig =
        serde_json::from_str(config_json).map_err(|e| SimError::ConfigParse(e.to_string()))?;
    let jobs: Vec<NativeJobSpec> =
        serde_json::from_str(jobs_json).map_err(|e| SimError::JobsParse(e.to_string()))?;
    let summary = simulate_once(config, jobs)?;
    serde_json::to_string(&summary).map_err(|e| SimError::ConfigParse(e.to_string()))
}

pub fn simulate_once(
    config: NativeConfig,
    mut jobs: Vec<NativeJobSpec>,
) -> Result<NativeSummary, SimError> {
    jobs.sort_by(|a, b| {
        a.arrive_time_s
            .partial_cmp(&b.arrive_time_s)
            .unwrap_or(Ordering::Equal)
            .then(a.job_id.cmp(&b.job_id))
    });
    Engine::new(config, jobs)?.run()
}

#[derive(Clone, Debug, Default, PartialEq)]
struct QecReservationMetricEffect {
    resource_name: String,
    stage_name: String,
    count: usize,
    service_s: f64,
    wait_s: f64,
    busy_s: f64,
    done_s: f64,
    trace_backed: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct QecQueueAreaMetricEffect {
    resource_name: String,
    area_s: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct QecBusyWallMetricEffect {
    base_name: String,
    busy_wall_s: f64,
}

#[derive(Debug, Clone, PartialEq)]
struct QecGeneratedEventDescriptor {
    seq: u64,
    job_id: i64,
    at_s: f64,
    work: QecWork,
}

struct Engine {
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
    original_job_count: usize,
    jobs_by_id: HashMap<i64, NativeJobSpec>,
    resources: ResourceRegistry,
    resource_order: Vec<usize>,
    dense_resource_ids: Vec<DenseResourceId>,
    dense_resource_by_name: HashMap<String, DenseResourceId>,
    edge_cache: EdgeTimingCache,
    evq: EventQueue,
    now: f64,
    seq: u64,
    queued_seq: u64,
    completed_jobs: HashSet<i64>,
    logical_completed_jobs: HashSet<i64>,
    job_start_s: HashMap<i64, f64>,
    job_end_s: HashMap<i64, f64>,
    job_active_task_idx: HashMap<i64, usize>,
    job_last_finished_task_idx: HashMap<i64, usize>,
    job_dqc_release_pending: HashMap<i64, bool>,
    task_bound_device: HashMap<(i64, usize), String>,
    job_binding: HashMap<(i64, String), String>,
    job_skip_dqc: HashMap<i64, bool>,
    stage_count: HashMap<String, usize>,
    stage_service_time_s: HashMap<String, f64>,
    stage_service_time_ticks: HashMap<String, i128>,
    stage_wait_time_s: HashMap<String, f64>,
    stage_wait_time_ticks: HashMap<String, i128>,
    batch_count: HashMap<String, usize>,
    device_busy_s: HashMap<String, f64>,
    device_busy_ticks: HashMap<String, i128>,
    dense_device_busy_s: Vec<f64>,
    dense_device_busy_ticks: Vec<i128>,
    resource_busy_until_s: HashMap<String, f64>,
    normal_resource_busy_until_s: HashMap<String, f64>,
    resource_dispatch_blocked_until_s: HashMap<String, f64>,
    resource_dispatch_wake_scheduled_until_s: HashMap<String, f64>,
    busy_wall_by_base: HashMap<String, f64>,
    queue_area: HashMap<String, f64>,
    dense_queue_area: Vec<f64>,
    queue_area_last_t: f64,
    dqc_reserved_qubits: HashMap<String, HashMap<i64, i64>>,
    dqc_cohort_start_s: HashMap<String, Option<f64>>,
    dqc_partitions: HashMap<String, Vec<Option<i64>>>,
    dqc_partition_sizes: HashMap<String, Vec<i64>>,
    qa_lambda: f64,
    dqc_lambda: f64,
    qa_last_enqueue_t: Option<f64>,
    dqc_last_enqueue_t: Option<f64>,
    dynamic_tasks: HashMap<(i64, usize), NativeStageTask>,
    dynamic_next: HashMap<(i64, usize), Option<usize>>,
    next_dynamic_task_idx: usize,
    next_synthetic_job_id: i64,
    synthetic_job_ids: HashSet<i64>,
    cutting_completion_parent: HashMap<i64, i64>,
    subroutine_compute_memory_inflight_gb: HashMap<String, f64>,
    subroutine_memory_peak_gb: HashMap<String, f64>,
    subroutine_buffer_inflight_bytes: HashMap<String, i64>,
    subroutine_buffer_peak_bytes: HashMap<String, i64>,
    qec_fluid_stall_overhead_s: f64,
    qec_fluid_rounds_total: f64,
    qec_fluid_service_equiv_s: HashMap<String, f64>,
    qec_fluid_rho: HashMap<String, f64>,
    qec_fluid_rho_peak: HashMap<String, f64>,
    qec_fluid_rate_sum: QecDemand,
    qec_fluid_active_dqc: usize,
    qec_fluid_active_dqc_peak: usize,
    qec_fluid_task_rate_contrib: HashMap<(i64, usize), QecDemand>,
    qec_job_params: HashMap<i64, QecJobParams>,
    qec_states: HashMap<i64, QecJobState>,
    qec_grounded_timing_cache: RefCell<HashMap<String, QecTimingProfile>>,
    qec_start_s: HashMap<String, f64>,
    qec_final_apply_s: HashMap<String, f64>,
    qec_reservation_metric_effects: Vec<QecReservationMetricEffect>,
    qec_queue_area_metric_effects: Vec<QecQueueAreaMetricEffect>,
    qec_busy_wall_metric_effects: Vec<QecBusyWallMetricEffect>,
    qec_generated_qec_event_effects: Vec<QecGeneratedEventDescriptor>,
    current_event_seq: u64,
    qec_policy_signature_used: bool,
    dense_engine_resource_ids_used: bool,
    dense_metric_arrays_used: bool,
    qec_dense_resource_ids_used: bool,
    qec_typed_profiles_used: bool,
    qec_buffer_inflight_bytes: i64,
    qec_buffer_peak_bytes: i64,
    qec_typed_buffers_used: bool,
    qec_typed_path_used: bool,
    qec_typed_queue_events_used: bool,
    qec_debug_counters: HashMap<String, u64>,
    qec_progress_every: u64,
    qec_progress_next: u64,
    reservation_trace_mode: ReservationTraceMode,
    reservation_trace_stream_dir: Option<PathBuf>,
    reservation_trace_stream_shard_rows: usize,
    reservation_trace_stream_shard_idx: usize,
    reservation_trace_next_commit_idx: usize,
    reservation_trace_total_rows: usize,
    reservation_trace_sample_rows: usize,
    reservation_trace_first_rows: Vec<NativeReservationTraceRow>,
    reservation_trace_last_rows: VecDeque<NativeReservationTraceRow>,
    reservation_trace_ordered_hash: u64,
    reservation_trace_unordered_hash: u64,
    reservation_trace_min_start_s: Option<f64>,
    reservation_trace_max_done_s: Option<f64>,
    reservation_trace_totals: ReservationTraceAggregate,
    reservation_trace_by_resource: HashMap<String, ReservationTraceAggregate>,
    reservation_trace_by_stage: HashMap<String, ReservationTraceAggregate>,
    reservation_trace_by_source: HashMap<String, ReservationTraceAggregate>,
    reservation_trace_stream_error: Option<String>,
    reservation_trace: Vec<NativeReservationTraceRow>,
    py_random_stream: Vec<f64>,
    py_random_idx: usize,
}

const DYNAMIC_TASK_BASE: usize = 1_000_000_000;

impl Engine {
    fn stage_id_from_name(stage: &str) -> i32 {
        StageKind::from_name(stage).id()
    }

    fn base_id_from_name(base: &str) -> i32 {
        BaseKind::from_name(base).id()
    }

    fn normalize_native_jobs(
        config: &NativeConfig,
        mut jobs: Vec<NativeJobSpec>,
    ) -> Result<Vec<NativeJobSpec>, SimError> {
        let resource_base_by_name: HashMap<String, String> = config
            .graph
            .nodes
            .iter()
            .map(|node| (node.id.clone(), node.base.clone()))
            .collect();
        for job in &mut jobs {
            for task in &mut job.tasks {
                let expected_stage_id = Self::stage_id_from_name(&task.stage);
                if expected_stage_id > 0 {
                    if task.stage_id == 0 {
                        task.stage_id = expected_stage_id;
                    } else if task.stage_id != expected_stage_id {
                        return Err(SimError::SchemaValidation(format!(
                            "job {} task '{}' has stage id {} but expected {}",
                            job.job_id, task.stage, task.stage_id, expected_stage_id
                        )));
                    }
                }

                let expected_base = task
                    .meta
                    .get("bind_base")
                    .and_then(|value| value.as_str())
                    .map(|base| base.to_string())
                    .or_else(|| resource_base_by_name.get(&task.device).cloned())
                    .unwrap_or_else(|| task.device.clone());
                let expected_base_id = Self::base_id_from_name(&expected_base);
                if expected_base_id > 0 {
                    if task.device_base_id == 0 {
                        task.device_base_id = expected_base_id;
                    } else if task.device_base_id != expected_base_id {
                        return Err(SimError::SchemaValidation(format!(
                            "job {} task '{}' on device '{}' has device base id {} but expected {} for base {}",
                            job.job_id,
                            task.stage,
                            task.device,
                            task.device_base_id,
                            expected_base_id,
                            expected_base
                        )));
                    }
                }
            }
        }
        Ok(jobs)
    }

    fn validate_qec_executor_config(config: &NativeConfig) -> Result<(), SimError> {
        if !config.runtime.qec.enabled {
            return Ok(());
        }
        let executor = config.runtime.qec.full_stage_executor.trim().to_lowercase();
        if !matches!(
            executor.as_str(),
            "" | "auto"
                | "explicit"
        ) {
            return Err(SimError::SchemaValidation(format!(
                "unsupported QEC full_stage_executor '{}'",
                config.runtime.qec.full_stage_executor
            )));
        }

        Ok(())
    }

    fn new(config: NativeConfig, jobs: Vec<NativeJobSpec>) -> Result<Self, SimError> {
        Self::validate_qec_executor_config(&config)?;
        let jobs = Self::normalize_native_jobs(&config, jobs)?;
        let resources = ResourceRegistry::new(&config.graph.nodes);
        let mut device_busy_s = HashMap::new();
        for node in &config.graph.nodes {
            device_busy_s.insert(node.id.clone(), 0.0);
        }
        let dense_device_busy_s = vec![0.0; config.graph.nodes.len()];
        let dense_device_busy_ticks = vec![0; config.graph.nodes.len()];
        let dense_queue_area = vec![0.0; config.graph.nodes.len()];
        let (dqc_partitions, dqc_partition_sizes) = init_dqc_partitions(
            &config.graph.nodes,
            config.sim.dqc_partition_count,
            config.sim.dqc_partition_qubits,
        );
        let busy_wall_by_base: HashMap<String, f64> = config
            .graph
            .nodes
            .iter()
            .map(|n| (n.base.clone(), 0.0))
            .collect();
        let qec_fallback = NativeQECConfigFallback::from_native_config(&config);
        let qec_job_params = jobs
            .iter()
            .map(|j| (j.job_id, QecJobParams::from_job(j, &qec_fallback)))
            .collect();
        let edge_cache = EdgeTimingCache::new(&config);
        let jobs_by_id = jobs.iter().map(|j| (j.job_id, j.clone())).collect();
        let resource_order = (0..config.graph.nodes.len()).collect();
        let dense_resource_ids: Vec<DenseResourceId> = (0..resources.names.len())
            .map(|idx| DenseResourceId(idx as u32))
            .collect();
        let dense_resource_by_name: HashMap<String, DenseResourceId> = resources
            .names
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.clone(), DenseResourceId(idx as u32)))
            .collect();
        let next_synthetic_job_id = jobs.iter().map(|j| j.job_id).max().unwrap_or(0) + 1;
        let py_random_stream = config
            .metadata
            .get("py_random_stream")
            .and_then(|v| v.as_array())
            .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
            .unwrap_or_default();
        let qec_progress_every = std::env::var("HYBRIDQC_QEC_PROGRESS_EVERY")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        let reservation_trace_mode = Self::reservation_trace_mode_from_env();
        let reservation_trace_stream_dir = Self::reservation_trace_stream_dir_from_env();
        let reservation_trace_stream_shard_rows =
            Self::reservation_trace_stream_shard_rows_from_env();
        let reservation_trace_sample_rows = Self::reservation_trace_sample_rows_from_env();
        Ok(Self {
            dqc_reserved_qubits: init_dqc_reserved(&config.graph.nodes),
            dqc_cohort_start_s: init_dqc_cohort_start(&config.graph.nodes),
            config,
            original_job_count: jobs.len(),
            jobs,
            jobs_by_id,
            resources,
            resource_order,
            dense_resource_ids,
            dense_resource_by_name,
            edge_cache,
            evq: EventQueue::new(),
            now: 0.0,
            seq: 0,
            queued_seq: 0,
            completed_jobs: HashSet::new(),
            logical_completed_jobs: HashSet::new(),
            job_start_s: HashMap::new(),
            job_end_s: HashMap::new(),
            job_active_task_idx: HashMap::new(),
            job_last_finished_task_idx: HashMap::new(),
            job_dqc_release_pending: HashMap::new(),
            task_bound_device: HashMap::new(),
            job_binding: HashMap::new(),
            job_skip_dqc: HashMap::new(),
            stage_count: HashMap::new(),
            stage_service_time_s: HashMap::new(),
            stage_service_time_ticks: HashMap::new(),
            stage_wait_time_s: HashMap::new(),
            stage_wait_time_ticks: HashMap::new(),
            batch_count: HashMap::new(),
            device_busy_s,
            device_busy_ticks: HashMap::new(),
            dense_device_busy_s,
            dense_device_busy_ticks,
            resource_busy_until_s: HashMap::new(),
            normal_resource_busy_until_s: HashMap::new(),
            resource_dispatch_blocked_until_s: HashMap::new(),
            resource_dispatch_wake_scheduled_until_s: HashMap::new(),
            busy_wall_by_base,
            queue_area: HashMap::new(),
            dense_queue_area,
            queue_area_last_t: 0.0,
            dqc_partitions,
            dqc_partition_sizes,
            qa_lambda: 0.0,
            dqc_lambda: 0.0,
            qa_last_enqueue_t: None,
            dqc_last_enqueue_t: None,
            dynamic_tasks: HashMap::new(),
            dynamic_next: HashMap::new(),
            next_dynamic_task_idx: DYNAMIC_TASK_BASE,
            next_synthetic_job_id,
            synthetic_job_ids: HashSet::new(),
            cutting_completion_parent: HashMap::new(),
            subroutine_compute_memory_inflight_gb: HashMap::new(),
            subroutine_memory_peak_gb: HashMap::new(),
            subroutine_buffer_inflight_bytes: HashMap::new(),
            subroutine_buffer_peak_bytes: HashMap::new(),
            qec_fluid_stall_overhead_s: 0.0,
            qec_fluid_rounds_total: 0.0,
            qec_fluid_service_equiv_s: HashMap::new(),
            qec_fluid_rho: HashMap::new(),
            qec_fluid_rho_peak: HashMap::new(),
            qec_fluid_rate_sum: QecDemand::default(),
            qec_fluid_active_dqc: 0,
            qec_fluid_active_dqc_peak: 0,
            qec_fluid_task_rate_contrib: HashMap::new(),
            qec_job_params,
            qec_states: HashMap::new(),
            qec_grounded_timing_cache: RefCell::new(HashMap::new()),
            qec_start_s: HashMap::new(),
            qec_final_apply_s: HashMap::new(),
            qec_reservation_metric_effects: Vec::new(),
            qec_queue_area_metric_effects: Vec::new(),
            qec_busy_wall_metric_effects: Vec::new(),
            qec_generated_qec_event_effects: Vec::new(),
            current_event_seq: 0,
            qec_policy_signature_used: false,
            dense_engine_resource_ids_used: true,
            dense_metric_arrays_used: true,
            qec_dense_resource_ids_used: false,
            qec_typed_profiles_used: false,
            qec_buffer_inflight_bytes: 0,
            qec_buffer_peak_bytes: 0,
            qec_typed_buffers_used: false,
            qec_typed_path_used: false,
            qec_typed_queue_events_used: false,
            qec_debug_counters: HashMap::new(),
            qec_progress_every,
            qec_progress_next: qec_progress_every,
            reservation_trace_mode,
            reservation_trace_stream_dir,
            reservation_trace_stream_shard_rows,
            reservation_trace_stream_shard_idx: 0,
            reservation_trace_next_commit_idx: 0,
            reservation_trace_total_rows: 0,
            reservation_trace_sample_rows,
            reservation_trace_first_rows: Vec::new(),
            reservation_trace_last_rows: VecDeque::new(),
            reservation_trace_ordered_hash: Self::reservation_trace_hash_seed(),
            reservation_trace_unordered_hash: 0,
            reservation_trace_min_start_s: None,
            reservation_trace_max_done_s: None,
            reservation_trace_totals: ReservationTraceAggregate::default(),
            reservation_trace_by_resource: HashMap::new(),
            reservation_trace_by_stage: HashMap::new(),
            reservation_trace_by_source: HashMap::new(),
            reservation_trace_stream_error: None,
            reservation_trace: Vec::new(),
            py_random_stream,
            py_random_idx: 0,
        })
    }
}
