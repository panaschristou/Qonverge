use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use serde_json;
use thiserror::Error;

use crate::engine::dispatch::remove_queued;
use crate::engine::event_queue::{Event, EventKind, EventQueue};
use crate::engine::resource_state::{
    init_dqc_cohort_start, init_dqc_partitions, init_dqc_reserved, QecWork, QecWorkKind,
    QueuedTask, ResourceState,
};
use crate::model::types::{NativeConfig, NativeJobSpec, NativeStageTask, NativeSummary};
use crate::policies;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::types::{
        NativeArrivalConfig, NativeCircuitCuttingConfig, NativeCompilationConfig, NativeEdgeSpec,
        NativeGraphSpec, NativeNodeSpec, NativePlanningConfig, NativePolicyConfig, NativeQECConfig,
        NativeQEMConfig, NativeQualityConfig, NativeRuntimeConfig, NativeSimConfig,
    };

    fn config() -> NativeConfig {
        NativeConfig {
            schema_version: 1,
            graph: NativeGraphSpec {
                nodes: vec![NativeNodeSpec {
                    id: "CPU".to_string(),
                    base: "CPU".to_string(),
                    num_devices: 1,
                    memory_gb: 64.0,
                    qubits: 0,
                }],
                edges: Vec::<NativeEdgeSpec>::new(),
            },
            sim: NativeSimConfig {
                horizon_s: 100.0,
                seed: 1,
                dqc_allocation_mode: "exclusive".to_string(),
                dqc_partition_count: 1,
                dqc_partition_qubits: 0,
            },
            policy: NativePolicyConfig {
                name: "fifo".to_string(),
                params: HashMap::new(),
            },
            runtime: NativeRuntimeConfig {
                compilation: NativeCompilationConfig::default(),
                qem: NativeQEMConfig::default(),
                cutting: NativeCircuitCuttingConfig::default(),
                qec: NativeQECConfig::default(),
                arrival: NativeArrivalConfig::default(),
                quality: NativeQualityConfig::default(),
                planning: NativePlanningConfig::default(),
            },
            metadata: HashMap::new(),
        }
    }

    fn cpu_task(stage: &str, duration_s: f64) -> NativeStageTask {
        NativeStageTask {
            stage: stage.to_string(),
            device: "CPU".to_string(),
            duration_s,
            mem_gb: 0.0,
            qubits: 0,
            payload_bytes: 0,
            stage_id: 0,
            device_base_id: 0,
            meta: HashMap::new(),
        }
    }

    #[test]
    fn simulate_once_runs_single_cpu_job_to_completion() {
        let jobs = vec![NativeJobSpec {
            job_id: 1,
            arrive_time_s: 0.0,
            workload: "unit".to_string(),
            tasks: vec![cpu_task("PRE", 0.1), cpu_task("POST", 0.2)],
            meta: HashMap::new(),
        }];

        let summary = simulate_once(config(), jobs).expect("simulation succeeds");

        assert_eq!(summary.jobs_submitted, 1);
        assert_eq!(summary.jobs_completed, 1);
        assert_eq!(summary.stage_count.get("PRE"), Some(&1));
        assert_eq!(summary.stage_count.get("POST"), Some(&1));
        assert_eq!(summary.stage_service_time_s.get("PRE"), Some(&0.1));
        assert_eq!(summary.stage_service_time_s.get("POST"), Some(&0.2));
        assert!((summary.total_time_s - 0.3).abs() < 1e-12);
    }

}

struct Engine {
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
    original_job_count: usize,
    jobs_by_id: HashMap<i64, NativeJobSpec>,
    resources: ResourceRegistry,
    resource_order: Vec<usize>,
    edge_cache: EdgeTimingCache,
    evq: EventQueue,
    now: f64,
    seq: u64,
    queued_seq: u64,
    completed_jobs: HashSet<i64>,
    logical_completed_jobs: HashSet<i64>,
    job_start_s: HashMap<i64, f64>,
    job_end_s: HashMap<i64, f64>,
    job_dqc_release_pending: HashMap<i64, bool>,
    task_bound_device: HashMap<(i64, usize), String>,
    job_binding: HashMap<(i64, String), String>,
    job_skip_dqc: HashMap<i64, bool>,
    compilation_chain_hit: HashMap<(i64, i64), bool>,
    stage_count: HashMap<String, usize>,
    stage_service_time_s: HashMap<String, f64>,
    stage_wait_time_s: HashMap<String, f64>,
    batch_count: HashMap<String, usize>,
    device_busy_s: HashMap<String, f64>,
    resource_busy_until_s: HashMap<String, f64>,
    busy_wall_by_base: HashMap<String, f64>,
    queue_area: HashMap<String, f64>,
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
    qec_metrics: QecMetrics,
    qec_dense_resource_ids_used: bool,
    qec_typed_profiles_used: bool,
    qec_buffer_inflight_bytes: i64,
    qec_buffer_peak_bytes: i64,
    qec_typed_buffers_used: bool,
    qec_typed_path_used: bool,
    qec_typed_queue_events_used: bool,
    py_random_stream: Vec<f64>,
    py_random_idx: usize,
}

const DYNAMIC_TASK_BASE: usize = 1_000_000_000;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum StageKind {
    Unknown,
    Pre,
    Mid,
    Transform,
    Post,
    SendQa,
    QaCtrlProgram,
    Qa,
    QaCtrlReadout,
    RecvQa,
    SendDqc,
    DqcCtrlStage,
    Dqc,
    DqcCtrlReadout,
    RecvDqc,
    QecReadout,
    QecSyndromeTx,
    QecDecode,
    QecFeedbackTx,
    QecCtrlApply,
    CompilationAnalyze,
    CompilationRoute,
    CompilationIrTx,
    CutSelect,
    CutMetadataTx,
    CutPrepare,
    CutResultTx,
    CutReconstruct,
    QemCalibrate,
    QemCalibTx,
    QemApply,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum BaseKind {
    Unknown,
    QaCtrl,
    DqcCtrl,
    Cpu,
    Gpu,
    Qa,
    Dqc,
    QecDedicated,
}

#[derive(Clone, Debug)]
struct QecJobState {
    total_rounds: i64,
    round_exec_s: f64,
    rounds_done: i64,
    pending: i64,
    wait_round: bool,
    wait_final: bool,
    decode_runs: i64,
    decode_warm: bool,
}

#[derive(Clone, Debug, Default)]
struct QecJobParams {
    syndrome_bytes: i64,
    feedback_bytes: i64,
    decode_first_s: f64,
    decode_steady_s: f64,
    active_exec_total_s: f64,
}

impl QecJobParams {
    fn from_job(job: &NativeJobSpec, fallback: &NativeQECConfigFallback) -> Self {
        let i64_meta = |key: &str, default: i64| -> i64 {
            job.meta
                .get(key)
                .and_then(|v| v.as_i64())
                .unwrap_or(default)
                .max(0)
        };
        let f64_meta = |key: &str, default: f64| -> f64 {
            job.meta
                .get(key)
                .and_then(|v| v.as_f64())
                .unwrap_or(default)
                .max(0.0)
        };
        let decode_first_s = f64_meta("qec_decode_first_s", fallback.decode_s);
        Self {
            syndrome_bytes: i64_meta("qec_syndrome_bytes", fallback.syndrome_bytes),
            feedback_bytes: i64_meta("qec_feedback_bytes", fallback.feedback_bytes),
            decode_first_s,
            decode_steady_s: f64_meta("qec_decode_steady_s", decode_first_s),
            active_exec_total_s: f64_meta("qec_active_exec_total_s", 0.0),
        }
    }
}

#[derive(Copy, Clone, Debug, Default)]
struct NativeQECConfigFallback {
    syndrome_bytes: i64,
    feedback_bytes: i64,
    decode_s: f64,
}

#[derive(Copy, Clone, Debug, Default)]
struct QecDemand {
    ctrl: f64,
    decode: f64,
    syndrome_link: f64,
    feedback_link: f64,
}

impl QecDemand {
    const KEYS: [&'static str; 4] = ["ctrl", "decode", "syndrome_link", "feedback_link"];

    fn get(&self, key: &str) -> f64 {
        match key {
            "ctrl" => self.ctrl,
            "decode" => self.decode,
            "syndrome_link" => self.syndrome_link,
            "feedback_link" => self.feedback_link,
            _ => 0.0,
        }
    }

    fn add_assign_key(&mut self, key: &str, value: f64) {
        match key {
            "ctrl" => self.ctrl += value,
            "decode" => self.decode += value,
            "syndrome_link" => self.syndrome_link += value,
            "feedback_link" => self.feedback_link += value,
            _ => {}
        }
    }

    fn sub_assign_key_clamped(&mut self, key: &str, value: f64) {
        match key {
            "ctrl" => self.ctrl = (self.ctrl - value).max(0.0),
            "decode" => self.decode = (self.decode - value).max(0.0),
            "syndrome_link" => self.syndrome_link = (self.syndrome_link - value).max(0.0),
            "feedback_link" => self.feedback_link = (self.feedback_link - value).max(0.0),
            _ => {}
        }
    }
}

#[derive(Clone, Debug, Default)]
struct EdgeTimingCache {
    node_index: HashMap<String, usize>,
    links: Vec<Vec<Option<(f64, f64)>>>,
}

impl EdgeTimingCache {
    fn new(config: &NativeConfig) -> Self {
        let node_index: HashMap<String, usize> = config
            .graph
            .nodes
            .iter()
            .enumerate()
            .map(|(idx, node)| (node.id.clone(), idx))
            .collect();
        let mut links = vec![vec![None; node_index.len()]; node_index.len()];
        for edge in &config.graph.edges {
            if let (Some(src), Some(dst)) = (node_index.get(&edge.src), node_index.get(&edge.dst)) {
                links[*src][*dst] = Some((edge.latency_s.max(0.0), edge.bandwidth_bps.max(0.0)));
            }
        }
        Self { node_index, links }
    }

    fn edge_time_s(&self, src: &str, dst: &str, payload_bytes: i64) -> Option<f64> {
        let src_idx = *self.node_index.get(src)?;
        let dst_idx = *self.node_index.get(dst)?;
        let (latency_s, bandwidth_bps) =
            self.links.get(src_idx)?.get(dst_idx)?.as_ref().copied()?;
        let payload_s = if bandwidth_bps > 0.0 {
            (payload_bytes.max(0) as f64) / bandwidth_bps
        } else {
            0.0
        };
        Some(latency_s + payload_s)
    }
}

#[derive(Clone, Debug, Default)]
struct ResourceRegistry {
    names: Vec<String>,
    states: Vec<ResourceState>,
    by_name: HashMap<String, usize>,
}

impl ResourceRegistry {
    fn new(nodes: &[crate::model::types::NativeNodeSpec]) -> Self {
        let mut names = Vec::with_capacity(nodes.len());
        let mut states = Vec::with_capacity(nodes.len());
        let mut by_name = HashMap::with_capacity(nodes.len());
        for node in nodes {
            let idx = states.len();
            names.push(node.id.clone());
            by_name.insert(node.id.clone(), idx);
            states.push(ResourceState::new(node.clone()));
        }
        Self {
            names,
            states,
            by_name,
        }
    }

    fn get<S: AsRef<str>>(&self, name: S) -> Option<&ResourceState> {
        self.by_name
            .get(name.as_ref())
            .and_then(|idx| self.states.get(*idx))
    }

    fn get_idx(&self, idx: usize) -> Option<&ResourceState> {
        self.states.get(idx)
    }

    fn get_mut<S: AsRef<str>>(&mut self, name: S) -> Option<&mut ResourceState> {
        let idx = *self.by_name.get(name.as_ref())?;
        self.states.get_mut(idx)
    }

    fn get_mut_idx(&mut self, idx: usize) -> Option<&mut ResourceState> {
        self.states.get_mut(idx)
    }

    fn name(&self, idx: usize) -> Option<&str> {
        self.names.get(idx).map(|s| s.as_str())
    }

    fn contains_key<S: AsRef<str>>(&self, name: S) -> bool {
        self.by_name.contains_key(name.as_ref())
    }

    fn values(&self) -> impl Iterator<Item = &ResourceState> {
        self.states.iter()
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &ResourceState)> {
        self.names.iter().zip(self.states.iter())
    }
}

#[derive(Clone, Debug, Default)]
struct QecMetrics {
    count: [usize; 6],
    service_s: [f64; 6],
    wait_s: [f64; 6],
    used: bool,
}

impl QecMetrics {
    fn stage_name(idx: usize) -> &'static str {
        match idx {
            0 => "QEC_READOUT",
            1 => "QEC_SYNDROME_TX",
            2 => "QEC_DECODE",
            3 => "QEC_FEEDBACK_TX",
            4 => "QEC_CTRL_APPLY",
            5 => "DQC",
            _ => "",
        }
    }

    fn idx(kind: QecWorkKind) -> usize {
        match kind {
            QecWorkKind::Readout => 0,
            QecWorkKind::SyndromeTx => 1,
            QecWorkKind::Decode => 2,
            QecWorkKind::FeedbackTx => 3,
            QecWorkKind::CtrlApply => 4,
            QecWorkKind::DqcRound => 5,
        }
    }

    fn add(&mut self, kind: QecWorkKind, service_s: f64, wait_s: f64) {
        let idx = Self::idx(kind);
        self.count[idx] += 1;
        self.service_s[idx] += service_s.max(0.0);
        self.wait_s[idx] += wait_s.max(0.0);
        self.used = true;
    }
}

impl QecJobState {
    fn is_drained(&self) -> bool {
        self.total_rounds > 0
            && self.rounds_done >= self.total_rounds
            && self.pending == 0
            && !self.wait_round
            && !self.wait_final
    }
}

impl StageKind {
    fn from_id(id: i32) -> Self {
        match id {
            1 => Self::Pre,
            2 => Self::Mid,
            3 => Self::Transform,
            4 => Self::Post,
            5 => Self::SendQa,
            6 => Self::QaCtrlProgram,
            7 => Self::Qa,
            8 => Self::QaCtrlReadout,
            9 => Self::RecvQa,
            10 => Self::SendDqc,
            11 => Self::DqcCtrlStage,
            12 => Self::Dqc,
            13 => Self::DqcCtrlReadout,
            14 => Self::RecvDqc,
            15 => Self::QecReadout,
            16 => Self::QecSyndromeTx,
            17 => Self::QecDecode,
            18 => Self::QecFeedbackTx,
            19 => Self::QecCtrlApply,
            20 => Self::CompilationAnalyze,
            21 => Self::CompilationRoute,
            22 => Self::CompilationIrTx,
            23 => Self::CutSelect,
            24 => Self::CutMetadataTx,
            25 => Self::CutPrepare,
            26 => Self::CutResultTx,
            27 => Self::CutReconstruct,
            28 => Self::QemCalibrate,
            29 => Self::QemCalibTx,
            30 => Self::QemApply,
            _ => Self::Unknown,
        }
    }
}

impl BaseKind {
    fn from_id(id: i32) -> Self {
        match id {
            1 => Self::QaCtrl,
            2 => Self::DqcCtrl,
            3 => Self::Cpu,
            4 => Self::Gpu,
            5 => Self::Qa,
            6 => Self::Dqc,
            7 => Self::QecDedicated,
            _ => Self::Unknown,
        }
    }
}

impl Engine {
    fn advance_time(&mut self, to_s: f64) {
        let to_s = to_s.max(0.0);
        if to_s <= self.queue_area_last_t {
            self.now = to_s;
            return;
        }
        let dt = to_s - self.queue_area_last_t;
        for (name, res) in self.resources.iter() {
            *self.queue_area.entry(name.clone()).or_insert(0.0) += dt * (res.queue.len() as f64);
        }
        let mut active_bases: HashSet<String> = HashSet::new();
        for res in self.resources.values() {
            if res.devices_in_use > 0 {
                active_bases.insert(res.spec.base.clone());
            }
        }
        for base in active_bases {
            *self.busy_wall_by_base.entry(base).or_insert(0.0) += dt;
        }
        self.queue_area_last_t = to_s;
        self.now = to_s;
    }

    fn new(config: NativeConfig, jobs: Vec<NativeJobSpec>) -> Result<Self, SimError> {
        if !matches!(config.runtime.qec.full_stage_executor.trim().to_ascii_lowercase().as_str(), "" | "explicit" | "auto") {
            return Err(SimError::ConfigParse("Unsupported QEC executor".into()));
        }
        let resources = ResourceRegistry::new(&config.graph.nodes);
        let mut device_busy_s = HashMap::new();
        for node in &config.graph.nodes {
            device_busy_s.insert(node.id.clone(), 0.0);
        }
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
        let qec_fallback = NativeQECConfigFallback {
            syndrome_bytes: config.runtime.qec.syndrome_bytes,
            feedback_bytes: config.runtime.qec.feedback_bytes,
            decode_s: config.runtime.qec.decode_s,
        };
        let qec_job_params = jobs
            .iter()
            .map(|j| (j.job_id, QecJobParams::from_job(j, &qec_fallback)))
            .collect();
        let edge_cache = EdgeTimingCache::new(&config);
        let jobs_by_id = jobs.iter().map(|j| (j.job_id, j.clone())).collect();
        let resource_order = (0..config.graph.nodes.len()).collect();
        let next_synthetic_job_id = jobs.iter().map(|j| j.job_id).max().unwrap_or(0) + 1;
        let py_random_stream = config
            .metadata
            .get("py_random_stream")
            .and_then(|v| v.as_array())
            .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
            .unwrap_or_else(Vec::new);
        Ok(Self {
            dqc_reserved_qubits: init_dqc_reserved(&config.graph.nodes),
            dqc_cohort_start_s: init_dqc_cohort_start(&config.graph.nodes),
            config,
            original_job_count: jobs.len(),
            jobs,
            jobs_by_id,
            resources,
            resource_order,
            edge_cache,
            evq: EventQueue::new(),
            now: 0.0,
            seq: 0,
            queued_seq: 0,
            completed_jobs: HashSet::new(),
            logical_completed_jobs: HashSet::new(),
            job_start_s: HashMap::new(),
            job_end_s: HashMap::new(),
            job_dqc_release_pending: HashMap::new(),
            task_bound_device: HashMap::new(),
            job_binding: HashMap::new(),
            job_skip_dqc: HashMap::new(),
            compilation_chain_hit: HashMap::new(),
            stage_count: HashMap::new(),
            stage_service_time_s: HashMap::new(),
            stage_wait_time_s: HashMap::new(),
            batch_count: HashMap::new(),
            device_busy_s,
            resource_busy_until_s: HashMap::new(),
            busy_wall_by_base,
            queue_area: HashMap::new(),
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
            qec_metrics: QecMetrics::default(),
            qec_dense_resource_ids_used: false,
            qec_typed_profiles_used: false,
            qec_buffer_inflight_bytes: 0,
            qec_buffer_peak_bytes: 0,
            qec_typed_buffers_used: false,
            qec_typed_path_used: false,
            qec_typed_queue_events_used: false,
            py_random_stream,
            py_random_idx: 0,
        })
    }

    fn run(mut self) -> Result<NativeSummary, SimError> {
        for idx in 0..self.jobs.len() {
            let job_id = self.jobs[idx].job_id;
            let arrive_time_s = self.jobs[idx].arrive_time_s.max(0.0);
            self.schedule_event(
                arrive_time_s,
                EventKind::Arrival,
                job_id,
                Some(0),
                None,
                Vec::new(),
                String::new(),
            );
        }
        while !self.evq.is_empty() {
            let ev = self.evq.pop_next().expect("event queue checked non-empty");
            self.advance_time(ev.at_s);
            match ev.kind {
                EventKind::Arrival => {
                    self.job_start_s.entry(ev.job_id).or_insert(self.now);
                    self.enqueue_task(ev.job_id, ev.task_idx.unwrap_or(0))?;
                }
                EventKind::Done => {
                    let task_idx = ev.task_idx.ok_or(SimError::MissingTaskIndex)?;
                    self.handle_done(ev.job_id, task_idx)?;
                }
                EventKind::BatchDone => {
                    self.handle_batch_done(&ev.batch_entries, &ev.resource_name)?;
                }
                EventKind::QecDone => {
                    let qec_work = ev.qec_work.expect("QEC done event must carry typed work");
                    self.handle_qec_work_done(ev.job_id, qec_work)?;
                }
            }
            self.dispatch_all()?;
        }
        self.flush_qec_metrics();

        let total_time_s = self
            .job_end_s
            .values()
            .copied()
            .fold(0.0_f64, f64::max)
            .max(0.0);
        let jobs_completed = self.logical_completed_jobs.len();
        let throughput = if total_time_s > 0.0 {
            jobs_completed as f64 / total_time_s
        } else {
            0.0
        };
        let mut makespans: Vec<f64> = self
            .job_end_s
            .iter()
            .filter_map(|(jid, end_s)| {
                self.job_start_s
                    .get(jid)
                    .map(|start_s| (end_s - start_s).max(0.0))
            })
            .collect();
        makespans.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        let q = |p: f64| -> f64 {
            if makespans.is_empty() {
                0.0
            } else {
                let idx = ((p.clamp(0.0, 1.0)) * ((makespans.len() - 1) as f64)).floor() as usize;
                makespans[idx]
            }
        };
        let makespan_mean_s = if makespans.is_empty() {
            0.0
        } else {
            makespans.iter().sum::<f64>() / (makespans.len() as f64)
        };
        let mut capacity_by_base: HashMap<String, f64> = HashMap::new();
        let mut util_num_by_base: HashMap<String, f64> = HashMap::new();
        let mut avg_q_by_base: HashMap<String, f64> = HashMap::new();
        for node in &self.config.graph.nodes {
            let base = node.base.clone();
            let cap = if base == "CPU" || base == "GPU" {
                node.memory_gb.max(0.0)
            } else if base == "QA" || base == "DQC" {
                (node.qubits.max(0)) as f64
            } else {
                (node.num_devices.max(1)) as f64
            };
            *capacity_by_base.entry(base.clone()).or_insert(0.0) += cap;
            *util_num_by_base.entry(base.clone()).or_insert(0.0) +=
                self.device_busy_s.get(&node.id).copied().unwrap_or(0.0);
            *avg_q_by_base.entry(base).or_insert(0.0) +=
                self.queue_area.get(&node.id).copied().unwrap_or(0.0);
        }
        let mut busy_by_base: HashMap<String, f64> = HashMap::new();
        let mut util_cap_by_base: HashMap<String, f64> = HashMap::new();
        for (base, busy) in util_num_by_base {
            let cap = capacity_by_base.get(&base).copied().unwrap_or(0.0);
            let util = if total_time_s > 0.0 && cap > 0.0 {
                busy / (total_time_s * cap)
            } else {
                0.0
            };
            busy_by_base.insert(base.clone(), busy);
            util_cap_by_base.insert(base, util);
        }
        let mut util_by_base: HashMap<String, f64> = HashMap::new();
        if total_time_s > 0.0 {
            for (base, busy_wall) in &self.busy_wall_by_base {
                util_by_base.insert(base.clone(), busy_wall / total_time_s);
            }
        }
        if total_time_s > 0.0 {
            let mut group_counts: HashMap<String, usize> = HashMap::new();
            for node in &self.config.graph.nodes {
                *group_counts.entry(node.base.clone()).or_insert(0) += 1;
            }
            for (base, v) in avg_q_by_base.iter_mut() {
                *v /= total_time_s;
                let denom = group_counts.get(base).copied().unwrap_or(1).max(1) as f64;
                *v /= denom;
            }
        } else {
            avg_q_by_base.clear();
        }
        let mut subroutine_service_time_s: HashMap<String, f64> = HashMap::new();
        let mut subroutine_wait_time_s: HashMap<String, f64> = HashMap::new();
        for (stage, t) in &self.stage_service_time_s {
            if let Some(name) = Self::stage_subroutine(stage) {
                *subroutine_service_time_s
                    .entry(name.to_string())
                    .or_insert(0.0) += *t;
            }
        }
        for (stage, t) in &self.stage_wait_time_s {
            if let Some(name) = Self::stage_subroutine(stage) {
                *subroutine_wait_time_s
                    .entry(name.to_string())
                    .or_insert(0.0) += *t;
            }
        }
        let orch_stages = [
            "SEND_QA",
            "RECV_QA",
            "SEND_DQC",
            "RECV_DQC",
            "QA_CTRL_PROGRAM",
            "QA_CTRL_READOUT",
            "DQC_CTRL_STAGE",
            "DQC_CTRL_READOUT",
            "QA_BATCH",
            "DQC_BATCH",
            "QEC_READOUT",
            "QEC_SYNDROME_TX",
            "QEC_FEEDBACK_TX",
            "QEC_CTRL_APPLY",
            "COMPILATION_ANALYZE",
            "COMPILATION_ROUTE",
            "COMPILATION_IR_TX",
            "CUT_SELECT",
            "CUT_METADATA_TX",
            "CUT_PREPARE",
            "CUT_RESULT_TX",
            "CUT_RECONSTRUCT",
            "QEM_CALIBRATE",
            "QEM_CALIB_TX",
            "QEM_APPLY",
        ];
        let orchestration_service_time_s: f64 = orch_stages
            .iter()
            .map(|st| self.stage_service_time_s.get(*st).copied().unwrap_or(0.0))
            .sum();
        let orchestration_wait_time_s: f64 = orch_stages
            .iter()
            .map(|st| self.stage_wait_time_s.get(*st).copied().unwrap_or(0.0))
            .sum();
        let orchestration_time_s = orchestration_service_time_s + orchestration_wait_time_s;
        if self.qec_is_fluid() {
            let fluid_service = self.qec_fluid_service_equiv_s.values().sum::<f64>();
            *subroutine_service_time_s
                .entry("qec".to_string())
                .or_insert(0.0) += fluid_service;
            *subroutine_wait_time_s
                .entry("qec".to_string())
                .or_insert(0.0) += self.qec_fluid_stall_overhead_s;
        }
        let qec_stage_service_names = [
            "QEC_READOUT",
            "QEC_SYNDROME_TX",
            "QEC_DECODE",
            "QEC_FEEDBACK_TX",
            "QEC_CTRL_APPLY",
        ];
        let qec_stage_bottleneck_service = qec_stage_service_names
            .iter()
            .filter_map(|st| self.stage_service_time_s.get(*st).map(|v| (*st, *v)))
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(Ordering::Equal))
            .map(|(st, _)| st.to_string())
            .unwrap_or_default();
        let qec_stage_bottleneck_wait = qec_stage_service_names
            .iter()
            .filter_map(|st| self.stage_wait_time_s.get(*st).map(|v| (*st, *v)))
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(Ordering::Equal))
            .map(|(st, _)| st.to_string())
            .unwrap_or_default();
        let mut notes = vec![
            "phase_8_native_skeleton".to_string(),
            "event_driven_pre_normalized_tasks".to_string(),
            "route_aware_transfers".to_string(),
            "controller_batch_events".to_string(),
            format!("dqc_mode={}", self.dqc_mode()?),
            format!("policy={}", self.config.policy.name),
            format!(
                "compilation={}",
                if self.config.runtime.compilation.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "qem={}",
                if self.config.runtime.qem.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "cutting={}",
                if self.config.runtime.cutting.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "qec={}",
                if self.config.runtime.qec.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "arrival={}",
                if self.config.runtime.arrival.mode.is_empty() {
                    "static".to_string()
                } else {
                    self.config.runtime.arrival.mode.clone()
                }
            ),
            format!(
                "quality={}",
                if self.config.runtime.quality.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "planning={}",
                if self.config.runtime.planning.enabled {
                    1
                } else {
                    0
                }
            ),
        ];
        if self.qec_typed_path_used {
            notes.push("typed_full_stage_qec".to_string());
        }
        if self.qec_dense_resource_ids_used {
            notes.push("dense_qec_resource_ids".to_string());
        }
        if self.qec_typed_profiles_used {
            notes.push("typed_qec_profiles".to_string());
        }
        if self.qec_typed_queue_events_used {
            notes.push("typed_qec_queue_events".to_string());
        }
        if self.qec_metrics.used {
            notes.push("typed_qec_metrics".to_string());
        }
        if self.qec_typed_buffers_used || self.qec_buffer_peak_bytes > 0 {
            notes.push("typed_qec_buffers".to_string());
        }

        Ok(NativeSummary {
            engine: "rust_skeleton".to_string(),
            schema_version: self.config.schema_version,
            jobs_submitted: self.original_job_count,
            jobs_completed,
            total_time_s,
            throughput_jobs_per_s: throughput,
            policy: self.config.policy.name.clone(),
            makespan_mean_s,
            makespan_p50_s: q(0.50),
            makespan_p95_s: q(0.95),
            makespan_p99_s: q(0.99),
            notes,
            stage_count: self.stage_count,
            stage_service_time_s: self.stage_service_time_s,
            stage_wait_time_s: self.stage_wait_time_s,
            batch_count: self.batch_count,
            device_busy_s: self.device_busy_s,
            busy_by_base,
            util_by_base,
            util_cap_by_base,
            avg_q_by_base,
            subroutine_service_time_s,
            subroutine_wait_time_s,
            orchestration_time_s,
            qec_stage_bottleneck_service,
            qec_stage_bottleneck_wait,
            qec_fluid_stall_overhead_s: self.qec_fluid_stall_overhead_s,
            qec_fluid_rounds_total: self.qec_fluid_rounds_total,
            qec_fluid_service_equiv_s: self.qec_fluid_service_equiv_s,
            qec_fluid_rho: self.qec_fluid_rho,
            qec_fluid_rho_peak: self.qec_fluid_rho_peak,
            qec_fluid_active_dqc_peak: self.qec_fluid_active_dqc_peak,
            subroutine_memory_peak_gb: self.subroutine_memory_peak_gb,
            subroutine_buffer_peak_bytes: self.subroutine_buffer_peak_bytes,
        })
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn next_queue_seq(&mut self) -> u64 {
        self.queued_seq += 1;
        self.queued_seq
    }

    fn record_resource_busy_until(&mut self, resource_name: &str, done_s: f64) {
        let entry = self
            .resource_busy_until_s
            .entry(resource_name.to_string())
            .or_insert(self.now);
        *entry = (*entry).max(done_s.max(self.now));
    }

    fn schedule_event(
        &mut self,
        at_s: f64,
        kind: EventKind,
        job_id: i64,
        task_idx: Option<usize>,
        qec_work: Option<QecWork>,
        batch_entries: Vec<(i64, usize)>,
        resource_name: String,
    ) {
        let seq = self.next_seq();
        self.evq.push(Event {
            at_s,
            seq,
            kind,
            job_id,
            task_idx,
            qec_work,
            batch_entries,
            resource_name,
        });
    }

    fn next_py_random(&mut self) -> f64 {
        if self.py_random_idx < self.py_random_stream.len() {
            let out = self.py_random_stream[self.py_random_idx];
            self.py_random_idx += 1;
            out
        } else {
            0.5
        }
    }

    fn quality_should_skip_dqc(&mut self, job_id: i64) -> bool {
        if !self.config.runtime.quality.enabled {
            return false;
        }
        let Some(job) = self.jobs_by_id.get(&job_id) else {
            return false;
        };
        let p1 = job
            .meta
            .get("qa_success_p")
            .and_then(|v| v.as_f64())
            .unwrap_or(self.config.runtime.quality.p1)
            .clamp(1e-6, 0.5);
        let reads = job
            .meta
            .get("qa_shots")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            .max(0) as i32;
        if reads <= 0 {
            return false;
        }
        let p_success = 1.0 - (1.0 - p1).powi(reads);
        if self
            .config
            .runtime
            .quality
            .mode
            .trim()
            .eq_ignore_ascii_case("sample")
        {
            self.next_py_random() < p_success
        } else {
            p_success >= self.config.runtime.quality.threshold
        }
    }

    fn compilation_cache_hit_for_task(&mut self, job_id: i64, task: &NativeStageTask) -> bool {
        let chain_key = task
            .meta
            .get("compilation_chain_key")
            .and_then(|v| v.as_i64())
            .unwrap_or(-1);
        let key = (job_id, chain_key);
        if let Some(existing) = self.compilation_chain_hit.get(&key) {
            return *existing;
        }
        let hit = self.config.runtime.compilation.cache_enabled
            && (self.next_py_random() < self.config.runtime.compilation.cache_hit_rate);
        self.compilation_chain_hit.insert(key, hit);
        hit
    }

    fn is_dynamic_task_idx(task_idx: usize) -> bool {
        task_idx >= DYNAMIC_TASK_BASE
    }

    fn task(&self, job_id: i64, task_idx: usize) -> &NativeStageTask {
        if Self::is_dynamic_task_idx(task_idx) {
            self.dynamic_tasks
                .get(&(job_id, task_idx))
                .expect("dynamic task must exist")
        } else {
            &self.jobs_by_id[&job_id].tasks[task_idx]
        }
    }

    fn next_task_index(&self, job_id: i64, task_idx: usize) -> Option<usize> {
        if Self::is_dynamic_task_idx(task_idx) {
            self.dynamic_next
                .get(&(job_id, task_idx))
                .copied()
                .flatten()
        } else {
            self.jobs_by_id.get(&job_id).and_then(|j| {
                let next_idx = task_idx + 1;
                (next_idx < j.tasks.len()).then_some(next_idx)
            })
        }
    }

    fn next_non_transport_task_index(&self, job_id: i64, task_idx: usize) -> Option<usize> {
        let mut cur = self.next_task_index(job_id, task_idx);
        while let Some(idx) = cur {
            let stage = self.task(job_id, idx).stage.as_str();
            if !Self::is_transport_stage(stage) {
                return Some(idx);
            }
            cur = self.next_task_index(job_id, idx);
        }
        None
    }

    fn predicted_followup_stage_name<'a>(
        &'a self,
        job_id: i64,
        task_idx: usize,
        task: &'a NativeStageTask,
    ) -> Option<&'a str> {
        if task.stage.starts_with("QEC_") {
            if task.stage == "QEC_CTRL_APPLY" {
                let (pending, wait_round, wait_final) =
                    if let Some(state) = self.qec_states.get(&job_id) {
                        (state.pending, state.wait_round, state.wait_final)
                    } else {
                        if let Some(job) = self.jobs_by_id.get(&job_id) {
                            (
                                job.meta
                                    .get("qec_pending")
                                    .and_then(|v| v.as_i64())
                                    .unwrap_or(0),
                                job.meta
                                    .get("qec_wait_round")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(false),
                                job.meta
                                    .get("qec_wait_final")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(false),
                            )
                        } else {
                            (0, false, false)
                        }
                    };
                if wait_round {
                    if self
                        .config
                        .runtime
                        .qec
                        .mode
                        .trim()
                        .eq_ignore_ascii_case("blocking")
                    {
                        if pending <= 1 {
                            return Some("DQC");
                        }
                    } else if pending <= (self.config.runtime.qec.backlog_limit + 1) {
                        return Some("DQC");
                    }
                }
                if wait_final && pending <= 1 {
                    return self
                        .next_non_transport_task_index(job_id, task_idx)
                        .map(|idx| self.task(job_id, idx).stage.as_str());
                }
                return Some("QEC_READOUT");
            }
            return self
                .next_non_transport_task_index(job_id, task_idx)
                .map(|idx| self.task(job_id, idx).stage.as_str())
                .or_else(|| {
                    let (rounds_done, total_rounds) =
                        if let Some(state) = self.qec_states.get(&job_id) {
                            (state.rounds_done, state.total_rounds)
                        } else {
                            if let Some(job) = self.jobs_by_id.get(&job_id) {
                                (
                                    job.meta
                                        .get("qec_rounds_done")
                                        .and_then(|v| v.as_i64())
                                        .unwrap_or(0),
                                    job.meta
                                        .get("qec_total_rounds")
                                        .and_then(|v| v.as_i64())
                                        .unwrap_or(0),
                                )
                            } else {
                                (0, 0)
                            }
                        };
                    if rounds_done < total_rounds {
                        Some("DQC")
                    } else {
                        None
                    }
                });
        }

        match task.stage.as_str() {
            "COMPILATION_ANALYZE" => Some("COMPILATION_ROUTE"),
            "COMPILATION_ROUTE" | "COMPILATION_IR_TX" => Some("DQC_CTRL_STAGE"),
            "CUT_SELECT" | "CUT_METADATA_TX" => Some("CUT_PREPARE"),
            "CUT_PREPARE" => Some("DQC_CTRL_STAGE"),
            "QEM_CALIBRATE" | "QEM_CALIB_TX" => Some("DQC_CTRL_STAGE"),
            "QEM_APPLY" => {
                if self.config.runtime.cutting.enabled {
                    Some("CUT_RECONSTRUCT")
                } else {
                    self.next_non_transport_task_index(job_id, task_idx)
                        .map(|idx| self.task(job_id, idx).stage.as_str())
                }
            }
            "CUT_RESULT_TX" => Some("CUT_RECONSTRUCT"),
            "CUT_RECONSTRUCT" => self
                .next_non_transport_task_index(job_id, task_idx)
                .map(|idx| self.task(job_id, idx).stage.as_str()),
            _ => self
                .next_non_transport_task_index(job_id, task_idx)
                .map(|idx| self.task(job_id, idx).stage.as_str()),
        }
    }

    fn next_stage_name(&self, job_id: i64, task_idx: usize) -> Option<&str> {
        let task = self.task(job_id, task_idx);
        self.predicted_followup_stage_name(job_id, task_idx, task)
    }

    fn dqc_mode(&self) -> Result<String, SimError> {
        let raw = self.config.sim.dqc_allocation_mode.trim().to_lowercase();
        let mode = match raw.as_str() {
            "exclusive" | "monolithic" | "monolithic_exclusive" => "monolithic_exclusive",
            "cohort" | "gang" | "batch_cohort" | "monolithic_cohort" => "monolithic_cohort",
            "multiprogrammed" | "multiprogramming" | "monolithic_multiprogramming" => {
                "monolithic_multiprogramming"
            }
            "partitioned" | "partitioned_exclusive" => "partitioned_exclusive",
            _ => {
                return Err(SimError::UnsupportedDqcMode(
                    self.config.sim.dqc_allocation_mode.clone(),
                ))
            }
        };
        Ok(mode.to_string())
    }

    fn enqueue_task(&mut self, job_id: i64, task_idx: usize) -> Result<(), SimError> {
        if self.spawn_cutting_child_jobs(job_id, task_idx)? {
            return Ok(());
        }
        if let Some(first_dyn_idx) = self.insert_fragmented_cutting_chain(job_id, task_idx)? {
            return self.enqueue_task(job_id, first_dyn_idx);
        }
        let task = self.task(job_id, task_idx).clone();
        let task_device = self.choose_runtime_device(job_id, task_idx);
        self.task_bound_device
            .insert((job_id, task_idx), task_device.clone());
        let queue_seq = self.next_queue_seq();
        let res = self
            .resources
            .get_mut(&task_device)
            .ok_or_else(|| SimError::UnknownDevice {
                device: task_device.clone(),
                job_id,
            })?;
        let queued = QueuedTask {
            job_id,
            task_idx: Some(task_idx),
            qec_work: None,
            device: task_device,
            enqueued_at: self.now,
            seq: queue_seq,
            batch_stage: None,
            batch_duration_s: 0.0,
            batch_entries: Vec::new(),
        };
        res.queue.push(queued);
        let alpha = self
            .config
            .policy
            .params
            .get("ewma_alpha")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.2);
        match Self::task_stage_kind(&task) {
            StageKind::QaCtrlProgram => {
                if let Some(last_t) = self.qa_last_enqueue_t {
                    let dt = (self.now - last_t).max(1e-9);
                    let inst = 1.0 / dt;
                    self.qa_lambda = (1.0 - alpha) * self.qa_lambda + alpha * inst;
                }
                self.qa_last_enqueue_t = Some(self.now);
            }
            StageKind::DqcCtrlStage => {
                if let Some(last_t) = self.dqc_last_enqueue_t {
                    let dt = (self.now - last_t).max(1e-9);
                    let inst = 1.0 / dt;
                    self.dqc_lambda = (1.0 - alpha) * self.dqc_lambda + alpha * inst;
                }
                self.dqc_last_enqueue_t = Some(self.now);
            }
            _ => {}
        }
        Ok(())
    }

    fn task_base(&self, task: &NativeStageTask) -> String {
        if let Some(bind_base) = task.meta.get("bind_base").and_then(|v| v.as_str()) {
            if !bind_base.is_empty() {
                return bind_base.to_string();
            }
        }
        self.resources
            .get(&task.device)
            .map(|r| r.spec.base.clone())
            .unwrap_or_else(|| task.device.clone())
    }

    fn base_load_for_resource(&self, res: &ResourceState, base: &str) -> f64 {
        if base == "QA" || base == "DQC" {
            res.qubits_in_use as f64
        } else {
            res.devices_in_use as f64
        }
    }

    fn group_names(&self, base: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .config
            .graph
            .nodes
            .iter()
            .filter(|n| n.base == base)
            .map(|n| n.id.clone())
            .collect();
        out.sort();
        out
    }

    fn is_sticky_base(base: &str) -> bool {
        matches!(
            base,
            "QA" | "DQC" | "QA_CTRL" | "DQC_CTRL" | "QEC_DEDICATED"
        )
    }

    fn choose_binding_for_base(&mut self, job_id: i64, base: &str) -> String {
        let choices = self.group_names(base);
        if choices.is_empty() {
            return base.to_string();
        }
        if choices.len() == 1 {
            return choices[0].clone();
        }
        let key = (job_id, base.to_string());
        if Self::is_sticky_base(base) {
            if let Some(existing) = self.job_binding.get(&key) {
                if self.resources.contains_key(existing) {
                    return existing.clone();
                }
            }
        }
        let chosen = choices
            .into_iter()
            .min_by(|a, b| {
                let res_a = self.resources.get(a).expect("resource exists");
                let res_b = self.resources.get(b).expect("resource exists");
                let score_a = (
                    self.base_load_for_resource(res_a, base),
                    res_a.queue.len(),
                    a.clone(),
                );
                let score_b = (
                    self.base_load_for_resource(res_b, base),
                    res_b.queue.len(),
                    b.clone(),
                );
                score_a
                    .0
                    .partial_cmp(&score_b.0)
                    .unwrap_or(Ordering::Equal)
                    .then(score_a.1.cmp(&score_b.1))
                    .then(score_a.2.cmp(&score_b.2))
            })
            .unwrap_or_else(|| base.to_string());
        if Self::is_sticky_base(base) {
            self.job_binding.insert(key, chosen.clone());
        }
        chosen
    }

    fn choose_runtime_device(&mut self, job_id: i64, task_idx: usize) -> String {
        let task = self.task(job_id, task_idx).clone();
        let base = self.task_base(&task);
        let choices = self.group_names(&base);
        if choices.len() <= 1 {
            return choices.into_iter().next().unwrap_or(task.device);
        }
        self.choose_binding_for_base(job_id, &base)
    }

    fn task_stage_kind(task: &NativeStageTask) -> StageKind {
        StageKind::from_id(task.stage_id)
    }

    fn device_base_id_for(&self, device: &str) -> i32 {
        match self.resources.get(device).map(|r| r.spec.base.as_str()) {
            Some("QA_CTRL") => 1,
            Some("DQC_CTRL") => 2,
            Some("CPU") => 3,
            Some("GPU") => 4,
            Some("QA") => 5,
            Some("DQC") => 6,
            Some("QEC_DEDICATED") => 7,
            _ => 0,
        }
    }

    fn task_base_kind(&self, task: &NativeStageTask) -> BaseKind {
        let direct = BaseKind::from_id(task.device_base_id);
        if direct != BaseKind::Unknown {
            return direct;
        }
        match self.task_base(task).as_str() {
            "QA_CTRL" => BaseKind::QaCtrl,
            "DQC_CTRL" => BaseKind::DqcCtrl,
            "CPU" => BaseKind::Cpu,
            "GPU" => BaseKind::Gpu,
            "QA" => BaseKind::Qa,
            "DQC" => BaseKind::Dqc,
            "QEC_DEDICATED" => BaseKind::QecDedicated,
            _ => BaseKind::Unknown,
        }
    }

    fn capacity_units_for_task(&self, task: &NativeStageTask) -> f64 {
        match self.task_base(task).as_str() {
            "CPU" | "GPU" => task.mem_gb.max(0.0),
            "QA" | "DQC" => task.qubits.max(0) as f64,
            _ => 1.0,
        }
    }

    fn base_workload(&self, node: &str) -> f64 {
        let names: Vec<String> = if self.resources.contains_key(node) {
            vec![node.to_string()]
        } else {
            self.resource_names_for_base(node)
        };
        let mut total = 0.0;
        for name in names {
            let Some(res) = self.resources.get(&name) else {
                continue;
            };
            let wq: f64 = res
                .queue
                .iter()
                .map(|queued| {
                    if let Some(batch_stage) = queued.batch_stage.as_deref() {
                        if batch_stage == "QA_BATCH" || batch_stage == "DQC_BATCH" {
                            queued.batch_duration_s.max(0.0)
                        } else {
                            0.0
                        }
                    } else if let Some(task_idx) = queued.task_idx {
                        self.task(queued.job_id, task_idx).duration_s.max(0.0)
                    } else if let Some(work) = queued.qec_work.as_ref() {
                        work.duration_s.max(0.0)
                    } else {
                        0.0
                    }
                })
                .sum();
            if res.devices_in_use <= 0 {
                total += wq;
                continue;
            }
            let avg = if res.queue.is_empty() {
                0.0
            } else {
                wq / (res.queue.len() as f64)
            };
            total += wq + (res.devices_in_use as f64) * avg;
        }
        total
    }

    fn queue_plus_running_base(&self, base: &str) -> usize {
        self.resources
            .values()
            .filter(|r| r.spec.base == base)
            .map(|r| r.queue.len() + r.devices_in_use)
            .sum()
    }

    fn oldest_wait_for_resource(&self, res: &ResourceState) -> f64 {
        res.queue
            .iter()
            .map(|q| (self.now - q.enqueued_at).max(0.0))
            .fold(0.0, f64::max)
    }

    fn next_stage_base(&self, job_id: i64, task_idx: usize) -> Option<String> {
        let next_stage = self.next_stage_name(job_id, task_idx)?;
        Some(self.stage_base_for_name(next_stage))
    }

    fn meta_str(task: &NativeStageTask, key: &str) -> Option<String> {
        task.meta
            .get(key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    }

    fn task_waits_satisfied(&self, task: &NativeStageTask) -> bool {
        let Some(val) = task.meta.get("wait_for_job_ids") else {
            return true;
        };
        let Some(arr) = val.as_array() else {
            return true;
        };
        arr.iter().all(|v| {
            v.as_i64()
                .map(|jid| self.completed_jobs.contains(&jid))
                .unwrap_or(true)
        })
    }

    fn stage_base_for_name(&self, stage: &str) -> String {
        match stage {
            "COMPILATION_ANALYZE" | "COMPILATION_ROUTE" => self
                .find_device(&self.config.runtime.compilation.compile_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.compilation.compile_device.clone()),
            "CUT_SELECT" => self
                .find_device(&self.config.runtime.cutting.optimizer_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.cutting.optimizer_device.clone()),
            "CUT_PREPARE" | "QEC_CTRL_APPLY" => "DQC_CTRL".to_string(),
            "CUT_RECONSTRUCT" => self
                .find_device(&self.config.runtime.cutting.reconstruction_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.cutting.reconstruction_device.clone()),
            "QEM_CALIBRATE" => self
                .find_device(&self.config.runtime.qem.calibration_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.qem.calibration_device.clone()),
            "QEM_APPLY" => self
                .find_device(&self.config.runtime.qem.apply_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.qem.apply_device.clone()),
            "QEC_DECODE" => {
                if self
                    .config
                    .runtime
                    .qec
                    .compute_mode
                    .trim()
                    .eq_ignore_ascii_case("dedicated")
                {
                    "QEC_DEDICATED".to_string()
                } else {
                    self.find_device(&self.config.runtime.qec.decode_device)
                        .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                        .unwrap_or_else(|| self.config.runtime.qec.decode_device.clone())
                }
            }
            _ => {
                if let Some(dev) = self.find_device(stage) {
                    self.resources
                        .get(&dev)
                        .map(|r| r.spec.base.clone())
                        .unwrap_or_else(|| stage.to_string())
                } else {
                    stage.to_string()
                }
            }
        }
    }

    fn edge_time_s(&self, src: &str, dst: &str, payload_bytes: i64) -> Option<f64> {
        if let Some(t) = self.edge_cache.edge_time_s(src, dst, payload_bytes) {
            return Some(t);
        }
        for edge in &self.config.graph.edges {
            if edge.src == src && edge.dst == dst {
                let transfer = if edge.bandwidth_bps > 0.0 {
                    (payload_bytes.max(0) as f64) / edge.bandwidth_bps
                } else {
                    0.0
                };
                return Some(edge.latency_s + transfer);
            }
        }
        None
    }

    fn route_time_s(&self, src: &str, dst: &str, payload_bytes: i64, fallback: f64) -> f64 {
        if let Some(t) = self.edge_time_s(src, dst, payload_bytes) {
            return t.max(0.0);
        }
        let mut dist: HashMap<String, f64> = self
            .config
            .graph
            .nodes
            .iter()
            .map(|n| (n.id.clone(), f64::INFINITY))
            .collect();
        dist.insert(src.to_string(), 0.0);
        let mut visited: HashSet<String> = HashSet::new();
        loop {
            let mut cur: Option<String> = None;
            let mut cur_dist = f64::INFINITY;
            for (name, d) in &dist {
                if visited.contains(name) {
                    continue;
                }
                if *d < cur_dist {
                    cur = Some(name.clone());
                    cur_dist = *d;
                }
            }
            let Some(cur_node) = cur else { break };
            if cur_node == dst {
                break;
            }
            visited.insert(cur_node.clone());
            for edge in &self.config.graph.edges {
                if edge.src != cur_node {
                    continue;
                }
                let weight = self
                    .edge_time_s(&edge.src, &edge.dst, payload_bytes)
                    .unwrap_or(edge.latency_s.max(0.0));
                let cand = cur_dist + weight;
                let prev = *dist.get(&edge.dst).unwrap_or(&f64::INFINITY);
                if cand < prev {
                    dist.insert(edge.dst.clone(), cand);
                }
            }
        }
        dist.get(dst)
            .copied()
            .filter(|v| v.is_finite())
            .unwrap_or(fallback.max(0.0))
            .max(0.0)
    }

    fn policy_params_usize(&self, key: &str, default: usize) -> usize {
        self.config
            .policy
            .params
            .get(key)
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(default)
            .max(1)
    }

    fn policy_param_f64(&self, key: &str, default: f64) -> f64 {
        self.config
            .policy
            .params
            .get(key)
            .and_then(|v| v.as_f64())
            .unwrap_or(default)
    }

    fn uses_controller_batching(&self) -> bool {
        matches!(
            self.controller_batch_policy_name().as_str(),
            "timeout_batch" | "hoba" | "gmp" | "abo"
        )
    }

    fn resource_names_for_base(&self, base: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .config
            .graph
            .nodes
            .iter()
            .filter(|n| n.base == base)
            .map(|n| n.id.clone())
            .collect();
        names.sort();
        names
    }

    fn metadata_f64(&self, key: &str, default: f64) -> f64 {
        self.config
            .metadata
            .get(key)
            .and_then(|v| v.as_f64())
            .unwrap_or(default)
    }

    fn find_device(&self, exact_or_base: &str) -> Option<String> {
        if exact_or_base.is_empty() {
            return None;
        }
        if self.resources.contains_key(exact_or_base) {
            return Some(exact_or_base.to_string());
        }
        self.config
            .graph
            .nodes
            .iter()
            .find(|n| n.base.eq_ignore_ascii_case(exact_or_base))
            .map(|n| n.id.clone())
    }

    fn first_device_by_base(&self, base: &str) -> Option<String> {
        self.config
            .graph
            .nodes
            .iter()
            .find(|n| n.base.eq_ignore_ascii_case(base))
            .map(|n| n.id.clone())
    }

    fn is_bindable_base_name(name: &str) -> bool {
        matches!(
            name,
            "QA_CTRL" | "DQC_CTRL" | "CPU" | "GPU" | "QA" | "DQC" | "QEC_DEDICATED"
        )
    }

    fn resolve_route_endpoint(
        &mut self,
        job_id: i64,
        endpoint: &str,
        current_base: &str,
        current_device: &str,
    ) -> String {
        if endpoint.is_empty() {
            return endpoint.to_string();
        }
        if Self::is_bindable_base_name(endpoint) {
            if endpoint == current_base {
                return current_device.to_string();
            }
            return self.choose_binding_for_base(job_id, endpoint);
        }
        endpoint.to_string()
    }

    fn tx_duration_for_binding(
        &mut self,
        job_id: i64,
        task: &NativeStageTask,
        current_device: &str,
    ) -> f64 {
        let Some(src_raw) = Self::meta_str(task, "route_src") else {
            return task.duration_s.max(0.0);
        };
        let Some(dst_raw) = Self::meta_str(task, "route_dst") else {
            return task.duration_s.max(0.0);
        };
        let current_base = self.task_base(task);
        let src = self.resolve_route_endpoint(job_id, &src_raw, &current_base, current_device);
        let dst = self.resolve_route_endpoint(job_id, &dst_raw, &current_base, current_device);
        self.route_time_s(&src, &dst, task.payload_bytes, task.duration_s)
    }

    fn stage_subroutine(stage: &str) -> Option<&'static str> {
        if stage.starts_with("COMPILATION_") {
            Some("compilation")
        } else if stage.starts_with("QEM_") {
            Some("qem")
        } else if stage.starts_with("CUT_") {
            Some("cutting")
        } else if stage.starts_with("QEC_") {
            Some("qec")
        } else {
            None
        }
    }

    fn is_tx_stage(stage: &str) -> bool {
        stage.ends_with("_TX")
    }

    fn is_transport_stage(stage: &str) -> bool {
        stage.ends_with("_TX") || stage.starts_with("SEND_") || stage.starts_with("RECV_")
    }

    fn is_qec_drain_stage(stage: &str) -> bool {
        matches!(
            stage,
            "QEC_SYNDROME_TX" | "QEC_DECODE" | "QEC_FEEDBACK_TX" | "QEC_CTRL_APPLY"
        )
    }

    fn subroutine_refresh_memory_peak(&mut self, name: &str) {
        let cur_compute = *self
            .subroutine_compute_memory_inflight_gb
            .get(name)
            .unwrap_or(&0.0);
        let cur_buf = *self
            .subroutine_buffer_inflight_bytes
            .get(name)
            .unwrap_or(&0) as f64
            / 1e9;
        let cur = cur_compute + cur_buf;
        let peak = self
            .subroutine_memory_peak_gb
            .entry(name.to_string())
            .or_insert(0.0);
        *peak = peak.max(cur);
    }

    fn subroutine_add_compute_mem_gb(&mut self, name: &str, mem_gb: f64) {
        if mem_gb <= 0.0 {
            return;
        }
        let cur = self
            .subroutine_compute_memory_inflight_gb
            .entry(name.to_string())
            .or_insert(0.0);
        *cur += mem_gb;
        self.subroutine_refresh_memory_peak(name);
    }

    fn subroutine_remove_compute_mem_gb(&mut self, name: &str, mem_gb: f64) {
        if mem_gb <= 0.0 {
            return;
        }
        let cur = self
            .subroutine_compute_memory_inflight_gb
            .entry(name.to_string())
            .or_insert(0.0);
        *cur = (*cur - mem_gb).max(0.0);
        self.subroutine_refresh_memory_peak(name);
    }

    fn subroutine_add_buffer_bytes(&mut self, name: &str, bytes_payload: i64) {
        if bytes_payload <= 0 {
            return;
        }
        let cur = self
            .subroutine_buffer_inflight_bytes
            .entry(name.to_string())
            .or_insert(0);
        *cur += bytes_payload;
        let peak = self
            .subroutine_buffer_peak_bytes
            .entry(name.to_string())
            .or_insert(0);
        *peak = (*peak).max(*cur);
        self.subroutine_refresh_memory_peak(name);
    }

    fn subroutine_remove_buffer_bytes(&mut self, name: &str, bytes_payload: i64) {
        if bytes_payload <= 0 {
            return;
        }
        let cur = self
            .subroutine_buffer_inflight_bytes
            .entry(name.to_string())
            .or_insert(0);
        *cur = (*cur - bytes_payload).max(0);
        self.subroutine_refresh_memory_peak(name);
    }

    fn on_task_start_side_effects(&mut self, task: &NativeStageTask) {
        if let Some(name) = Self::stage_subroutine(&task.stage) {
            self.subroutine_add_compute_mem_gb(name, task.mem_gb.max(0.0));
            if Self::is_tx_stage(&task.stage) {
                self.subroutine_add_buffer_bytes(name, task.payload_bytes.max(0));
            }
        }
    }

    fn on_task_finish_side_effects(&mut self, task: &NativeStageTask) {
        if let Some(name) = Self::stage_subroutine(&task.stage) {
            self.subroutine_remove_compute_mem_gb(name, task.mem_gb.max(0.0));
            if Self::is_tx_stage(&task.stage) {
                self.subroutine_remove_buffer_bytes(name, task.payload_bytes.max(0));
            }
        }
    }

    fn qec_is_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && matches!(
                self.config.runtime.qec.model.trim().to_lowercase().as_str(),
                "fluid_dynamic" | "fluid_precomputed"
            )
    }

    fn qec_is_pipelined(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .mode
                .trim()
                .eq_ignore_ascii_case("pipelined")
    }

    fn qec_drain_priority_bonus(&self, job_id: i64, task: &NativeStageTask) -> f64 {
        if !self.qec_is_pipelined() || !Self::is_qec_drain_stage(&task.stage) {
            return 0.0;
        }
        let pending = self
            .qec_states
            .get(&job_id)
            .map(|state| state.pending)
            .or_else(|| {
                self.jobs_by_id
                    .get(&job_id)
                    .and_then(|j| j.meta.get("qec_pending"))
                    .and_then(|v| v.as_i64())
            })
            .unwrap_or(0);
        let over = (pending - self.config.runtime.qec.backlog_limit).max(0);
        if over > 0 {
            self.policy_param_f64("stall_weight", 10.0) * (over as f64)
        } else {
            0.0
        }
    }

    fn qec_work_drain_priority_bonus(&self, job_id: i64, work: &QecWork) -> f64 {
        if !self.qec_is_pipelined()
            || !matches!(
                work.kind,
                QecWorkKind::SyndromeTx
                    | QecWorkKind::Decode
                    | QecWorkKind::FeedbackTx
                    | QecWorkKind::CtrlApply
            )
        {
            return 0.0;
        }
        let pending = self
            .qec_states
            .get(&job_id)
            .map(|state| state.pending)
            .unwrap_or(0);
        let over = (pending - self.config.runtime.qec.backlog_limit).max(0);
        if over > 0 {
            self.policy_param_f64("stall_weight", 10.0) * (over as f64)
        } else {
            0.0
        }
    }

    fn qec_is_full_stage(&self) -> bool {
        self.config.runtime.qec.enabled
            && matches!(
                self.config.runtime.qec.model.trim().to_lowercase().as_str(),
                "full_stage" | "windowed_qec" | "predictive_windowed_qec"
            )
    }

    fn qec_uses_dynamic_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .model
                .trim()
                .eq_ignore_ascii_case("fluid_dynamic")
    }

    fn qec_fluid_capacity(&self, key: &str) -> f64 {
        match key {
            "ctrl" => self._group_names_count("DQC_CTRL") as f64,
            "decode" => {
                let decode_base = if self
                    .config
                    .runtime
                    .qec
                    .compute_mode
                    .trim()
                    .eq_ignore_ascii_case("dedicated")
                {
                    "QEC_DEDICATED".to_string()
                } else {
                    self.find_device(&self.config.runtime.qec.decode_device)
                        .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                        .unwrap_or_else(|| "GPU".to_string())
                };
                if decode_base == "DQC_CTRL" {
                    self.qec_fluid_capacity("ctrl")
                } else {
                    self._group_names_count(&decode_base) as f64
                }
            }
            "syndrome_link" | "feedback_link" => self._group_names_count("DQC_CTRL") as f64,
            _ => 1.0,
        }
        .max(1.0)
    }

    fn _group_names_count(&self, base: &str) -> usize {
        self.config
            .graph
            .nodes
            .iter()
            .filter(|n| n.base == base)
            .count()
            .max(1)
    }

    fn qec_fluid_penalty(&self, rho: f64) -> f64 {
        let cap = self.config.runtime.qec.fluid_max_rho.clamp(1e-6, 0.999_999);
        let x = rho.clamp(0.0, cap);
        1.0 / (1.0 - x).max(1e-6)
    }

    fn qec_fluid_refresh_rho(&mut self) {
        for key in QecDemand::KEYS {
            let cap = self.qec_fluid_capacity(key);
            let rho = (self.qec_fluid_rate_sum.get(key) / cap)
                .clamp(0.0, self.config.runtime.qec.fluid_max_rho.max(0.0));
            self.qec_fluid_rho.insert(key.to_string(), rho);
            let peak = self
                .qec_fluid_rho_peak
                .entry(key.to_string())
                .or_insert(0.0);
            *peak = (*peak).max(rho);
        }
    }

    fn qec_decode_device(&self) -> String {
        if self
            .config
            .runtime
            .qec
            .compute_mode
            .trim()
            .eq_ignore_ascii_case("dedicated")
        {
            self.first_device_by_base("QEC_DEDICATED")
        } else {
            self.find_device(&self.config.runtime.qec.decode_device)
        }
        .or_else(|| self.first_device_by_base("GPU"))
        .or_else(|| self.first_device_by_base("CPU"))
        .unwrap_or_else(|| "CPU".to_string())
    }

    fn qec_syndrome_bytes_for_job(&self, job_id: i64) -> i64 {
        self.qec_job_params
            .get(&job_id)
            .map(|p| p.syndrome_bytes)
            .unwrap_or(self.config.runtime.qec.syndrome_bytes.max(0))
            .max(0)
    }

    fn qec_feedback_bytes_for_job(&self, job_id: i64) -> i64 {
        self.qec_job_params
            .get(&job_id)
            .map(|p| p.feedback_bytes)
            .unwrap_or(self.config.runtime.qec.feedback_bytes.max(0))
            .max(0)
    }

    fn qec_decode_duration_for_job(&mut self, job_id: i64) -> f64 {
        let fallback = self.config.runtime.qec.decode_s.max(0.0);
        let params = self.qec_job_params.get(&job_id).cloned();
        let first_typed = params
            .as_ref()
            .map(|p| p.decode_first_s)
            .unwrap_or(fallback)
            .max(0.0);
        let steady_typed = params
            .as_ref()
            .map(|p| p.decode_steady_s)
            .unwrap_or(first_typed)
            .max(0.0);
        if let Some(state) = self.qec_states.get_mut(&job_id) {
            let decode = if state.decode_warm {
                steady_typed
            } else {
                first_typed
            };
            state.decode_warm = true;
            state.decode_runs += 1;
            return decode.max(0.0);
        }
        let Some(job) = self.jobs_by_id.get_mut(&job_id) else {
            return first_typed.max(0.0);
        };
        let warm = job
            .meta
            .get("qec_decode_warm")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let decode = if warm { steady_typed } else { first_typed };
        job.meta
            .insert("qec_decode_warm".to_string(), serde_json::Value::from(true));
        let runs = job
            .meta
            .get("qec_decode_runs")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            + 1;
        job.meta
            .insert("qec_decode_runs".to_string(), serde_json::Value::from(runs));
        decode.max(0.0)
    }

    fn qec_fluid_round_demand(&self, dqc_device: &str) -> QecDemand {
        let ctrl = self
            .first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| "DQC_CTRL".to_string());
        let decode_dev = self.qec_decode_device();
        let syndrome_tx = if decode_dev != ctrl {
            self.edge_time_s(
                &ctrl,
                &decode_dev,
                self.config.runtime.qec.syndrome_bytes.max(0),
            )
            .unwrap_or(0.0)
        } else {
            0.0
        };
        let feedback_tx = if decode_dev != ctrl {
            self.edge_time_s(
                &decode_dev,
                &ctrl,
                self.config.runtime.qec.feedback_bytes.max(0),
            )
            .unwrap_or(0.0)
        } else {
            0.0
        };
        let _ = dqc_device;
        QecDemand {
            ctrl: self.config.runtime.qec.ctrl_readout_s.max(0.0)
                + self.config.runtime.qec.ctrl_apply_s.max(0.0),
            decode: self.config.runtime.qec.decode_s.max(0.0),
            syndrome_link: syndrome_tx.max(0.0),
            feedback_link: feedback_tx.max(0.0),
        }
    }

    fn cutting_spawn_enabled_for(&self, job_id: i64, task_idx: usize) -> bool {
        if !self.config.runtime.cutting.enabled {
            return false;
        }
        if !self
            .config
            .runtime
            .cutting
            .scheduling_mode
            .trim()
            .eq_ignore_ascii_case("spawn_child_jobs")
        {
            return false;
        }
        if Self::is_dynamic_task_idx(task_idx) {
            return false;
        }
        let Some(job) = self.jobs_by_id.get(&job_id) else {
            return false;
        };
        if job
            .meta
            .get("cutting_child_job")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return false;
        }
        let Some(task) = job.tasks.get(task_idx) else {
            return false;
        };
        task.stage == "DQC_CTRL_STAGE"
    }

    fn cutting_fragmented_enabled_for(&self, job_id: i64, task_idx: usize) -> bool {
        if !self.config.runtime.cutting.enabled {
            return false;
        }
        if !self
            .config
            .runtime
            .cutting
            .scheduling_mode
            .trim()
            .eq_ignore_ascii_case("fragmented")
        {
            return false;
        }
        if self.qec_is_full_stage() {
            return false;
        }
        if Self::is_dynamic_task_idx(task_idx) {
            return false;
        }
        let Some(job) = self.jobs_by_id.get(&job_id) else {
            return false;
        };
        if job
            .meta
            .get("cutting_child_job")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return false;
        }
        let loops = job
            .meta
            .get("cutting_scheduler_fragments")
            .and_then(|v| v.as_i64())
            .unwrap_or(1);
        if loops <= 1 {
            return false;
        }
        let Some(task) = job.tasks.get(task_idx) else {
            return false;
        };
        task.stage == "DQC_CTRL_STAGE"
    }

    fn spawn_cutting_child_jobs(
        &mut self,
        parent_job_id: i64,
        ctrl_stage_idx: usize,
    ) -> Result<bool, SimError> {
        if !self.cutting_spawn_enabled_for(parent_job_id, ctrl_stage_idx) {
            return Ok(false);
        }
        let parent = self
            .jobs_by_id
            .get(&parent_job_id)
            .cloned()
            .expect("parent job exists");
        let dqc_idx = ctrl_stage_idx + 1;
        if parent.tasks.get(dqc_idx).map(|t| t.stage.as_str()) != Some("DQC") {
            return Ok(false);
        }
        let mut readout_idx = dqc_idx + 1;
        while readout_idx < parent.tasks.len()
            && parent.tasks[readout_idx].stage != "DQC_CTRL_READOUT"
        {
            readout_idx += 1;
        }
        if readout_idx >= parent.tasks.len() {
            return Ok(false);
        }
        let seg: Vec<NativeStageTask> = parent.tasks[ctrl_stage_idx..=readout_idx].to_vec();
        let post: Vec<NativeStageTask> = parent.tasks[(readout_idx + 1)..].to_vec();
        let n_children = usize::max(2, usize::min(8, if seg.is_empty() { 2 } else { seg.len() }));
        let dqc_total: f64 = seg
            .iter()
            .filter(|t| t.stage == "DQC")
            .map(|t| t.duration_s.max(0.0))
            .sum();
        let per_child_dqc = if dqc_total > 0.0 {
            dqc_total / (n_children as f64)
        } else {
            0.0
        };
        let mut child_ids = Vec::with_capacity(n_children);
        for _ in 0..n_children {
            child_ids.push(self.next_synthetic_job_id);
            self.next_synthetic_job_id += 1;
        }
        for child_idx in 0..n_children {
            let child_id = child_ids[child_idx];
            let mut child_tasks: Vec<NativeStageTask> = seg
                .iter()
                .map(|t| {
                    let mut out = t.clone();
                    if out.stage == "DQC" && per_child_dqc > 0.0 {
                        out.duration_s = per_child_dqc;
                    }
                    out
                })
                .collect();
            if child_idx == n_children - 1 {
                let wait_for: Vec<serde_json::Value> = child_ids[..(n_children - 1)]
                    .iter()
                    .copied()
                    .map(serde_json::Value::from)
                    .collect();
                for (post_idx, t) in post.iter().enumerate() {
                    let mut out = t.clone();
                    if post_idx == 0 && !wait_for.is_empty() {
                        out.meta.insert(
                            "wait_for_job_ids".to_string(),
                            serde_json::Value::Array(wait_for.clone()),
                        );
                    }
                    child_tasks.push(out);
                }
                self.cutting_completion_parent
                    .insert(child_id, parent_job_id);
            }
            let mut meta = HashMap::new();
            meta.insert(
                "cutting_child_job".to_string(),
                serde_json::Value::Bool(true),
            );
            meta.insert(
                "cutting_parent_job_id".to_string(),
                serde_json::Value::from(parent_job_id),
            );
            meta.insert(
                "cutting_child_index".to_string(),
                serde_json::Value::from(child_idx as i64),
            );
            meta.insert(
                "cutting_child_count".to_string(),
                serde_json::Value::from(n_children as i64),
            );
            let child_job = NativeJobSpec {
                job_id: child_id,
                arrive_time_s: self.now,
                workload: parent.workload.clone(),
                tasks: child_tasks,
                meta,
            };
            self.synthetic_job_ids.insert(child_id);
            self.jobs_by_id.insert(child_id, child_job);
        }
        for child_id in child_ids {
            self.enqueue_task(child_id, 0)?;
        }
        Ok(true)
    }

    fn insert_fragmented_cutting_chain(
        &mut self,
        job_id: i64,
        ctrl_stage_idx: usize,
    ) -> Result<Option<usize>, SimError> {
        if !self.cutting_fragmented_enabled_for(job_id, ctrl_stage_idx) {
            return Ok(None);
        }
        let parent = self
            .jobs_by_id
            .get(&job_id)
            .cloned()
            .expect("parent job exists");
        let dqc_idx = ctrl_stage_idx + 1;
        if parent.tasks.get(dqc_idx).map(|t| t.stage.as_str()) != Some("DQC") {
            return Ok(None);
        }
        let mut readout_idx = dqc_idx + 1;
        while readout_idx < parent.tasks.len()
            && parent.tasks[readout_idx].stage != "DQC_CTRL_READOUT"
        {
            readout_idx += 1;
        }
        if readout_idx >= parent.tasks.len() {
            return Ok(None);
        }
        let loops = parent
            .meta
            .get("cutting_scheduler_fragments")
            .and_then(|v| v.as_i64())
            .unwrap_or(1)
            .max(1) as usize;
        if loops <= 1 {
            return Ok(None);
        }
        let fragment_qubits = parent
            .meta
            .get("cutting_fragment_qubits")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| parent.tasks[dqc_idx].qubits);
        let ctrl_task = parent.tasks[ctrl_stage_idx].clone();
        let dqc_task = parent.tasks[dqc_idx].clone();
        let readout_task = parent.tasks[readout_idx].clone();
        let continue_after = self.next_task_index(job_id, readout_idx);
        let per_loop_dqc_s = dqc_task.duration_s.max(0.0) / (loops as f64);

        let mut created: Vec<usize> = Vec::new();
        for _ in 0..loops {
            let mut append_task = |task: NativeStageTask| {
                let idx = self.next_dynamic_task_idx;
                self.next_dynamic_task_idx += 1;
                self.dynamic_tasks.insert((job_id, idx), task);
                created.push(idx);
            };
            append_task(ctrl_task.clone());
            let mut split_dqc = dqc_task.clone();
            split_dqc.duration_s = per_loop_dqc_s;
            if fragment_qubits > 0 {
                split_dqc.qubits = fragment_qubits;
            }
            append_task(split_dqc);
            append_task(readout_task.clone());
        }
        if created.is_empty() {
            return Ok(None);
        }
        for win in created.windows(2) {
            self.dynamic_next.insert((job_id, win[0]), Some(win[1]));
        }
        let last_idx = *created.last().expect("created non-empty");
        self.dynamic_next.insert((job_id, last_idx), continue_after);
        Ok(Some(created[0]))
    }

    fn batch_fits(&self, res: &ResourceState) -> bool {
        res.devices_in_use < res.spec.num_devices.max(1)
    }

    fn policy_name(&self) -> String {
        self.config.policy.name.trim().to_lowercase()
    }

    fn controller_batch_policy_name(&self) -> String {
        let policy = self.policy_name();
        if policy == "max_pressure" {
            return self
                .config
                .policy
                .params
                .get("batching")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty() && s != "none")
                .map(|s| {
                    if s == "timeout" {
                        "timeout_batch".to_string()
                    } else {
                        s
                    }
                })
                .unwrap_or_else(|| "timeout_batch".to_string());
        }
        policy
    }

    fn task_meta_i64(task: &NativeStageTask, key: &str, default: i64) -> i64 {
        task.meta
            .get(key)
            .and_then(|v| v.as_i64())
            .unwrap_or(default)
    }

    fn task_meta_f64(task: &NativeStageTask, key: &str, default: f64) -> f64 {
        task.meta
            .get(key)
            .and_then(|v| v.as_f64())
            .unwrap_or(default)
    }

    fn qec_fluid_prepare_duration(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
        duration_s: f64,
    ) -> f64 {
        if !self.qec_is_fluid() {
            return duration_s.max(0.0);
        }
        let nominal = duration_s.max(0.0);
        if Self::task_stage_kind(task) != StageKind::Dqc {
            return nominal;
        }
        let rounds = self.config.runtime.qec.rounds.max(1) as f64;
        let cycle_s = if self.config.runtime.qec.cycle_s > 0.0 {
            self.config.runtime.qec.cycle_s
        } else {
            (nominal / rounds).max(1e-9)
        };
        let demands = self.qec_fluid_round_demand(&task.device);
        let mut rho = 0.0;
        if self.qec_uses_dynamic_fluid() {
            rho = QecDemand::KEYS
                .iter()
                .map(|k| self.qec_fluid_rho.get(*k).copied().unwrap_or(0.0))
                .fold(0.0, f64::max);
        } else {
            let ref_active = self.config.runtime.qec.fluid_reference_active_dqc.max(1) as f64;
            for key in QecDemand::KEYS {
                let cap = self.qec_fluid_capacity(key);
                let local_rho = ((demands.get(key) * (ref_active / cycle_s)) / cap)
                    .clamp(0.0, self.config.runtime.qec.fluid_max_rho.max(0.0));
                self.qec_fluid_rho.insert(key.to_string(), local_rho);
                let peak = self
                    .qec_fluid_rho_peak
                    .entry(key.to_string())
                    .or_insert(0.0);
                *peak = (*peak).max(local_rho);
                rho = rho.max(local_rho);
            }
        }
        let critical =
            (demands.ctrl + demands.decode + demands.syndrome_link + demands.feedback_link)
                * self.qec_fluid_penalty(rho);
        let stall_per_round = (critical - cycle_s).max(0.0);
        let extra = rounds * stall_per_round;
        self.qec_fluid_stall_overhead_s += extra;
        self.qec_fluid_rounds_total += rounds;
        for key in QecDemand::KEYS {
            let val = demands.get(key) * rounds;
            let cur = self
                .qec_fluid_service_equiv_s
                .entry(key.to_string())
                .or_insert(0.0);
            *cur += val;
        }
        if self.qec_uses_dynamic_fluid() {
            let rate_hz = rounds / nominal.max(1e-9);
            let mut contrib = QecDemand::default();
            for key in QecDemand::KEYS {
                let val = demands.get(key) * rate_hz;
                self.qec_fluid_rate_sum.add_assign_key(key, val);
                contrib.add_assign_key(key, val);
            }
            self.qec_fluid_task_rate_contrib
                .insert((job_id, task_idx), contrib);
            self.qec_fluid_active_dqc += 1;
            self.qec_fluid_active_dqc_peak = self
                .qec_fluid_active_dqc_peak
                .max(self.qec_fluid_active_dqc);
            self.qec_fluid_refresh_rho();
        } else {
            self.qec_fluid_active_dqc += 1;
            self.qec_fluid_active_dqc_peak = self
                .qec_fluid_active_dqc_peak
                .max(self.qec_fluid_active_dqc);
        }
        nominal + extra
    }

    fn qec_fluid_on_dqc_finish(&mut self, job_id: i64, task_idx: usize, task: &NativeStageTask) {
        if !self.qec_is_fluid() || Self::task_stage_kind(task) != StageKind::Dqc {
            return;
        }
        self.qec_fluid_active_dqc = self.qec_fluid_active_dqc.saturating_sub(1);
        if self.qec_uses_dynamic_fluid() {
            if let Some(contrib) = self.qec_fluid_task_rate_contrib.remove(&(job_id, task_idx)) {
                for key in QecDemand::KEYS {
                    self.qec_fluid_rate_sum
                        .sub_assign_key_clamped(key, contrib.get(key));
                }
                self.qec_fluid_refresh_rho();
            }
        }
    }

    fn qec_state_is_drained(meta: &HashMap<String, serde_json::Value>) -> bool {
        let total_rounds = meta
            .get("qec_total_rounds")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let rounds_done = meta
            .get("qec_rounds_done")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let pending = meta
            .get("qec_pending")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let wait_round = meta
            .get("qec_wait_round")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let wait_final = meta
            .get("qec_wait_final")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        total_rounds > 0
            && rounds_done >= total_rounds
            && pending == 0
            && !wait_round
            && !wait_final
    }

    fn qec_clear_state(meta: &mut HashMap<String, serde_json::Value>) {
        for key in [
            "qec_total_rounds",
            "qec_round_exec_s",
            "qec_rounds_done",
            "qec_pending",
            "qec_wait_round",
            "qec_wait_final",
            "qec_decoder",
            "qec_code_family",
            "qec_code_distance",
            "qec_decode_runs",
            "qec_decode_warm",
            "qec_exec_total_s",
            "qec_segment_id",
            "qec_fluid_decode_warm",
        ] {
            meta.remove(key);
        }
    }

    fn qec_ensure_state_for_exec(&mut self, job_id: i64, total_exec_s: f64) {
        if !self.qec_is_full_stage() {
            return;
        }
        let rounds_cfg = self.config.runtime.qec.rounds;
        let cycle_s = self.config.runtime.qec.cycle_s;
        let exec_total = self
            .qec_job_params
            .get(&job_id)
            .map(|p| p.active_exec_total_s)
            .unwrap_or(total_exec_s.max(0.0))
            .max(0.0);
        if let Some(state) = self.qec_states.get(&job_id) {
            if !state.is_drained() {
                return;
            }
        }
        if self
            .qec_states
            .get(&job_id)
            .map(|state| state.is_drained())
            .unwrap_or(false)
        {
            self.qec_states.remove(&job_id);
        }
        if self.qec_states.contains_key(&job_id) {
            return;
        }
        let mut rounds = rounds_cfg;
        if rounds <= 0 {
            rounds = if cycle_s > 0.0 {
                ((exec_total / cycle_s).floor() as i64).max(1)
            } else {
                1
            };
        }
        rounds = rounds.max(1);
        self.qec_typed_path_used = true;
        self.qec_states.insert(
            job_id,
            QecJobState {
                total_rounds: rounds,
                round_exec_s: exec_total / (rounds as f64),
                rounds_done: 0,
                pending: 0,
                wait_round: false,
                wait_final: false,
                decode_runs: 0,
                decode_warm: false,
            },
        );

        let decoder = self.config.runtime.qec.decoder.clone();
        let code_family = self.config.runtime.qec.code_family.clone();
        let code_distance = self.config.runtime.qec.code_distance.max(1);
        let job = match self.jobs_by_id.get_mut(&job_id) {
            Some(j) => j,
            None => return,
        };
        let meta = &mut job.meta;
        if meta.contains_key("qec_total_rounds") && !Self::qec_state_is_drained(meta) {
            return;
        }
        if Self::qec_state_is_drained(meta) {
            Self::qec_clear_state(meta);
        }
        if meta.contains_key("qec_total_rounds") {
            return;
        }
        let mut rounds = rounds_cfg;
        if rounds <= 0 {
            rounds = if cycle_s > 0.0 {
                ((exec_total / cycle_s).floor() as i64).max(1)
            } else {
                1
            };
        }
        rounds = rounds.max(1);
        meta.insert(
            "qec_total_rounds".to_string(),
            serde_json::Value::from(rounds),
        );
        meta.insert(
            "qec_round_exec_s".to_string(),
            serde_json::Value::from(exec_total / (rounds as f64)),
        );
        meta.insert(
            "qec_rounds_done".to_string(),
            serde_json::Value::from(0_i64),
        );
        meta.insert("qec_pending".to_string(), serde_json::Value::from(0_i64));
        meta.insert("qec_wait_round".to_string(), serde_json::Value::from(false));
        meta.insert("qec_wait_final".to_string(), serde_json::Value::from(false));
        meta.insert("qec_decoder".to_string(), serde_json::Value::from(decoder));
        meta.insert(
            "qec_code_family".to_string(),
            serde_json::Value::from(code_family),
        );
        meta.insert(
            "qec_code_distance".to_string(),
            serde_json::Value::from(code_distance),
        );
        meta.insert(
            "qec_decode_runs".to_string(),
            serde_json::Value::from(0_i64),
        );
        meta.insert(
            "qec_decode_warm".to_string(),
            serde_json::Value::from(false),
        );
        meta.insert(
            "qec_exec_total_s".to_string(),
            serde_json::Value::from(exec_total),
        );
    }

    fn qec_pipeline_idx(task_idx: usize, task: &NativeStageTask) -> usize {
        task.meta
            .get("qec_pipeline_idx")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(task_idx)
    }

    fn qec_context_values(
        &self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) -> (usize, String, i64) {
        let pipeline_idx = Self::qec_pipeline_idx(task_idx, task);
        let dqc_device = self
            .task_bound_device
            .get(&(job_id, task_idx))
            .cloned()
            .unwrap_or_else(|| Self::qec_dqc_device(task));
        let dqc_qubits = Self::qec_dqc_qubits(task);
        (pipeline_idx, dqc_device, dqc_qubits)
    }

    fn qec_dqc_device(task: &NativeStageTask) -> String {
        task.meta
            .get("qec_dqc_device")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| task.device.clone())
    }

    fn qec_dqc_qubits(task: &NativeStageTask) -> i64 {
        task.meta
            .get("qec_dqc_qubits")
            .and_then(|v| v.as_i64())
            .unwrap_or(task.qubits)
    }

    fn qec_ctrl_device_for_pipeline(
        &self,
        job_id: i64,
        pipeline_idx: usize,
        dqc_fallback: &str,
    ) -> String {
        if let Some(job) = self.jobs_by_id.get(&job_id) {
            for idx in (pipeline_idx + 1)..job.tasks.len() {
                let t = &job.tasks[idx];
                if t.stage == "DQC_CTRL_READOUT" {
                    return t.device.clone();
                }
            }
        }
        self.first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| dqc_fallback.to_string())
    }

    fn qec_full_stage_prepare_dqc_duration(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
        nominal_s: f64,
    ) -> f64 {
        if !self.qec_is_full_stage() || task.stage != "DQC" {
            return nominal_s.max(0.0);
        }
        let nominal = nominal_s.max(0.0);
        self.qec_ensure_state_for_exec(job_id, nominal);
        if let Some(state) = self.qec_states.get(&job_id) {
            return state.round_exec_s.max(0.0);
        }
        let round_s = self
            .jobs_by_id
            .get(&job_id)
            .and_then(|j| j.meta.get("qec_round_exec_s"))
            .and_then(|v| v.as_f64())
            .unwrap_or(nominal);
        let _ = task_idx;
        round_s.max(0.0)
    }

    fn qec_handle_after_dqc(&mut self, job_id: i64) -> Vec<&'static str> {
        if !self.qec_is_full_stage() {
            return Vec::new();
        }
        let backlog_limit = self.config.runtime.qec.backlog_limit;
        let blocking = self
            .config
            .runtime
            .qec
            .mode
            .trim()
            .eq_ignore_ascii_case("blocking");
        if let Some(state) = self.qec_states.get_mut(&job_id) {
            state.rounds_done += 1;
            state.pending += 1;
            let mut enqueue = vec!["QEC_READOUT"];
            if state.rounds_done < state.total_rounds {
                if blocking {
                    state.wait_round = true;
                    return enqueue;
                }
                if state.pending > backlog_limit {
                    state.wait_round = true;
                    return enqueue;
                }
                enqueue.push("DQC");
                return enqueue;
            }
            state.wait_final = true;
            return enqueue;
        }
        let Some(job) = self.jobs_by_id.get_mut(&job_id) else {
            return Vec::new();
        };
        let meta = &mut job.meta;
        let rounds_done = meta
            .get("qec_rounds_done")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            + 1;
        let pending = meta
            .get("qec_pending")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            + 1;
        let total_rounds = meta
            .get("qec_total_rounds")
            .and_then(|v| v.as_i64())
            .unwrap_or(1)
            .max(1);
        meta.insert(
            "qec_rounds_done".to_string(),
            serde_json::Value::from(rounds_done),
        );
        meta.insert("qec_pending".to_string(), serde_json::Value::from(pending));
        let mut enqueue = vec!["QEC_READOUT"];
        if rounds_done < total_rounds {
            if blocking {
                meta.insert("qec_wait_round".to_string(), serde_json::Value::from(true));
                return enqueue;
            }
            if pending > backlog_limit {
                meta.insert("qec_wait_round".to_string(), serde_json::Value::from(true));
                return enqueue;
            }
            enqueue.push("DQC");
            return enqueue;
        }
        meta.insert("qec_wait_final".to_string(), serde_json::Value::from(true));
        enqueue
    }

    fn qec_handle_after_apply(&mut self, job_id: i64) -> (Vec<&'static str>, bool) {
        if !self.qec_is_full_stage() {
            return (Vec::new(), true);
        }
        let blocking = self
            .config
            .runtime
            .qec
            .mode
            .trim()
            .eq_ignore_ascii_case("blocking");
        let backlog_limit = self.config.runtime.qec.backlog_limit;
        if let Some(state) = self.qec_states.get_mut(&job_id) {
            state.pending = state.pending.saturating_sub(1);
            let mut enqueue: Vec<&'static str> = Vec::new();
            if state.wait_round {
                if blocking {
                    if state.pending == 0 {
                        state.wait_round = false;
                        enqueue.push("DQC");
                    }
                } else if state.pending <= backlog_limit {
                    state.wait_round = false;
                    enqueue.push("DQC");
                }
            }
            let mut advance = false;
            if state.wait_final && state.pending == 0 {
                state.wait_final = false;
                advance = true;
            }
            return (enqueue, advance);
        }
        let Some(job) = self.jobs_by_id.get_mut(&job_id) else {
            return (Vec::new(), false);
        };
        let meta = &mut job.meta;
        let pending = meta
            .get("qec_pending")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            .saturating_sub(1);
        meta.insert("qec_pending".to_string(), serde_json::Value::from(pending));
        let mut enqueue: Vec<&'static str> = Vec::new();
        let wait_round = meta
            .get("qec_wait_round")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if wait_round {
            if blocking {
                if pending == 0 {
                    meta.insert("qec_wait_round".to_string(), serde_json::Value::from(false));
                    enqueue.push("DQC");
                }
            } else if pending <= backlog_limit {
                meta.insert("qec_wait_round".to_string(), serde_json::Value::from(false));
                enqueue.push("DQC");
            }
        }
        let mut advance = false;
        let wait_final = meta
            .get("qec_wait_final")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if wait_final && pending == 0 {
            meta.insert("qec_wait_final".to_string(), serde_json::Value::from(false));
            advance = true;
        }
        (enqueue, advance)
    }

    fn enqueue_qec_work(&mut self, job_id: i64, work: QecWork) -> Result<(), SimError> {
        self.qec_typed_queue_events_used = true;
        let device = work.device.clone();
        let queued = QueuedTask {
            job_id,
            task_idx: None,
            qec_work: Some(work),
            device: device.clone(),
            enqueued_at: self.now,
            seq: self.next_queue_seq(),
            batch_stage: None,
            batch_duration_s: 0.0,
            batch_entries: Vec::new(),
        };
        let res = self
            .resources
            .get_mut(&device)
            .ok_or_else(|| SimError::UnknownDevice { device, job_id })?;
        res.queue.push(queued);
        Ok(())
    }

    fn enqueue_qec_stage(
        &mut self,
        job_id: i64,
        pipeline_idx: usize,
        dqc_device: &str,
        dqc_qubits: i64,
        stage: &str,
    ) -> Result<(), SimError> {
        let ctrl = self.qec_ctrl_device_for_pipeline(job_id, pipeline_idx, dqc_device);
        let decode = self.qec_decode_device();
        let ctrl_base_id = self.device_base_id_for(&ctrl);
        let decode_base_id = self.device_base_id_for(&decode);
        let syndrome_bytes = self.qec_syndrome_bytes_for_job(job_id);
        let feedback_bytes = self.qec_feedback_bytes_for_job(job_id);
        let syndrome_tx_s = if ctrl == decode {
            0.0
        } else {
            self.route_time_s(&ctrl, &decode, syndrome_bytes, 0.0)
        };
        let feedback_tx_s = if ctrl == decode {
            0.0
        } else {
            self.route_time_s(&decode, &ctrl, feedback_bytes, 0.0)
        };
        let work = match stage {
            "QEC_READOUT" => QecWork {
                kind: QecWorkKind::Readout,
                pipeline_idx,
                dqc_device: dqc_device.to_string(),
                dqc_qubits,
                device: ctrl,
                duration_s: self.config.runtime.qec.ctrl_readout_s.max(0.0),
                mem_gb: 0.0,
                qubits: 0,
                payload_bytes: 0,
                device_base_id: ctrl_base_id,
            },
            "QEC_SYNDROME_TX" => QecWork {
                kind: QecWorkKind::SyndromeTx,
                pipeline_idx,
                dqc_device: dqc_device.to_string(),
                dqc_qubits,
                device: decode,
                duration_s: syndrome_tx_s,
                mem_gb: 0.0,
                qubits: 0,
                payload_bytes: syndrome_bytes,
                device_base_id: decode_base_id,
            },
            "QEC_DECODE" => QecWork {
                kind: QecWorkKind::Decode,
                pipeline_idx,
                dqc_device: dqc_device.to_string(),
                dqc_qubits,
                device: decode.clone(),
                duration_s: self.qec_decode_duration_for_job(job_id),
                mem_gb: 0.0,
                qubits: 0,
                payload_bytes: 0,
                device_base_id: decode_base_id,
            },
            "QEC_FEEDBACK_TX" => QecWork {
                kind: QecWorkKind::FeedbackTx,
                pipeline_idx,
                dqc_device: dqc_device.to_string(),
                dqc_qubits,
                device: decode,
                duration_s: feedback_tx_s,
                mem_gb: 0.0,
                qubits: 0,
                payload_bytes: feedback_bytes,
                device_base_id: decode_base_id,
            },
            "QEC_CTRL_APPLY" => QecWork {
                kind: QecWorkKind::CtrlApply,
                pipeline_idx,
                dqc_device: dqc_device.to_string(),
                dqc_qubits,
                device: ctrl,
                duration_s: self.config.runtime.qec.ctrl_apply_s.max(0.0),
                mem_gb: 0.0,
                qubits: 0,
                payload_bytes: 0,
                device_base_id: ctrl_base_id,
            },
            _ => return Ok(()),
        };
        self.enqueue_qec_work(job_id, work)
    }

    fn enqueue_qec_dqc_round(
        &mut self,
        job_id: i64,
        pipeline_idx: usize,
        dqc_device: &str,
        dqc_qubits: i64,
    ) -> Result<(), SimError> {
        let round_s = self
            .qec_states
            .get(&job_id)
            .map(|state| state.round_exec_s)
            .or_else(|| {
                self.jobs_by_id
                    .get(&job_id)
                    .and_then(|j| j.meta.get("qec_round_exec_s"))
                    .and_then(|v| v.as_f64())
            })
            .unwrap_or(0.0)
            .max(0.0);
        let work = QecWork {
            kind: QecWorkKind::DqcRound,
            pipeline_idx,
            dqc_device: dqc_device.to_string(),
            dqc_qubits,
            device: dqc_device.to_string(),
            duration_s: round_s,
            mem_gb: 0.0,
            qubits: dqc_qubits.max(0),
            payload_bytes: 0,
            device_base_id: self.device_base_id_for(dqc_device),
        };
        self.enqueue_qec_work(job_id, work)
    }

    fn release_pending_dqc_if_any(&mut self, job_id: i64) -> Result<(), SimError> {
        if !self
            .job_dqc_release_pending
            .remove(&job_id)
            .unwrap_or(false)
        {
            return Ok(());
        }
        let dqc_device = self
            .jobs_by_id
            .get(&job_id)
            .and_then(|j| {
                j.tasks
                    .iter()
                    .enumerate()
                    .rev()
                    .find(|(_, t)| t.stage == "DQC")
                    .map(|(idx, t)| {
                        self.task_bound_device
                            .get(&(job_id, idx))
                            .cloned()
                            .unwrap_or_else(|| t.device.clone())
                    })
            })
            .or_else(|| {
                self.dynamic_tasks
                    .iter()
                    .filter(|((jid, _), t)| *jid == job_id && t.stage == "DQC")
                    .max_by_key(|((_, idx), _)| *idx)
                    .map(|((jid, idx), t)| {
                        self.task_bound_device
                            .get(&(*jid, *idx))
                            .cloned()
                            .unwrap_or_else(|| t.device.clone())
                    })
            });
        if let Some(device) = dqc_device {
            self.release_dqc(&device, job_id)?;
        }
        Ok(())
    }

    fn finalize_job_completion(&mut self, job_id: i64) {
        self.completed_jobs.insert(job_id);
        if let Some(parent_id) = self.cutting_completion_parent.get(&job_id).copied() {
            self.logical_completed_jobs.insert(parent_id);
            self.job_end_s.insert(parent_id, self.now);
        } else if !self.synthetic_job_ids.contains(&job_id) {
            self.logical_completed_jobs.insert(job_id);
            self.job_end_s.insert(job_id, self.now);
        }
    }

    fn handle_full_stage_dqc_done(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) -> Result<(), SimError> {
        self.job_dqc_release_pending.insert(job_id, true);
        let (pipeline_idx, dqc_device, dqc_qubits) =
            self.qec_context_values(job_id, task_idx, task);
        self.qec_ensure_state_for_exec(job_id, task.duration_s.max(0.0));
        let stages = self.qec_handle_after_dqc(job_id);
        for st in stages {
            if st == "DQC" {
                self.enqueue_qec_dqc_round(job_id, pipeline_idx, &dqc_device, dqc_qubits)?;
            } else {
                self.enqueue_qec_stage(job_id, pipeline_idx, &dqc_device, dqc_qubits, st)?;
            }
        }
        Ok(())
    }

    fn handle_qec_stage_done(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) -> Result<(), SimError> {
        let (pipeline_idx, dqc_device, dqc_qubits) =
            self.qec_context_values(job_id, task_idx, task);
        if task.stage != "QEC_CTRL_APPLY" {
            let next = match task.stage.as_str() {
                "QEC_READOUT" => Some("QEC_SYNDROME_TX"),
                "QEC_SYNDROME_TX" => Some("QEC_DECODE"),
                "QEC_DECODE" => Some("QEC_FEEDBACK_TX"),
                "QEC_FEEDBACK_TX" => Some("QEC_CTRL_APPLY"),
                _ => None,
            };
            if let Some(next_stage) = next {
                self.enqueue_qec_stage(job_id, pipeline_idx, &dqc_device, dqc_qubits, next_stage)?;
            }
            return Ok(());
        }

        let (stages, advance_pipeline) = self.qec_handle_after_apply(job_id);
        for st in stages {
            if st == "DQC" {
                self.enqueue_qec_dqc_round(job_id, pipeline_idx, &dqc_device, dqc_qubits)?;
            } else {
                self.enqueue_qec_stage(job_id, pipeline_idx, &dqc_device, dqc_qubits, st)?;
            }
        }
        if advance_pipeline {
            if let Some(next_idx) = self.next_task_index(job_id, pipeline_idx) {
                self.enqueue_task(job_id, next_idx)?;
            } else {
                self.release_pending_dqc_if_any(job_id)?;
                self.finalize_job_completion(job_id);
            }
        }
        Ok(())
    }

    fn fits(&self, res: &ResourceState, queued: &QueuedTask) -> Result<bool, SimError> {
        if queued.batch_stage.is_some() {
            return Ok(self.batch_fits(res));
        }
        if let Some(work) = queued.qec_work.as_ref() {
            return self.qec_work_fits(res, work, queued.job_id);
        }
        let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
        let task = self.task(queued.job_id, task_idx);
        if !self.task_waits_satisfied(task) {
            return Ok(false);
        }
        match self.task_base_kind(task) {
            BaseKind::Dqc => self.can_start_dqc(res, task, queued.job_id),
            BaseKind::Cpu | BaseKind::Gpu => {
                if res.devices_in_use >= res.spec.num_devices.max(1) {
                    return Ok(false);
                }
                if res.spec.memory_gb > 0.0
                    && (res.memory_in_use_gb + task.mem_gb) > res.spec.memory_gb
                {
                    return Ok(false);
                }
                Ok(true)
            }
            BaseKind::Qa => {
                if res.spec.qubits > 0 {
                    return Ok((res.qubits_in_use + task.qubits.max(0)) <= res.spec.qubits);
                }
                Ok(res.devices_in_use < res.spec.num_devices.max(1))
            }
            _ => Ok(res.devices_in_use < res.spec.num_devices.max(1)),
        }
    }

    fn qec_work_base_kind(&self, work: &QecWork) -> BaseKind {
        let direct = BaseKind::from_id(work.device_base_id);
        if direct != BaseKind::Unknown {
            return direct;
        }
        match self
            .resources
            .get(&work.device)
            .map(|r| r.spec.base.as_str())
        {
            Some("QA_CTRL") => BaseKind::QaCtrl,
            Some("DQC_CTRL") => BaseKind::DqcCtrl,
            Some("CPU") => BaseKind::Cpu,
            Some("GPU") => BaseKind::Gpu,
            Some("QA") => BaseKind::Qa,
            Some("DQC") => BaseKind::Dqc,
            Some("QEC_DEDICATED") => BaseKind::QecDedicated,
            _ => BaseKind::Unknown,
        }
    }

    fn qec_work_base_name(&self, work: &QecWork) -> String {
        self.resources
            .get(&work.device)
            .map(|r| r.spec.base.clone())
            .unwrap_or_else(|| work.device.clone())
    }

    fn qec_work_next_base_name(&self, job_id: i64, work: &QecWork) -> Option<String> {
        match work.kind {
            QecWorkKind::DqcRound => Some("DQC_CTRL".to_string()),
            QecWorkKind::Readout => Some(self.stage_base_for_name("QEC_SYNDROME_TX")),
            QecWorkKind::SyndromeTx => Some(self.stage_base_for_name("QEC_DECODE")),
            QecWorkKind::Decode => Some(self.stage_base_for_name("QEC_FEEDBACK_TX")),
            QecWorkKind::FeedbackTx => Some(self.stage_base_for_name("QEC_CTRL_APPLY")),
            QecWorkKind::CtrlApply => self.qec_states.get(&job_id).and_then(|state| {
                if state.wait_round {
                    Some("DQC".to_string())
                } else if state.wait_final {
                    self.next_non_transport_task_index(job_id, work.pipeline_idx)
                        .map(|idx| self.stage_base_for_name(self.task(job_id, idx).stage.as_str()))
                } else {
                    Some(self.stage_base_for_name("QEC_READOUT"))
                }
            }),
        }
    }

    fn qec_work_fits(
        &self,
        res: &ResourceState,
        work: &QecWork,
        job_id: i64,
    ) -> Result<bool, SimError> {
        match self.qec_work_base_kind(work) {
            BaseKind::Dqc => self.can_start_dqc_qubits(res, work.qubits, job_id),
            BaseKind::Cpu | BaseKind::Gpu => {
                if res.devices_in_use >= res.spec.num_devices.max(1) {
                    return Ok(false);
                }
                if res.spec.memory_gb > 0.0
                    && (res.memory_in_use_gb + work.mem_gb) > res.spec.memory_gb
                {
                    return Ok(false);
                }
                Ok(true)
            }
            BaseKind::Qa => {
                if res.spec.qubits > 0 {
                    return Ok((res.qubits_in_use + work.qubits.max(0)) <= res.spec.qubits);
                }
                Ok(res.devices_in_use < res.spec.num_devices.max(1))
            }
            _ => Ok(res.devices_in_use < res.spec.num_devices.max(1)),
        }
    }

    fn can_start_dqc(
        &self,
        res: &ResourceState,
        task: &NativeStageTask,
        job_id: i64,
    ) -> Result<bool, SimError> {
        self.can_start_dqc_qubits(res, task.qubits, job_id)
    }

    fn can_start_dqc_qubits(
        &self,
        res: &ResourceState,
        task_qubits: i64,
        job_id: i64,
    ) -> Result<bool, SimError> {
        let device = &res.spec.id;
        let reserved = self
            .dqc_reserved_qubits
            .get(device)
            .cloned()
            .unwrap_or_default();
        if reserved.contains_key(&job_id) {
            return Ok(true);
        }
        let mode = self.dqc_mode()?;
        let qubits = task_qubits.max(0);
        let total_qubits = res.spec.qubits.max(0);
        if mode == "monolithic_exclusive" {
            return Ok(
                reserved.is_empty() && (total_qubits <= 0 || qubits <= 0 || qubits <= total_qubits)
            );
        }
        if mode == "monolithic_cohort" {
            if total_qubits <= 0 || qubits <= 0 {
                if reserved.is_empty() {
                    return Ok(true);
                }
                let cohort_start = self.dqc_cohort_start_s.get(device).and_then(|x| *x);
                return Ok(
                    cohort_start.is_some() && (cohort_start.unwrap() - self.now).abs() <= 1e-12
                );
            }
            let used: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            if reserved.is_empty() {
                return Ok(qubits <= total_qubits);
            }
            let cohort_start = self.dqc_cohort_start_s.get(device).and_then(|x| *x);
            if cohort_start.is_none() || (cohort_start.unwrap() - self.now).abs() > 1e-12 {
                return Ok(false);
            }
            return Ok((used + qubits) <= total_qubits);
        }
        if mode == "monolithic_multiprogramming" {
            if total_qubits <= 0 || qubits <= 0 {
                return Ok(true);
            }
            let used: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            return Ok((used + qubits) <= total_qubits);
        }
        let owners = self
            .dqc_partitions
            .get(device)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let sizes = self
            .dqc_partition_sizes
            .get(device)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        for (idx, owner) in owners.iter().enumerate() {
            if owner.is_some() {
                continue;
            }
            let cap = *sizes.get(idx).unwrap_or(&0);
            if cap <= 0 || qubits <= 0 || qubits <= cap {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn reserve_dqc(
        &mut self,
        res_name: &str,
        task: &NativeStageTask,
        job_id: i64,
    ) -> Result<(), SimError> {
        self.reserve_dqc_qubits(res_name, task.qubits, job_id)
    }

    fn reserve_dqc_qubits(
        &mut self,
        res_name: &str,
        task_qubits: i64,
        job_id: i64,
    ) -> Result<(), SimError> {
        let mode = self.dqc_mode()?;
        let res = self.resources.get(res_name).expect("resource exists");
        let qubits = task_qubits.max(0);
        let reserved = self
            .dqc_reserved_qubits
            .get_mut(res_name)
            .expect("DQC reservation table exists");
        if reserved.contains_key(&job_id) {
            return Ok(());
        }
        let reserved_was_empty = reserved.is_empty();
        if mode == "partitioned_exclusive" {
            let owners = self
                .dqc_partitions
                .get_mut(res_name)
                .expect("DQC partition owners exist");
            let sizes = self
                .dqc_partition_sizes
                .get(res_name)
                .expect("DQC partition sizes exist");
            let mut chosen_idx: Option<usize> = None;
            for (idx, owner) in owners.iter().enumerate() {
                if owner.is_some() {
                    continue;
                }
                let cap = *sizes.get(idx).unwrap_or(&0);
                if cap <= 0 || qubits <= 0 || qubits <= cap {
                    chosen_idx = Some(idx);
                    break;
                }
            }
            if let Some(idx) = chosen_idx {
                owners[idx] = Some(job_id);
                let reserved_q = {
                    let cap = *sizes.get(idx).unwrap_or(&0);
                    if cap > 0 {
                        cap
                    } else {
                        qubits
                    }
                };
                reserved.insert(job_id, reserved_q.max(0));
            }
        } else {
            if mode == "monolithic_exclusive" && res.spec.qubits > 0 {
                reserved.insert(job_id, res.spec.qubits);
            } else {
                reserved.insert(job_id, qubits);
            }
            if mode == "monolithic_cohort" && reserved_was_empty {
                self.dqc_cohort_start_s
                    .insert(res_name.to_string(), Some(self.now));
            }
        }
        let reserved_total: i64 = reserved.values().map(|v| (*v).max(0)).sum();
        if let Some(res_mut) = self.resources.get_mut(res_name) {
            if res_mut.spec.qubits > 0 {
                res_mut.qubits_in_use = reserved_total;
            }
        }
        Ok(())
    }

    fn release_dqc(&mut self, res_name: &str, job_id: i64) -> Result<(), SimError> {
        if !self.resources.contains_key(res_name) {
            return Ok(());
        }
        let mode = self.dqc_mode()?;
        if let Some(reserved) = self.dqc_reserved_qubits.get_mut(res_name) {
            reserved.remove(&job_id);
            if mode == "partitioned_exclusive" {
                if let Some(owners) = self.dqc_partitions.get_mut(res_name) {
                    for owner in owners.iter_mut() {
                        if owner == &Some(job_id) {
                            *owner = None;
                        }
                    }
                }
            }
            if reserved.is_empty() {
                self.dqc_cohort_start_s.insert(res_name.to_string(), None);
            }
            let reserved_total: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            if let Some(res) = self.resources.get_mut(res_name) {
                if res.spec.qubits > 0 {
                    res.qubits_in_use = reserved_total;
                }
            }
        }
        Ok(())
    }

    fn select_queue_index(&self, res: &ResourceState) -> Result<Option<usize>, SimError> {
        let policy_name = self.policy_name();
        let mut best_idx: Option<usize> = None;
        let mut best_score: Option<(f64, f64, i64)> = None;
        let mut eligible_non_batch: Vec<usize> = Vec::new();
        let mut dqc_stage_candidates: Vec<usize> = Vec::new();
        for (idx, queued) in res.queue.iter().enumerate() {
            if !self.fits(res, queued)? {
                continue;
            }
            if queued.batch_stage.is_some() {
                if policy_name == "max_pressure" {
                    let score = (
                        self.base_workload(&queued.device)
                            + 0.01 * (self.now - queued.enqueued_at).max(0.0),
                        0.0,
                        -(queued.seq as i64),
                    );
                    match best_score {
                        None => {
                            best_score = Some(score);
                            best_idx = Some(idx);
                        }
                        Some(cur) if score > cur => {
                            best_score = Some(score);
                            best_idx = Some(idx);
                        }
                        _ => {}
                    }
                    continue;
                }
                return Ok(Some(idx));
            }
            if let Some(work) = queued.qec_work.as_ref() {
                eligible_non_batch.push(idx);
                let base = self.qec_work_base_name(work);
                if policy_name == "fifo" || policy_name == "timeout_batch" {
                    return Ok(Some(idx));
                }
                if policy_name == "gmp"
                    && (base == "QA" || base == "DQC" || base == "QA_CTRL" || base == "DQC_CTRL")
                {
                    return Ok(Some(idx));
                }
                if policy_name == "hoba"
                    && (res.spec.id.starts_with("QA") || res.spec.id.starts_with("DQC"))
                {
                    continue;
                }
                let next_base = self.qec_work_next_base_name(queued.job_id, work);
                let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
                let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
                let score = policies::score(
                    &self.config.policy.name,
                    &self.config.policy.params,
                    self.now,
                    queued.enqueued_at,
                    queued.seq,
                    work.duration_s.max(0.0),
                    self.base_workload(&base),
                    next_base
                        .as_deref()
                        .map(|b| self.base_workload(b))
                        .unwrap_or(0.0),
                    feeds_qa,
                    feeds_dqc,
                    self.queue_plus_running_base("QA"),
                    self.queue_plus_running_base("DQC"),
                );
                let score = if policy_name == "max_pressure" {
                    (
                        score.0 + self.qec_work_drain_priority_bonus(queued.job_id, work),
                        score.1,
                        score.2,
                    )
                } else {
                    score
                };
                match best_score {
                    None => {
                        best_score = Some(score);
                        best_idx = Some(idx);
                    }
                    Some(cur) if score > cur => {
                        best_score = Some(score);
                        best_idx = Some(idx);
                    }
                    _ => {}
                }
                continue;
            }
            let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
            let task = self.task(queued.job_id, task_idx);
            eligible_non_batch.push(idx);
            if task.stage == "DQC_CTRL_STAGE" {
                dqc_stage_candidates.push(idx);
            }
            let base = self.task_base(task);
            if policy_name == "fifo" || policy_name == "timeout_batch" {
                return Ok(Some(idx));
            }
            if policy_name == "gmp"
                && (base == "QA" || base == "DQC" || base == "QA_CTRL" || base == "DQC_CTRL")
            {
                return Ok(Some(idx));
            }
            if policy_name == "hoba"
                && (res.spec.id.starts_with("QA") || res.spec.id.starts_with("DQC"))
            {
                continue;
            }
            let next_base = self.next_stage_base(queued.job_id, task_idx);
            let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
            let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
            let score = policies::score(
                &self.config.policy.name,
                &self.config.policy.params,
                self.now,
                queued.enqueued_at,
                queued.seq,
                task.duration_s.max(0.0),
                self.base_workload(&base),
                next_base
                    .as_deref()
                    .map(|b| self.base_workload(b))
                    .unwrap_or(0.0),
                feeds_qa,
                feeds_dqc,
                self.queue_plus_running_base("QA"),
                self.queue_plus_running_base("DQC"),
            );
            let score = if policy_name == "max_pressure" {
                (
                    score.0 + self.qec_drain_priority_bonus(queued.job_id, task),
                    score.1,
                    score.2,
                )
            } else {
                score
            };
            match best_score {
                None => {
                    best_score = Some(score);
                    best_idx = Some(idx);
                }
                Some(cur) if score > cur => {
                    best_score = Some(score);
                    best_idx = Some(idx);
                }
                _ => {}
            }
        }
        if policy_name == "max_pressure"
            && self
                .config
                .policy
                .params
                .get("gate_dqc_ctrl")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            && res.spec.base == "DQC_CTRL"
            && !dqc_stage_candidates.is_empty()
        {
            let gate_min = self.policy_params_usize("gate_min_tasks", 2);
            let gate_max_wait = self
                .config
                .policy
                .params
                .get("gate_max_wait_s")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let oldest_wait = self.oldest_wait_for_resource(res);
            if dqc_stage_candidates.len() < gate_min && oldest_wait < gate_max_wait {
                let mut alt_best: Option<(usize, (f64, f64, i64))> = None;
                for idx in eligible_non_batch {
                    if dqc_stage_candidates.contains(&idx) {
                        continue;
                    }
                    let queued = &res.queue[idx];
                    if let Some(work) = queued.qec_work.as_ref() {
                        let base = self.qec_work_base_name(work);
                        let next_base = self.qec_work_next_base_name(queued.job_id, work);
                        let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
                        let feeds_dqc =
                            matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
                        let score = policies::score(
                            &self.config.policy.name,
                            &self.config.policy.params,
                            self.now,
                            queued.enqueued_at,
                            queued.seq,
                            work.duration_s.max(0.0),
                            self.base_workload(&base),
                            next_base
                                .as_deref()
                                .map(|b| self.base_workload(b))
                                .unwrap_or(0.0),
                            feeds_qa,
                            feeds_dqc,
                            self.queue_plus_running_base("QA"),
                            self.queue_plus_running_base("DQC"),
                        );
                        let score = if policy_name == "max_pressure" {
                            (
                                score.0 + self.qec_work_drain_priority_bonus(queued.job_id, work),
                                score.1,
                                score.2,
                            )
                        } else {
                            score
                        };
                        match alt_best {
                            None => alt_best = Some((idx, score)),
                            Some((_, cur)) if score > cur => alt_best = Some((idx, score)),
                            _ => {}
                        }
                        continue;
                    }
                    let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
                    let task = self.task(queued.job_id, task_idx);
                    let next_base = self.next_stage_base(queued.job_id, task_idx);
                    let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
                    let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
                    let score = policies::score(
                        &self.config.policy.name,
                        &self.config.policy.params,
                        self.now,
                        queued.enqueued_at,
                        queued.seq,
                        task.duration_s.max(0.0),
                        self.base_workload(&self.task_base(task)),
                        next_base
                            .as_deref()
                            .map(|b| self.base_workload(b))
                            .unwrap_or(0.0),
                        feeds_qa,
                        feeds_dqc,
                        self.queue_plus_running_base("QA"),
                        self.queue_plus_running_base("DQC"),
                    );
                    let score = if policy_name == "max_pressure" {
                        (
                            score.0 + self.qec_drain_priority_bonus(queued.job_id, task),
                            score.1,
                            score.2,
                        )
                    } else {
                        score
                    };
                    match alt_best {
                        None => alt_best = Some((idx, score)),
                        Some((_, cur)) if score > cur => alt_best = Some((idx, score)),
                        _ => {}
                    }
                }
                if let Some((idx, _)) = alt_best {
                    return Ok(Some(idx));
                }
                return Ok(None);
            }
        }
        if policy_name == "hoba"
            && (res.spec.id.starts_with("QA") || res.spec.id.starts_with("DQC"))
        {
            let k = 0.05;
            let mut best: Option<(usize, f64, f64)> = None;
            for idx in eligible_non_batch {
                let queued = &res.queue[idx];
                if queued.batch_stage.is_some() {
                    return Ok(Some(idx));
                }
                if let Some(work) = queued.qec_work.as_ref() {
                    let value =
                        work.duration_s.max(0.0) - k * (self.now - queued.enqueued_at).max(0.0);
                    match best {
                        None => best = Some((idx, value, queued.enqueued_at)),
                        Some((_, cur_v, cur_t))
                            if value < cur_v || (value == cur_v && queued.enqueued_at < cur_t) =>
                        {
                            best = Some((idx, value, queued.enqueued_at))
                        }
                        _ => {}
                    }
                    continue;
                }
                let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
                let task = self.task(queued.job_id, task_idx);
                let value = task.duration_s.max(0.0) - k * (self.now - queued.enqueued_at).max(0.0);
                match best {
                    None => best = Some((idx, value, queued.enqueued_at)),
                    Some((_, cur_v, cur_t))
                        if value < cur_v || (value == cur_v && queued.enqueued_at < cur_t) =>
                    {
                        best = Some((idx, value, queued.enqueued_at))
                    }
                    _ => {}
                }
            }
            return Ok(best.map(|x| x.0));
        }
        Ok(best_idx)
    }

    fn commit_batch_queue(
        &mut self,
        res_name: &str,
        members: Vec<QueuedTask>,
    ) -> Result<(), SimError> {
        if members.is_empty() {
            return Ok(());
        }
        let first = &members[0];
        let first_job_id = first.job_id;
        let first_task_idx = first.task_idx.ok_or(SimError::MissingTaskIndex)?;
        let first_task = self.task(first.job_id, first_task_idx).clone();
        let batch_stage = if first_task.stage == "QA_CTRL_PROGRAM" {
            "QA_BATCH".to_string()
        } else {
            "DQC_BATCH".to_string()
        };
        let batch_duration_s = if batch_stage == "QA_BATCH" {
            self.metadata_f64("qa_program_time_s", 17_700.0e-6).max(0.0)
        } else {
            self.metadata_f64("dqc_subjob_overhead_s", 2.0).max(0.0)
        };
        let batch_entries: Vec<(i64, usize)> = members
            .into_iter()
            .map(|q| {
                let idx = q.task_idx.ok_or(SimError::MissingTaskIndex)?;
                Ok((q.job_id, idx))
            })
            .collect::<Result<Vec<_>, SimError>>()?;
        let queued = QueuedTask {
            job_id: first_job_id,
            task_idx: None,
            qec_work: None,
            device: res_name.to_string(),
            enqueued_at: self.now,
            seq: self.next_queue_seq(),
            batch_stage: Some(batch_stage),
            batch_duration_s,
            batch_entries,
        };
        let res = self.resources.get_mut(res_name).expect("resource exists");
        res.queue.insert(0, queued);
        Ok(())
    }

    fn maybe_form_batches(&mut self) -> Result<(), SimError> {
        if !self.uses_controller_batching() {
            return Ok(());
        }
        let policy = self.controller_batch_policy_name();
        for name in self.resource_names_for_base("QA_CTRL") {
            self.maybe_form_qa_batches(&policy, &name)?;
        }
        for name in self.resource_names_for_base("DQC_CTRL") {
            self.maybe_form_dqc_batches(&policy, &name)?;
        }
        Ok(())
    }

    fn maybe_form_qa_batches(&mut self, policy: &str, res_name: &str) -> Result<(), SimError> {
        let Some(res) = self.resources.get(res_name) else {
            return Ok(());
        };
        if res
            .queue
            .iter()
            .any(|q| q.batch_stage.as_deref() == Some("QA_BATCH"))
        {
            return Ok(());
        }
        let mut qa_tasks: Vec<QueuedTask> = res
            .queue
            .iter()
            .filter(|q| {
                q.batch_stage.is_none()
                    && q.task_idx
                        .map(|idx| self.task(q.job_id, idx).stage == "QA_CTRL_PROGRAM")
                        .unwrap_or(false)
            })
            .cloned()
            .collect();
        if qa_tasks.len() <= 1 {
            return Ok(());
        }
        qa_tasks.sort_by(|a, b| {
            a.enqueued_at
                .partial_cmp(&b.enqueued_at)
                .unwrap_or(Ordering::Equal)
                .then(a.seq.cmp(&b.seq))
        });
        let cap = self.policy_params_usize("qa_max_batch_tasks", 16);
        let oldest_wait = self.oldest_wait_for_resource(res);
        let chosen: Vec<QueuedTask> = match policy {
            "timeout_batch" => {
                let max_wait = self.policy_param_f64("qa_max_wait_s", 0.010);
                if qa_tasks.len() < cap && oldest_wait < max_wait {
                    return Ok(());
                }
                qa_tasks.into_iter().take(cap).collect()
            }
            "hoba" => qa_tasks.into_iter().take(cap).collect(),
            "gmp" => {
                if oldest_wait >= self.policy_param_f64("qa_hard_timeout_s", 0.020) {
                    qa_tasks.into_iter().take(cap).collect()
                } else {
                    let lam = self
                        .qa_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("qa_program_time_s", 17_700.0e-6).max(0.0);
                    let dqc_work = self.base_workload("DQC");
                    let cpu_work = self.base_workload("CPU");
                    let pressure_factor = if dqc_work > cpu_work { 0.8 } else { 1.0 };
                    let weight = self.policy_param_f64("W_QA", 1.0) * pressure_factor;
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, qa_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    qa_tasks.into_iter().take(b_star).collect()
                }
            }
            "abo" => {
                if oldest_wait >= self.policy_param_f64("qa_hard_timeout_s", 0.020) {
                    qa_tasks.into_iter().take(cap).collect()
                } else {
                    let lam = self
                        .qa_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("qa_program_time_s", 17_700.0e-6).max(0.0);
                    let weight = self.policy_param_f64("W_QA", 1.0);
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, qa_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    qa_tasks.into_iter().take(b_star).collect()
                }
            }
            _ => return Ok(()),
        };
        self.remove_and_commit_batch(res_name, chosen)
    }

    fn maybe_form_dqc_batches(&mut self, policy: &str, res_name: &str) -> Result<(), SimError> {
        let Some(res) = self.resources.get(res_name) else {
            return Ok(());
        };
        if res
            .queue
            .iter()
            .any(|q| q.batch_stage.as_deref() == Some("DQC_BATCH"))
        {
            return Ok(());
        }
        let mut dqc_tasks: Vec<QueuedTask> = res
            .queue
            .iter()
            .filter(|q| {
                q.batch_stage.is_none()
                    && q.task_idx
                        .map(|idx| self.task(q.job_id, idx).stage == "DQC_CTRL_STAGE")
                        .unwrap_or(false)
            })
            .cloned()
            .collect();
        if dqc_tasks.len() <= 1 {
            return Ok(());
        }
        dqc_tasks.sort_by(|a, b| {
            a.enqueued_at
                .partial_cmp(&b.enqueued_at)
                .unwrap_or(Ordering::Equal)
                .then(a.seq.cmp(&b.seq))
        });
        let cap = self.policy_params_usize("dqc_max_batch_tasks", 32);
        let oldest_wait = self.oldest_wait_for_resource(res);
        let chosen = match policy {
            "timeout_batch" => {
                let max_wait = self.policy_param_f64("dqc_max_wait_s", 0.050);
                if dqc_tasks.len() < cap && oldest_wait < max_wait {
                    return Ok(());
                }
                self.cap_dqc_queued_tasks(&dqc_tasks.into_iter().take(cap).collect::<Vec<_>>())?
            }
            "hoba" => {
                self.cap_dqc_queued_tasks(&dqc_tasks.into_iter().take(cap).collect::<Vec<_>>())?
            }
            "gmp" => {
                if oldest_wait >= self.policy_param_f64("dqc_hard_timeout_s", 0.200) {
                    self.cap_dqc_queued_tasks(&dqc_tasks)?
                } else {
                    let lam = self
                        .dqc_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("dqc_subjob_overhead_s", 2.0).max(0.0);
                    let dqc_work = self.base_workload("DQC");
                    let cpu_work = self.base_workload("CPU");
                    let weight = self.policy_param_f64("W_DQC", 1.0)
                        * if dqc_work < 0.5 * cpu_work { 1.2 } else { 0.9 };
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, dqc_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    self.cap_dqc_queued_tasks(
                        &dqc_tasks.into_iter().take(b_star).collect::<Vec<_>>(),
                    )?
                }
            }
            "abo" => {
                if oldest_wait >= self.policy_param_f64("dqc_hard_timeout_s", 0.200) {
                    self.cap_dqc_queued_tasks(&dqc_tasks)?
                } else {
                    let lam = self
                        .dqc_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("dqc_subjob_overhead_s", 2.0).max(0.0);
                    let weight = self.policy_param_f64("W_DQC", 1.0);
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, dqc_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    self.cap_dqc_queued_tasks(
                        &dqc_tasks.into_iter().take(b_star).collect::<Vec<_>>(),
                    )?
                }
            }
            _ => return Ok(()),
        };
        if chosen.len() <= 1 {
            return Ok(());
        }
        self.remove_and_commit_batch(res_name, chosen)
    }

    fn cap_dqc_queued_tasks(&self, tasks: &[QueuedTask]) -> Result<Vec<QueuedTask>, SimError> {
        let mut chosen: Vec<QueuedTask> = Vec::new();
        let mut total_exec: i64 = 0;
        let mut total_pred: f64 = 0.0;
        let max_exec = self
            .config
            .policy
            .params
            .get("dqc_max_total_exec")
            .and_then(|v| v.as_i64())
            .unwrap_or(2_000_000);
        let max_pred = self
            .config
            .policy
            .params
            .get("dqc_max_batch_pred_time_s")
            .and_then(|v| v.as_f64());
        for queued in tasks {
            let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
            let task = self.task(queued.job_id, task_idx);
            let n_exec = Self::task_meta_i64(task, "dqc_batch_exec_units", 0).max(0);
            let pred = Self::task_meta_f64(task, "dqc_batch_pred_s", 0.0).max(0.0);
            if total_exec + n_exec > max_exec {
                break;
            }
            if let Some(limit) = max_pred {
                if total_pred + pred > limit {
                    break;
                }
            }
            total_exec += n_exec;
            total_pred += pred;
            chosen.push(queued.clone());
        }
        Ok(chosen)
    }

    fn remove_and_commit_batch(
        &mut self,
        res_name: &str,
        members: Vec<QueuedTask>,
    ) -> Result<(), SimError> {
        if members.len() <= 1 {
            return Ok(());
        }
        let keys: HashSet<(i64, Option<usize>, u64)> = members
            .iter()
            .map(|q| (q.job_id, q.task_idx, q.seq))
            .collect();
        let removed = {
            let res = self.resources.get_mut(res_name).expect("resource exists");
            let mut taken: Vec<QueuedTask> = Vec::new();
            let mut keep: Vec<QueuedTask> = Vec::with_capacity(res.queue.len());
            for q in res.queue.drain(..) {
                if keys.contains(&(q.job_id, q.task_idx, q.seq)) {
                    taken.push(q);
                } else {
                    keep.push(q);
                }
            }
            res.queue = keep;
            taken.sort_by(|a, b| {
                a.enqueued_at
                    .partial_cmp(&b.enqueued_at)
                    .unwrap_or(Ordering::Equal)
                    .then(a.seq.cmp(&b.seq))
            });
            taken
        };
        self.commit_batch_queue(res_name, removed)
    }

    fn dispatch_all(&mut self) -> Result<(), SimError> {
        let mut progressed = true;
        while progressed {
            progressed = false;
            self.maybe_form_batches()?;
            let resource_indices = self.resource_order.clone();
            for res_idx in resource_indices {
                loop {
                    let choice_idx = {
                        let res_ref = self.resources.get_idx(res_idx).expect("resource exists");
                        if res_ref.queue.is_empty() {
                            None
                        } else {
                            self.select_queue_index(res_ref)?
                        }
                    };
                    let Some(idx) = choice_idx else { break };
                    let queued = {
                        let res_mut = self
                            .resources
                            .get_mut_idx(res_idx)
                            .expect("resource exists");
                        remove_queued(&mut res_mut.queue, idx)
                    };
                    let name = self
                        .resources
                        .name(res_idx)
                        .expect("resource exists")
                        .to_string();
                    self.start_task(&name, queued)?;
                    progressed = true;
                }
            }
        }
        Ok(())
    }

    fn qec_work_capacity_units(&self, work: &QecWork) -> f64 {
        match self.qec_work_base_kind(work) {
            BaseKind::Cpu | BaseKind::Gpu => work.mem_gb.max(0.0),
            BaseKind::Qa | BaseKind::Dqc => work.qubits.max(0) as f64,
            _ => 1.0,
        }
    }

    fn on_qec_work_start_side_effects(&mut self, work: &QecWork) {
        if work.is_tx() {
            self.qec_typed_buffers_used = true;
            self.qec_buffer_inflight_bytes += work.payload_bytes.max(0);
            self.qec_buffer_peak_bytes = self
                .qec_buffer_peak_bytes
                .max(self.qec_buffer_inflight_bytes);
        }
    }

    fn on_qec_work_finish_side_effects(&mut self, work: &QecWork) {
        if work.is_tx() {
            self.qec_buffer_inflight_bytes =
                (self.qec_buffer_inflight_bytes - work.payload_bytes.max(0)).max(0);
        }
    }

    fn add_qec_work_metrics(&mut self, work: &QecWork, duration_s: f64, wait_s: f64) {
        self.qec_metrics.add(work.kind, duration_s, wait_s);
    }

    fn flush_qec_metrics(&mut self) {
        if !self.qec_metrics.used {
            return;
        }
        for idx in 0..6 {
            let count = self.qec_metrics.count[idx];
            let service = self.qec_metrics.service_s[idx];
            let wait = self.qec_metrics.wait_s[idx];
            if count == 0 && service <= 0.0 && wait <= 0.0 {
                continue;
            }
            let stage = QecMetrics::stage_name(idx);
            *self.stage_count.entry(stage.to_string()).or_insert(0) += count;
            *self
                .stage_service_time_s
                .entry(stage.to_string())
                .or_insert(0.0) += service;
            *self
                .stage_wait_time_s
                .entry(stage.to_string())
                .or_insert(0.0) += wait;
        }
        if self.qec_typed_buffers_used {
            let peak_bytes = self.qec_buffer_peak_bytes.max(0);
            let peak_gb = (peak_bytes as f64) / 1e9;
            let buf_peak = self
                .subroutine_buffer_peak_bytes
                .entry("qec".to_string())
                .or_insert(0);
            *buf_peak = (*buf_peak).max(peak_bytes);
            let mem_peak = self
                .subroutine_memory_peak_gb
                .entry("qec".to_string())
                .or_insert(0.0);
            *mem_peak = (*mem_peak).max(peak_gb);
        }
    }

    fn start_qec_work(
        &mut self,
        res_name: &str,
        queued: QueuedTask,
        work: QecWork,
    ) -> Result<(), SimError> {
        let base_kind = self.qec_work_base_kind(&work);
        if base_kind == BaseKind::Dqc {
            self.reserve_dqc_qubits(res_name, work.qubits, queued.job_id)?;
        }
        let duration_s = work.duration_s.max(0.0);
        let res = self.resources.get_mut(res_name).expect("resource exists");
        res.devices_in_use += 1;
        if matches!(base_kind, BaseKind::Cpu | BaseKind::Gpu) {
            res.memory_in_use_gb += work.mem_gb.max(0.0);
        } else if base_kind == BaseKind::Qa && res.spec.qubits > 0 && work.qubits > 0 {
            res.qubits_in_use += work.qubits;
        }
        self.on_qec_work_start_side_effects(&work);
        self.add_qec_work_metrics(&work, duration_s, (self.now - queued.enqueued_at).max(0.0));
        *self
            .device_busy_s
            .entry(queued.device.clone())
            .or_insert(0.0) += duration_s * self.qec_work_capacity_units(&work).max(0.0);
        self.schedule_event(
            self.now + duration_s,
            EventKind::QecDone,
            queued.job_id,
            None,
            Some(work),
            Vec::new(),
            String::new(),
        );
        self.record_resource_busy_until(res_name, self.now + duration_s);
        Ok(())
    }

    fn start_task(&mut self, res_name: &str, queued: QueuedTask) -> Result<(), SimError> {
        if let Some(batch_stage) = queued.batch_stage.clone() {
            let duration_s = queued.batch_duration_s.max(0.0);
            let res = self.resources.get_mut(res_name).expect("resource exists");
            res.devices_in_use += 1;
            *self.stage_count.entry(batch_stage.clone()).or_insert(0) += 1;
            *self
                .stage_service_time_s
                .entry(batch_stage.clone())
                .or_insert(0.0) += duration_s;
            *self
                .stage_wait_time_s
                .entry(batch_stage.clone())
                .or_insert(0.0) += (self.now - queued.enqueued_at).max(0.0);
            *self.batch_count.entry(batch_stage).or_insert(0) += 1;
            *self
                .device_busy_s
                .entry(res_name.to_string())
                .or_insert(0.0) += duration_s;
            self.schedule_event(
                self.now + duration_s,
                EventKind::BatchDone,
                queued.job_id,
                None,
                None,
                queued.batch_entries,
                res_name.to_string(),
            );
            self.record_resource_busy_until(res_name, self.now + duration_s);
        } else {
            if let Some(work) = queued.qec_work.clone() {
                return self.start_qec_work(res_name, queued, work);
            }
            let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
            let task = self.task(queued.job_id, task_idx).clone();
            let base_kind = self.task_base_kind(&task);
            let mut duration_s =
                if task.meta.contains_key("route_src") && task.meta.contains_key("route_dst") {
                    self.tx_duration_for_binding(queued.job_id, &task, &queued.device)
                } else {
                    task.duration_s.max(0.0)
                };
            if matches!(
                task.stage.as_str(),
                "COMPILATION_ANALYZE" | "COMPILATION_ROUTE"
            ) {
                duration_s = task
                    .meta
                    .get("compilation_uncached_duration_s")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(duration_s)
                    .max(0.0);
                if self.compilation_cache_hit_for_task(queued.job_id, &task) {
                    duration_s *= self.config.runtime.compilation.cache_hit_factor.max(0.0);
                }
            }
            duration_s = self.qec_full_stage_prepare_dqc_duration(
                queued.job_id,
                task_idx,
                &task,
                duration_s,
            );
            duration_s =
                self.qec_fluid_prepare_duration(queued.job_id, task_idx, &task, duration_s);
            if base_kind == BaseKind::Dqc {
                self.reserve_dqc(res_name, &task, queued.job_id)?;
            }
            let res = self.resources.get_mut(res_name).expect("resource exists");
            res.devices_in_use += 1;
            if matches!(base_kind, BaseKind::Cpu | BaseKind::Gpu) {
                res.memory_in_use_gb += task.mem_gb.max(0.0);
            } else if base_kind == BaseKind::Qa && res.spec.qubits > 0 && task.qubits > 0 {
                res.qubits_in_use += task.qubits;
            }
            self.on_task_start_side_effects(&task);
            *self.stage_count.entry(task.stage.clone()).or_insert(0) += 1;
            *self
                .stage_service_time_s
                .entry(task.stage.clone())
                .or_insert(0.0) += duration_s;
            *self
                .stage_wait_time_s
                .entry(task.stage.clone())
                .or_insert(0.0) += (self.now - queued.enqueued_at).max(0.0);
            *self
                .device_busy_s
                .entry(queued.device.clone())
                .or_insert(0.0) += duration_s * self.capacity_units_for_task(&task).max(0.0);
            self.schedule_event(
                self.now + duration_s,
                EventKind::Done,
                queued.job_id,
                Some(task_idx),
                None,
                Vec::new(),
                String::new(),
            );
            self.record_resource_busy_until(&queued.device, self.now + duration_s);
        }
        Ok(())
    }

    fn free_task_capacity(&mut self, job_id: i64, task_idx: usize, task: &NativeStageTask) {
        let actual_device = self
            .task_bound_device
            .get(&(job_id, task_idx))
            .cloned()
            .unwrap_or_else(|| task.device.clone());
        if let Some(res) = self.resources.get_mut(&actual_device) {
            if res.devices_in_use > 0 {
                res.devices_in_use -= 1;
            }
            let base = res.spec.base.clone();
            if base == "CPU" || base == "GPU" {
                res.memory_in_use_gb = (res.memory_in_use_gb - task.mem_gb.max(0.0)).max(0.0);
            } else if base == "QA" && res.spec.qubits > 0 && task.qubits > 0 {
                res.qubits_in_use = (res.qubits_in_use - task.qubits.max(0)).max(0);
            }
        }
    }

    fn free_qec_work_capacity(&mut self, work: &QecWork) {
        let base_kind = self.qec_work_base_kind(work);
        if let Some(res) = self.resources.get_mut(&work.device) {
            if res.devices_in_use > 0 {
                res.devices_in_use -= 1;
            }
            if matches!(base_kind, BaseKind::Cpu | BaseKind::Gpu) {
                res.memory_in_use_gb = (res.memory_in_use_gb - work.mem_gb.max(0.0)).max(0.0);
            } else if base_kind == BaseKind::Qa && res.spec.qubits > 0 && work.qubits > 0 {
                res.qubits_in_use = (res.qubits_in_use - work.qubits.max(0)).max(0);
            }
        }
    }

    fn handle_batch_done(
        &mut self,
        entries: &[(i64, usize)],
        resource_name: &str,
    ) -> Result<(), SimError> {
        if let Some(res) = self.resources.get_mut(resource_name) {
            if res.devices_in_use > 0 {
                res.devices_in_use -= 1;
            }
        }
        for (job_id, task_idx) in entries {
            if let Some(next_idx) = self.next_task_index(*job_id, *task_idx) {
                self.enqueue_task(*job_id, next_idx)?;
            } else {
                self.finalize_job_completion(*job_id);
            }
        }
        Ok(())
    }

    fn handle_qec_work_done(&mut self, job_id: i64, work: QecWork) -> Result<(), SimError> {
        self.on_qec_work_finish_side_effects(&work);
        self.free_qec_work_capacity(&work);
        match work.kind {
            QecWorkKind::DqcRound => {
                self.job_dqc_release_pending.insert(job_id, true);
                let stages = self.qec_handle_after_dqc(job_id);
                for st in stages {
                    if st == "DQC" {
                        self.enqueue_qec_dqc_round(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                        )?;
                    } else {
                        self.enqueue_qec_stage(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                            st,
                        )?;
                    }
                }
            }
            QecWorkKind::Readout
            | QecWorkKind::SyndromeTx
            | QecWorkKind::Decode
            | QecWorkKind::FeedbackTx => {
                let next = match work.kind {
                    QecWorkKind::Readout => "QEC_SYNDROME_TX",
                    QecWorkKind::SyndromeTx => "QEC_DECODE",
                    QecWorkKind::Decode => "QEC_FEEDBACK_TX",
                    QecWorkKind::FeedbackTx => "QEC_CTRL_APPLY",
                    _ => unreachable!(),
                };
                self.enqueue_qec_stage(
                    job_id,
                    work.pipeline_idx,
                    &work.dqc_device,
                    work.dqc_qubits,
                    next,
                )?;
            }
            QecWorkKind::CtrlApply => {
                let (stages, advance_pipeline) = self.qec_handle_after_apply(job_id);
                for st in stages {
                    if st == "DQC" {
                        self.enqueue_qec_dqc_round(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                        )?;
                    } else {
                        self.enqueue_qec_stage(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                            st,
                        )?;
                    }
                }
                if advance_pipeline {
                    if let Some(next_idx) = self.next_task_index(job_id, work.pipeline_idx) {
                        self.enqueue_task(job_id, next_idx)?;
                    } else {
                        self.release_pending_dqc_if_any(job_id)?;
                        self.finalize_job_completion(job_id);
                    }
                }
            }
        }
        Ok(())
    }

    fn handle_done(&mut self, job_id: i64, task_idx: usize) -> Result<(), SimError> {
        let task = self.task(job_id, task_idx).clone();
        self.on_task_finish_side_effects(&task);
        self.qec_fluid_on_dqc_finish(job_id, task_idx, &task);
        self.free_task_capacity(job_id, task_idx, &task);
        if task.stage == "COMPILATION_IR_TX" {
            let chain_key = task
                .meta
                .get("compilation_chain_key")
                .and_then(|v| v.as_i64())
                .unwrap_or(-1);
            let hit = self
                .compilation_chain_hit
                .get(&(job_id, chain_key))
                .copied()
                .unwrap_or(false);
            if let Some(job) = self.jobs_by_id.get_mut(&job_id) {
                let runs = job
                    .meta
                    .get("compilation_runs")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    + 1;
                job.meta.insert(
                    "compilation_runs".to_string(),
                    serde_json::Value::from(runs),
                );
                job.meta.insert(
                    "compilation_cache_hit".to_string(),
                    serde_json::Value::from(hit),
                );
                if hit {
                    let hits = job
                        .meta
                        .get("compilation_cache_hits")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0)
                        + 1;
                    job.meta.insert(
                        "compilation_cache_hits".to_string(),
                        serde_json::Value::from(hits),
                    );
                }
            }
        }
        if task.stage == "RECV_QA" {
            let skip = self.quality_should_skip_dqc(job_id);
            self.job_skip_dqc.insert(job_id, skip);
        }

        let stage_kind = Self::task_stage_kind(&task);
        if self.qec_is_full_stage()
            && matches!(
                stage_kind,
                StageKind::QecReadout
                    | StageKind::QecSyndromeTx
                    | StageKind::QecDecode
                    | StageKind::QecFeedbackTx
                    | StageKind::QecCtrlApply
            )
        {
            return self.handle_qec_stage_done(job_id, task_idx, &task);
        }
        if self.qec_is_full_stage() && stage_kind == StageKind::Dqc {
            return self.handle_full_stage_dqc_done(job_id, task_idx, &task);
        }

        let next_stage = self
            .next_stage_name(job_id, task_idx)
            .map(|s| s.to_string());

        if stage_kind == StageKind::Dqc {
            let hold_until_ctrl_readout = self.config.runtime.qec.enabled
                && (next_stage.as_deref() == Some("DQC_CTRL_READOUT")
                    || next_stage
                        .as_deref()
                        .map(|s| s.starts_with("QEC_"))
                        .unwrap_or(false));
            if hold_until_ctrl_readout {
                self.job_dqc_release_pending.insert(job_id, true);
            } else {
                let dqc_device = self
                    .task_bound_device
                    .get(&(job_id, task_idx))
                    .cloned()
                    .unwrap_or_else(|| task.device.clone());
                self.release_dqc(&dqc_device, job_id)?;
            }
        } else if task.stage == "DQC_CTRL_READOUT" {
            self.release_pending_dqc_if_any(job_id)?;
        }

        let mut next_idx_opt = self.next_task_index(job_id, task_idx);
        while let Some(next_idx) = next_idx_opt {
            let next_stage = self.task(job_id, next_idx).stage.as_str();
            if self.job_skip_dqc.get(&job_id).copied().unwrap_or(false)
                && matches!(
                    next_stage,
                    "TRANSFORM"
                        | "SEND_DQC"
                        | "DQC_CTRL_STAGE"
                        | "DQC"
                        | "DQC_CTRL_READOUT"
                        | "RECV_DQC"
                )
            {
                next_idx_opt = self.next_task_index(job_id, next_idx);
                continue;
            }
            break;
        }
        if let Some(next_idx) = next_idx_opt {
            self.enqueue_task(job_id, next_idx)?;
        } else {
            self.release_pending_dqc_if_any(job_id)?;
            self.finalize_job_completion(job_id);
        }
        Ok(())
    }
}
