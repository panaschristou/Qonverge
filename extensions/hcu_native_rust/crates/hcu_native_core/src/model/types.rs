use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeNodeSpec {
    pub id: String,
    pub base: String,
    pub num_devices: usize,
    pub memory_gb: f64,
    pub qubits: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeEdgeSpec {
    pub src: String,
    pub dst: String,
    pub latency_s: f64,
    #[serde(rename = "bandwidth_Bps")]
    pub bandwidth_bps: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeGraphSpec {
    pub nodes: Vec<NativeNodeSpec>,
    pub edges: Vec<NativeEdgeSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeSimConfig {
    pub horizon_s: f64,
    pub seed: u64,
    pub dqc_allocation_mode: String,
    pub dqc_partition_count: usize,
    pub dqc_partition_qubits: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativePolicyConfig {
    pub name: String,
    #[serde(default)]
    pub params: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeCompilationConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub variant: String,
    #[serde(default)]
    pub compile_device: String,
    #[serde(default)]
    pub per_dqc: bool,
    #[serde(default)]
    pub cache_enabled: bool,
    #[serde(default)]
    pub cache_hit_rate: f64,
    #[serde(default)]
    pub cache_hit_factor: f64,
    #[serde(default)]
    pub compile_error_budget: f64,
    #[serde(default)]
    pub max_2q_gate_count: i64,
    #[serde(default)]
    pub max_depth: i64,
    #[serde(default)]
    pub target_basis_size: i64,
    #[serde(default)]
    pub routing_heuristic: String,
    #[serde(default)]
    pub approximation_level: f64,
    #[serde(default)]
    pub calibration_change_rate: f64,
    #[serde(default)]
    pub parameter_only_recompile: bool,
    #[serde(default)]
    pub topology_signature: String,
    #[serde(default)]
    pub calibration_signature: String,
    #[serde(default)]
    pub structure_signature: String,
    #[serde(default)]
    pub output_depth_factor: f64,
    #[serde(default)]
    pub output_2q_gate_factor: f64,
    #[serde(default)]
    pub accelerator_mode: String,
    #[serde(default)]
    pub compile_workers: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeQEMConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub variant: String,
    #[serde(default)]
    pub calibration_device: String,
    #[serde(default)]
    pub apply_device: String,
    #[serde(default)]
    pub calibrate_once: bool,
    #[serde(default)]
    pub execution_multiplier: f64,
    #[serde(default)]
    pub sample_overhead: f64,
    #[serde(default)]
    pub variance_overhead: f64,
    #[serde(default)]
    pub bias_reduction: f64,
    #[serde(default)]
    pub target_confidence: f64,
    #[serde(default)]
    pub noise_drift_rate: f64,
    #[serde(default)]
    pub calibration_refresh_s: f64,
    #[serde(default)]
    pub stabilization_overhead_s: f64,
    #[serde(default)]
    pub calibration_failure_rate: f64,
    #[serde(default)]
    pub dynamic_circuit: bool,
    #[serde(default)]
    pub measurement_channel_factor: f64,
    #[serde(default)]
    pub crosstalk_factor: f64,
    #[serde(default)]
    pub logical_qem: bool,
    #[serde(default)]
    pub logical_noise_scale: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeCircuitCuttingConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub variant: String,
    #[serde(default)]
    pub optimizer_device: String,
    #[serde(default)]
    pub reconstruction_device: String,
    #[serde(default)]
    pub precompute_once: bool,
    #[serde(default)]
    pub execution_model: String,
    #[serde(default)]
    pub scheduling_mode: String,
    #[serde(default)]
    pub qpd_gamma: f64,
    #[serde(default)]
    pub max_gamma: f64,
    #[serde(default)]
    pub cut_search_timeout_s: f64,
    #[serde(default)]
    pub max_backjumps: i64,
    #[serde(default)]
    pub gate_lo: bool,
    #[serde(default)]
    pub wire_lo: bool,
    #[serde(default)]
    pub distributed_reconstruction: bool,
    #[serde(default)]
    pub reconstruction_workers: i64,
    #[serde(default)]
    pub fanin_tree_depth: i64,
    #[serde(default)]
    #[serde(rename = "shuffle_bandwidth_Bps")]
    pub shuffle_bandwidth_bps: f64,
    #[serde(default)]
    pub fragment_heterogeneity: f64,
    #[serde(default)]
    pub hardware_max_qubits: i64,
    #[serde(default)]
    pub hardware_max_depth: i64,
    #[serde(default)]
    pub fidelity_budget: f64,
    #[serde(default)]
    pub qaoa_sampling_mode: bool,
    #[serde(default)]
    pub shot_allocation_strategy: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeQECConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub full_stage_executor: String,
    #[serde(default)]
    pub rounds: i64,
    #[serde(default)]
    pub cycle_s: f64,
    #[serde(default = "default_qec_interval_scope")]
    pub interval_scope: String,
    #[serde(default = "default_qec_interval_batch_executions")]
    pub interval_batch_executions: i64,
    #[serde(default)]
    pub ctrl_readout_s: f64,
    #[serde(default)]
    pub decode_s: f64,
    #[serde(default)]
    pub ctrl_apply_s: f64,
    #[serde(default)]
    pub syndrome_bytes: i64,
    #[serde(default)]
    pub feedback_bytes: i64,
    #[serde(default = "default_qec_backlog_limit")]
    pub backlog_limit: i64,
    #[serde(default = "default_qec_decode_batch_syndromes")]
    pub decode_batch_syndromes: i64,
    #[serde(default = "default_qec_decode_scale")]
    pub decode_scale: f64,
    #[serde(default = "default_qec_transfer_scale")]
    pub transfer_scale: f64,
    #[serde(default = "default_qec_controller_scale")]
    pub controller_scale: f64,
    #[serde(default)]
    pub neural_model_load_s: f64,
    #[serde(default = "default_qec_decode_reference_syndromes")]
    pub decode_reference_syndromes: i64,
    #[serde(default = "default_qec_decode_reference_distance")]
    pub decode_reference_distance: i64,
    #[serde(default = "default_qec_bp_iterations")]
    pub bp_iterations: i64,
    #[serde(default = "default_qec_neural_model_params_m")]
    pub neural_model_params_m: f64,
    #[serde(default)]
    pub fluid_reference_active_dqc: i64,
    #[serde(default)]
    pub fluid_max_rho: f64,
    #[serde(default)]
    pub decoder: String,
    #[serde(default)]
    pub decode_device: String,
    #[serde(default)]
    pub compute_mode: String,
    #[serde(default)]
    pub machine_provider: String,
    #[serde(default)]
    pub allocation_profile: String,
    #[serde(default)]
    pub decoder_provider: String,
    #[serde(default)]
    pub decoder_backend: String,
    #[serde(default)]
    pub calibration_version: String,
    #[serde(default = "default_qec_physical_error")]
    pub physical_error: f64,
    #[serde(default)]
    pub calibrated_decode_intercept_s: f64,
    #[serde(default)]
    pub calibrated_decode_distance_exp: f64,
    #[serde(default)]
    pub calibrated_decode_rounds_exp: f64,
    #[serde(default)]
    pub calibrated_decode_batch_exp: f64,
    #[serde(default)]
    pub calibrated_decode_physical_error_exp: f64,
    #[serde(default)]
    pub calibrated_decode_unit_kind: String,
    #[serde(default)]
    pub calibrated_decode_source: String,
    #[serde(default)]
    pub calibrated_add_neural_model_load: bool,
    #[serde(default)]
    pub code_family: String,
    #[serde(default)]
    pub code_distance: i64,
    #[serde(default = "default_qec_syndrome_bits_per_check")]
    pub syndrome_bits_per_check: f64,
    #[serde(default = "default_qec_feedback_bits_per_data_qubit")]
    pub feedback_bits_per_data_qubit: f64,
    #[serde(default)]
    pub code_rate: f64,
    #[serde(default)]
    pub code_instances: i64,
    #[serde(default)]
    pub code_data_qubits: i64,
    #[serde(default)]
    pub code_checks: i64,
    #[serde(default)]
    pub hgp_n1: i64,
    #[serde(default)]
    pub hgp_k1: i64,
    #[serde(default)]
    pub hgp_n2: i64,
    #[serde(default)]
    pub hgp_k2: i64,
    #[serde(default)]
    pub window_rounds: i64,
    #[serde(default)]
    pub overlap_rounds: i64,
    #[serde(default)]
    pub commit_delay_rounds: i64,
    #[serde(default = "default_qec_parallel_windows")]
    pub parallel_windows: i64,
    #[serde(default)]
    pub stream_latency_s: f64,
    #[serde(default)]
    pub feedforward_delay_s: f64,
    #[serde(default)]
    pub decoder_timeout_s: f64,
    #[serde(default)]
    pub logical_error_per_round: f64,
    #[serde(default = "default_qec_speculation_accuracy")]
    pub speculation_accuracy: f64,
    #[serde(default)]
    pub misprediction_penalty_s: f64,
    #[serde(default)]
    pub bp_osd_order: i64,
    #[serde(default)]
    pub check_weight: i64,
    #[serde(default)]
    pub variable_degree: i64,
    #[serde(default)]
    pub syndrome_circuit_depth: i64,
    #[serde(default)]
    pub ancilla_qubits: i64,
    #[serde(default)]
    pub loss_detection_rate: f64,
    #[serde(default)]
    pub erasure_conversion_gain: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeArrivalConfig {
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub horizon_s: f64,
    #[serde(default)]
    pub rate_per_s: f64,
    #[serde(default)]
    pub mmpp_lambda0: f64,
    #[serde(default)]
    pub mmpp_lambda1: f64,
    #[serde(default)]
    pub mmpp_q01: f64,
    #[serde(default)]
    pub mmpp_q10: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeQualityConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub p1: f64,
    #[serde(default)]
    pub threshold: f64,
    #[serde(default)]
    pub mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativePlanningConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub rule: String,
    #[serde(default)]
    pub max_tasks: i64,
    #[serde(default)]
    pub max_total_exec: i64,
    #[serde(default)]
    pub max_batch_pred_time_s: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeRuntimeConfig {
    #[serde(default)]
    pub compilation: NativeCompilationConfig,
    #[serde(default)]
    pub qem: NativeQEMConfig,
    #[serde(default)]
    pub cutting: NativeCircuitCuttingConfig,
    #[serde(default)]
    pub qec: NativeQECConfig,
    #[serde(default)]
    pub arrival: NativeArrivalConfig,
    #[serde(default)]
    pub quality: NativeQualityConfig,
    #[serde(default)]
    pub planning: NativePlanningConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeStageTask {
    pub stage: String,
    pub device: String,
    pub duration_s: f64,
    #[serde(default)]
    pub mem_gb: f64,
    #[serde(default)]
    pub qubits: i64,
    #[serde(default)]
    pub payload_bytes: i64,
    #[serde(default)]
    pub stage_id: i32,
    #[serde(default)]
    pub device_base_id: i32,
    #[serde(default)]
    pub meta: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeJobSpec {
    pub job_id: i64,
    pub arrive_time_s: f64,
    pub workload: String,
    pub tasks: Vec<NativeStageTask>,
    #[serde(default)]
    pub meta: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawDqcPubSpec {
    #[serde(default)]
    pub pub_id: String,
    #[serde(default)]
    pub protected_lifetime_us: f64,
    #[serde(default = "default_one_i64")]
    pub shots: i64,
    #[serde(default)]
    pub setup_s: f64,
    #[serde(default)]
    pub readout_reset_s: f64,
    #[serde(default)]
    pub inter_pub_gap_s: f64,
    #[serde(default)]
    pub resource_occupied_s: Option<f64>,
    #[serde(default = "default_one_i64")]
    pub parameter_bindings: i64,
    #[serde(default = "default_one_i64")]
    pub observable_groups: i64,
    #[serde(default = "default_true")]
    pub qec_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawJobSpec {
    pub job_id: i64,
    #[serde(default)]
    pub arrive_time_s: f64,
    #[serde(default)]
    pub workload: String,
    #[serde(default)]
    pub meta: HashMap<String, serde_json::Value>,

    #[serde(default)]
    pub qa_in_bytes: i64,
    #[serde(default)]
    pub qa_out_bytes: i64,
    #[serde(default)]
    pub dqc_in_bytes: i64,
    #[serde(default)]
    pub dqc_out_bytes: i64,

    #[serde(default)]
    pub qa_shots: i64,
    #[serde(default)]
    pub qa_logical_qubits: i64,

    #[serde(default)]
    pub dqc_num_circuits: i64,
    #[serde(default)]
    pub dqc_shots: i64,
    #[serde(default)]
    pub dqc_pubs: Option<Vec<RawDqcPubSpec>>,
    #[serde(default)]
    pub dqc_circuit_len_us: f64,
    #[serde(default)]
    pub dqc_logical_qubits: i64,
    #[serde(default)]
    pub dqc_depth: Option<i64>,
    #[serde(default)]
    pub param_count: Option<i64>,
    #[serde(default)]
    pub classical_mem_gb: f64,
    #[serde(default)]
    pub gate_count_1q: Option<i64>,
    #[serde(default)]
    pub gate_count_2q: Option<i64>,

    #[serde(default)]
    pub t_pre_cpu_s: f64,
    #[serde(default)]
    pub t_mid_cpu_s: f64,
    #[serde(default)]
    pub t_transform_cpu_s: f64,
    #[serde(default)]
    pub t_post_cpu_s: f64,

    #[serde(default)]
    pub pre_ops: Option<f64>,
    #[serde(default)]
    pub mid_ops: Option<f64>,
    #[serde(default)]
    pub transform_ops: Option<f64>,
    #[serde(default)]
    pub post_ops: Option<f64>,

    #[serde(default)]
    pub t_pre_gpu_s: Option<f64>,
    #[serde(default)]
    pub t_mid_gpu_s: Option<f64>,
    #[serde(default)]
    pub t_transform_gpu_s: Option<f64>,
    #[serde(default)]
    pub t_post_gpu_s: Option<f64>,

    #[serde(default)]
    pub pipeline: Option<Vec<String>>,
    #[serde(default)]
    pub classical_devices: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeReservationTraceRow {
    pub commit_idx: usize,
    pub source: String,
    pub stage_signature: String,
    pub resource: String,
    pub stage: String,
    pub job_id: i64,
    #[serde(default)]
    pub task_idx: Option<usize>,
    pub seq: u64,
    pub enqueued_s: f64,
    pub start_s: f64,
    pub done_s: f64,
    pub wait_s: f64,
    pub duration_s: f64,
    pub lane: usize,
    pub demand: f64,
    pub queue_area_s: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeConfig {
    pub schema_version: u64,
    pub graph: NativeGraphSpec,
    pub sim: NativeSimConfig,
    pub policy: NativePolicyConfig,
    #[serde(default)]
    pub runtime: NativeRuntimeConfig,
    #[serde(default)]
    pub metadata: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeSummary {
    pub engine: String,
    pub schema_version: u64,
    pub jobs_submitted: usize,
    pub jobs_completed: usize,
    #[serde(default)]
    pub job_end_s: HashMap<String, f64>,
    #[serde(default)]
    pub qec_start_s: HashMap<String, f64>,
    #[serde(default)]
    pub qec_final_apply_s: HashMap<String, f64>,
    pub total_time_s: f64,
    pub throughput_jobs_per_s: f64,
    pub policy: String,
    pub makespan_mean_s: f64,
    pub makespan_p50_s: f64,
    pub makespan_p95_s: f64,
    pub makespan_p99_s: f64,
    pub notes: Vec<String>,
    pub stage_count: HashMap<String, usize>,
    pub batch_count: HashMap<String, usize>,
    pub device_busy_s: HashMap<String, f64>,
    pub busy_by_base: HashMap<String, f64>,
    pub util_by_base: HashMap<String, f64>,
    pub util_cap_by_base: HashMap<String, f64>,
    pub avg_q_by_base: HashMap<String, f64>,
    pub stage_service_time_s: HashMap<String, f64>,
    pub stage_wait_time_s: HashMap<String, f64>,
    pub orchestration_time_s: f64,
    pub subroutine_service_time_s: HashMap<String, f64>,
    pub subroutine_wait_time_s: HashMap<String, f64>,
    pub qec_stage_bottleneck_service: String,
    pub qec_stage_bottleneck_wait: String,
    pub qec_fluid_stall_overhead_s: f64,
    pub qec_fluid_rounds_total: f64,
    pub qec_fluid_service_equiv_s: HashMap<String, f64>,
    pub qec_fluid_rho: HashMap<String, f64>,
    pub qec_fluid_rho_peak: HashMap<String, f64>,
    pub qec_fluid_active_dqc_peak: usize,
    pub subroutine_memory_peak_gb: HashMap<String, f64>,
    pub subroutine_buffer_peak_bytes: HashMap<String, i64>,
    #[serde(default)]
    pub qec_debug_counters: HashMap<String, u64>,
    #[serde(default)]
    pub reservation_trace_metadata: HashMap<String, serde_json::Value>,
    #[serde(default)]
    pub reservation_trace: Vec<NativeReservationTraceRow>,
}

fn default_qec_backlog_limit() -> i64 {
    2
}

fn default_qec_parallel_windows() -> i64 {
    1
}

fn default_qec_syndrome_bits_per_check() -> f64 {
    1.0
}

fn default_qec_feedback_bits_per_data_qubit() -> f64 {
    1.0
}

fn default_qec_interval_scope() -> String {
    "stage".to_string()
}

fn default_qec_interval_batch_executions() -> i64 {
    1
}

fn default_qec_decode_batch_syndromes() -> i64 {
    1
}

fn default_qec_decode_scale() -> f64 {
    1.0
}

fn default_qec_transfer_scale() -> f64 {
    1.0
}

fn default_qec_controller_scale() -> f64 {
    1.0
}

fn default_qec_physical_error() -> f64 {
    0.001
}

fn default_qec_decode_reference_syndromes() -> i64 {
    256
}

fn default_qec_decode_reference_distance() -> i64 {
    5
}

fn default_qec_bp_iterations() -> i64 {
    20
}

fn default_qec_neural_model_params_m() -> f64 {
    5.0
}

fn default_qec_speculation_accuracy() -> f64 {
    1.0
}

fn default_one_i64() -> i64 {
    1
}

fn default_true() -> bool {
    true
}
