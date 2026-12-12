//! Quantum error-correction configuration and wire defaults.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NativeQECConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub mode: String,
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
