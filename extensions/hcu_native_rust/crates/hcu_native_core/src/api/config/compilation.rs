//! Compilation-stage configuration schema.

use serde::{Deserialize, Serialize};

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
