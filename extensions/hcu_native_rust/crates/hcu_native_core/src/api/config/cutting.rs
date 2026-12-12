//! Circuit-cutting configuration schema.

use serde::{Deserialize, Serialize};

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
