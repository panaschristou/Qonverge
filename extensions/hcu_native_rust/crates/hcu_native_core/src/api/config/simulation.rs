//! Simulation horizon and scheduling-policy request schemas.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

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
