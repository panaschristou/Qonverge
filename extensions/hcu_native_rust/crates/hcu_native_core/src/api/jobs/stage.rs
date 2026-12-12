//! Materialized stage-task wire schema.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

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
