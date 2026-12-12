//! Backward-compatible raw-job input schemas.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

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
fn default_one_i64() -> i64 {
    1
}

fn default_true() -> bool {
    true
}
