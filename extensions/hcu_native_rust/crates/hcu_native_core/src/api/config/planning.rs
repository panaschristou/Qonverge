//! Planning authority and manifest schemas.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativePlanningJobFact {
    pub job_id: i64,
    pub num_circuits: u64,
    pub shots: u64,
    pub circuit_len_us_f64_bits: String,
    pub per_circuit_overhead_us_f64_bits: String,
    pub per_shot_overhead_us_f64_bits: String,
    pub execution_count: u64,
    pub predicted_work_s_f64_bits: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativePlanningManifest {
    pub schema_version: u32,
    pub source_job_ids: Vec<i64>,
    pub job_facts: Vec<NativePlanningJobFact>,
    pub batches: Vec<Vec<i64>>,
    pub batch_order: Vec<u32>,
    pub rule: String,
    pub max_tasks: u64,
    pub max_total_exec: u64,
    pub max_batch_pred_time_s_f64_bits: String,
    pub subjob_overhead_s_f64_bits: String,
    pub rep_delay_us_f64_bits: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NativePlanningConfig {
    pub enabled: bool,
    pub rule: String,
    pub max_tasks: i64,
    pub max_total_exec: i64,
    pub max_batch_pred_time_s: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest: Option<NativePlanningManifest>,
}

impl Default for NativePlanningConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            rule: "spt".to_string(),
            max_tasks: 32,
            max_total_exec: 2_000_000,
            max_batch_pred_time_s: 6.0,
            manifest: None,
        }
    }
}
