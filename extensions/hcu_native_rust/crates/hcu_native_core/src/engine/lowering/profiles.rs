use super::*;

pub(super) const STAGES: [&str; 14] = [
    "PRE",
    "SEND_QA",
    "QA_CTRL_PROGRAM",
    "QA",
    "QA_CTRL_READOUT",
    "RECV_QA",
    "MID",
    "TRANSFORM",
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
    "POST",
];

pub(super) const COMPILATION_STAGES: [&str; 3] = [
    "COMPILATION_ANALYZE",
    "COMPILATION_ROUTE",
    "COMPILATION_IR_TX",
];
pub(super) const QEM_PRE_STAGES: [&str; 2] = ["QEM_CALIBRATE", "QEM_CALIB_TX"];
pub(super) const QEM_POST_STAGES: [&str; 1] = ["QEM_APPLY"];
pub(super) const CUT_PRE_STAGES: [&str; 3] = ["CUT_SELECT", "CUT_METADATA_TX", "CUT_PREPARE"];
pub(super) const CUT_POST_STAGES: [&str; 2] = ["CUT_RESULT_TX", "CUT_RECONSTRUCT"];

#[derive(Debug, Clone, Default, Deserialize)]
pub(super) struct QaModelMeta {
    #[serde(default = "default_qa_program_us")]
    pub(super) program_us: f64,
    #[serde(default = "default_qa_anneal_us")]
    pub(super) anneal_us: f64,
    #[serde(default = "default_qa_readout_us")]
    pub(super) readout_us: f64,
    #[serde(default = "default_qa_delay_us")]
    pub(super) delay_us: f64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(super) struct DqcSubroutinesMeta {
    #[serde(default)]
    pub(super) shuttle_us: f64,
    #[serde(default)]
    pub(super) split_us: f64,
    #[serde(default)]
    pub(super) merge_us: f64,
    #[serde(default)]
    pub(super) reorder_us: f64,
    #[serde(default)]
    pub(super) measure_us: f64,
    #[serde(default)]
    pub(super) reset_us: f64,
    #[serde(default)]
    pub(super) feedback_us: f64,
    #[serde(default)]
    pub(super) reload_us: f64,
    #[serde(default)]
    pub(super) per_depth_shuttles: f64,
    #[serde(default)]
    pub(super) per_depth_reorders: f64,
    #[serde(default)]
    pub(super) per_circuit_splits: f64,
    #[serde(default)]
    pub(super) per_circuit_merges: f64,
    #[serde(default)]
    pub(super) per_shot_measure: f64,
    #[serde(default)]
    pub(super) per_shot_reset: f64,
    #[serde(default)]
    pub(super) per_shot_feedback: f64,
    #[serde(default)]
    pub(super) per_shot_reload: f64,
    #[serde(default)]
    pub(super) fixed_circuit_overhead_us: f64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(super) struct DqcModelMeta {
    #[serde(default = "default_dqc_subjob_overhead_s")]
    pub(super) subjob_overhead_s: f64,
    #[serde(default = "default_dqc_rep_delay_us")]
    pub(super) rep_delay_us: f64,
    #[serde(default = "default_dqc_circuit_len_us")]
    pub(super) circuit_len_us: f64,
    #[serde(default = "default_dqc_gate_time_ns")]
    pub(super) gate_time_ns: f64,
    #[serde(default = "default_dqc_gate_time_ns")]
    pub(super) gate_time_1q_ns: f64,
    #[serde(default = "default_dqc_gate_time_ns")]
    pub(super) gate_time_2q_ns: f64,
    #[serde(default)]
    pub(super) subroutines: Option<DqcSubroutinesMeta>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(super) struct ControlRuntimeMeta {
    #[serde(default = "default_control_variant")]
    pub(super) control_variant: String,
    #[serde(default = "default_result_mode")]
    pub(super) qa_result_mode: String,
    #[serde(default = "default_result_mode")]
    pub(super) dqc_result_mode: String,
    #[serde(default)]
    pub(super) qa_result_payload_scale: Option<f64>,
    #[serde(default)]
    pub(super) dqc_result_payload_scale: Option<f64>,
    #[serde(default)]
    pub(super) dqc_ctrl_stage_extra_s: f64,
    #[serde(default)]
    pub(super) dqc_ctrl_postprocess_s: Option<f64>,
    #[serde(default)]
    pub(super) qa_ctrl_program_s: Option<f64>,
    #[serde(default)]
    pub(super) qa_ctrl_readout_s: Option<f64>,
    #[serde(default)]
    pub(super) qa_ctrl_readout_per_shot_s: Option<f64>,
    #[serde(default)]
    pub(super) dqc_ctrl_stage_s: Option<f64>,
    #[serde(default)]
    pub(super) dqc_ctrl_readout_s: f64,
}

pub(super) fn default_qa_program_us() -> f64 {
    17_700.0
}
pub(super) fn default_qa_anneal_us() -> f64 {
    20.0
}
pub(super) fn default_qa_readout_us() -> f64 {
    50.0
}
pub(super) fn default_qa_delay_us() -> f64 {
    20.6
}
pub(super) fn default_dqc_subjob_overhead_s() -> f64 {
    2.0
}
pub(super) fn default_dqc_rep_delay_us() -> f64 {
    250.0
}
pub(super) fn default_dqc_circuit_len_us() -> f64 {
    80.0
}
pub(super) fn default_dqc_gate_time_ns() -> f64 {
    100.0
}
pub(super) fn default_control_variant() -> String {
    "host_relay".to_string()
}
pub(super) fn default_result_mode() -> String {
    "classified".to_string()
}

pub(super) fn config_meta_obj(config: &NativeConfig, key: &str) -> Option<Value> {
    config.metadata.get(key).cloned()
}

pub(super) fn qa_model_meta(config: &NativeConfig) -> QaModelMeta {
    config_meta_obj(config, "qa_model")
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

pub(super) fn dqc_model_meta(config: &NativeConfig) -> DqcModelMeta {
    config_meta_obj(config, "dqc_model")
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

pub(super) fn control_meta(config: &NativeConfig) -> ControlRuntimeMeta {
    config_meta_obj(config, "control_runtime")
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

pub(super) fn py_random_stream(config: &NativeConfig) -> Vec<f64> {
    config
        .metadata
        .get("py_random_stream")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
        .unwrap_or_default()
}

pub(super) fn next_py_random(stream: &[f64], idx: &mut usize) -> f64 {
    let val = stream.get(*idx).copied().unwrap_or(1.0);
    *idx += 1;
    val
}
