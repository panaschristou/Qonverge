use std::collections::HashMap;

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::model::types::{NativeConfig, NativeJobSpec, NativeStageTask, RawJobSpec};

const STAGES: [&str; 14] = [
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

const COMPILATION_STAGES: [&str; 3] = [
    "COMPILATION_ANALYZE",
    "COMPILATION_ROUTE",
    "COMPILATION_IR_TX",
];
const QEM_PRE_STAGES: [&str; 2] = ["QEM_CALIBRATE", "QEM_CALIB_TX"];
const QEM_POST_STAGES: [&str; 1] = ["QEM_APPLY"];
const CUT_PRE_STAGES: [&str; 3] = ["CUT_SELECT", "CUT_METADATA_TX", "CUT_PREPARE"];
const CUT_POST_STAGES: [&str; 2] = ["CUT_RESULT_TX", "CUT_RECONSTRUCT"];

#[derive(Debug, Clone, Default, Deserialize)]
struct QaModelMeta {
    #[serde(default = "default_qa_program_us")]
    program_us: f64,
    #[serde(default = "default_qa_anneal_us")]
    anneal_us: f64,
    #[serde(default = "default_qa_readout_us")]
    readout_us: f64,
    #[serde(default = "default_qa_delay_us")]
    delay_us: f64,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct DqcSubroutinesMeta {
    #[serde(default)]
    shuttle_us: f64,
    #[serde(default)]
    split_us: f64,
    #[serde(default)]
    merge_us: f64,
    #[serde(default)]
    reorder_us: f64,
    #[serde(default)]
    measure_us: f64,
    #[serde(default)]
    reset_us: f64,
    #[serde(default)]
    feedback_us: f64,
    #[serde(default)]
    reload_us: f64,
    #[serde(default)]
    per_depth_shuttles: f64,
    #[serde(default)]
    per_depth_reorders: f64,
    #[serde(default)]
    per_circuit_splits: f64,
    #[serde(default)]
    per_circuit_merges: f64,
    #[serde(default)]
    per_shot_measure: f64,
    #[serde(default)]
    per_shot_reset: f64,
    #[serde(default)]
    per_shot_feedback: f64,
    #[serde(default)]
    per_shot_reload: f64,
    #[serde(default)]
    fixed_circuit_overhead_us: f64,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct DqcModelMeta {
    #[serde(default = "default_dqc_subjob_overhead_s")]
    subjob_overhead_s: f64,
    #[serde(default = "default_dqc_rep_delay_us")]
    rep_delay_us: f64,
    #[serde(default = "default_dqc_circuit_len_us")]
    circuit_len_us: f64,
    #[serde(default = "default_dqc_gate_time_ns")]
    gate_time_ns: f64,
    #[serde(default = "default_dqc_gate_time_ns")]
    gate_time_1q_ns: f64,
    #[serde(default = "default_dqc_gate_time_ns")]
    gate_time_2q_ns: f64,
    #[serde(default)]
    subroutines: Option<DqcSubroutinesMeta>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct ControlRuntimeMeta {
    #[serde(default = "default_control_variant")]
    control_variant: String,
    #[serde(default = "default_result_mode")]
    qa_result_mode: String,
    #[serde(default = "default_result_mode")]
    dqc_result_mode: String,
    #[serde(default)]
    qa_result_payload_scale: Option<f64>,
    #[serde(default)]
    dqc_result_payload_scale: Option<f64>,
    #[serde(default)]
    dqc_ctrl_stage_extra_s: f64,
    #[serde(default)]
    dqc_ctrl_postprocess_s: Option<f64>,
    #[serde(default)]
    qa_ctrl_program_s: Option<f64>,
    #[serde(default)]
    qa_ctrl_readout_s: Option<f64>,
    #[serde(default)]
    qa_ctrl_readout_per_shot_s: Option<f64>,
    #[serde(default)]
    dqc_ctrl_stage_s: Option<f64>,
    #[serde(default)]
    dqc_ctrl_readout_s: f64,
}

fn default_qa_program_us() -> f64 {
    17_700.0
}
fn default_qa_anneal_us() -> f64 {
    20.0
}
fn default_qa_readout_us() -> f64 {
    50.0
}
fn default_qa_delay_us() -> f64 {
    20.6
}
fn default_dqc_subjob_overhead_s() -> f64 {
    2.0
}
fn default_dqc_rep_delay_us() -> f64 {
    250.0
}
fn default_dqc_circuit_len_us() -> f64 {
    80.0
}
fn default_dqc_gate_time_ns() -> f64 {
    100.0
}
fn default_control_variant() -> String {
    "host_relay".to_string()
}
fn default_result_mode() -> String {
    "classified".to_string()
}

fn config_meta_obj(config: &NativeConfig, key: &str) -> Option<Value> {
    config.metadata.get(key).cloned()
}

fn qa_model_meta(config: &NativeConfig) -> QaModelMeta {
    config_meta_obj(config, "qa_model")
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

fn dqc_model_meta(config: &NativeConfig) -> DqcModelMeta {
    config_meta_obj(config, "dqc_model")
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

fn control_meta(config: &NativeConfig) -> ControlRuntimeMeta {
    config_meta_obj(config, "control_runtime")
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

fn py_random_stream(config: &NativeConfig) -> Vec<f64> {
    config
        .metadata
        .get("py_random_stream")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
        .unwrap_or_default()
}

fn next_py_random(stream: &[f64], idx: &mut usize) -> f64 {
    let val = stream.get(*idx).copied().unwrap_or(1.0);
    *idx += 1;
    val
}

fn base_node_name(name: &str) -> &str {
    if let Some((head, tail)) = name.rsplit_once('_') {
        if tail.chars().all(|c| c.is_ascii_digit()) {
            return head;
        }
    }
    name
}

fn py_round_to_i64(x: f64) -> i64 {
    if !x.is_finite() {
        return 0;
    }
    let floor = x.floor();
    let frac = x - floor;
    let rounded = if frac < 0.5 {
        floor
    } else if frac > 0.5 {
        floor + 1.0
    } else {
        let floor_i = floor as i64;
        if floor_i % 2 == 0 {
            floor
        } else {
            floor + 1.0
        }
    };
    rounded as i64
}

fn runtime_bind_base(base: &str) -> String {
    base_node_name(base).to_string()
}

fn graph_has_node(config: &NativeConfig, name: &str) -> bool {
    config.graph.nodes.iter().any(|node| node.id == name)
}

fn group_names(config: &NativeConfig, base: &str) -> Vec<String> {
    let mut names: Vec<String> = config
        .graph
        .nodes
        .iter()
        .filter(|node| node.base == base)
        .map(|node| node.id.clone())
        .collect();
    names.sort();
    names
}

fn replica_meta_key(base: &str) -> String {
    match base {
        "QA" => "qa_node".to_string(),
        "DQC" => "dqc_node".to_string(),
        "QA_CTRL" => "qa_ctrl_node".to_string(),
        "DQC_CTRL" => "dqc_ctrl_node".to_string(),
        _ => format!("{}_node", base.to_lowercase()),
    }
}

fn replica_unit(raw: &RawJobSpec, base: &str) -> f64 {
    match base {
        "QA" => raw.qa_logical_qubits.max(1) as f64,
        "DQC" => raw.dqc_logical_qubits.max(1) as f64,
        _ => 1.0,
    }
}

fn pick_node(
    raw: &mut RawJobSpec,
    config: &NativeConfig,
    loads: &mut HashMap<String, f64>,
    queues: &mut HashMap<String, i64>,
    base_or_exact: &str,
) -> String {
    let base = base_node_name(base_or_exact).to_string();
    let key = replica_meta_key(&base);
    if let Some(existing) = raw.meta.get(&key).and_then(|v| v.as_str()) {
        if graph_has_node(config, existing) {
            return existing.to_string();
        }
    }
    let choices = if graph_has_node(config, base_or_exact) {
        group_names(config, &base)
    } else {
        group_names(config, base_or_exact)
    };
    if choices.is_empty() {
        return base_or_exact.to_string();
    }
    let chosen = choices
        .into_iter()
        .min_by(|a, b| {
            let la = loads.get(a).copied().unwrap_or(0.0);
            let lb = loads.get(b).copied().unwrap_or(0.0);
            la.partial_cmp(&lb)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(
                    queues
                        .get(a)
                        .copied()
                        .unwrap_or(0)
                        .cmp(&queues.get(b).copied().unwrap_or(0)),
                )
                .then(a.cmp(b))
        })
        .unwrap_or_else(|| base_or_exact.to_string());
    *loads.entry(chosen.clone()).or_insert(0.0) += replica_unit(raw, &base);
    *queues.entry(chosen.clone()).or_insert(0) += 1;
    raw.meta.insert(key, Value::String(chosen.clone()));
    chosen
}

fn tx_meta(src: &str, dst: &str) -> HashMap<String, Value> {
    HashMap::from([
        ("route_src".to_string(), Value::String(src.to_string())),
        ("route_dst".to_string(), Value::String(dst.to_string())),
        (
            "route_mode".to_string(),
            Value::String("shortest_path_latency".to_string()),
        ),
    ])
}

fn edge_time_s(config: &NativeConfig, src: &str, dst: &str, payload_bytes: i64) -> f64 {
    for edge in &config.graph.edges {
        if edge.src == src && edge.dst == dst {
            let transfer = if edge.bandwidth_bps > 0.0 {
                (payload_bytes.max(0) as f64) / edge.bandwidth_bps
            } else {
                0.0
            };
            return (edge.latency_s + transfer).max(0.0);
        }
    }
    0.0
}

fn route_edge_time_s(
    config: &NativeConfig,
    route_meta: &HashMap<String, Value>,
    payload_bytes: i64,
) -> f64 {
    let Some(src) = route_meta.get("route_src").and_then(|v| v.as_str()) else {
        return 0.0;
    };
    let Some(dst) = route_meta.get("route_dst").and_then(|v| v.as_str()) else {
        return 0.0;
    };
    edge_time_s(config, src, dst, payload_bytes)
}

fn stage_id(stage: &str) -> i32 {
    match stage {
        "PRE" => 1,
        "MID" => 2,
        "TRANSFORM" => 3,
        "POST" => 4,
        "SEND_QA" => 5,
        "QA_CTRL_PROGRAM" => 6,
        "QA" => 7,
        "QA_CTRL_READOUT" => 8,
        "RECV_QA" => 9,
        "SEND_DQC" => 10,
        "DQC_CTRL_STAGE" => 11,
        "DQC" => 12,
        "DQC_CTRL_READOUT" => 13,
        "RECV_DQC" => 14,
        "QEC_READOUT" => 15,
        "QEC_SYNDROME_TX" => 16,
        "QEC_DECODE" => 17,
        "QEC_FEEDBACK_TX" => 18,
        "QEC_CTRL_APPLY" => 19,
        "COMPILATION_ANALYZE" => 20,
        "COMPILATION_ROUTE" => 21,
        "COMPILATION_IR_TX" => 22,
        "CUT_SELECT" => 23,
        "CUT_METADATA_TX" => 24,
        "CUT_PREPARE" => 25,
        "CUT_RESULT_TX" => 26,
        "CUT_RECONSTRUCT" => 27,
        "QEM_CALIBRATE" => 28,
        "QEM_CALIB_TX" => 29,
        "QEM_APPLY" => 30,
        _ => 0,
    }
}

fn base_id(device: &str) -> i32 {
    match base_node_name(device) {
        "QA_CTRL" => 1,
        "DQC_CTRL" => 2,
        "CPU" => 3,
        "GPU" => 4,
        "QA" => 5,
        "DQC" => 6,
        "QEC_DEDICATED" => 7,
        _ => 0,
    }
}

fn make_task(
    stage: &str,
    device: &str,
    duration_s: f64,
    mem_gb: f64,
    qubits: i64,
    payload_bytes: i64,
    meta: HashMap<String, Value>,
) -> NativeStageTask {
    let mut meta_out = meta;
    let base = base_node_name(device).to_string();
    if base_id(&base) != 0 {
        meta_out
            .entry("bind_base".to_string())
            .or_insert(Value::String(base.clone()));
    }
    NativeStageTask {
        stage: stage.to_string(),
        device: device.to_string(),
        duration_s: duration_s.max(0.0),
        mem_gb: mem_gb.max(0.0),
        qubits: qubits.max(0),
        payload_bytes: payload_bytes.max(0),
        stage_id: stage_id(stage),
        device_base_id: base_id(device),
        meta: meta_out,
    }
}

fn control_variant_link_mode(control: &ControlRuntimeMeta) -> &'static str {
    match control.control_variant.trim().to_lowercase().as_str() {
        "ctrl_to_ctrl"
        | "hierarchical_controller_mesh"
        | "hierarchical_mesh"
        | "controller_mesh" => "ctrl_fast",
        "qpu_direct" => "qpu_direct",
        "full_bypass" => "full_bypass",
        _ => "none",
    }
}

fn result_payload_scale(mode: &str) -> f64 {
    match mode.trim().to_lowercase().as_str() {
        "kerneled" | "avg_kerneled" => 4.0,
        "raw" | "iq" | "raw_iq" => 16.0,
        _ => 1.0,
    }
}

fn qa_result_bytes(raw: &RawJobSpec, control: &ControlRuntimeMeta) -> i64 {
    let scale = control
        .qa_result_payload_scale
        .unwrap_or_else(|| result_payload_scale(&control.qa_result_mode));
    py_round_to_i64((raw.qa_out_bytes.max(0) as f64) * scale)
}

fn dqc_result_bytes(raw: &RawJobSpec, control: &ControlRuntimeMeta) -> i64 {
    let scale = control
        .dqc_result_payload_scale
        .unwrap_or_else(|| result_payload_scale(&control.dqc_result_mode));
    py_round_to_i64((raw.dqc_out_bytes.max(0) as f64) * scale)
}

fn qa_ctrl_program_time_s(qa: &QaModelMeta, control: &ControlRuntimeMeta) -> f64 {
    control.qa_ctrl_program_s.unwrap_or(qa.program_us * 1e-6)
}

fn qa_ctrl_readout_time_s(raw: &RawJobSpec, qa: &QaModelMeta, control: &ControlRuntimeMeta) -> f64 {
    if let Some(per) = control.qa_ctrl_readout_per_shot_s {
        return (raw.qa_shots.max(0) as f64) * per;
    }
    if let Some(s) = control.qa_ctrl_readout_s {
        return s;
    }
    (raw.qa_shots.max(0) as f64) * qa.readout_us * 1e-6
}

fn dqc_variant_stage_extra_s(control: &ControlRuntimeMeta) -> f64 {
    match control.control_variant.trim().to_lowercase().as_str() {
        "cryo_edge_controller" | "cryo_edge" => -0.2e-6,
        "hierarchical_controller_mesh" | "hierarchical_mesh" | "controller_mesh" => 1.2e-6,
        _ => 0.0,
    }
}

fn dqc_ctrl_stage_time_s(dqc: &DqcModelMeta, control: &ControlRuntimeMeta) -> f64 {
    let base = control.dqc_ctrl_stage_s.unwrap_or(dqc.subjob_overhead_s);
    (base + dqc_variant_stage_extra_s(control) + control.dqc_ctrl_stage_extra_s).max(0.0)
}

fn dqc_ctrl_readout_time_s(control: &ControlRuntimeMeta) -> f64 {
    let base = control.dqc_ctrl_readout_s.max(0.0);
    match control.control_variant.trim().to_lowercase().as_str() {
        "cryo_edge_controller" | "cryo_edge" => {
            base + control.dqc_ctrl_postprocess_s.unwrap_or(0.3e-6)
        }
        "hierarchical_controller_mesh" | "hierarchical_mesh" | "controller_mesh" => {
            base + control.dqc_ctrl_postprocess_s.unwrap_or(1.3e-6)
        }
        "controller_processing" => base + control.dqc_ctrl_postprocess_s.unwrap_or(0.6e-6),
        _ => base,
    }
}

fn qa_exec_time_s(raw: &RawJobSpec, qa: &QaModelMeta) -> f64 {
    (raw.qa_shots.max(0) as f64) * (qa.anneal_us + qa.delay_us) * 1e-6
}

fn circuit_len_us(raw: &RawJobSpec, dqc: &DqcModelMeta) -> f64 {
    if let Some(depth) = raw.dqc_depth {
        return (depth.max(0) as f64) * (dqc.gate_time_ns * 1e-3);
    }
    if let (Some(g1), Some(g2)) = (raw.gate_count_1q, raw.gate_count_2q) {
        return (g1.max(0) as f64) * (dqc.gate_time_1q_ns * 1e-3)
            + (g2.max(0) as f64) * (dqc.gate_time_2q_ns * 1e-3);
    }
    if raw.dqc_circuit_len_us > 0.0 {
        raw.dqc_circuit_len_us
    } else {
        dqc.circuit_len_us
    }
}

fn dqc_overheads_us(raw: &RawJobSpec, dqc: &DqcModelMeta) -> (f64, f64) {
    let Some(sub) = &dqc.subroutines else {
        return (0.0, 0.0);
    };
    let depth = raw.dqc_depth.unwrap_or(0).max(0) as f64;
    let per_circuit = sub.fixed_circuit_overhead_us
        + depth * (sub.shuttle_us * sub.per_depth_shuttles)
        + depth * (sub.reorder_us * sub.per_depth_reorders)
        + sub.split_us * sub.per_circuit_splits
        + sub.merge_us * sub.per_circuit_merges;
    let per_shot = sub.measure_us * sub.per_shot_measure
        + sub.reset_us * sub.per_shot_reset
        + sub.feedback_us * sub.per_shot_feedback
        + sub.reload_us * sub.per_shot_reload;
    (per_circuit, per_shot)
}

fn dqc_exec_time_s(raw: &RawJobSpec, dqc: &DqcModelMeta) -> f64 {
    let cl = circuit_len_us(raw, dqc);
    let (per_circuit_us, per_shot_us) = dqc_overheads_us(raw, dqc);
    let n_exec = raw.dqc_num_circuits.max(0) as f64 * raw.dqc_shots.max(0) as f64;
    let per_exec_s = (dqc.rep_delay_us + cl + per_shot_us) * 1e-6;
    n_exec * per_exec_s + (raw.dqc_num_circuits.max(0) as f64) * (per_circuit_us * 1e-6)
}

fn effective_compilation_depth(raw: &RawJobSpec) -> i64 {
    let depth = raw.dqc_depth.unwrap_or(0).max(0);
    if depth > 0 {
        return depth;
    }
    let g1 = raw.gate_count_1q.unwrap_or(0).max(0);
    let g2 = raw.gate_count_2q.unwrap_or(0).max(0);
    if g1 > 0 || g2 > 0 {
        let qubits = raw.dqc_logical_qubits.max(1);
        let layers = (qubits + qubits / 2).max(1);
        return ((g1 + g2 + layers - 1) / layers).max(1);
    }
    if raw.dqc_circuit_len_us > 0.0 {
        return py_round_to_i64(raw.dqc_circuit_len_us / 0.1).max(1);
    }
    1
}

fn effective_compilation_gate_volume(raw: &RawJobSpec, depth: i64) -> f64 {
    let g1 = raw.gate_count_1q.unwrap_or(0).max(0);
    let g2 = raw.gate_count_2q.unwrap_or(0).max(0);
    if g1 > 0 || g2 > 0 {
        return (g1 + 2 * g2) as f64;
    }
    (depth.max(1) * (raw.dqc_logical_qubits.max(1) / 2).max(1)) as f64
}

fn classical_stage_device(raw: &RawJobSpec, stage: &str) -> String {
    raw.classical_devices
        .as_ref()
        .and_then(|m| m.get(stage).cloned())
        .unwrap_or_else(|| "CPU".to_string())
}

fn classical_stage_time(raw: &RawJobSpec, stage: &str, base_device: &str) -> f64 {
    let (cpu_s, gpu_s, ops) = match stage {
        "PRE" => (raw.t_pre_cpu_s, raw.t_pre_gpu_s, raw.pre_ops),
        "MID" => (raw.t_mid_cpu_s, raw.t_mid_gpu_s, raw.mid_ops),
        "TRANSFORM" => (
            raw.t_transform_cpu_s,
            raw.t_transform_gpu_s,
            raw.transform_ops,
        ),
        "POST" => (raw.t_post_cpu_s, raw.t_post_gpu_s, raw.post_ops),
        _ => (0.0, None, None),
    };
    let overhead = if base_device == "GPU" {
        gpu_s.unwrap_or(cpu_s)
    } else {
        cpu_s
    };
    let Some(ops) = ops else {
        return overhead;
    };
    let compute = if base_device == "GPU" {
        ops / 6.7e13
    } else {
        ops / 1.0e13
    };
    overhead + compute
}

fn compilation_profile(variant: &str) -> (f64, f64, i64, f64) {
    match variant.trim().to_lowercase().as_str() {
        "noise_aware" => (60e-3, 180e-3, 120_000, 1.40),
        "connectivity_aware" => (50e-3, 150e-3, 104_000, 1.25),
        "resource_constrained" => (80e-3, 220e-3, 88_000, 1.60),
        "controlled_error" => (90e-3, 260e-3, 132_000, 1.75),
        "rl_routing" => (95e-3, 210e-3, 118_000, 1.45),
        "noise_adaptive_sabre" => (70e-3, 190e-3, 126_000, 1.35),
        _ => (30e-3, 80e-3, 72_000, 1.00),
    }
}

fn qem_profile(variant: &str) -> (f64, f64, i64, i64, f64) {
    match variant.trim().to_lowercase().as_str() {
        "zne" => (0.8e-3, 2.2e-3, 14_000, 22_000, 2.0),
        "pec" => (1.0e-3, 3.2e-3, 20_000, 26_000, 4.0),
        "symmetry_verification" => (0.4e-3, 1.7e-3, 8_000, 12_000, 1.15),
        _ => (1.5e-3, 1.2e-3, 18_000, 16_000, 1.0),
    }
}

fn cutting_profile(variant: &str) -> (f64, f64, f64, i64, i64, f64, i64) {
    match variant.trim().to_lowercase().as_str() {
        "wire_cutting_qpd" => (2.5e-3, 1.2e-3, 3.8e-3, 28_000, 48_000, 16.0, 2),
        "gate_cutting_qpd" => (2.2e-3, 1.5e-3, 4.2e-3, 34_000, 64_000, 9.0, 2),
        _ => (3.0e-3, 1.4e-3, 4.8e-3, 36_000, 72_000, 12.0, 2),
    }
}

fn ensure_compilation_state(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.compilation.enabled {
        return;
    }
    raw.meta
        .entry("dqc_send_count".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta
        .entry("compilation_compiled_send_count".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta
        .entry("compilation_runs".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta
        .entry("compilation_cache_hits".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta
        .entry("compilation_cache_hit".to_string())
        .or_insert(Value::from(false));
    raw.meta.insert(
        "compilation_variant".to_string(),
        Value::String(config.runtime.compilation.variant.clone()),
    );
    let depth = effective_compilation_depth(raw).max(1);
    let mut twoq = raw.gate_count_2q.unwrap_or(0).max(0);
    if twoq <= 0 {
        twoq = (0.35 * effective_compilation_gate_volume(raw, depth)).round() as i64;
        twoq = twoq.max(1);
    }
    let depth_factor = if config.runtime.compilation.output_depth_factor > 0.0 {
        config.runtime.compilation.output_depth_factor
    } else {
        1.0
    };
    let twoq_factor = if config.runtime.compilation.output_2q_gate_factor > 0.0 {
        config.runtime.compilation.output_2q_gate_factor
    } else {
        1.0
    };
    let mut output_depth = ((depth as f64) * depth_factor).ceil().max(1.0) as i64;
    let mut output_2q = ((twoq as f64) * twoq_factor).ceil().max(0.0) as i64;
    if config.runtime.compilation.max_depth > 0 {
        output_depth = output_depth.min(config.runtime.compilation.max_depth);
    }
    if config.runtime.compilation.max_2q_gate_count > 0 {
        output_2q = output_2q.min(config.runtime.compilation.max_2q_gate_count);
    }
    let mut scope_parts: Vec<&str> = Vec::new();
    if !config.runtime.compilation.structure_signature.is_empty() {
        scope_parts.push("structure");
    }
    if !config.runtime.compilation.topology_signature.is_empty() {
        scope_parts.push("topology");
    }
    if !config.runtime.compilation.calibration_signature.is_empty() {
        scope_parts.push("calibration");
    }
    let cache_scope = if scope_parts.is_empty() {
        "global".to_string()
    } else {
        scope_parts.join("+")
    };
    raw.meta.insert(
        "compilation_routing_heuristic".to_string(),
        Value::String(
            config
                .runtime
                .compilation
                .routing_heuristic
                .trim()
                .to_lowercase(),
        ),
    );
    raw.meta.insert(
        "compilation_error_budget".to_string(),
        Value::from(config.runtime.compilation.compile_error_budget.max(0.0)),
    );
    raw.meta.insert(
        "compilation_output_depth".to_string(),
        Value::from(output_depth),
    );
    raw.meta.insert(
        "compilation_output_2q_gates".to_string(),
        Value::from(output_2q),
    );
    raw.meta.insert(
        "compilation_cache_scope".to_string(),
        Value::String(cache_scope),
    );
    raw.meta.insert(
        "compilation_accelerator_mode".to_string(),
        Value::String(
            config
                .runtime
                .compilation
                .accelerator_mode
                .trim()
                .to_lowercase(),
        ),
    );
    raw.meta.insert(
        "compilation_workers".to_string(),
        Value::from(config.runtime.compilation.compile_workers.max(1)),
    );
}

fn note_send_dqc(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.compilation.enabled {
        return;
    }
    ensure_compilation_state(raw, config);
    let count = raw
        .meta
        .get("dqc_send_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        + 1;
    raw.meta
        .insert("dqc_send_count".to_string(), Value::from(count));
}

fn needs_compilation(raw: &mut RawJobSpec, config: &NativeConfig) -> bool {
    if !config.runtime.compilation.enabled {
        return false;
    }
    ensure_compilation_state(raw, config);
    let compiled = raw
        .meta
        .get("compilation_compiled_send_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let send_count = raw
        .meta
        .get("dqc_send_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    if config.runtime.compilation.per_dqc {
        compiled <= send_count
    } else {
        compiled <= 0
    }
}

fn ensure_qem_state(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.qem.enabled {
        return;
    }
    raw.meta
        .entry("qem_calibrated".to_string())
        .or_insert(Value::from(false));
    raw.meta
        .entry("qem_calibration_runs".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta
        .entry("qem_apply_runs".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta.insert(
        "qem_variant".to_string(),
        Value::String(config.runtime.qem.variant.clone()),
    );
    raw.meta.insert(
        "qem_sample_overhead".to_string(),
        Value::from(config.runtime.qem.sample_overhead.max(1.0)),
    );
    raw.meta.insert(
        "qem_variance_overhead".to_string(),
        Value::from(config.runtime.qem.variance_overhead.max(1.0)),
    );
    raw.meta.insert(
        "qem_bias_reduction".to_string(),
        Value::from(config.runtime.qem.bias_reduction.clamp(0.0, 1.0)),
    );
    raw.meta.insert(
        "qem_target_confidence".to_string(),
        Value::from(config.runtime.qem.target_confidence.clamp(0.0, 0.999999)),
    );
    raw.meta.insert(
        "qem_noise_drift_rate".to_string(),
        Value::from(config.runtime.qem.noise_drift_rate.max(0.0)),
    );
    raw.meta.insert(
        "qem_dynamic_circuit".to_string(),
        Value::from(config.runtime.qem.dynamic_circuit),
    );
    raw.meta.insert(
        "qem_logical_qem".to_string(),
        Value::from(config.runtime.qem.logical_qem),
    );
    raw.meta.insert(
        "qem_effective_noise_scale".to_string(),
        Value::from(
            config.runtime.qem.logical_noise_scale.max(0.0)
                * (1.0 + config.runtime.qem.noise_drift_rate.max(0.0)),
        ),
    );
}

fn qem_needs_calibration(raw: &mut RawJobSpec, config: &NativeConfig) -> bool {
    if !config.runtime.qem.enabled {
        return false;
    }
    ensure_qem_state(raw, config);
    if config.runtime.qem.calibrate_once {
        !raw.meta
            .get("qem_calibrated")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    } else {
        true
    }
}

fn qem_mark_calibrated(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.qem.enabled {
        return;
    }
    ensure_qem_state(raw, config);
    raw.meta
        .insert("qem_calibrated".to_string(), Value::from(true));
    let runs = raw
        .meta
        .get("qem_calibration_runs")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        + 1;
    raw.meta
        .insert("qem_calibration_runs".to_string(), Value::from(runs));
}

fn qem_mark_applied(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.qem.enabled {
        return;
    }
    ensure_qem_state(raw, config);
    let runs = raw
        .meta
        .get("qem_apply_runs")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        + 1;
    raw.meta
        .insert("qem_apply_runs".to_string(), Value::from(runs));
}

fn qem_exec_multiplier(config: &NativeConfig) -> f64 {
    if !config.runtime.qem.enabled {
        return 1.0;
    }
    let (_, _, _, _, base_mult) = qem_profile(&config.runtime.qem.variant);
    let v = config.runtime.qem.variant.trim().to_lowercase();
    let mult = if v == "zne" {
        base_mult
    } else if v == "pec" {
        base_mult
    } else {
        base_mult
    };
    (mult * config.runtime.qem.sample_overhead.max(1.0))
        .max(1.0)
        .min(if config.runtime.qem.execution_multiplier > 0.0 {
            config.runtime.qem.execution_multiplier.max(1.0)
        } else {
            f64::INFINITY
        })
}

fn qem_variant_complexity(config: &NativeConfig) -> f64 {
    let base = match config.runtime.qem.variant.trim().to_lowercase().as_str() {
        "zne" => 1.0 + 0.45 * 3.0,
        "pec" => 1.0 + 0.35 * 4.0,
        "symmetry_verification" => 1.1,
        _ => 1.0,
    };
    let channel = config.runtime.qem.measurement_channel_factor.max(1.0)
        * config.runtime.qem.crosstalk_factor.max(1.0)
        * config.runtime.qem.variance_overhead.max(1.0).sqrt()
        * if config.runtime.qem.dynamic_circuit {
            1.2
        } else {
            1.0
        };
    base * channel
}

fn ensure_cutting_state(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.cutting.enabled {
        return;
    }
    if config.runtime.cutting.precompute_once && raw.meta.contains_key("cutting_exec_multiplier") {
        return;
    }
    let (
        select_s,
        prepare_s,
        reconstruct_s,
        metadata_bytes,
        result_bytes,
        base_sampling_overhead,
        base_fragment_count,
    ) = cutting_profile(&config.runtime.cutting.variant);
    let variant = config.runtime.cutting.variant.trim().to_lowercase();
    let cuts = if variant == "wire_cutting_qpd" {
        1_i64
    } else if variant == "gate_cutting_qpd" {
        1_i64
    } else {
        let q = raw.dqc_logical_qubits.max(1);
        let target_q = 32_i64.max(1);
        let qubit_cuts = ((q + target_q - 1) / target_q - 1).max(0);
        let depth = raw.dqc_depth.unwrap_or_else(|| {
            if let (Some(g1), Some(g2)) = (raw.gate_count_1q, raw.gate_count_2q) {
                let q_layers = (q + q / 2).max(1);
                ((g1 + g2 + q_layers - 1) / q_layers).max(1)
            } else if raw.dqc_circuit_len_us > 0.0 {
                (raw.dqc_circuit_len_us / 0.1).ceil() as i64
            } else {
                1
            }
        });
        let target_depth = 600_i64.max(1);
        let depth_cuts = ((depth.max(1) + target_depth - 1) / target_depth - 1).max(0);
        (qubit_cuts + depth_cuts + qubit_cuts.min(depth_cuts)).clamp(0, 32)
    };
    let fragments = base_fragment_count + (cuts - 1).max(0);
    let mut qpd_gamma = if config.runtime.cutting.qpd_gamma > 0.0 {
        config.runtime.cutting.qpd_gamma
    } else if cuts <= 0 {
        1.0
    } else {
        base_sampling_overhead.powf(0.5 * cuts as f64)
    };
    if config.runtime.cutting.max_gamma > 0.0 {
        qpd_gamma = qpd_gamma.min(config.runtime.cutting.max_gamma);
    }
    qpd_gamma = qpd_gamma.max(1.0);
    let gamma_squared = qpd_gamma * qpd_gamma;
    let sampling_overhead = if cuts <= 0 {
        1.0
    } else if config.runtime.cutting.qpd_gamma > 0.0 {
        gamma_squared.min(1024.0)
    } else {
        base_sampling_overhead.powf(cuts as f64).min(1024.0)
    };
    let exec_multiplier_exact = sampling_overhead.min(1024.0).max(1.0);
    let baseline_shots = raw.dqc_shots.max(1) as f64;
    let sampled_ratio = (1000.0 / baseline_shots).max(1.0);
    let exec_multiplier_sampled = exec_multiplier_exact.min(sampled_ratio);
    let exec_multiplier = if config
        .runtime
        .cutting
        .execution_model
        .trim()
        .eq_ignore_ascii_case("exact_qpd")
    {
        exec_multiplier_exact
    } else {
        exec_multiplier_sampled
    };
    let scheduling_mode = config.runtime.cutting.scheduling_mode.trim().to_lowercase();
    let fragment_qubits = if variant == "wire_cutting_qpd" {
        ((raw.dqc_logical_qubits.max(1) + cuts) / (cuts + 1).max(1)).max(1)
    } else if variant == "gate_cutting_qpd" {
        raw.dqc_logical_qubits.max(1)
    } else {
        raw.dqc_logical_qubits.max(1).min(32)
    };
    let depth = raw.dqc_depth.unwrap_or(1).max(1);
    let fragment_depth = if variant == "gate_cutting_qpd" {
        ((depth + cuts) / (cuts + 1).max(1)).max(1)
    } else {
        depth.min(600).max(1)
    };
    let worker_floor = if config.runtime.cutting.distributed_reconstruction {
        config.runtime.cutting.reconstruction_workers.max(1)
    } else {
        1
    };
    let scheduler_fragments = fragments
        .max(exec_multiplier.ceil() as i64)
        .max(worker_floor)
        .clamp(1, 16);
    raw.meta.insert(
        "cutting_variant".to_string(),
        Value::String(config.runtime.cutting.variant.clone()),
    );
    raw.meta
        .insert("cutting_cuts".to_string(), Value::from(cuts));
    raw.meta
        .insert("cutting_fragment_count".to_string(), Value::from(fragments));
    raw.meta
        .insert("cutting_qpd_gamma".to_string(), Value::from(qpd_gamma));
    raw.meta.insert(
        "cutting_gamma_squared".to_string(),
        Value::from(gamma_squared),
    );
    raw.meta.insert(
        "cutting_sampling_overhead".to_string(),
        Value::from(sampling_overhead),
    );
    raw.meta.insert(
        "cutting_exec_multiplier_exact".to_string(),
        Value::from(exec_multiplier_exact),
    );
    raw.meta.insert(
        "cutting_exec_multiplier_sampled".to_string(),
        Value::from(exec_multiplier_sampled),
    );
    raw.meta.insert(
        "cutting_execution_model".to_string(),
        Value::String(config.runtime.cutting.execution_model.clone()),
    );
    raw.meta
        .insert("cutting_num_samples".to_string(), Value::from(1000_i64));
    raw.meta.insert(
        "cutting_exec_multiplier".to_string(),
        Value::from(exec_multiplier),
    );
    raw.meta.insert(
        "cutting_scheduling_mode".to_string(),
        Value::String(scheduling_mode),
    );
    raw.meta.insert(
        "cutting_fragment_qubits".to_string(),
        Value::from(fragment_qubits),
    );
    raw.meta.insert(
        "cutting_fragment_depth".to_string(),
        Value::from(fragment_depth),
    );
    raw.meta.insert(
        "cutting_scheduler_fragments".to_string(),
        Value::from(scheduler_fragments),
    );
    let shot_strategy = if config
        .runtime
        .cutting
        .shot_allocation_strategy
        .trim()
        .is_empty()
    {
        "uniform".to_string()
    } else {
        config
            .runtime
            .cutting
            .shot_allocation_strategy
            .trim()
            .to_lowercase()
    };
    raw.meta.insert(
        "cutting_shot_allocation_strategy".to_string(),
        Value::String(shot_strategy),
    );
    raw.meta.insert(
        "cutting_cut_search_timeout_s".to_string(),
        Value::from(config.runtime.cutting.cut_search_timeout_s.max(0.0)),
    );
    raw.meta.insert(
        "cutting_max_backjumps".to_string(),
        Value::from(config.runtime.cutting.max_backjumps.max(0)),
    );
    raw.meta.insert(
        "cutting_gate_lo".to_string(),
        Value::from(config.runtime.cutting.gate_lo),
    );
    raw.meta.insert(
        "cutting_wire_lo".to_string(),
        Value::from(config.runtime.cutting.wire_lo),
    );
    raw.meta.insert(
        "cutting_distributed_reconstruction".to_string(),
        Value::from(config.runtime.cutting.distributed_reconstruction),
    );
    raw.meta.insert(
        "cutting_reconstruction_workers".to_string(),
        Value::from(config.runtime.cutting.reconstruction_workers.max(1)),
    );
    raw.meta.insert(
        "cutting_fanin_tree_depth".to_string(),
        Value::from(config.runtime.cutting.fanin_tree_depth.max(0)),
    );
    raw.meta.insert(
        "cutting_fragment_heterogeneity".to_string(),
        Value::from(config.runtime.cutting.fragment_heterogeneity.max(0.0)),
    );
    raw.meta.insert(
        "cutting_fidelity_budget".to_string(),
        Value::from(config.runtime.cutting.fidelity_budget.max(0.0)),
    );
    raw.meta.insert(
        "cutting_qaoa_sampling_mode".to_string(),
        Value::from(config.runtime.cutting.qaoa_sampling_mode),
    );
    raw.meta.insert(
        "cutting_hardware_cap_active".to_string(),
        Value::from(
            (config.runtime.cutting.hardware_max_qubits > 0
                && fragment_qubits <= config.runtime.cutting.hardware_max_qubits)
                || (config.runtime.cutting.hardware_max_depth > 0
                    && fragment_depth <= config.runtime.cutting.hardware_max_depth),
        ),
    );
    if variant == "dynamic_cut_selection" {
        raw.meta.insert(
            "cutting_dynamic_qubit_ratio".to_string(),
            Value::from(raw.dqc_logical_qubits.max(1) as f64 / 32.0),
        );
        raw.meta.insert(
            "cutting_dynamic_depth_ratio".to_string(),
            Value::from(depth.max(1) as f64 / 600.0),
        );
    }
    raw.meta
        .entry("cutting_prepared".to_string())
        .or_insert(Value::from(false));
    raw.meta
        .entry("cutting_pre_runs".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta
        .entry("cutting_post_runs".to_string())
        .or_insert(Value::from(0_i64));
    raw.meta.insert(
        "cutting_profile_select_s".to_string(),
        Value::from(select_s),
    );
    raw.meta.insert(
        "cutting_profile_prepare_s".to_string(),
        Value::from(prepare_s),
    );
    raw.meta.insert(
        "cutting_profile_reconstruct_s".to_string(),
        Value::from(reconstruct_s),
    );
    raw.meta.insert(
        "cutting_profile_metadata_bytes".to_string(),
        Value::from(metadata_bytes),
    );
    raw.meta.insert(
        "cutting_profile_result_bytes".to_string(),
        Value::from(result_bytes),
    );
}

fn cutting_needs_pre(raw: &mut RawJobSpec, config: &NativeConfig) -> bool {
    if !config.runtime.cutting.enabled {
        return false;
    }
    ensure_cutting_state(raw, config);
    if config.runtime.cutting.precompute_once {
        !raw.meta
            .get("cutting_prepared")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    } else {
        true
    }
}

fn cutting_mark_prepared(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.cutting.enabled {
        return;
    }
    ensure_cutting_state(raw, config);
    raw.meta
        .insert("cutting_prepared".to_string(), Value::from(true));
    let runs = raw
        .meta
        .get("cutting_pre_runs")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        + 1;
    raw.meta
        .insert("cutting_pre_runs".to_string(), Value::from(runs));
}

fn cutting_mark_post_completed(raw: &mut RawJobSpec, config: &NativeConfig) {
    if !config.runtime.cutting.enabled {
        return;
    }
    ensure_cutting_state(raw, config);
    let runs = raw
        .meta
        .get("cutting_post_runs")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        + 1;
    raw.meta
        .insert("cutting_post_runs".to_string(), Value::from(runs));
}

fn cutting_exec_multiplier(raw: &mut RawJobSpec, config: &NativeConfig) -> f64 {
    if !config.runtime.cutting.enabled {
        return 1.0;
    }
    ensure_cutting_state(raw, config);
    raw.meta
        .get("cutting_exec_multiplier")
        .and_then(|v| v.as_f64())
        .unwrap_or(1.0)
        .max(1.0)
}

fn cutting_fragment_qubits(raw: &mut RawJobSpec, config: &NativeConfig) -> i64 {
    if !config.runtime.cutting.enabled {
        return raw.dqc_logical_qubits.max(1);
    }
    ensure_cutting_state(raw, config);
    raw.meta
        .get("cutting_fragment_qubits")
        .and_then(|v| v.as_i64())
        .unwrap_or(raw.dqc_logical_qubits)
        .max(1)
}

fn cutting_scheduler_fragments(raw: &mut RawJobSpec, config: &NativeConfig) -> i64 {
    if !config.runtime.cutting.enabled {
        return 1;
    }
    ensure_cutting_state(raw, config);
    raw.meta
        .get("cutting_scheduler_fragments")
        .and_then(|v| v.as_i64())
        .unwrap_or(1)
        .max(1)
}

fn qec_code_stats(raw: &RawJobSpec, config: &NativeConfig) -> (String, i64, i64, i64) {
    let family = match config
        .runtime
        .qec
        .code_family
        .trim()
        .to_lowercase()
        .as_str()
    {
        "surface" | "surface_code" | "rotated_surface" => "surface_rotated".to_string(),
        "surface_unrotated" | "planar_surface" => "surface_unrotated".to_string(),
        "toric" => "toric_surface".to_string(),
        "hgp" => "qldpc_hgp".to_string(),
        "ldpc" | "qldpc" => "qldpc_generic".to_string(),
        "color" => "color_code".to_string(),
        other => other.to_string(),
    };
    let d = config.runtime.qec.code_distance.max(1);
    let logical_q = raw.dqc_logical_qubits.max(1);
    let instances = if family == "surface_rotated"
        || family == "surface_unrotated"
        || family == "toric_surface"
        || family == "color_code"
    {
        logical_q
    } else {
        1
    };
    let data = match family.as_str() {
        "surface_rotated" => d * d * instances,
        "surface_unrotated" => (d * d + (d - 1) * (d - 1)) * instances,
        "toric_surface" => 2 * d * d * instances,
        "qldpc_hgp" | "qldpc_generic" => (d * d).max(logical_q * 8),
        _ => py_round_to_i64(1.5 * (d * d) as f64) * instances,
    }
    .max(1);
    let checks = match family.as_str() {
        "surface_rotated" => (d * d - 1) * instances,
        "surface_unrotated" => 2 * d * (d - 1) * instances,
        "toric_surface" => 2 * d * d * instances,
        "qldpc_hgp" | "qldpc_generic" => py_round_to_i64((1.0 - 0.10) * data as f64).max(1),
        _ => py_round_to_i64((1.0 - 0.25) * data as f64).max(1),
    }
    .max(1);
    (family, d, data, checks)
}

fn qec_decode_time_s(raw: &mut RawJobSpec, config: &NativeConfig, track_state: bool) -> f64 {
    if !config.runtime.qec.enabled {
        return config.runtime.qec.decode_s.max(0.0);
    }
    let (family, distance, _data, checks) = qec_code_stats(raw, config);
    let base = config.runtime.qec.decode_s.max(0.0);
    let (
        decode_factor,
        fixed_overhead,
        size_exp_surface,
        size_exp_qldpc,
        dist_exp_surface,
        dist_exp_qldpc,
        neural,
        neural_exp,
        streaming,
        window_parallel_alpha,
        postprocess_alpha,
    ) = match config.runtime.qec.decoder.trim().to_lowercase().as_str() {
        "union_find" => (0.60, 0.0, 1.05, 1.20, 0.8, 0.8, false, 0.0, false, 0.0, 0.0),
        "belief_propagation" => (1.30, 0.0, 1.10, 1.05, 0.7, 0.7, false, 0.0, false, 0.0, 0.0),
        "bp_lsd" => (
            0.95, 0.0, 1.05, 0.95, 0.6, 0.5, false, 0.0, false, 0.0, 0.10,
        ),
        "bp_otf" => (
            0.85, 0.0, 1.00, 0.90, 0.5, 0.45, false, 0.0, false, 0.0, 0.06,
        ),
        "bp_sf" => (
            0.75, 0.0, 1.00, 0.85, 0.5, 0.40, false, 0.0, false, 0.0, 0.04,
        ),
        "sparse_blossom_streaming" => (
            0.55, 1e-6, 1.05, 1.35, 0.65, 0.75, false, 0.0, true, 0.65, 0.0,
        ),
        "neural_rnn" => (
            6.00, 10e-6, 1.00, 1.10, 0.7, 0.7, true, 0.20, false, 0.0, 0.0,
        ),
        "neural_gnn" => (
            8.00, 12e-6, 1.10, 1.15, 0.8, 0.8, true, 0.25, false, 0.0, 0.0,
        ),
        _ => (1.00, 0.0, 1.50, 1.70, 1.0, 0.9, false, 0.0, false, 0.0, 0.0),
    };
    let size_ratio = (checks.max(1) as f64) / 256.0;
    let dist_ratio = (distance.max(1) as f64) / 5.0;
    let (size_exp, dist_exp) = if family.starts_with("qldpc") {
        (size_exp_qldpc, dist_exp_qldpc)
    } else {
        (size_exp_surface, dist_exp_surface)
    };
    let mut iter_scale = 1.0 + postprocess_alpha * config.runtime.qec.bp_osd_order.max(0) as f64;
    if config.runtime.qec.check_weight > 0 && family.starts_with("qldpc") {
        iter_scale *= (config.runtime.qec.check_weight as f64 / 6.0).max(0.25);
    }
    if config.runtime.qec.variable_degree > 0 && family.starts_with("qldpc") {
        iter_scale *= (config.runtime.qec.variable_degree as f64 / 4.0).max(0.25);
    }
    let model = config.runtime.qec.model.trim().to_lowercase();
    let mut window_scale = 1.0;
    if model == "windowed_qec" || model == "predictive_windowed_qec" || streaming {
        let window_rounds = if config.runtime.qec.window_rounds > 0 {
            config.runtime.qec.window_rounds
        } else {
            distance
        }
        .max(1);
        let overlap = config
            .runtime
            .qec
            .overlap_rounds
            .max(0)
            .min((window_rounds - 1).max(0));
        let effective_window = (window_rounds - overlap).max(1);
        window_scale *= ((effective_window as f64) / (distance.max(1) as f64)).powf(0.5);
        let parallel = config.runtime.qec.parallel_windows.max(1) as f64;
        if window_parallel_alpha > 0.0 {
            window_scale /= parallel.powf(window_parallel_alpha);
        }
        if model == "predictive_windowed_qec" {
            let miss = 1.0 - config.runtime.qec.speculation_accuracy.clamp(0.0, 1.0);
            window_scale *= 1.0 + miss;
        }
    }
    let mut decode = base
        * decode_factor
        * size_ratio.powf(size_exp)
        * dist_ratio.powf(dist_exp)
        * iter_scale
        * window_scale
        + fixed_overhead;
    if model == "windowed_qec" || model == "predictive_windowed_qec" || streaming {
        decode += config.runtime.qec.stream_latency_s.max(0.0);
        decode += config.runtime.qec.feedforward_delay_s.max(0.0);
    }
    if model == "predictive_windowed_qec" {
        let miss = 1.0 - config.runtime.qec.speculation_accuracy.clamp(0.0, 1.0);
        decode += miss * config.runtime.qec.misprediction_penalty_s.max(0.0);
    }
    if config.runtime.qec.decoder_timeout_s > 0.0 {
        decode = decode.min(config.runtime.qec.decoder_timeout_s);
    }
    if neural
        && !raw
            .meta
            .get("qec_decode_warm")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    {
        decode += (5.0_f64 / 5.0).powf(neural_exp) * 0.0;
        if track_state {
            raw.meta
                .insert("qec_decode_warm".to_string(), Value::from(true));
        }
    }
    if track_state {
        let runs = raw
            .meta
            .get("qec_decode_runs")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            + 1;
        raw.meta
            .insert("qec_decode_runs".to_string(), Value::from(runs));
    }
    decode.max(0.0)
}

fn qec_syndrome_bytes(raw: &RawJobSpec, config: &NativeConfig) -> i64 {
    if config.runtime.qec.syndrome_bytes > 0 {
        return config.runtime.qec.syndrome_bytes;
    }
    let (_, _, _, checks) = qec_code_stats(raw, config);
    ((checks as f64 + 7.0) / 8.0).floor() as i64
}

fn qec_feedback_bytes(raw: &RawJobSpec, config: &NativeConfig) -> i64 {
    if config.runtime.qec.feedback_bytes > 0 {
        return config.runtime.qec.feedback_bytes;
    }
    let (_, _, data, _) = qec_code_stats(raw, config);
    ((data as f64 + 7.0) / 8.0).floor() as i64
}

fn task_requirements(
    raw: &mut RawJobSpec,
    stage: &str,
    device: &str,
    config: &NativeConfig,
) -> (f64, i64) {
    let base = base_node_name(device);
    if matches!(stage, "PRE" | "MID" | "TRANSFORM" | "POST") {
        return (raw.classical_mem_gb.max(0.0), 0);
    }
    if stage.starts_with("COMPILATION_") || stage.starts_with("CUT_") || stage.starts_with("QEM_") {
        if matches!(base, "CPU" | "GPU") {
            return (raw.classical_mem_gb.max(0.0), 0);
        }
        return (0.0, 0);
    }
    if stage == "QEC_DECODE" && matches!(base, "CPU" | "GPU") {
        return (raw.classical_mem_gb.max(0.0), 0);
    }
    if stage == "QA" {
        return (0.0, raw.qa_logical_qubits.max(0));
    }
    if stage == "DQC" {
        if config.runtime.cutting.enabled
            && config
                .runtime
                .cutting
                .scheduling_mode
                .trim()
                .eq_ignore_ascii_case("fragmented")
        {
            return (0.0, cutting_fragment_qubits(raw, config));
        }
        return (0.0, raw.dqc_logical_qubits.max(0));
    }
    (0.0, 0)
}

fn dqc_exec_multiplier(raw: &mut RawJobSpec, config: &NativeConfig) -> f64 {
    let mut mult = 1.0;
    if config.runtime.qem.enabled {
        mult *= qem_exec_multiplier(config);
    }
    if config.runtime.cutting.enabled {
        mult *= cutting_exec_multiplier(raw, config);
    }
    mult.max(1.0)
}

fn append_resolved_task(
    tasks: &mut Vec<NativeStageTask>,
    raw: &mut RawJobSpec,
    config: &NativeConfig,
    stage: &str,
    qa: &QaModelMeta,
    dqc: &DqcModelMeta,
    control: &ControlRuntimeMeta,
    replica_loads: &mut HashMap<String, f64>,
    replica_queues: &mut HashMap<String, i64>,
    extra_meta: Option<HashMap<String, Value>>,
) {
    let dev = resolve_device(raw, config, stage, control, replica_loads, replica_queues);
    match stage {
        "SEND_QA" | "RECV_QA" => {
            let _ = pick_node(raw, config, replica_loads, replica_queues, "QA_CTRL");
        }
        "SEND_DQC" | "RECV_DQC" | "COMPILATION_IR_TX" | "CUT_METADATA_TX" | "CUT_RESULT_TX"
        | "QEM_CALIB_TX" | "QEC_SYNDROME_TX" | "QEC_FEEDBACK_TX" => {
            let _ = pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL");
        }
        _ => {}
    }
    let payload = payload_bytes_for_stage(raw, config, stage);
    let mut route_meta = route_meta_for_stage(raw, config, stage, &dev, control);
    if let Some(extra) = extra_meta {
        route_meta.extend(extra);
    }
    let mut duration_s = resolve_duration(
        raw,
        config,
        stage,
        &dev,
        payload,
        &route_meta,
        qa,
        dqc,
        control,
    );
    if stage == "DQC"
        && config.runtime.qec.enabled
        && matches!(
            config.runtime.qec.model.trim().to_lowercase().as_str(),
            "full_stage" | "windowed_qec" | "predictive_windowed_qec"
        )
    {
        let active_exec_s = circuit_len_us(raw, dqc)
            * (raw.dqc_num_circuits.max(1) as f64)
            * (raw.dqc_shots.max(1) as f64)
            * 1e-6
            * dqc_exec_multiplier(raw, config);
        duration_s = active_exec_s.max(0.0);
    }
    let (mem_gb, qubits) = task_requirements(raw, stage, &dev, config);
    tasks.push(make_task(
        stage, &dev, duration_s, mem_gb, qubits, payload, route_meta,
    ));
}

fn resolve_device(
    raw: &mut RawJobSpec,
    config: &NativeConfig,
    stage: &str,
    control: &ControlRuntimeMeta,
    replica_loads: &mut HashMap<String, f64>,
    replica_queues: &mut HashMap<String, i64>,
) -> String {
    let decode_device = if config.runtime.qec.decode_device.trim().is_empty() {
        "GPU"
    } else {
        config.runtime.qec.decode_device.as_str()
    };
    let decode_base = base_node_name(decode_device);
    match stage {
        "PRE" | "MID" | "TRANSFORM" | "POST" => {
            let base = runtime_bind_base(&classical_stage_device(raw, stage));
            pick_node(raw, config, replica_loads, replica_queues, &base)
        }
        "SEND_QA" => pick_node(raw, config, replica_loads, replica_queues, "CPU"),
        "QA_CTRL_PROGRAM" | "QA_CTRL_READOUT" => {
            pick_node(raw, config, replica_loads, replica_queues, "QA_CTRL")
        }
        "QA" => pick_node(raw, config, replica_loads, replica_queues, "QA"),
        "RECV_QA" => pick_node(raw, config, replica_loads, replica_queues, "CPU"),
        "SEND_DQC" => {
            let mode = control_variant_link_mode(control);
            if mode == "ctrl_fast" {
                pick_node(raw, config, replica_loads, replica_queues, "QA_CTRL")
            } else if matches!(mode, "qpu_direct" | "full_bypass") {
                pick_node(raw, config, replica_loads, replica_queues, "QA")
            } else {
                pick_node(raw, config, replica_loads, replica_queues, "CPU")
            }
        }
        "DQC_CTRL_STAGE" => {
            if control_variant_link_mode(control) == "full_bypass" {
                pick_node(raw, config, replica_loads, replica_queues, "DQC")
            } else {
                pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL")
            }
        }
        "DQC" => pick_node(raw, config, replica_loads, replica_queues, "DQC"),
        "DQC_CTRL_READOUT" => {
            if control_variant_link_mode(control) == "full_bypass" {
                pick_node(raw, config, replica_loads, replica_queues, "DQC")
            } else {
                pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL")
            }
        }
        "RECV_DQC" => pick_node(raw, config, replica_loads, replica_queues, "CPU"),
        "COMPILATION_ANALYZE" | "COMPILATION_ROUTE" | "COMPILATION_IR_TX" => {
            let base = runtime_bind_base(&config.runtime.compilation.compile_device);
            pick_node(raw, config, replica_loads, replica_queues, &base)
        }
        "CUT_SELECT" | "CUT_METADATA_TX" => {
            let base = runtime_bind_base(&config.runtime.cutting.optimizer_device);
            pick_node(raw, config, replica_loads, replica_queues, &base)
        }
        "CUT_PREPARE" => pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL"),
        "CUT_RESULT_TX" | "CUT_RECONSTRUCT" => {
            let base = runtime_bind_base(&config.runtime.cutting.reconstruction_device);
            pick_node(raw, config, replica_loads, replica_queues, &base)
        }
        "QEM_CALIBRATE" | "QEM_CALIB_TX" => {
            let base = runtime_bind_base(&config.runtime.qem.calibration_device);
            pick_node(raw, config, replica_loads, replica_queues, &base)
        }
        "QEM_APPLY" => {
            let base = runtime_bind_base(&config.runtime.qem.apply_device);
            pick_node(raw, config, replica_loads, replica_queues, &base)
        }
        "QEC_READOUT" | "QEC_CTRL_APPLY" => {
            pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL")
        }
        "QEC_SYNDROME_TX" => {
            if decode_base == "DQC_CTRL" {
                pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL")
            } else {
                let base = runtime_bind_base(decode_device);
                pick_node(raw, config, replica_loads, replica_queues, &base)
            }
        }
        "QEC_DECODE" | "QEC_FEEDBACK_TX" => {
            if decode_base == "DQC_CTRL" {
                pick_node(raw, config, replica_loads, replica_queues, "DQC_CTRL")
            } else {
                let base = runtime_bind_base(decode_device);
                pick_node(raw, config, replica_loads, replica_queues, &base)
            }
        }
        _ => pick_node(raw, config, replica_loads, replica_queues, "CPU"),
    }
}

fn payload_bytes_for_stage(raw: &mut RawJobSpec, config: &NativeConfig, stage: &str) -> i64 {
    match stage {
        "SEND_QA" => raw.qa_in_bytes.max(0),
        "RECV_QA" => qa_result_bytes(raw, &control_meta(config)),
        "SEND_DQC" => raw.dqc_in_bytes.max(0),
        "RECV_DQC" => dqc_result_bytes(raw, &control_meta(config)),
        "COMPILATION_IR_TX" => {
            let (_, _, base, _) = compilation_profile(&config.runtime.compilation.variant);
            let (_, _, _, routing_factor) =
                compilation_profile(&config.runtime.compilation.variant);
            let qubits = raw.dqc_logical_qubits.max(1) as f64;
            let circuits = raw.dqc_num_circuits.max(1) as f64;
            let params = raw.param_count.unwrap_or(0).max(0) as f64;
            ensure_compilation_state(raw, config);
            let depth = raw
                .meta
                .get("compilation_output_depth")
                .and_then(|v| v.as_i64())
                .unwrap_or_else(|| effective_compilation_depth(raw))
                .max(1);
            let mut gate_volume = effective_compilation_gate_volume(raw, depth);
            if let Some(twoq) = raw
                .meta
                .get("compilation_output_2q_gates")
                .and_then(|v| v.as_i64())
            {
                gate_volume = gate_volume.max(2.0 * (twoq.max(0) as f64));
            }
            let structural_bytes = 72.0 * qubits
                + 12.0 * (depth as f64)
                + 18.0 * params
                + 96.0 * circuits
                + 1.6 * gate_volume;
            let batching_factor = 1.0 + ((circuits + 1.0).log2() / 5.0).min(1.0);
            let basis_factor = 1.0
                + ((config.runtime.compilation.target_basis_size.max(0) as f64) / 32.0).min(0.35);
            let variant_factor = (0.85 + 0.25 * routing_factor) * basis_factor;
            py_round_to_i64((base as f64) + structural_bytes * batching_factor * variant_factor)
        }
        "QEM_CALIB_TX" => {
            let (_, _, base, _, _) = qem_profile(&config.runtime.qem.variant);
            let qubits = raw.dqc_logical_qubits.max(1) as f64;
            let circuits = raw.dqc_num_circuits.max(1) as f64;
            let shot_scale = (raw.dqc_shots.max(1) as f64).sqrt().max(1.0);
            let payload = (base as f64
                + 320.0 * qubits
                + 10.0 * qubits * qubits
                + 32.0 * circuits
                + 6.0 * qubits * shot_scale)
                * qem_variant_complexity(config);
            py_round_to_i64(payload)
        }
        "QEM_APPLY" => {
            let (_, _, _, base, _) = qem_profile(&config.runtime.qem.variant);
            let qubits = raw.dqc_logical_qubits.max(1) as f64;
            let circuits = raw.dqc_num_circuits.max(1) as f64;
            let params = raw.param_count.unwrap_or(0).max(0) as f64;
            let shot_scale = (raw.dqc_shots.max(1) as f64).sqrt().max(1.0);
            let payload = (base as f64
                + 0.35 * (raw.dqc_out_bytes.max(0) as f64)
                + 96.0 * circuits
                + 28.0 * qubits
                + 18.0 * params
                + 4.0 * circuits * shot_scale)
                * qem_variant_complexity(config);
            py_round_to_i64(payload)
        }
        "CUT_METADATA_TX" => {
            ensure_cutting_state(raw, config);
            let (_, _, _, profile_metadata_bytes, _, _, base_fragment_count) =
                cutting_profile(&config.runtime.cutting.variant);
            let cuts = raw
                .meta
                .get("cutting_cuts")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let fragments = raw
                .meta
                .get("cutting_fragment_count")
                .and_then(|v| v.as_i64())
                .unwrap_or(base_fragment_count)
                .max(1);
            let scheduler_n = raw
                .meta
                .get("cutting_scheduler_fragments")
                .and_then(|v| v.as_i64())
                .unwrap_or(fragments)
                .max(1);
            let fragment_q = raw
                .meta
                .get("cutting_fragment_qubits")
                .and_then(|v| v.as_i64())
                .unwrap_or(raw.dqc_logical_qubits)
                .max(1);
            let fragment_d = raw
                .meta
                .get("cutting_fragment_depth")
                .and_then(|v| v.as_i64())
                .unwrap_or(raw.dqc_depth.unwrap_or(1))
                .max(1);
            let params = raw.param_count.unwrap_or(0).max(0);
            let program_bytes = (raw.dqc_in_bytes.max(0) / 4).clamp(24_000, 512_000) as f64;
            let structural_program_bytes = 64.0 * (fragment_q as f64)
                + 12.0 * (fragment_d as f64)
                + 20.0 * (params as f64)
                + 48.0 * (raw.dqc_num_circuits.max(1) as f64);
            let replicated_program = program_bytes * (1.0 + 0.18 * ((fragments - 1).max(0) as f64));
            let descriptor_bytes = (fragments as f64)
                * (160.0 * (fragment_q as f64)
                    + 8.0 * (fragment_d as f64)
                    + 24.0 * (params as f64));
            let mut planner_bytes =
                1024.0 * (cuts as f64) + 768.0 * (fragments as f64) + 256.0 * (scheduler_n as f64);
            if config.runtime.cutting.gate_lo || config.runtime.cutting.wire_lo {
                planner_bytes *= 1.2;
            }
            py_round_to_i64(
                (profile_metadata_bytes as f64)
                    + replicated_program
                    + descriptor_bytes
                    + planner_bytes
                    + 0.65 * structural_program_bytes * (fragments as f64),
            )
        }
        "CUT_RESULT_TX" => {
            ensure_cutting_state(raw, config);
            let (_, _, _, _, profile_result_bytes, _, base_fragment_count) =
                cutting_profile(&config.runtime.cutting.variant);
            let fragments = raw
                .meta
                .get("cutting_fragment_count")
                .and_then(|v| v.as_i64())
                .unwrap_or(base_fragment_count)
                .max(1);
            let scheduler_n = raw
                .meta
                .get("cutting_scheduler_fragments")
                .and_then(|v| v.as_i64())
                .unwrap_or(fragments)
                .max(1);
            let fragment_q = raw
                .meta
                .get("cutting_fragment_qubits")
                .and_then(|v| v.as_i64())
                .unwrap_or(raw.dqc_logical_qubits)
                .max(1);
            let fragment_d = raw
                .meta
                .get("cutting_fragment_depth")
                .and_then(|v| v.as_i64())
                .unwrap_or(raw.dqc_depth.unwrap_or(1))
                .max(1);
            let params = raw.param_count.unwrap_or(0).max(0);
            let base_result =
                (profile_result_bytes as f64).max(0.40 * (raw.dqc_out_bytes.max(0) as f64));
            let mut sample_factor = if raw
                .meta
                .get("cutting_execution_model")
                .and_then(|v| v.as_str())
                .unwrap_or("sampled_qpd")
                == "sampled_qpd"
            {
                1.0 + ((1000_i64.max(2) as f64).log2() / 8.0).min(1.5)
            } else {
                let exact_mult = raw
                    .meta
                    .get("cutting_exec_multiplier_exact")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.0)
                    .max(1.0);
                1.0 + ((exact_mult + 1.0).log2() / 6.0).min(1.5)
            };
            if raw
                .meta
                .get("cutting_shot_allocation_strategy")
                .and_then(|v| v.as_str())
                .unwrap_or("uniform")
                != "uniform"
            {
                sample_factor *= 1.08;
            }
            let fragment_factor =
                (0.55 + 0.10 * (fragments as f64) + 0.06 * (scheduler_n as f64)).min(2.2);
            let distributed_factor = if config.runtime.cutting.distributed_reconstruction {
                1.0 + ((config.runtime.cutting.reconstruction_workers.max(2) as f64).log2() / 10.0)
                    .min(0.6)
            } else {
                1.0
            };
            let stats_bytes = (fragments as f64)
                * (128.0 * (fragment_q as f64)
                    + 12.0 * (fragment_d as f64)
                    + 16.0 * (params as f64));
            py_round_to_i64(
                (profile_result_bytes as f64)
                    + base_result * fragment_factor * sample_factor * distributed_factor
                    + stats_bytes,
            )
        }
        "QEC_SYNDROME_TX" => qec_syndrome_bytes(raw, config),
        "QEC_FEEDBACK_TX" => qec_feedback_bytes(raw, config),
        _ => 0,
    }
}

fn route_meta_for_stage(
    raw: &mut RawJobSpec,
    config: &NativeConfig,
    stage: &str,
    device: &str,
    control: &ControlRuntimeMeta,
) -> HashMap<String, Value> {
    let mode = control_variant_link_mode(control);
    let bound = |raw: &RawJobSpec, base: &str| -> String {
        let key = replica_meta_key(base);
        raw.meta
            .get(&key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| base.to_string())
    };
    match stage {
        "SEND_QA" => tx_meta(device, &bound(raw, "QA_CTRL")),
        "RECV_QA" => tx_meta(&bound(raw, "QA_CTRL"), device),
        "SEND_DQC" => {
            if mode == "ctrl_fast" {
                tx_meta(&bound(raw, "QA_CTRL"), &bound(raw, "DQC_CTRL"))
            } else if matches!(mode, "qpu_direct" | "full_bypass") {
                tx_meta(&bound(raw, "QA"), &bound(raw, "DQC"))
            } else {
                tx_meta(device, &bound(raw, "DQC_CTRL"))
            }
        }
        "RECV_DQC" => {
            if mode == "full_bypass" {
                HashMap::new()
            } else {
                tx_meta(&bound(raw, "DQC_CTRL"), device)
            }
        }
        "COMPILATION_IR_TX" => tx_meta(
            &runtime_bind_base(&config.runtime.compilation.compile_device),
            &bound(raw, "DQC_CTRL"),
        ),
        "CUT_METADATA_TX" => tx_meta(
            &runtime_bind_base(&config.runtime.cutting.optimizer_device),
            &bound(raw, "DQC_CTRL"),
        ),
        "CUT_RESULT_TX" => tx_meta(
            &bound(raw, "DQC_CTRL"),
            &runtime_bind_base(&config.runtime.cutting.reconstruction_device),
        ),
        "QEM_CALIB_TX" => tx_meta(
            &runtime_bind_base(&config.runtime.qem.calibration_device),
            &bound(raw, "DQC_CTRL"),
        ),
        "QEC_SYNDROME_TX" => {
            let decode_device = if config.runtime.qec.decode_device.trim().is_empty() {
                "GPU"
            } else {
                config.runtime.qec.decode_device.as_str()
            };
            let decode_node = if base_node_name(decode_device) == "DQC_CTRL" {
                "DQC_CTRL".to_string()
            } else {
                runtime_bind_base(decode_device)
            };
            tx_meta(&bound(raw, "DQC_CTRL"), &decode_node)
        }
        "QEC_FEEDBACK_TX" => {
            let decode_device = if config.runtime.qec.decode_device.trim().is_empty() {
                "GPU"
            } else {
                config.runtime.qec.decode_device.as_str()
            };
            let decode_node = if base_node_name(decode_device) == "DQC_CTRL" {
                "DQC_CTRL".to_string()
            } else {
                runtime_bind_base(decode_device)
            };
            tx_meta(&decode_node, &bound(raw, "DQC_CTRL"))
        }
        _ => HashMap::new(),
    }
}

fn resolve_duration(
    raw: &mut RawJobSpec,
    config: &NativeConfig,
    stage: &str,
    device: &str,
    payload_bytes: i64,
    route_meta: &HashMap<String, Value>,
    qa: &QaModelMeta,
    dqc: &DqcModelMeta,
    control: &ControlRuntimeMeta,
) -> f64 {
    match stage {
        "PRE" | "MID" | "TRANSFORM" | "POST" => {
            classical_stage_time(raw, stage, base_node_name(device))
        }
        "SEND_QA" => route_edge_time_s(config, route_meta, payload_bytes),
        "QA_CTRL_PROGRAM" => qa_ctrl_program_time_s(qa, control),
        "QA" => qa_exec_time_s(raw, qa),
        "QA_CTRL_READOUT" => qa_ctrl_readout_time_s(raw, qa, control),
        "RECV_QA" => route_edge_time_s(config, route_meta, payload_bytes),
        "SEND_DQC" => route_edge_time_s(config, route_meta, payload_bytes),
        "DQC_CTRL_STAGE" => {
            if control_variant_link_mode(control) == "full_bypass" {
                0.0
            } else {
                dqc_ctrl_stage_time_s(dqc, control)
            }
        }
        "DQC" => dqc_exec_time_s(raw, dqc) * dqc_exec_multiplier(raw, config),
        "DQC_CTRL_READOUT" => {
            if control_variant_link_mode(control) == "full_bypass" {
                0.0
            } else {
                dqc_ctrl_readout_time_s(control)
            }
        }
        "RECV_DQC" => {
            if control_variant_link_mode(control) == "full_bypass" {
                0.0
            } else {
                route_edge_time_s(config, route_meta, payload_bytes)
            }
        }
        "COMPILATION_ANALYZE" => {
            ensure_compilation_state(raw, config);
            let (analyze_s, _, _, _) = compilation_profile(&config.runtime.compilation.variant);
            let depth_factor =
                1.0 + ((raw.dqc_depth.unwrap_or(0).max(0) - 600).max(0) as f64 / 3000.0);
            let qubit_factor = 1.0 + (raw.dqc_logical_qubits.max(1) as f64 / 128.0);
            let cache_factor = if raw
                .meta
                .get("compilation_cache_hit")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                config.runtime.compilation.cache_hit_factor
            } else {
                1.0
            };
            let accelerator = match config
                .runtime
                .compilation
                .accelerator_mode
                .trim()
                .to_lowercase()
                .as_str()
            {
                "gpu" => 0.58,
                "batch_gpu" => 0.42,
                _ => 1.0,
            };
            let workers = config.runtime.compilation.compile_workers.max(1) as f64;
            let worker_factor = 1.0 / workers.sqrt().min(4.0);
            let approximation = 1.0
                - 0.35
                    * config
                        .runtime
                        .compilation
                        .approximation_level
                        .clamp(0.0, 1.0);
            let drift = 1.0 + config.runtime.compilation.calibration_change_rate.max(0.0);
            analyze_s
                * depth_factor
                * qubit_factor
                * cache_factor
                * drift
                * accelerator
                * worker_factor
                * approximation
        }
        "COMPILATION_ROUTE" => {
            ensure_compilation_state(raw, config);
            let (_, route_s, _, routing_factor) =
                compilation_profile(&config.runtime.compilation.variant);
            let depth_factor =
                1.0 + ((raw.dqc_depth.unwrap_or(0).max(0) - 600).max(0) as f64 / 3000.0);
            let qubit_factor = 1.0 + (raw.dqc_logical_qubits.max(1) as f64 / 128.0);
            let cache_factor = if raw
                .meta
                .get("compilation_cache_hit")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                config.runtime.compilation.cache_hit_factor
            } else {
                1.0
            };
            let heuristic_factor = match config
                .runtime
                .compilation
                .routing_heuristic
                .trim()
                .to_lowercase()
                .as_str()
            {
                "sabre" | "" => 1.0,
                "noise_adaptive_sabre" => 1.18,
                "rl_routing" => 0.88,
                "controlled_error" => 1.30,
                "lookahead" => 1.12,
                _ => 1.05,
            };
            let accelerator = match config
                .runtime
                .compilation
                .accelerator_mode
                .trim()
                .to_lowercase()
                .as_str()
            {
                "gpu" => 0.58,
                "batch_gpu" => 0.42,
                _ => 1.0,
            };
            let workers = config.runtime.compilation.compile_workers.max(1) as f64;
            let worker_factor = 1.0 / workers.sqrt().min(4.0);
            let approximation = 1.0
                - 0.35
                    * config
                        .runtime
                        .compilation
                        .approximation_level
                        .clamp(0.0, 1.0);
            let drift = 1.0 + config.runtime.compilation.calibration_change_rate.max(0.0);
            let depth_out = if config.runtime.compilation.output_depth_factor > 0.0 {
                config.runtime.compilation.output_depth_factor
            } else {
                1.0
            };
            let twoq_out = if config.runtime.compilation.output_2q_gate_factor > 0.0 {
                config.runtime.compilation.output_2q_gate_factor
            } else {
                1.0
            };
            let output_factor = (0.5 * depth_out + 0.5 * twoq_out).max(0.2);
            route_s
                * depth_factor
                * qubit_factor
                * routing_factor
                * heuristic_factor
                * cache_factor
                * drift
                * output_factor
                * accelerator
                * worker_factor
                * approximation
        }
        "COMPILATION_IR_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "QEM_CALIBRATE" => {
            let (cal_s, _, _, _, _) = qem_profile(&config.runtime.qem.variant);
            cal_s * ((raw.dqc_logical_qubits.max(1) as f64 / 32.0).max(1.0))
                + config.runtime.qem.calibration_refresh_s.max(0.0)
                + config.runtime.qem.stabilization_overhead_s.max(0.0)
        }
        "QEM_CALIB_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "QEM_APPLY" => {
            let (_, apply_s, _, _, _) = qem_profile(&config.runtime.qem.variant);
            let confidence = (-(1.0 - config.runtime.qem.target_confidence)
                .max(1e-12)
                .log10()
                / -0.05_f64.log10())
            .max(1.0);
            let variance = config.runtime.qem.variance_overhead.max(1.0).sqrt();
            let dynamic = if config.runtime.qem.dynamic_circuit {
                1.15
            } else {
                1.0
            };
            apply_s
                * ((raw.dqc_num_circuits.max(1) as f64 / 64.0).max(1.0))
                * confidence
                * variance
                * dynamic
        }
        "CUT_SELECT" => {
            ensure_cutting_state(raw, config);
            let base = raw
                .meta
                .get("cutting_profile_select_s")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let cuts = raw
                .meta
                .get("cutting_cuts")
                .and_then(|v| v.as_i64())
                .unwrap_or(0) as f64;
            let backjump_factor =
                1.0 + ((config.runtime.cutting.max_backjumps.max(0) as f64) / 128.0).min(1.0);
            base + cuts * 3.0e-4 * backjump_factor
                + config.runtime.cutting.cut_search_timeout_s.max(0.0)
        }
        "CUT_METADATA_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "CUT_PREPARE" => {
            ensure_cutting_state(raw, config);
            let base = raw
                .meta
                .get("cutting_profile_prepare_s")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let fragments = raw
                .meta
                .get("cutting_fragment_count")
                .and_then(|v| v.as_i64())
                .unwrap_or(1) as f64;
            base + fragments * 1.5e-4
        }
        "CUT_RESULT_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "CUT_RECONSTRUCT" => {
            ensure_cutting_state(raw, config);
            let base = raw
                .meta
                .get("cutting_profile_reconstruct_s")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let fragments = raw
                .meta
                .get("cutting_fragment_count")
                .and_then(|v| v.as_i64())
                .unwrap_or(1) as f64;
            let workers = config.runtime.cutting.reconstruction_workers.max(1) as f64;
            let parallel = if config.runtime.cutting.distributed_reconstruction {
                workers.sqrt()
            } else {
                1.0
            };
            let fanin = 1.0 + 0.08 * (config.runtime.cutting.fanin_tree_depth.max(0) as f64);
            let heterogeneity = 1.0 + config.runtime.cutting.fragment_heterogeneity.max(0.0);
            base + fragments * 3.0e-4 * heterogeneity * fanin / parallel
        }
        "QEC_READOUT" => config.runtime.qec.ctrl_readout_s.max(0.0),
        "QEC_SYNDROME_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "QEC_DECODE" => qec_decode_time_s(raw, config, true),
        "QEC_FEEDBACK_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "QEC_CTRL_APPLY" => config.runtime.qec.ctrl_apply_s.max(0.0),
        _ => 0.0,
    }
}

pub fn lower_raw_jobs(
    config: &NativeConfig,
    raw_jobs: Vec<RawJobSpec>,
) -> Result<Vec<NativeJobSpec>, String> {
    let qa = qa_model_meta(config);
    let dqc = dqc_model_meta(config);
    let control = control_meta(config);
    let py_randoms = py_random_stream(config);
    let mut py_random_idx = 0usize;
    let mut replica_loads: HashMap<String, f64> = config
        .graph
        .nodes
        .iter()
        .map(|node| (node.id.clone(), 0.0))
        .collect();
    let mut replica_queues: HashMap<String, i64> = config
        .graph
        .nodes
        .iter()
        .map(|node| (node.id.clone(), 0))
        .collect();
    let mut out = Vec::with_capacity(raw_jobs.len());
    for mut raw in raw_jobs {
        let mut tasks = Vec::new();
        let pipeline = raw
            .pipeline
            .clone()
            .unwrap_or_else(|| STAGES.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        for stage in &pipeline {
            match stage.as_str() {
                "SEND_DQC" => {
                    if config.runtime.compilation.enabled {
                        note_send_dqc(&mut raw, config);
                        if needs_compilation(&mut raw, config) {
                            let cache_hit = config.runtime.compilation.cache_enabled
                                && next_py_random(&py_randoms, &mut py_random_idx)
                                    < config.runtime.compilation.cache_hit_rate;
                            raw.meta.insert(
                                "compilation_cache_hit".to_string(),
                                Value::from(cache_hit),
                            );
                            let send_count = raw
                                .meta
                                .get("dqc_send_count")
                                .and_then(|v| v.as_i64())
                                .unwrap_or(0);
                            for comp in COMPILATION_STAGES {
                                let uncached = match comp {
                                    "COMPILATION_ANALYZE" => {
                                        let (analyze_s, _, _, _) = compilation_profile(
                                            &config.runtime.compilation.variant,
                                        );
                                        let depth_factor = 1.0
                                            + ((raw.dqc_depth.unwrap_or(0).max(0) - 600).max(0)
                                                as f64
                                                / 3000.0);
                                        let qubit_factor =
                                            1.0 + (raw.dqc_logical_qubits.max(1) as f64 / 128.0);
                                        analyze_s * depth_factor * qubit_factor
                                    }
                                    "COMPILATION_ROUTE" => {
                                        let (_, route_s, _, routing_factor) = compilation_profile(
                                            &config.runtime.compilation.variant,
                                        );
                                        let depth_factor = 1.0
                                            + ((raw.dqc_depth.unwrap_or(0).max(0) - 600).max(0)
                                                as f64
                                                / 3000.0);
                                        let qubit_factor =
                                            1.0 + (raw.dqc_logical_qubits.max(1) as f64 / 128.0);
                                        route_s * depth_factor * qubit_factor * routing_factor
                                    }
                                    "COMPILATION_IR_TX" => 0.0,
                                    _ => 0.0,
                                };
                                let mut extra = HashMap::new();
                                extra.insert(
                                    "compilation_chain_key".to_string(),
                                    Value::from(send_count),
                                );
                                extra.insert(
                                    "compilation_uncached_duration_s".to_string(),
                                    Value::from(uncached),
                                );
                                if comp == COMPILATION_STAGES[0] {
                                    extra.insert(
                                        "compilation_chain_start".to_string(),
                                        Value::from(true),
                                    );
                                }
                                if comp == COMPILATION_STAGES[COMPILATION_STAGES.len() - 1] {
                                    extra.insert(
                                        "compilation_chain_end".to_string(),
                                        Value::from(true),
                                    );
                                }
                                append_resolved_task(
                                    &mut tasks,
                                    &mut raw,
                                    config,
                                    comp,
                                    &qa,
                                    &dqc,
                                    &control,
                                    &mut replica_loads,
                                    &mut replica_queues,
                                    Some(extra),
                                );
                            }
                            let compiled = if config.runtime.compilation.per_dqc {
                                send_count + 1
                            } else {
                                1
                            };
                            raw.meta.insert(
                                "compilation_compiled_send_count".to_string(),
                                Value::from(compiled),
                            );
                        }
                    }
                    if config.runtime.cutting.enabled && cutting_needs_pre(&mut raw, config) {
                        for cut in CUT_PRE_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                cut,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        cutting_mark_prepared(&mut raw, config);
                    }
                    if config.runtime.qem.enabled && qem_needs_calibration(&mut raw, config) {
                        for qem in QEM_PRE_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                qem,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        qem_mark_calibrated(&mut raw, config);
                    }
                    append_resolved_task(
                        &mut tasks,
                        &mut raw,
                        config,
                        stage,
                        &qa,
                        &dqc,
                        &control,
                        &mut replica_loads,
                        &mut replica_queues,
                        None,
                    );
                }
                "DQC_CTRL_STAGE" => {
                    let dev = resolve_device(
                        &mut raw,
                        config,
                        stage,
                        &control,
                        &mut replica_loads,
                        &mut replica_queues,
                    );
                    let dur = resolve_duration(
                        &mut raw,
                        config,
                        stage,
                        &dev,
                        0,
                        &HashMap::new(),
                        &qa,
                        &dqc,
                        &control,
                    );
                    let pred_exec_units = raw.dqc_num_circuits.max(0) * raw.dqc_shots.max(0);
                    let pred_exec_s = dqc_exec_time_s(&raw, &dqc);
                    tasks.push(make_task(
                        stage,
                        &dev,
                        dur,
                        0.0,
                        0,
                        0,
                        HashMap::from([
                            (
                                "dqc_batch_exec_units".to_string(),
                                Value::from(pred_exec_units),
                            ),
                            ("dqc_batch_pred_s".to_string(), Value::from(pred_exec_s)),
                        ]),
                    ));
                }
                "RECV_DQC" => {
                    append_resolved_task(
                        &mut tasks,
                        &mut raw,
                        config,
                        stage,
                        &qa,
                        &dqc,
                        &control,
                        &mut replica_loads,
                        &mut replica_queues,
                        None,
                    );
                    if config.runtime.qem.enabled {
                        for qem in QEM_POST_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                qem,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        qem_mark_applied(&mut raw, config);
                    }
                    if config.runtime.cutting.enabled {
                        for cut in CUT_POST_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                cut,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        cutting_mark_post_completed(&mut raw, config);
                    }
                }
                _ => append_resolved_task(
                    &mut tasks,
                    &mut raw,
                    config,
                    stage,
                    &qa,
                    &dqc,
                    &control,
                    &mut replica_loads,
                    &mut replica_queues,
                    None,
                ),
            }
        }
        let qec_meta = if config.runtime.qec.enabled {
            let mut probe = raw.clone();
            let decode_first = qec_decode_time_s(&mut probe, config, true);
            let decode_steady = qec_decode_time_s(&mut probe, config, true);
            let active_exec_total_s = circuit_len_us(&raw, &dqc)
                * (raw.dqc_num_circuits.max(1) as f64)
                * (raw.dqc_shots.max(1) as f64)
                * 1e-6
                * dqc_exec_multiplier(&mut raw.clone(), config);
            HashMap::from([
                (
                    "qec_syndrome_bytes".to_string(),
                    Value::from(qec_syndrome_bytes(&raw, config)),
                ),
                (
                    "qec_feedback_bytes".to_string(),
                    Value::from(qec_feedback_bytes(&raw, config)),
                ),
                ("qec_decode_first_s".to_string(), Value::from(decode_first)),
                (
                    "qec_decode_steady_s".to_string(),
                    Value::from(decode_steady),
                ),
                (
                    "qec_active_exec_total_s".to_string(),
                    Value::from(active_exec_total_s),
                ),
            ])
        } else {
            HashMap::new()
        };
        let mut meta = HashMap::new();
        meta.insert(
            "pipeline".to_string(),
            Value::Array(pipeline.iter().map(|s| Value::String(s.clone())).collect()),
        );
        meta.insert(
            "conversion_mode".to_string(),
            Value::String("subroutine_aware_stage_lowering".to_string()),
        );
        meta.insert("qa_shots".to_string(), Value::from(raw.qa_shots));
        meta.insert(
            "cutting_fragment_qubits".to_string(),
            Value::from(cutting_fragment_qubits(&mut raw, config)),
        );
        meta.insert(
            "cutting_scheduler_fragments".to_string(),
            Value::from(cutting_scheduler_fragments(&mut raw, config)),
        );
        let mut sub = Map::new();
        sub.insert(
            "compilation".to_string(),
            Value::from(config.runtime.compilation.enabled),
        );
        sub.insert("qem".to_string(), Value::from(config.runtime.qem.enabled));
        sub.insert(
            "cutting".to_string(),
            Value::from(config.runtime.cutting.enabled),
        );
        sub.insert("qec".to_string(), Value::from(config.runtime.qec.enabled));
        sub.insert(
            "quality".to_string(),
            Value::from(config.runtime.quality.enabled),
        );
        sub.insert(
            "planning".to_string(),
            Value::from(config.runtime.planning.enabled),
        );
        sub.insert(
            "arrival".to_string(),
            Value::from(
                config.runtime.arrival.mode.trim().to_lowercase() != "static"
                    && !config.runtime.arrival.mode.is_empty(),
            ),
        );
        meta.insert("subroutines_lowered".to_string(), Value::Object(sub));
        if let Some(v) = raw.meta.get("qa_success_p").cloned() {
            meta.insert("qa_success_p".to_string(), v);
        }
        meta.extend(qec_meta);
        out.push(NativeJobSpec {
            job_id: raw.job_id,
            arrive_time_s: raw.arrive_time_s,
            workload: raw.workload.clone(),
            tasks,
            meta,
        });
    }
    Ok(out)
}
