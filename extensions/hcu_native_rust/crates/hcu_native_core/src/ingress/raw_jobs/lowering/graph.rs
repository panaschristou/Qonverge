use super::{HashMap, NativeConfig, NativeStageTask, RawJobSpec, Value};

pub(super) fn base_node_name(name: &str) -> &str {
    if let Some((head, tail)) = name.rsplit_once('_') {
        if tail.chars().all(|c| c.is_ascii_digit()) {
            return head;
        }
    }
    name
}

pub(super) fn py_round_to_i64(x: f64) -> i64 {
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

pub(super) fn runtime_bind_base(base: &str) -> String {
    base_node_name(base).to_string()
}

pub(super) fn graph_has_node(config: &NativeConfig, name: &str) -> bool {
    config.graph.nodes.iter().any(|node| node.id == name)
}

pub(super) fn group_names(config: &NativeConfig, base: &str) -> Vec<String> {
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

pub(super) fn replica_meta_key(base: &str) -> String {
    match base {
        "QA" => "qa_node".to_string(),
        "DQC" => "dqc_node".to_string(),
        "QA_CTRL" => "qa_ctrl_node".to_string(),
        "DQC_CTRL" => "dqc_ctrl_node".to_string(),
        _ => format!("{}_node", base.to_lowercase()),
    }
}

pub(super) fn replica_unit(raw: &RawJobSpec, base: &str) -> f64 {
    match base {
        "QA" => raw.qa_logical_qubits.max(1) as f64,
        "DQC" => raw.dqc_logical_qubits.max(1) as f64,
        _ => 1.0,
    }
}

pub(super) fn pick_node(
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

pub(super) fn tx_meta(src: &str, dst: &str) -> HashMap<String, Value> {
    HashMap::from([
        ("route_src".to_string(), Value::String(src.to_string())),
        ("route_dst".to_string(), Value::String(dst.to_string())),
        (
            "route_mode".to_string(),
            Value::String("shortest_path_latency".to_string()),
        ),
    ])
}

pub(super) fn edge_time_s(config: &NativeConfig, src: &str, dst: &str, payload_bytes: i64) -> f64 {
    for edge in &config.graph.edges {
        if edge.src == src && edge.dst == dst {
            let payload = payload_bytes.max(0);
            let src_mem = config
                .graph
                .nodes
                .iter()
                .find(|node| node.id == src)
                .map(|node| (node.memory_gb.max(0.0) * 1_000_000_000.0) as i64)
                .unwrap_or(0);
            let dst_mem = config
                .graph
                .nodes
                .iter()
                .find(|node| node.id == dst)
                .map(|node| (node.memory_gb.max(0.0) * 1_000_000_000.0) as i64)
                .unwrap_or(0);
            let max_chunk = match (src_mem > 0, dst_mem > 0) {
                (true, true) => src_mem.min(dst_mem),
                (true, false) => src_mem,
                (false, true) => dst_mem,
                (false, false) => 0,
            };
            let chunks = if max_chunk > 0 && payload > max_chunk {
                ((payload + max_chunk - 1) / max_chunk).max(1)
            } else {
                1
            };
            let transfer = if edge.bandwidth_bps > 0.0 {
                (payload as f64) / edge.bandwidth_bps
            } else {
                0.0
            };
            return ((edge.latency_s * chunks as f64) + transfer).max(0.0);
        }
    }
    0.0
}

pub(super) fn route_edge_time_s(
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

pub(super) fn stage_id(stage: &str) -> i32 {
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

pub(super) fn base_id(device: &str) -> i32 {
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

pub(super) fn make_task(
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
