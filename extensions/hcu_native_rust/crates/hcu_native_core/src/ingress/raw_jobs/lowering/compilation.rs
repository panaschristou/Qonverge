use super::{py_round_to_i64, NativeConfig, RawJobSpec, Value};

pub(super) fn effective_compilation_depth(raw: &RawJobSpec) -> i64 {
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

pub(super) fn effective_compilation_gate_volume(raw: &RawJobSpec, depth: i64) -> f64 {
    let g1 = raw.gate_count_1q.unwrap_or(0).max(0);
    let g2 = raw.gate_count_2q.unwrap_or(0).max(0);
    if g1 > 0 || g2 > 0 {
        return (g1 + 2 * g2) as f64;
    }
    (depth.max(1) * (raw.dqc_logical_qubits.max(1) / 2).max(1)) as f64
}

pub(super) fn classical_stage_device(raw: &RawJobSpec, stage: &str) -> String {
    raw.classical_devices
        .as_ref()
        .and_then(|m| m.get(stage).cloned())
        .unwrap_or_else(|| "CPU".to_string())
}

pub(super) fn classical_stage_time(raw: &RawJobSpec, stage: &str, base_device: &str) -> f64 {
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

pub(super) fn compilation_profile(variant: &str) -> (f64, f64, i64, f64) {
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

pub(super) fn ensure_compilation_state(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn note_send_dqc(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn needs_compilation(raw: &mut RawJobSpec, config: &NativeConfig) -> bool {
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
