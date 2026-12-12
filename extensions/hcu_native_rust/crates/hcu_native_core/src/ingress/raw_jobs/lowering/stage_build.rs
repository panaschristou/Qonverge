use super::{
    base_node_name, circuit_len_us, classical_stage_device, classical_stage_time,
    compilation_profile, control_meta, control_variant_link_mode, cutting_exec_multiplier,
    cutting_fragment_qubits, cutting_profile, dqc_ctrl_readout_time_s, dqc_ctrl_stage_time_s,
    dqc_exec_time_s, dqc_pub_interval_contract, dqc_result_bytes, effective_compilation_depth,
    effective_compilation_gate_volume, ensure_compilation_state, ensure_cutting_state, make_task,
    pick_node, py_round_to_i64, qa_ctrl_program_time_s, qa_ctrl_readout_time_s, qa_exec_time_s,
    qa_result_bytes, qec_decode_time_s, qec_feedback_bytes, qec_syndrome_bytes,
    qem_exec_multiplier, qem_profile, qem_variant_complexity, replica_meta_key, route_edge_time_s,
    runtime_bind_base, tx_meta, ControlRuntimeMeta, DqcModelMeta, HashMap, NativeConfig,
    NativeStageTask, QaModelMeta, RawJobSpec, Value,
};

pub(super) fn task_requirements(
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

pub(super) fn dqc_exec_multiplier(raw: &mut RawJobSpec, config: &NativeConfig) -> f64 {
    let mut mult = 1.0;
    if config.runtime.qem.enabled {
        mult *= qem_exec_multiplier(config);
    }
    if config.runtime.cutting.enabled {
        mult *= cutting_exec_multiplier(raw, config);
    }
    mult.max(1.0)
}

// Raw-job lowering intentionally mirrors the flat raw-stage schema at this boundary.
#[allow(clippy::too_many_arguments)]
pub(super) fn append_resolved_task(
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
        && config
            .runtime
            .qec
            .model
            .trim()
            .eq_ignore_ascii_case("full_stage")
    {
        let multiplier = dqc_exec_multiplier(raw, config);
        let active_exec_s = if let Some(contract) = dqc_pub_interval_contract(raw, multiplier) {
            contract.qec_protected_lifetime_total_s
        } else {
            circuit_len_us(raw, dqc)
                * (raw.dqc_num_circuits.max(1) as f64)
                * (raw.dqc_shots.max(1) as f64)
                * 1e-6
                * multiplier
        };
        duration_s = active_exec_s.max(0.0);
    }
    let (mem_gb, qubits) = task_requirements(raw, stage, &dev, config);
    tasks.push(make_task(
        stage, &dev, duration_s, mem_gb, qubits, payload, route_meta,
    ));
}

pub(super) fn resolve_device(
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

pub(super) fn payload_bytes_for_stage(
    raw: &mut RawJobSpec,
    config: &NativeConfig,
    stage: &str,
) -> i64 {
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
                1.0 + (1000_f64.log2() / 8.0).min(1.5)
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

pub(super) fn route_meta_for_stage(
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

// Duration resolution consumes the complete raw-stage context without changing its schema.
#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_duration(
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
        "DQC" => {
            let multiplier = dqc_exec_multiplier(raw, config);
            if let Some(contract) = dqc_pub_interval_contract(raw, multiplier) {
                contract.dqc_resource_occupied_total_s
            } else {
                dqc_exec_time_s(raw, dqc) * multiplier
            }
        }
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
        "QEC_DECODE" => qec_decode_time_s(raw, config),
        "QEC_FEEDBACK_TX" => route_edge_time_s(config, route_meta, payload_bytes),
        "QEC_CTRL_APPLY" => config.runtime.qec.ctrl_apply_s.max(0.0),
        _ => 0.0,
    }
}
