use super::*;

pub(super) fn cutting_profile(variant: &str) -> (f64, f64, f64, i64, i64, f64, i64) {
    match variant.trim().to_lowercase().as_str() {
        "wire_cutting_qpd" => (2.5e-3, 1.2e-3, 3.8e-3, 28_000, 48_000, 16.0, 2),
        "gate_cutting_qpd" => (2.2e-3, 1.5e-3, 4.2e-3, 34_000, 64_000, 9.0, 2),
        _ => (3.0e-3, 1.4e-3, 4.8e-3, 36_000, 72_000, 12.0, 2),
    }
}

pub(super) fn ensure_cutting_state(raw: &mut RawJobSpec, config: &NativeConfig) {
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
    let cuts = if variant == "wire_cutting_qpd" || variant == "gate_cutting_qpd" {
        1_i64
    } else {
        let q = raw.dqc_logical_qubits.max(1);
        let target_q = 32_i64;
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
        let target_depth = 600_i64;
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
    let exec_multiplier_exact = sampling_overhead.clamp(1.0, 1024.0);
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
        raw.dqc_logical_qubits.clamp(1, 32)
    };
    let depth = raw.dqc_depth.unwrap_or(1).max(1);
    let fragment_depth = if variant == "gate_cutting_qpd" {
        ((depth + cuts) / (cuts + 1).max(1)).max(1)
    } else {
        depth.clamp(1, 600)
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

pub(super) fn cutting_needs_pre(raw: &mut RawJobSpec, config: &NativeConfig) -> bool {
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

pub(super) fn cutting_mark_prepared(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn cutting_mark_post_completed(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn cutting_exec_multiplier(raw: &mut RawJobSpec, config: &NativeConfig) -> f64 {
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

pub(super) fn cutting_fragment_qubits(raw: &mut RawJobSpec, config: &NativeConfig) -> i64 {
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

pub(super) fn cutting_scheduler_fragments(raw: &mut RawJobSpec, config: &NativeConfig) -> i64 {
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
