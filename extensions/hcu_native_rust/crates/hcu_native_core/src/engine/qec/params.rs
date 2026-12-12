use super::interval::QecIntervalDerivation;
use super::types::QecIntervalScope;
use crate::model::types::{NativeConfig, NativeJobSpec};

#[derive(Clone, Debug, Default)]
pub(crate) struct QecJobParams {
    pub(crate) syndrome_bytes: i64,
    pub(crate) feedback_bytes: i64,
    pub(crate) decode_first_s: f64,
    pub(crate) decode_steady_s: f64,
    pub(crate) active_exec_total_s: f64,
    pub(crate) protected_interval_s: f64,
    pub(crate) interval_scope: QecIntervalScope,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct QecWorkloadFacts {
    pub(crate) dqc_num_circuits: i64,
    pub(crate) dqc_shots: i64,
    pub(crate) dqc_circuit_len_us: f64,
    pub(crate) dqc_logical_qubits: i64,
    pub(crate) active_exec_total_s: f64,
}

impl QecJobParams {
    pub(crate) fn from_job(job: &NativeJobSpec, fallback: &NativeQECConfigFallback) -> Self {
        let i64_meta = |key: &str, default: i64| -> i64 {
            job.meta
                .get(key)
                .and_then(|v| v.as_i64())
                .unwrap_or(default)
                .max(0)
        };
        let f64_meta = |key: &str, default: f64| -> f64 {
            job.meta
                .get(key)
                .and_then(|v| v.as_f64())
                .unwrap_or(default)
                .max(0.0)
        };
        let dqc_num_circuits = i64_meta("dqc_pub_count", i64_meta("dqc_num_circuits", 1)).max(1);
        let dqc_shots = i64_meta("dqc_shots_per_pub", i64_meta("dqc_shots", 1)).max(1);
        let dqc_circuit_len_us = f64_meta("dqc_circuit_len_us", derive_circuit_len_us(job, 1, 1));
        let dqc_logical_qubits = i64_meta("dqc_logical_qubits", derive_logical_qubits(job));
        let active_exec_total_s = job
            .meta
            .get("qec_protected_lifetime_total_s")
            .or_else(|| job.meta.get("dqc_qec_protected_total_s"))
            .and_then(|v| v.as_f64())
            .or_else(|| {
                job.meta
                    .get("dqc_active_exec_total_s")
                    .and_then(|v| v.as_f64())
            })
            .unwrap_or_else(|| {
                derive_active_dqc_exec_total_s_from_facts(
                    job,
                    dqc_num_circuits,
                    dqc_shots,
                    dqc_circuit_len_us,
                )
            })
            .max(0.0);
        let facts = QecWorkloadFacts {
            dqc_num_circuits,
            dqc_shots,
            dqc_circuit_len_us,
            dqc_logical_qubits,
            active_exec_total_s,
        };
        Self::from_facts(facts, fallback)
    }

    pub(crate) fn from_facts(facts: QecWorkloadFacts, fallback: &NativeQECConfigFallback) -> Self {
        let derived_decode_first_s = derive_decode_time_s(facts.dqc_logical_qubits, fallback, true);
        let derived_decode_steady_s =
            derive_decode_time_s(facts.dqc_logical_qubits, fallback, false);
        let interval_scope = fallback.interval_scope;
        let derived_interval = QecIntervalDerivation::derive(
            interval_scope,
            facts.dqc_circuit_len_us,
            facts.dqc_num_circuits,
            facts.dqc_shots,
            derive_exec_multiplier_from_facts(facts),
            fallback.interval_batch_executions,
            facts.active_exec_total_s,
        );
        let (derived_syndrome_bytes, derived_feedback_bytes) =
            derive_payload_bytes(facts.dqc_logical_qubits, fallback);
        Self {
            syndrome_bytes: derived_syndrome_bytes,
            feedback_bytes: derived_feedback_bytes,
            decode_first_s: derived_decode_first_s,
            decode_steady_s: derived_decode_steady_s,
            active_exec_total_s: derived_interval.active_exec_total_s,
            protected_interval_s: derived_interval.protected_interval_s,
            interval_scope,
        }
    }
}

fn derive_active_dqc_exec_total_s(job: &NativeJobSpec) -> f64 {
    job.tasks
        .iter()
        .filter(|task| task.stage == "DQC")
        .map(|task| task.duration_s.max(0.0))
        .sum()
}

fn derive_active_dqc_exec_total_s_from_facts(
    job: &NativeJobSpec,
    circuits: i64,
    shots: i64,
    circuit_len_us: f64,
) -> f64 {
    let metadata_active_s =
        circuit_len_us.max(0.0) * 1e-6 * (circuits.max(1) as f64) * (shots.max(1) as f64);
    if metadata_active_s > 0.0 {
        metadata_active_s
    } else {
        derive_active_dqc_exec_total_s(job)
    }
}

fn derive_logical_qubits(job: &NativeJobSpec) -> i64 {
    job.meta
        .get("cutting_fragment_qubits")
        .and_then(|v| v.as_i64())
        .or_else(|| {
            job.tasks
                .iter()
                .filter(|task| task.stage == "DQC")
                .map(|task| task.qubits)
                .max()
        })
        .unwrap_or(1)
        .max(1)
}

fn derive_circuit_len_us(job: &NativeJobSpec, circuits: i64, shots: i64) -> f64 {
    let active_s = derive_active_dqc_exec_total_s(job);
    let executions = circuits.max(1) as f64 * shots.max(1) as f64;
    if active_s > 0.0 && executions > 0.0 {
        return active_s / executions * 1_000_000.0;
    }
    0.0
}

pub(crate) fn derive_payload_bytes(
    logical_qubits: i64,
    fallback: &NativeQECConfigFallback,
) -> (i64, i64) {
    let (_, _, data, checks) = derive_code_stats(logical_qubits, fallback);
    let syndrome = if fallback.syndrome_bytes > 0 {
        fallback.syndrome_bytes
    } else {
        let bits = fallback.syndrome_bits_per_check.max(0.0) * (checks.max(0) as f64);
        ((bits + 7.0) / 8.0).floor() as i64
    };
    let feedback = if fallback.feedback_bytes > 0 {
        fallback.feedback_bytes
    } else {
        let bits = fallback.feedback_bits_per_data_qubit.max(0.0) * (data.max(0) as f64);
        ((bits + 7.0) / 8.0).floor() as i64
    };
    (syndrome.max(0), feedback.max(0))
}

pub(crate) fn derive_code_stats(
    logical_qubits: i64,
    fallback: &NativeQECConfigFallback,
) -> (String, i64, i64, i64) {
    let family = match fallback.code_family.trim().to_lowercase().as_str() {
        "surface" | "surface_code" | "rotated_surface" => "surface_rotated".to_string(),
        "surface_unrotated" | "planar_surface" => "surface_unrotated".to_string(),
        "toric" => "toric_surface".to_string(),
        "hgp" => "qldpc_hgp".to_string(),
        "ldpc" | "qldpc" => "qldpc_generic".to_string(),
        "color" => "color_code".to_string(),
        other => other.to_string(),
    };
    let d = fallback.code_distance.max(1);
    let logical_q = logical_qubits.max(1);
    let instances = if fallback.code_instances > 0 {
        fallback.code_instances
    } else if family == "surface_rotated"
        || family == "surface_unrotated"
        || family == "toric_surface"
        || family == "color_code"
    {
        logical_q
    } else {
        1
    };
    let data = match family.as_str() {
        _ if fallback.code_data_qubits > 0 => fallback.code_data_qubits,
        "surface_rotated" => d * d * instances,
        "surface_unrotated" => (d * d + (d - 1) * (d - 1)) * instances,
        "toric_surface" => 2 * d * d * instances,
        "qldpc_hgp" => {
            let n1 = fallback.hgp_n1;
            let k1 = fallback.hgp_k1;
            let n2 = fallback.hgp_n2;
            let k2 = fallback.hgp_k2;
            if n1 > 0 && n2 > 0 && 0 <= k1 && k1 <= n1 && 0 <= k2 && k2 <= n2 {
                n1 * n2 + (n1 - k1) * (n2 - k2)
            } else {
                (d * d).max(logical_q * 8)
            }
        }
        "qldpc_generic" => (d * d).max(logical_q * 8),
        _ => ((1.5 * (d * d) as f64).round() as i64) * instances,
    }
    .max(1);
    let checks = match family.as_str() {
        _ if fallback.code_checks > 0 => fallback.code_checks,
        "surface_rotated" => (d * d - 1) * instances,
        "surface_unrotated" => 2 * d * (d - 1) * instances,
        "toric_surface" => 2 * d * d * instances,
        "qldpc_hgp" => {
            let n1 = fallback.hgp_n1;
            let k1 = fallback.hgp_k1;
            let n2 = fallback.hgp_n2;
            let k2 = fallback.hgp_k2;
            if n1 > 0 && n2 > 0 && 0 <= k1 && k1 <= n1 && 0 <= k2 && k2 <= n2 {
                (n1 - k1) * n2 + n1 * (n2 - k2)
            } else {
                let rate = if fallback.code_rate > 0.0 {
                    fallback.code_rate
                } else {
                    0.10
                };
                ((1.0 - rate) * data as f64).round().max(1.0) as i64
            }
        }
        "qldpc_generic" => {
            let rate = if fallback.code_rate > 0.0 {
                fallback.code_rate
            } else {
                0.10
            };
            ((1.0 - rate) * data as f64).round().max(1.0) as i64
        }
        _ => {
            let rate = if fallback.code_rate > 0.0 {
                fallback.code_rate
            } else {
                0.25
            };
            ((1.0 - rate) * data as f64).round().max(1.0) as i64
        }
    }
    .max(1);
    (family, d, data, checks)
}

pub(crate) fn derive_decode_time_s(
    logical_qubits: i64,
    fallback: &NativeQECConfigFallback,
    include_neural_load: bool,
) -> f64 {
    let (family, distance, _data, checks) = derive_code_stats(logical_qubits, fallback);
    if fallback.calibrated_decode_intercept_s.is_finite()
        && fallback.calibrated_decode_intercept_s > 0.0
    {
        let rounds = if fallback.rounds > 0 {
            fallback.rounds
        } else {
            distance
        }
        .max(1);
        let batch = fallback.decode_batch_syndromes.max(1);
        let p = if fallback.physical_error.is_finite() {
            fallback.physical_error
        } else {
            0.001
        }
        .clamp(1.0e-12, 1.0 - 1.0e-12);
        let mut decode = fallback.calibrated_decode_intercept_s
            * (distance.max(1) as f64).powf(fallback.calibrated_decode_distance_exp)
            * (rounds as f64).powf(fallback.calibrated_decode_rounds_exp)
            * (batch as f64).powf(fallback.calibrated_decode_batch_exp)
            * p.powf(fallback.calibrated_decode_physical_error_exp)
            * fallback.decode_scale.max(0.0);
        if fallback.decoder_timeout_s > 0.0 {
            decode = decode.min(fallback.decoder_timeout_s);
        }
        if fallback.calibrated_add_neural_model_load && include_neural_load {
            decode += fallback.neural_model_load_s.max(0.0);
        }
        return decode.max(0.0);
    }
    let (
        decode_factor,
        fixed_overhead,
        size_exp_surface,
        size_exp_qldpc,
        dist_exp_surface,
        dist_exp_qldpc,
        bp_iter_ref,
        bp_iter_alpha,
        neural_param_ref_m,
        neural_param_exponent,
        neural,
        streaming,
        window_parallel_alpha,
        postprocess_alpha,
    ) = match fallback.decoder.trim().to_lowercase().as_str() {
        "union_find" => (
            0.60, 0.0, 1.05, 1.20, 0.8, 0.8, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "belief_propagation" => (
            1.30, 0.0, 1.10, 1.05, 0.7, 0.7, 20, 0.03, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "bp_lsd" => (
            0.95, 0.0, 1.05, 0.95, 0.6, 0.5, 20, 0.025, 5.0, 0.0, false, false, 0.0, 0.10,
        ),
        "bp_otf" => (
            0.85, 0.0, 1.00, 0.90, 0.5, 0.45, 20, 0.020, 5.0, 0.0, false, false, 0.0, 0.06,
        ),
        "bp_sf" => (
            0.75, 0.0, 1.00, 0.85, 0.5, 0.40, 20, 0.018, 5.0, 0.0, false, false, 0.0, 0.04,
        ),
        "sparse_blossom_streaming" => (
            0.55, 1e-6, 1.05, 1.35, 0.65, 0.75, 20, 0.0, 5.0, 0.0, false, true, 0.65, 0.0,
        ),
        "neural_rnn" => (
            6.00, 10e-6, 1.00, 1.10, 0.7, 0.7, 20, 0.0, 5.0, 0.20, true, false, 0.0, 0.0,
        ),
        "neural_gnn" => (
            8.00, 12e-6, 1.10, 1.15, 0.8, 0.8, 20, 0.0, 5.0, 0.25, true, false, 0.0, 0.0,
        ),
        "bp_osd" => (
            1.45, 0.0, 1.15, 1.1, 0.75, 0.75, 20, 0.03, 5.0, 0.0, false, false, 0.0, 0.18,
        ),
        "belief_find" => (
            0.9, 0.0, 1.05, 0.98, 0.65, 0.55, 20, 0.022, 5.0, 0.0, false, false, 0.0, 0.08,
        ),
        "neural_ising" => (
            7.0, 1.2e-05, 1.0, 1.1, 0.7, 0.7, 20, 0.0, 0.912772, 0.2, true, false, 0.0, 0.0,
        ),
        "sparse_blossom" => (
            0.95, 0.0, 1.45, 1.65, 0.9, 0.8, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "fusion_blossom" => (
            1.2, 0.0, 1.55, 1.7, 1.0, 0.9, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "fusion_blossom_windowed" => (
            0.85, 1e-06, 1.2, 1.5, 0.7, 0.75, 20, 0.0, 5.0, 0.0, false, true, 0.45, 0.0,
        ),
        "fusion_blossom_official_streaming" => (
            0.8, 1e-06, 1.2, 1.5, 0.7, 0.75, 20, 0.0, 5.0, 0.0, false, true, 0.6, 0.0,
        ),
        "parallel_window_fusion_blossom" => (
            0.7, 1e-06, 1.1, 1.45, 0.65, 0.75, 20, 0.0, 5.0, 0.0, false, true, 0.65, 0.0,
        ),
        "parallel_window_pymatching" => (
            0.72, 1e-06, 1.1, 1.45, 0.65, 0.75, 20, 0.0, 5.0, 0.0, false, true, 0.65, 0.0,
        ),
        "qecsim_toric_mwpm" => (
            1.3, 0.0, 1.5, 1.7, 1.0, 0.9, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "qecsim_toric_stim_mpp_mwpm" => (
            1.15, 0.0, 1.5, 1.7, 1.0, 0.9, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "qecsim_toric_stim_gate_mwpm" => (
            1.25, 0.0, 1.55, 1.7, 1.0, 0.9, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        "qecsim_color_mps" => (
            3.0, 0.0, 2.0, 2.0, 2.0, 2.0, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
        _ => (
            1.00, 0.0, 1.50, 1.70, 1.0, 0.9, 20, 0.0, 5.0, 0.0, false, false, 0.0, 0.0,
        ),
    };
    let neural_param_ref_m: f64 = neural_param_ref_m;
    let neural_param_exponent: f64 = neural_param_exponent;
    let size_ratio = (checks.max(1) as f64) / (fallback.decode_reference_syndromes.max(1) as f64);
    let dist_ratio = (distance.max(1) as f64) / (fallback.decode_reference_distance.max(1) as f64);
    let (size_exp, dist_exp) = if family.starts_with("qldpc") {
        (size_exp_qldpc, dist_exp_qldpc)
    } else {
        (size_exp_surface, dist_exp_surface)
    };
    let mut iter_scale = 1.0;
    if matches!(
        fallback.decoder.trim().to_lowercase().as_str(),
        "belief_propagation" | "bp_osd" | "bp_lsd" | "belief_find" | "bp_otf" | "bp_sf"
    ) {
        let extra_iters = (fallback.bp_iterations - bp_iter_ref).max(0);
        iter_scale += bp_iter_alpha * extra_iters as f64;
        iter_scale += postprocess_alpha * fallback.bp_osd_order.max(0) as f64;
    }
    if fallback.check_weight > 0 && family.starts_with("qldpc") {
        iter_scale *= (fallback.check_weight as f64 / 6.0).max(0.25);
    }
    if fallback.variable_degree > 0 && family.starts_with("qldpc") {
        iter_scale *= (fallback.variable_degree as f64 / 4.0).max(0.25);
    }
    let model = fallback.model.trim().to_lowercase();
    let mut window_scale = 1.0;
    if model == "windowed_qec" || model == "predictive_windowed_qec" || streaming {
        let window_rounds = if fallback.window_rounds > 0 {
            fallback.window_rounds
        } else {
            distance
        }
        .max(1);
        let overlap = fallback
            .overlap_rounds
            .max(0)
            .min((window_rounds - 1).max(0));
        let effective_window = (window_rounds - overlap).max(1);
        window_scale *= ((effective_window as f64) / (distance.max(1) as f64)).powf(0.5);
        let parallel = fallback.parallel_windows.max(1) as f64;
        if window_parallel_alpha > 0.0 {
            window_scale /= parallel.powf(window_parallel_alpha);
        }
        if model == "predictive_windowed_qec" {
            let miss = 1.0 - fallback.speculation_accuracy.clamp(0.0, 1.0);
            window_scale *= 1.0 + miss;
        }
    }
    let batch = fallback.decode_batch_syndromes.max(1) as f64;
    let batch_factor = (1.0 / batch.sqrt()).clamp(0.2, 1.0);
    let neural_scale = if neural {
        let ratio = (fallback.neural_model_params_m.max(1e-6)) / neural_param_ref_m.max(1e-6);
        ratio.powf(neural_param_exponent.max(0.0))
    } else {
        1.0
    };
    let mut decode = fallback.decode_s.max(0.0)
        * decode_factor
        * size_ratio.powf(size_exp)
        * dist_ratio.powf(dist_exp)
        * iter_scale
        * neural_scale
        * batch_factor
        * window_scale
        * fallback.decode_scale.max(0.0)
        + fixed_overhead;
    if model == "windowed_qec" || model == "predictive_windowed_qec" || streaming {
        decode += fallback.stream_latency_s.max(0.0);
        decode += fallback.feedforward_delay_s.max(0.0);
    }
    if model == "predictive_windowed_qec" {
        let miss = 1.0 - fallback.speculation_accuracy.clamp(0.0, 1.0);
        decode += miss * fallback.misprediction_penalty_s.max(0.0);
    }
    if fallback.decoder_timeout_s > 0.0 {
        decode = decode.min(fallback.decoder_timeout_s);
    }
    if neural && include_neural_load {
        decode += fallback.neural_model_load_s.max(0.0);
    }
    decode.max(0.0)
}

fn derive_exec_multiplier_from_facts(facts: QecWorkloadFacts) -> f64 {
    let circuit_len_s = facts.dqc_circuit_len_us.max(0.0) * 1e-6;
    let executions = facts.dqc_num_circuits.max(1) as f64 * facts.dqc_shots.max(1) as f64;
    let base_s = circuit_len_s * executions;
    if facts.active_exec_total_s > 0.0 && base_s > 0.0 {
        facts.active_exec_total_s / base_s
    } else {
        1.0
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct NativeQECConfigFallback {
    pub(crate) model: String,
    pub(crate) rounds: i64,
    pub(crate) syndrome_bytes: i64,
    pub(crate) feedback_bytes: i64,
    pub(crate) decode_s: f64,
    pub(crate) decoder: String,
    pub(crate) decode_batch_syndromes: i64,
    pub(crate) decode_scale: f64,
    pub(crate) transfer_scale: f64,
    pub(crate) controller_scale: f64,
    pub(crate) neural_model_load_s: f64,
    pub(crate) machine_provider: String,
    pub(crate) allocation_profile: String,
    pub(crate) decoder_provider: String,
    pub(crate) decoder_backend: String,
    pub(crate) calibration_version: String,
    pub(crate) physical_error: f64,
    pub(crate) calibrated_decode_intercept_s: f64,
    pub(crate) calibrated_decode_distance_exp: f64,
    pub(crate) calibrated_decode_rounds_exp: f64,
    pub(crate) calibrated_decode_batch_exp: f64,
    pub(crate) calibrated_decode_physical_error_exp: f64,
    pub(crate) calibrated_decode_unit_kind: String,
    pub(crate) calibrated_decode_source: String,
    pub(crate) calibrated_add_neural_model_load: bool,
    pub(crate) decode_reference_syndromes: i64,
    pub(crate) decode_reference_distance: i64,
    pub(crate) bp_iterations: i64,
    pub(crate) neural_model_params_m: f64,
    pub(crate) interval_scope: QecIntervalScope,
    pub(crate) interval_batch_executions: i64,
    pub(crate) code_family: String,
    pub(crate) code_distance: i64,
    pub(crate) syndrome_bits_per_check: f64,
    pub(crate) feedback_bits_per_data_qubit: f64,
    pub(crate) code_rate: f64,
    pub(crate) code_instances: i64,
    pub(crate) code_data_qubits: i64,
    pub(crate) code_checks: i64,
    pub(crate) hgp_n1: i64,
    pub(crate) hgp_k1: i64,
    pub(crate) hgp_n2: i64,
    pub(crate) hgp_k2: i64,
    pub(crate) window_rounds: i64,
    pub(crate) overlap_rounds: i64,
    pub(crate) parallel_windows: i64,
    pub(crate) stream_latency_s: f64,
    pub(crate) feedforward_delay_s: f64,
    pub(crate) decoder_timeout_s: f64,
    pub(crate) speculation_accuracy: f64,
    pub(crate) misprediction_penalty_s: f64,
    pub(crate) bp_osd_order: i64,
    pub(crate) check_weight: i64,
    pub(crate) variable_degree: i64,
}

impl NativeQECConfigFallback {
    pub(crate) fn from_native_config(config: &NativeConfig) -> Self {
        Self {
            model: config.runtime.qec.model.clone(),
            rounds: config.runtime.qec.rounds,
            syndrome_bytes: config.runtime.qec.syndrome_bytes,
            feedback_bytes: config.runtime.qec.feedback_bytes,
            decode_s: config.runtime.qec.decode_s,
            decoder: config.runtime.qec.decoder.clone(),
            decode_batch_syndromes: config.runtime.qec.decode_batch_syndromes,
            decode_scale: config.runtime.qec.decode_scale,
            transfer_scale: config.runtime.qec.transfer_scale,
            controller_scale: config.runtime.qec.controller_scale,
            neural_model_load_s: config.runtime.qec.neural_model_load_s,
            machine_provider: config.runtime.qec.machine_provider.clone(),
            allocation_profile: config.runtime.qec.allocation_profile.clone(),
            decoder_provider: config.runtime.qec.decoder_provider.clone(),
            decoder_backend: config.runtime.qec.decoder_backend.clone(),
            calibration_version: config.runtime.qec.calibration_version.clone(),
            physical_error: config.runtime.qec.physical_error,
            calibrated_decode_intercept_s: config.runtime.qec.calibrated_decode_intercept_s,
            calibrated_decode_distance_exp: config.runtime.qec.calibrated_decode_distance_exp,
            calibrated_decode_rounds_exp: config.runtime.qec.calibrated_decode_rounds_exp,
            calibrated_decode_batch_exp: config.runtime.qec.calibrated_decode_batch_exp,
            calibrated_decode_physical_error_exp: config
                .runtime
                .qec
                .calibrated_decode_physical_error_exp,
            calibrated_decode_unit_kind: config.runtime.qec.calibrated_decode_unit_kind.clone(),
            calibrated_decode_source: config.runtime.qec.calibrated_decode_source.clone(),
            calibrated_add_neural_model_load: config.runtime.qec.calibrated_add_neural_model_load,
            decode_reference_syndromes: config.runtime.qec.decode_reference_syndromes,
            decode_reference_distance: config.runtime.qec.decode_reference_distance,
            bp_iterations: config.runtime.qec.bp_iterations,
            neural_model_params_m: config.runtime.qec.neural_model_params_m,
            interval_scope: crate::engine::qec::normalize_interval_scope(
                &config.runtime.qec.interval_scope,
            ),
            interval_batch_executions: config.runtime.qec.interval_batch_executions,
            code_family: config.runtime.qec.code_family.clone(),
            code_distance: config.runtime.qec.code_distance,
            syndrome_bits_per_check: config.runtime.qec.syndrome_bits_per_check,
            feedback_bits_per_data_qubit: config.runtime.qec.feedback_bits_per_data_qubit,
            code_rate: config.runtime.qec.code_rate,
            code_instances: config.runtime.qec.code_instances,
            code_data_qubits: config.runtime.qec.code_data_qubits,
            code_checks: config.runtime.qec.code_checks,
            hgp_n1: config.runtime.qec.hgp_n1,
            hgp_k1: config.runtime.qec.hgp_k1,
            hgp_n2: config.runtime.qec.hgp_n2,
            hgp_k2: config.runtime.qec.hgp_k2,
            window_rounds: config.runtime.qec.window_rounds,
            overlap_rounds: config.runtime.qec.overlap_rounds,
            parallel_windows: config.runtime.qec.parallel_windows,
            stream_latency_s: config.runtime.qec.stream_latency_s,
            feedforward_delay_s: config.runtime.qec.feedforward_delay_s,
            decoder_timeout_s: config.runtime.qec.decoder_timeout_s,
            speculation_accuracy: config.runtime.qec.speculation_accuracy,
            misprediction_penalty_s: config.runtime.qec.misprediction_penalty_s,
            bp_osd_order: config.runtime.qec.bp_osd_order,
            check_weight: config.runtime.qec.check_weight,
            variable_degree: config.runtime.qec.variable_degree,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::types::{NativeJobSpec, NativeStageTask};
    use serde_json::Value;
    use std::collections::HashMap;

    #[test]
    fn rust_decode_fallback_preserves_neural_first_decode_load() {
        let fallback = NativeQECConfigFallback {
            decode_s: 1e-6,
            decoder: "neural_gnn".to_string(),
            neural_model_load_s: 25e-6,
            code_family: "surface_rotated".to_string(),
            code_distance: 7,
            decode_batch_syndromes: 1,
            decode_scale: 1.0,
            decode_reference_syndromes: 256,
            decode_reference_distance: 5,
            bp_iterations: 20,
            neural_model_params_m: 5.0,
            ..Default::default()
        };

        let first = derive_decode_time_s(32, &fallback, true);
        let steady = derive_decode_time_s(32, &fallback, false);

        assert!(first > steady);
        assert!((first - steady - fallback.neural_model_load_s).abs() < 1e-12);
    }

    #[test]
    fn rust_qec_params_ignore_stale_python_runtime_metadata() {
        let mut meta = HashMap::new();
        meta.insert("dqc_num_circuits".to_string(), Value::from(2));
        meta.insert("dqc_shots".to_string(), Value::from(5));
        meta.insert("dqc_circuit_len_us".to_string(), Value::from(10.0));
        meta.insert("dqc_logical_qubits".to_string(), Value::from(3));
        meta.insert("qec_protected_interval_s".to_string(), Value::from(999.0));
        meta.insert("qec_active_exec_total_s".to_string(), Value::from(999.0));
        meta.insert("qec_decode_first_s".to_string(), Value::from(999.0));
        meta.insert("qec_syndrome_bytes".to_string(), Value::from(999));
        meta.insert("qec_feedback_bytes".to_string(), Value::from(999));
        meta.insert("qec_interval_scope".to_string(), Value::from("stage"));
        let job = NativeJobSpec {
            job_id: 1,
            arrive_time_s: 0.0,
            workload: "unit".to_string(),
            tasks: vec![NativeStageTask {
                stage: "DQC".to_string(),
                device: "dqc0".to_string(),
                duration_s: 42.0,
                mem_gb: 0.0,
                qubits: 3,
                payload_bytes: 0,
                stage_id: 0,
                device_base_id: 0,
                meta: HashMap::new(),
            }],
            meta,
        };
        let fallback = NativeQECConfigFallback {
            decode_s: 1e-6,
            interval_scope: QecIntervalScope::Pub,
            interval_batch_executions: 4,
            code_family: "surface_rotated".to_string(),
            code_distance: 3,
            ..Default::default()
        };

        let params = QecJobParams::from_job(&job, &fallback);

        assert!((params.protected_interval_s - 10e-6).abs() < 1e-12);
        assert!((params.active_exec_total_s - 100e-6).abs() < 1e-12);
        assert_eq!(params.interval_scope, QecIntervalScope::Pub);
        assert!(params.decode_first_s < 999.0);
        assert_ne!(params.syndrome_bytes, 999);
        assert_ne!(params.feedback_bytes, 999);
    }

    #[test]
    fn rust_qec_params_use_canonical_protected_lifetime_total_for_stage_scope() {
        let mut meta = HashMap::new();
        meta.insert("dqc_pub_count".to_string(), Value::from(2));
        meta.insert("dqc_shots_per_pub".to_string(), Value::from(5));
        meta.insert("dqc_circuit_len_us".to_string(), Value::from(10.0));
        meta.insert("dqc_logical_qubits".to_string(), Value::from(3));
        meta.insert(
            "qec_protected_lifetime_total_s".to_string(),
            Value::from(44e-6),
        );
        let job = NativeJobSpec {
            job_id: 1,
            arrive_time_s: 0.0,
            workload: "unit".to_string(),
            tasks: vec![NativeStageTask {
                stage: "DQC".to_string(),
                device: "dqc0".to_string(),
                duration_s: 75e-6,
                mem_gb: 0.0,
                qubits: 3,
                payload_bytes: 0,
                stage_id: 0,
                device_base_id: 0,
                meta: HashMap::new(),
            }],
            meta,
        };
        let fallback = NativeQECConfigFallback {
            decode_s: 1e-6,
            interval_scope: QecIntervalScope::Stage,
            code_family: "surface_rotated".to_string(),
            code_distance: 3,
            ..Default::default()
        };

        let params = QecJobParams::from_job(&job, &fallback);

        assert!((params.protected_interval_s - 44e-6).abs() < 1e-12);
        assert!((params.active_exec_total_s - 44e-6).abs() < 1e-12);
        assert_eq!(params.interval_scope, QecIntervalScope::Stage);
    }

    #[test]
    fn rust_payload_derivation_uses_code_rate_and_bit_width_config() {
        let fallback = NativeQECConfigFallback {
            code_family: "qldpc_generic".to_string(),
            code_distance: 10,
            code_rate: 0.5,
            syndrome_bits_per_check: 2.0,
            feedback_bits_per_data_qubit: 4.0,
            ..Default::default()
        };

        let (syndrome, feedback) = derive_payload_bytes(4, &fallback);

        assert_eq!(syndrome, 13);
        assert_eq!(feedback, 50);
    }
}
