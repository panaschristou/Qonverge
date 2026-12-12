use crate::api::NativeCircuitCuttingConfig;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct CuttingDerivedFacts {
    pub(crate) cuts: i64,
    pub(crate) fragment_count: i64,
    pub(crate) qpd_gamma: f64,
    pub(crate) gamma_squared: f64,
    pub(crate) sampling_overhead: f64,
    pub(crate) exec_multiplier_exact: f64,
    pub(crate) exec_multiplier_sampled: f64,
    pub(crate) exec_multiplier: f64,
    pub(crate) fragment_qubits: i64,
    pub(crate) fragment_depth: i64,
    pub(crate) scheduler_fragments: i64,
}

pub(crate) fn derive_cutting_facts(
    logical_qubits: i64,
    cut_search_depth: i64,
    fragment_source_depth: i64,
    dqc_shots: i64,
    config: &NativeCircuitCuttingConfig,
) -> CuttingDerivedFacts {
    let (_, _, _, _, _, base_sampling_overhead, base_fragment_count) =
        cutting_profile(&config.variant);
    let variant = config.variant.trim().to_lowercase();
    let cuts = if variant == "wire_cutting_qpd" || variant == "gate_cutting_qpd" {
        1_i64
    } else {
        let q = logical_qubits.max(1);
        let target_q = 32_i64;
        let qubit_cuts = ((q + target_q - 1) / target_q - 1).max(0);
        let target_depth = 600_i64;
        let depth_cuts = ((cut_search_depth.max(1) + target_depth - 1) / target_depth - 1).max(0);
        (qubit_cuts + depth_cuts + qubit_cuts.min(depth_cuts)).clamp(0, 32)
    };
    let fragment_count = base_fragment_count + (cuts - 1).max(0);
    let mut qpd_gamma = if config.qpd_gamma > 0.0 {
        config.qpd_gamma
    } else if cuts <= 0 {
        1.0
    } else {
        base_sampling_overhead.powf(0.5 * cuts as f64)
    };
    if config.max_gamma > 0.0 {
        qpd_gamma = qpd_gamma.min(config.max_gamma);
    }
    qpd_gamma = qpd_gamma.max(1.0);
    let gamma_squared = qpd_gamma * qpd_gamma;
    let sampling_overhead = if cuts <= 0 {
        1.0
    } else if config.qpd_gamma > 0.0 {
        gamma_squared.min(1024.0)
    } else {
        base_sampling_overhead.powf(cuts as f64).min(1024.0)
    };
    let exec_multiplier_exact = sampling_overhead.clamp(1.0, 1024.0);
    let sampled_ratio = (1000.0 / dqc_shots.max(1) as f64).max(1.0);
    let exec_multiplier_sampled = exec_multiplier_exact.min(sampled_ratio);
    let exec_multiplier = if config
        .execution_model
        .trim()
        .eq_ignore_ascii_case("exact_qpd")
    {
        exec_multiplier_exact
    } else {
        exec_multiplier_sampled
    };
    let fragment_qubits = if variant == "wire_cutting_qpd" {
        ((logical_qubits.max(1) + cuts) / (cuts + 1).max(1)).max(1)
    } else if variant == "gate_cutting_qpd" {
        logical_qubits.max(1)
    } else {
        logical_qubits.clamp(1, 32)
    };
    let fragment_depth = if variant == "gate_cutting_qpd" {
        ((fragment_source_depth.max(1) + cuts) / (cuts + 1).max(1)).max(1)
    } else {
        fragment_source_depth.max(1).clamp(1, 600)
    };
    let worker_floor = if config.distributed_reconstruction {
        config.reconstruction_workers.max(1)
    } else {
        1
    };
    let scheduler_fragments = fragment_count
        .max(exec_multiplier.ceil() as i64)
        .max(worker_floor)
        .clamp(1, 16);

    CuttingDerivedFacts {
        cuts,
        fragment_count,
        qpd_gamma,
        gamma_squared,
        sampling_overhead,
        exec_multiplier_exact,
        exec_multiplier_sampled,
        exec_multiplier,
        fragment_qubits,
        fragment_depth,
        scheduler_fragments,
    }
}

pub(crate) fn cutting_profile(variant: &str) -> (f64, f64, f64, i64, i64, f64, i64) {
    match variant.trim().to_lowercase().as_str() {
        "wire_cutting_qpd" => (2.5e-3, 1.2e-3, 3.8e-3, 28_000, 48_000, 16.0, 2),
        "gate_cutting_qpd" => (2.2e-3, 1.5e-3, 4.2e-3, 34_000, 64_000, 9.0, 2),
        _ => (3.0e-3, 1.4e-3, 4.8e-3, 36_000, 72_000, 12.0, 2),
    }
}
