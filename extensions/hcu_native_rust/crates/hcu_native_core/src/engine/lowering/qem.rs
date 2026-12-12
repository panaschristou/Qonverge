use serde_json::Value;

use crate::model::types::{NativeConfig, RawJobSpec};

pub(super) fn qem_profile(variant: &str) -> (f64, f64, i64, i64, f64) {
    match variant.trim().to_lowercase().as_str() {
        "zne" => (0.8e-3, 2.2e-3, 14_000, 22_000, 2.0),
        "pec" => (1.0e-3, 3.2e-3, 20_000, 26_000, 4.0),
        "symmetry_verification" => (0.4e-3, 1.7e-3, 8_000, 12_000, 1.15),
        _ => (1.5e-3, 1.2e-3, 18_000, 16_000, 1.0),
    }
}

pub(super) fn ensure_qem_state(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn qem_needs_calibration(raw: &mut RawJobSpec, config: &NativeConfig) -> bool {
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

pub(super) fn qem_mark_calibrated(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn qem_mark_applied(raw: &mut RawJobSpec, config: &NativeConfig) {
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

pub(super) fn qem_exec_multiplier(config: &NativeConfig) -> f64 {
    if !config.runtime.qem.enabled {
        return 1.0;
    }
    let (_, _, _, _, base_mult) = qem_profile(&config.runtime.qem.variant);
    (base_mult * config.runtime.qem.sample_overhead.max(1.0))
        .max(1.0)
        .min(if config.runtime.qem.execution_multiplier > 0.0 {
            config.runtime.qem.execution_multiplier.max(1.0)
        } else {
            f64::INFINITY
        })
}

pub(super) fn qem_variant_complexity(config: &NativeConfig) -> f64 {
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
