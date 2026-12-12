use super::{
    BTreeMap, BTreeSet, DurationTick, EngineV2Error, NativeRuntimeConfig, SourceF64,
    TaskRouteDescriptor, Value, BYTES_PER_GB,
};

pub(super) type RuntimeTimes = BTreeMap<String, DurationTick>;
pub(super) type RuntimeScalars = BTreeMap<String, SourceF64>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RuntimeFeature {
    Compilation,
    Qem,
    Qec,
}

impl RuntimeFeature {
    fn enabled(self, runtime: &NativeRuntimeConfig) -> bool {
        match self {
            Self::Compilation => runtime.compilation.enabled,
            Self::Qem => runtime.qem.enabled,
            Self::Qec => runtime.qec.enabled,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RuntimeFloatDomain {
    SignedFinite,
    Nonnegative,
    Positive,
    AtLeastOne,
    ClosedUnit,
    RightOpenUnit,
    QualityTargetConfidence,
    PositiveWhenEnabled(RuntimeFeature),
    AtLeastOneWhenEnabled(RuntimeFeature),
    OpenUnitWhenEnabled(RuntimeFeature),
}

impl RuntimeFloatDomain {
    fn accepts(self, runtime: &NativeRuntimeConfig, value: f64) -> bool {
        if !value.is_finite() {
            return false;
        }
        match self {
            Self::SignedFinite => true,
            Self::Nonnegative => value >= 0.0,
            Self::Positive => value > 0.0,
            Self::AtLeastOne => value >= 1.0,
            Self::ClosedUnit => (0.0..=1.0).contains(&value),
            Self::RightOpenUnit => (0.0..1.0).contains(&value),
            Self::QualityTargetConfidence => {
                runtime.quality.mode == "load_shedding" || (0.0..=1.0).contains(&value)
            }
            Self::PositiveWhenEnabled(feature) => {
                value >= 0.0 && (!feature.enabled(runtime) || value > 0.0)
            }
            Self::AtLeastOneWhenEnabled(feature) => {
                value >= 0.0 && (!feature.enabled(runtime) || value >= 1.0)
            }
            Self::OpenUnitWhenEnabled(feature) => {
                if feature.enabled(runtime) {
                    value > 0.0 && value < 1.0
                } else {
                    (0.0..1.0).contains(&value)
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct RuntimeFloatSpec {
    pub(super) path: &'static str,
    pub(super) get: fn(&NativeRuntimeConfig) -> f64,
    pub(super) domain: RuntimeFloatDomain,
}

pub(super) const RUNTIME_FLOAT_SPECS: &[RuntimeFloatSpec] = &[
    RuntimeFloatSpec {
        path: "runtime.compilation.cache_hit_rate",
        get: |r| r.compilation.cache_hit_rate,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.compilation.cache_hit_factor",
        get: |r| r.compilation.cache_hit_factor,
        domain: RuntimeFloatDomain::PositiveWhenEnabled(RuntimeFeature::Compilation),
    },
    RuntimeFloatSpec {
        path: "runtime.compilation.compile_error_budget",
        get: |r| r.compilation.compile_error_budget,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.compilation.approximation_level",
        get: |r| r.compilation.approximation_level,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.compilation.calibration_change_rate",
        get: |r| r.compilation.calibration_change_rate,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.compilation.output_depth_factor",
        get: |r| r.compilation.output_depth_factor,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.compilation.output_2q_gate_factor",
        get: |r| r.compilation.output_2q_gate_factor,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.execution_multiplier",
        get: |r| r.qem.execution_multiplier,
        domain: RuntimeFloatDomain::AtLeastOneWhenEnabled(RuntimeFeature::Qem),
    },
    RuntimeFloatSpec {
        path: "runtime.qem.sample_overhead",
        get: |r| r.qem.sample_overhead,
        domain: RuntimeFloatDomain::AtLeastOneWhenEnabled(RuntimeFeature::Qem),
    },
    RuntimeFloatSpec {
        path: "runtime.qem.variance_overhead",
        get: |r| r.qem.variance_overhead,
        domain: RuntimeFloatDomain::AtLeastOneWhenEnabled(RuntimeFeature::Qem),
    },
    RuntimeFloatSpec {
        path: "runtime.qem.bias_reduction",
        get: |r| r.qem.bias_reduction,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.target_confidence",
        get: |r| r.qem.target_confidence,
        domain: RuntimeFloatDomain::RightOpenUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.noise_drift_rate",
        get: |r| r.qem.noise_drift_rate,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.calibration_refresh_s",
        get: |r| r.qem.calibration_refresh_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.stabilization_overhead_s",
        get: |r| r.qem.stabilization_overhead_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.calibration_failure_rate",
        get: |r| r.qem.calibration_failure_rate,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.qem.measurement_channel_factor",
        get: |r| r.qem.measurement_channel_factor,
        domain: RuntimeFloatDomain::AtLeastOneWhenEnabled(RuntimeFeature::Qem),
    },
    RuntimeFloatSpec {
        path: "runtime.qem.crosstalk_factor",
        get: |r| r.qem.crosstalk_factor,
        domain: RuntimeFloatDomain::AtLeastOneWhenEnabled(RuntimeFeature::Qem),
    },
    RuntimeFloatSpec {
        path: "runtime.qem.logical_noise_scale",
        get: |r| r.qem.logical_noise_scale,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.cutting.qpd_gamma",
        get: |r| r.cutting.qpd_gamma,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.cutting.max_gamma",
        get: |r| r.cutting.max_gamma,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.cutting.cut_search_timeout_s",
        get: |r| r.cutting.cut_search_timeout_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.cutting.shuffle_bandwidth_Bps",
        get: |r| r.cutting.shuffle_bandwidth_bps,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.cutting.fragment_heterogeneity",
        get: |r| r.cutting.fragment_heterogeneity,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.cutting.fidelity_budget",
        get: |r| r.cutting.fidelity_budget,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.cycle_s",
        get: |r| r.qec.cycle_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.ctrl_readout_s",
        get: |r| r.qec.ctrl_readout_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.decode_s",
        get: |r| r.qec.decode_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.ctrl_apply_s",
        get: |r| r.qec.ctrl_apply_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.decode_scale",
        get: |r| r.qec.decode_scale,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.transfer_scale",
        get: |r| r.qec.transfer_scale,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.controller_scale",
        get: |r| r.qec.controller_scale,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.neural_model_load_s",
        get: |r| r.qec.neural_model_load_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.neural_model_params_m",
        get: |r| r.qec.neural_model_params_m,
        domain: RuntimeFloatDomain::PositiveWhenEnabled(RuntimeFeature::Qec),
    },
    RuntimeFloatSpec {
        path: "runtime.qec.fluid_max_rho",
        get: |r| r.qec.fluid_max_rho,
        domain: RuntimeFloatDomain::OpenUnitWhenEnabled(RuntimeFeature::Qec),
    },
    RuntimeFloatSpec {
        path: "runtime.qec.physical_error",
        get: |r| r.qec.physical_error,
        domain: RuntimeFloatDomain::RightOpenUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.calibrated_decode_intercept_s",
        get: |r| r.qec.calibrated_decode_intercept_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.calibrated_decode_distance_exp",
        get: |r| r.qec.calibrated_decode_distance_exp,
        domain: RuntimeFloatDomain::SignedFinite,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.calibrated_decode_rounds_exp",
        get: |r| r.qec.calibrated_decode_rounds_exp,
        domain: RuntimeFloatDomain::SignedFinite,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.calibrated_decode_batch_exp",
        get: |r| r.qec.calibrated_decode_batch_exp,
        domain: RuntimeFloatDomain::SignedFinite,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.calibrated_decode_physical_error_exp",
        get: |r| r.qec.calibrated_decode_physical_error_exp,
        domain: RuntimeFloatDomain::SignedFinite,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.syndrome_bits_per_check",
        get: |r| r.qec.syndrome_bits_per_check,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.feedback_bits_per_data_qubit",
        get: |r| r.qec.feedback_bits_per_data_qubit,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.code_rate",
        get: |r| r.qec.code_rate,
        domain: RuntimeFloatDomain::RightOpenUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.stream_latency_s",
        get: |r| r.qec.stream_latency_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.feedforward_delay_s",
        get: |r| r.qec.feedforward_delay_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.decoder_timeout_s",
        get: |r| r.qec.decoder_timeout_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.logical_error_per_round",
        get: |r| r.qec.logical_error_per_round,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.speculation_accuracy",
        get: |r| r.qec.speculation_accuracy,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.misprediction_penalty_s",
        get: |r| r.qec.misprediction_penalty_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.loss_detection_rate",
        get: |r| r.qec.loss_detection_rate,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.qec.erasure_conversion_gain",
        get: |r| r.qec.erasure_conversion_gain,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.arrival.horizon_s",
        get: |r| r.arrival.horizon_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.arrival.rate_per_s",
        get: |r| r.arrival.rate_per_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.arrival.mmpp_lambda0",
        get: |r| r.arrival.mmpp_lambda0,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.arrival.mmpp_lambda1",
        get: |r| r.arrival.mmpp_lambda1,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.arrival.mmpp_q01",
        get: |r| r.arrival.mmpp_q01,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.arrival.mmpp_q10",
        get: |r| r.arrival.mmpp_q10,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.p1",
        get: |r| r.quality.p1,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.threshold",
        get: |r| r.quality.threshold,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.target_confidence",
        get: |r| r.quality.target_confidence,
        domain: RuntimeFloatDomain::QualityTargetConfidence,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.reference_threshold",
        get: |r| r.quality.reference_threshold,
        domain: RuntimeFloatDomain::ClosedUnit,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.reference_multiplier",
        get: |r| r.quality.reference_multiplier,
        domain: RuntimeFloatDomain::AtLeastOne,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.max_relative_amplification",
        get: |r| r.quality.max_relative_amplification,
        domain: RuntimeFloatDomain::AtLeastOne,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.size_penalty_alpha",
        get: |r| r.quality.size_penalty_alpha,
        domain: RuntimeFloatDomain::Nonnegative,
    },
    RuntimeFloatSpec {
        path: "runtime.quality.time_advantage_factor",
        get: |r| r.quality.time_advantage_factor,
        domain: RuntimeFloatDomain::Positive,
    },
    RuntimeFloatSpec {
        path: "runtime.planning.max_batch_pred_time_s",
        get: |r| r.planning.max_batch_pred_time_s,
        domain: RuntimeFloatDomain::Nonnegative,
    },
];

pub(super) const RUNTIME_DURATION_PATHS: &[&str] = &[
    "runtime.qem.calibration_refresh_s",
    "runtime.qem.stabilization_overhead_s",
    "runtime.cutting.cut_search_timeout_s",
    "runtime.qec.cycle_s",
    "runtime.qec.ctrl_readout_s",
    "runtime.qec.decode_s",
    "runtime.qec.ctrl_apply_s",
    "runtime.qec.neural_model_load_s",
    "runtime.qec.calibrated_decode_intercept_s",
    "runtime.qec.stream_latency_s",
    "runtime.qec.feedforward_delay_s",
    "runtime.qec.decoder_timeout_s",
    "runtime.qec.misprediction_penalty_s",
    "runtime.arrival.horizon_s",
    "runtime.planning.max_batch_pred_time_s",
];

pub(super) fn validate_runtime(
    runtime: &NativeRuntimeConfig,
) -> Result<(RuntimeTimes, RuntimeScalars), EngineV2Error> {
    let mut times = BTreeMap::new();
    let mut scalars = BTreeMap::new();
    for spec in RUNTIME_FLOAT_SPECS {
        let value = (spec.get)(runtime);
        if !spec.domain.accepts(runtime, value) {
            return Err(EngineV2Error::ModelValidation(format!(
                "{} violates its declared {:?} domain",
                spec.path, spec.domain
            )));
        }
        scalars.insert(spec.path.to_string(), SourceF64(value.to_bits()));
    }
    runtime.quality.validate().map_err(|error| {
        EngineV2Error::ModelValidation(format!("runtime.quality is invalid: {error}"))
    })?;
    let runtime_json = serde_json::to_value(runtime).map_err(|error| {
        EngineV2Error::ModelValidation(format!(
            "runtime configuration cannot be inspected as typed JSON: {error}"
        ))
    })?;
    let mut discovered = BTreeSet::new();
    collect_runtime_float_paths(&runtime_json, "runtime", &mut discovered);
    let declared = RUNTIME_FLOAT_SPECS
        .iter()
        .map(|spec| spec.path.to_string())
        .collect::<BTreeSet<_>>();
    if discovered != declared || declared.len() != RUNTIME_FLOAT_SPECS.len() {
        return Err(EngineV2Error::ModelValidation(
            "runtime float schema is incomplete or contains duplicate declarations".to_string(),
        ));
    }
    for path in RUNTIME_DURATION_PATHS {
        let seconds = scalars[*path].to_f64();
        times.insert((*path).to_string(), DurationTick::from_seconds(seconds)?);
    }
    Ok((times, scalars))
}

pub(super) fn collect_runtime_float_paths(value: &Value, path: &str, paths: &mut BTreeSet<String>) {
    match value {
        Value::Number(number) if number.is_f64() => {
            paths.insert(path.to_string());
        }
        Value::Object(fields) => {
            for (name, value) in fields {
                collect_runtime_float_paths(value, &format!("{path}.{name}"), paths);
            }
        }
        Value::Array(values) => {
            for (index, value) in values.iter().enumerate() {
                collect_runtime_float_paths(value, &format!("{path}.{index}"), paths);
            }
        }
        _ => {}
    }
}

pub(super) fn gb_to_bytes(value: f64, field: &str) -> Result<u64, EngineV2Error> {
    SourceF64::nonnegative(value, field)?;
    let scaled = value * BYTES_PER_GB;
    const U64_EXCLUSIVE_UPPER_BOUND: f64 = 18_446_744_073_709_551_616.0;
    if !scaled.is_finite() || scaled >= U64_EXCLUSIVE_UPPER_BOUND {
        return Err(EngineV2Error::ModelValidation(format!(
            "{field} does not fit canonical bytes"
        )));
    }
    // RawJobSpec GB requests quantify whole bytes by truncating only after range closure.
    Ok(scaled.trunc() as u64)
}

pub(super) fn json_path<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.')
        .try_fold(value, |current, key| current.get(key))
}

pub(super) fn ordered_map(
    values: &std::collections::HashMap<String, Value>,
) -> BTreeMap<String, Value> {
    values
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

pub(super) fn append_repeat_counts(bytes: &mut Vec<u8>, counts: &BTreeMap<String, u64>) {
    append_usize(bytes, counts.len());
    for (key, value) in counts {
        append_string(bytes, key);
        bytes.extend_from_slice(&value.to_le_bytes());
    }
}

pub(super) fn append_route_descriptor(bytes: &mut Vec<u8>, route: Option<&TaskRouteDescriptor>) {
    let Some(route) = route else {
        bytes.push(0);
        return;
    };
    bytes.push(1);
    bytes.extend_from_slice(&route.source.0.to_le_bytes());
    bytes.extend_from_slice(&route.destination.0.to_le_bytes());
    append_string(bytes, &route.source_name);
    append_string(bytes, &route.destination_name);
    bytes.push(route.mode.tag());
}

pub(super) fn append_value_map(bytes: &mut Vec<u8>, values: &BTreeMap<String, Value>) {
    append_usize(bytes, values.len());
    for (key, value) in values {
        append_string(bytes, key);
        append_json_value(bytes, value);
    }
}

pub(super) fn append_json_value(bytes: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => bytes.push(0),
        Value::Bool(value) => {
            bytes.push(1);
            bytes.push(u8::from(*value));
        }
        Value::Number(value) => {
            bytes.push(2);
            append_string(bytes, &value.to_string());
        }
        Value::String(value) => {
            bytes.push(3);
            append_string(bytes, value);
        }
        Value::Array(values) => {
            bytes.push(4);
            append_usize(bytes, values.len());
            for value in values {
                append_json_value(bytes, value);
            }
        }
        Value::Object(values) => {
            bytes.push(5);
            let mut keys = values.keys().collect::<Vec<_>>();
            keys.sort_unstable();
            append_usize(bytes, keys.len());
            for key in keys {
                append_string(bytes, key);
                append_json_value(bytes, &values[key]);
            }
        }
    }
}

pub(super) fn append_string(bytes: &mut Vec<u8>, value: &str) {
    append_usize(bytes, value.len());
    bytes.extend_from_slice(value.as_bytes());
}

pub(super) fn append_bytes(bytes: &mut Vec<u8>, value: &[u8]) {
    append_usize(bytes, value.len());
    bytes.extend_from_slice(value);
}

pub(super) fn append_usize(bytes: &mut Vec<u8>, value: usize) {
    try_append_usize(bytes, value).expect("usize is representable in the u64 signature schema");
}

pub(super) fn try_append_usize(bytes: &mut Vec<u8>, value: usize) -> Result<(), EngineV2Error> {
    let value =
        u64::try_from(value).map_err(|_| EngineV2Error::IdentityOverflow("signature length"))?;
    bytes.extend_from_slice(&value.to_le_bytes());
    Ok(())
}
