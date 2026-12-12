use super::{NativeConfig, RawJobSpec};
use crate::engine_v2::qec::params::{
    derive_decode_time_s, derive_payload_bytes, NativeQECConfigFallback,
};

fn qec_fallback(config: &NativeConfig) -> NativeQECConfigFallback {
    NativeQECConfigFallback::from_native_config(config)
}

pub(super) fn qec_decode_time_s(raw: &RawJobSpec, config: &NativeConfig) -> f64 {
    if !config.runtime.qec.enabled {
        return config.runtime.qec.decode_s.max(0.0);
    }
    derive_decode_time_s(raw.dqc_logical_qubits.max(1), &qec_fallback(config), true)
}

pub(super) fn qec_syndrome_bytes(raw: &RawJobSpec, config: &NativeConfig) -> i64 {
    derive_payload_bytes(raw.dqc_logical_qubits.max(1), &qec_fallback(config)).0
}

pub(super) fn qec_feedback_bytes(raw: &RawJobSpec, config: &NativeConfig) -> i64 {
    derive_payload_bytes(raw.dqc_logical_qubits.max(1), &qec_fallback(config)).1
}
