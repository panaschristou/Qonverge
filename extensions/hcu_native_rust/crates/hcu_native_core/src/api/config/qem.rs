//! Quantum error mitigation configuration schema.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeQEMConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub variant: String,
    #[serde(default)]
    pub calibration_device: String,
    #[serde(default)]
    pub apply_device: String,
    #[serde(default)]
    pub calibrate_once: bool,
    #[serde(default)]
    pub execution_multiplier: f64,
    #[serde(default)]
    pub sample_overhead: f64,
    #[serde(default)]
    pub variance_overhead: f64,
    #[serde(default)]
    pub bias_reduction: f64,
    #[serde(default)]
    pub target_confidence: f64,
    #[serde(default)]
    pub noise_drift_rate: f64,
    #[serde(default)]
    pub calibration_refresh_s: f64,
    #[serde(default)]
    pub stabilization_overhead_s: f64,
    #[serde(default)]
    pub calibration_failure_rate: f64,
    #[serde(default)]
    pub dynamic_circuit: bool,
    #[serde(default)]
    pub measurement_channel_factor: f64,
    #[serde(default)]
    pub crosstalk_factor: f64,
    #[serde(default)]
    pub logical_qem: bool,
    #[serde(default)]
    pub logical_noise_scale: f64,
}
