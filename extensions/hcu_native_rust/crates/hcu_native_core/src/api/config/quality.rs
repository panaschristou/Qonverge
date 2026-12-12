//! Quality policy configuration and contract authority checks.

use serde::{Deserialize, Serialize};

use crate::api::jobs::NativeQualityLoadSheddingContract;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NativeQualityConfig {
    pub enabled: bool,
    pub p1: f64,
    pub threshold: f64,
    pub mode: String,
    pub target_confidence: f64,
    pub reference_threshold: f64,
    pub reference_multiplier: f64,
    pub max_relative_amplification: f64,
    pub size_penalty_alpha: f64,
    pub time_advantage_factor: f64,
    pub max_dqc_logical_qubits: i64,
    pub max_dqc_shots: i64,
    pub max_dqc_circuits: i64,
}

impl Default for NativeQualityConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            p1: 0.01,
            threshold: 0.90,
            mode: "threshold".to_string(),
            target_confidence: 0.90,
            reference_threshold: 0.90,
            reference_multiplier: 4.0,
            max_relative_amplification: 16.0,
            size_penalty_alpha: 0.35,
            time_advantage_factor: 1.0,
            max_dqc_logical_qubits: 64,
            max_dqc_shots: 1_200,
            max_dqc_circuits: 128,
        }
    }
}
impl NativeQualityConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            self.mode.as_str(),
            "disabled" | "threshold" | "sample" | "load_shedding"
        ) {
            return Err("quality mode is not canonical".into());
        }
        if self.mode == "disabled" && self.enabled {
            return Err("disabled quality mode cannot be enabled".into());
        }
        for (name, value) in [
            ("p1", self.p1),
            ("threshold", self.threshold),
            ("target_confidence", self.target_confidence),
            ("reference_threshold", self.reference_threshold),
            ("reference_multiplier", self.reference_multiplier),
            (
                "max_relative_amplification",
                self.max_relative_amplification,
            ),
            ("size_penalty_alpha", self.size_penalty_alpha),
            ("time_advantage_factor", self.time_advantage_factor),
        ] {
            if !value.is_finite() {
                return Err(format!("quality {name} must be finite"));
            }
        }
        if !(0.0..=1.0).contains(&self.p1)
            || !(0.0..=1.0).contains(&self.threshold)
            || !(0.0..=1.0).contains(&self.reference_threshold)
            || (self.mode != "load_shedding" && !(0.0..=1.0).contains(&self.target_confidence))
            || self.reference_multiplier < 1.0
            || self.max_relative_amplification < 1.0
            || self.size_penalty_alpha < 0.0
            || self.time_advantage_factor <= 0.0
            || self.max_dqc_logical_qubits <= 0
            || self.max_dqc_shots <= 0
            || self.max_dqc_circuits <= 0
        {
            return Err("quality configuration is out of range".into());
        }
        Ok(())
    }

    pub fn validate_load_shedding_contract(
        &self,
        contract: &NativeQualityLoadSheddingContract,
    ) -> Result<(), String> {
        self.validate()?;
        if !self.enabled || self.mode != "load_shedding" {
            return Err("quality load-shedding contract has no enabled runtime authority".into());
        }
        let raw = &contract.raw_facts;
        for (name, config_value, contract_value) in [
            (
                "target_confidence",
                self.target_confidence,
                raw.target_confidence_raw,
            ),
            (
                "reference_threshold",
                self.reference_threshold,
                raw.reference_threshold,
            ),
            (
                "reference_multiplier",
                self.reference_multiplier,
                raw.reference_multiplier,
            ),
            (
                "max_relative_amplification",
                self.max_relative_amplification,
                raw.max_relative_amplification,
            ),
            (
                "size_penalty_alpha",
                self.size_penalty_alpha,
                raw.size_penalty_alpha,
            ),
        ] {
            if config_value.to_bits() != contract_value.to_bits() {
                return Err(format!(
                    "quality runtime authority disagrees with contract field {name}"
                ));
            }
        }
        let contract_time_bits = u64::from_str_radix(&raw.time_advantage_factor_f64_bits, 16)
            .map_err(|error| {
                format!("quality contract time-advantage bits are invalid: {error}")
            })?;
        if self.time_advantage_factor.to_bits() != contract_time_bits {
            return Err(
                "quality runtime authority disagrees with contract field time_advantage_factor"
                    .into(),
            );
        }
        for (name, config_value, contract_value) in [
            (
                "max_dqc_logical_qubits",
                self.max_dqc_logical_qubits,
                raw.max_dqc_logical_qubits,
            ),
            ("max_dqc_shots", self.max_dqc_shots, raw.max_dqc_shots),
            (
                "max_dqc_circuits",
                self.max_dqc_circuits,
                raw.max_dqc_circuits,
            ),
        ] {
            if config_value != contract_value {
                return Err(format!(
                    "quality runtime authority disagrees with contract field {name}"
                ));
            }
        }
        Ok(())
    }
}
