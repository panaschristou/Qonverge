//! Validated quality load-shedding facts attached to native jobs.

use serde::{Deserialize, Serialize};

use super::NativeStageTask;

pub(super) const QA_SOURCE_STAGES: [&str; 4] =
    ["QA_CTRL_PROGRAM", "QA", "QA_CTRL_READOUT", "RECV_QA"];
pub(super) const DQC_SOURCE_STAGES: [&str; 3] = ["SEND_DQC", "DQC_CTRL_STAGE", "DQC"];
pub(super) const PRE_DQC_PROBE_STAGES: [&str; 3] =
    ["COMPILATION_ANALYZE", "CUT_SELECT", "QEM_CALIBRATE"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeQualityLoadSheddingRawFacts {
    pub qa_success_p_source: String,
    pub qa_success_p_raw: f64,
    pub target_confidence_raw: f64,
    pub reference_threshold: f64,
    pub reference_multiplier: f64,
    pub max_relative_amplification: f64,
    pub size_penalty_alpha: f64,
    pub time_advantage_factor_f64_bits: String,
    pub max_dqc_logical_qubits: i64,
    pub max_dqc_shots: i64,
    pub max_dqc_circuits: i64,
    pub qa_shots: i64,
    pub qa_baseline_shots: i64,
    pub qa_logical_qubits: i64,
    pub dqc_logical_qubits: i64,
    pub dqc_shots: i64,
    pub dqc_num_circuits: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeQualityLoadSheddingDerivedFacts {
    pub qa_success_p_clamped: f64,
    pub target_confidence_clamped: f64,
    pub dqc_qubit_term: f64,
    pub dqc_shot_term: f64,
    pub dqc_circuit_term: f64,
    pub qa_qubit_term: f64,
    pub weighted_size_term: f64,
    pub size_penalty: f64,
    pub required_reads: i64,
    pub penalized_target_reads: i64,
    pub current_reads: i64,
    pub extra_reads: i64,
    pub relative_amplification: f64,
    pub dqc_logical_qubits_gate_exceeded: bool,
    pub dqc_shots_gate_exceeded: bool,
    pub dqc_circuits_gate_exceeded: bool,
    pub size_gate_exceeded: bool,
    pub relative_amplification_gate_exceeded: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NativeQualityLoadSheddingContract {
    pub schema_version: i64,
    pub formula_id: String,
    pub formula_version: i64,
    pub qa_source_task_ordinals: [i64; 4],
    pub dqc_source_task_ordinals: [i64; 3],
    pub first_pending_pre_dqc_probe_ordinal: Option<i64>,
    pub generated_tasks: Vec<NativeStageTask>,
    pub raw_facts: NativeQualityLoadSheddingRawFacts,
    pub derived_facts: NativeQualityLoadSheddingDerivedFacts,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QualityContractWire {
    schema_version: i64,
    formula_id: String,
    formula_version: i64,
    qa_source_task_ordinals: [i64; 4],
    dqc_source_task_ordinals: [i64; 3],
    first_pending_pre_dqc_probe_ordinal: Option<i64>,
    #[serde(deserialize_with = "deserialize_generated_tasks")]
    generated_tasks: Vec<NativeStageTask>,
    raw_facts: NativeQualityLoadSheddingRawFacts,
    derived_facts: NativeQualityLoadSheddingDerivedFacts,
}

fn deserialize_generated_tasks<'de, D>(deserializer: D) -> Result<Vec<NativeStageTask>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;
    let values = Vec::<serde_json::Value>::deserialize(deserializer)?;
    let fields = [
        "stage",
        "device",
        "duration_s",
        "mem_gb",
        "qubits",
        "payload_bytes",
        "stage_id",
        "device_base_id",
        "meta",
    ];
    values
        .into_iter()
        .map(|value| {
            let object = value
                .as_object()
                .ok_or_else(|| D::Error::custom("generated task must be an object"))?;
            if object.len() != fields.len()
                || fields.iter().any(|field| !object.contains_key(*field))
            {
                return Err(D::Error::custom(
                    "generated task has missing or unexpected fields",
                ));
            }
            serde_json::from_value(value).map_err(D::Error::custom)
        })
        .collect()
}

impl<'de> Deserialize<'de> for NativeQualityLoadSheddingContract {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let wire = QualityContractWire::deserialize(deserializer)?;
        let contract = Self {
            schema_version: wire.schema_version,
            formula_id: wire.formula_id,
            formula_version: wire.formula_version,
            qa_source_task_ordinals: wire.qa_source_task_ordinals,
            dqc_source_task_ordinals: wire.dqc_source_task_ordinals,
            first_pending_pre_dqc_probe_ordinal: wire.first_pending_pre_dqc_probe_ordinal,
            generated_tasks: wire.generated_tasks,
            raw_facts: wire.raw_facts,
            derived_facts: wire.derived_facts,
        };
        contract.validate().map_err(D::Error::custom)?;
        Ok(contract)
    }
}

impl NativeQualityLoadSheddingContract {
    pub(super) fn validate(&self) -> Result<(), String> {
        if self.schema_version != 1
            || self.formula_version != 1
            || self.formula_id != "hybridqc.post_qa_load_shedding"
        {
            return Err("unsupported quality schema or formula".into());
        }
        let qa = &self.qa_source_task_ordinals;
        let dqc = &self.dqc_source_task_ordinals;
        if qa.iter().chain(dqc).any(|ordinal| *ordinal < 0)
            || qa
                .windows(2)
                .any(|pair| pair[0].checked_add(1) != Some(pair[1]))
            || dqc.windows(2).any(|pair| pair[0] >= pair[1])
            || dqc[0] <= qa[3]
            || self
                .first_pending_pre_dqc_probe_ordinal
                .is_some_and(|probe| probe <= qa[3] || probe >= dqc[0])
        {
            return Err("quality source ordinals or probe are intrinsically invalid".into());
        }
        let raw = &self.raw_facts;
        if !matches!(
            raw.qa_success_p_source.as_str(),
            "job_metadata" | "calibrated"
        ) {
            return Err("qa_success_p_source is invalid".into());
        }
        for (name, value) in [
            ("qa_success_p_raw", raw.qa_success_p_raw),
            ("target_confidence_raw", raw.target_confidence_raw),
            ("reference_threshold", raw.reference_threshold),
            ("reference_multiplier", raw.reference_multiplier),
            ("max_relative_amplification", raw.max_relative_amplification),
            ("size_penalty_alpha", raw.size_penalty_alpha),
        ] {
            if !value.is_finite() {
                return Err(format!("{name} must be finite"));
            }
        }
        if !(0.0..=1.0).contains(&raw.reference_threshold)
            || raw.reference_multiplier < 1.0
            || raw.max_relative_amplification < 1.0
            || raw.size_penalty_alpha < 0.0
            || raw.max_dqc_logical_qubits <= 0
            || raw.max_dqc_shots <= 0
            || raw.max_dqc_circuits <= 0
        {
            return Err("quality raw facts are out of range".into());
        }
        let bits = &raw.time_advantage_factor_f64_bits;
        if bits.len() != 16 || bits.chars().any(|c| !matches!(c, '0'..='9' | 'a'..='f')) {
            return Err("time_advantage_factor_f64_bits must be lowercase hex".into());
        }
        let time = f64::from_bits(u64::from_str_radix(bits, 16).map_err(|e| e.to_string())?);
        if !time.is_finite() || time <= 0.0 {
            return Err("time_advantage_factor must be finite and positive".into());
        }
        let p1 = raw.qa_success_p_raw.clamp(1e-6, 0.5);
        let target = raw.target_confidence_raw.clamp(1e-6, 1.0 - 1e-9);
        let required = ceil_quality((1.0 - target).ln() / (1.0 - p1).ln())?.max(1);
        let dq = (raw.dqc_logical_qubits as f64 / 32.0 - 1.0).max(0.0);
        let ds = (raw.dqc_shots as f64 / 500.0 - 1.0).max(0.0);
        let dc = (raw.dqc_num_circuits as f64 / 64.0 - 1.0).max(0.0);
        let qq = (raw.qa_logical_qubits as f64 / 128.0 - 1.0).max(0.0);
        let weighted = 0.45 * dq + 0.25 * ds + 0.20 * dc + 0.10 * qq;
        let penalty = (1.0 + raw.size_penalty_alpha * weighted).max(1.0);
        if raw.qa_success_p_source == "calibrated" {
            let relative = raw
                .max_relative_amplification
                .min((raw.reference_multiplier * penalty).max(1.0));
            let reads = ceil_quality(raw.qa_baseline_shots.max(1) as f64 * relative)?.max(1);
            let calibration_target = raw.reference_threshold.clamp(1e-6, 1.0 - 1e-9);
            let calibrated = (1.0
                - (1.0 - calibration_target)
                    .max(1e-12)
                    .powf(1.0 / reads as f64))
            .clamp(1e-6, 0.5);
            if (raw.qa_success_p_raw - calibrated).abs()
                > 1e-12 * raw.qa_success_p_raw.abs().max(calibrated.abs()).max(1.0)
            {
                return Err("calibrated qa_success_p disagrees with calibration authority".into());
            }
        }
        let penalized = ceil_quality(required as f64 * penalty)?.max(required);
        let current = raw.qa_shots.max(1);
        let extra = penalized.saturating_sub(current).max(0);
        let relative = penalized as f64 / current as f64;
        let d = &self.derived_facts;
        for (name, actual, expected) in [
            ("qa_success_p_clamped", d.qa_success_p_clamped, p1),
            (
                "target_confidence_clamped",
                d.target_confidence_clamped,
                target,
            ),
            ("dqc_qubit_term", d.dqc_qubit_term, dq),
            ("dqc_shot_term", d.dqc_shot_term, ds),
            ("dqc_circuit_term", d.dqc_circuit_term, dc),
            ("qa_qubit_term", d.qa_qubit_term, qq),
            ("weighted_size_term", d.weighted_size_term, weighted),
            ("size_penalty", d.size_penalty, penalty),
            ("relative_amplification", d.relative_amplification, relative),
        ] {
            if !actual.is_finite()
                || (actual - expected).abs() > 1e-12 * actual.abs().max(expected.abs()).max(1.0)
            {
                return Err(format!("{name} disagrees with the declared formula"));
            }
        }
        for (name, actual, expected) in [
            ("required_reads", d.required_reads, required),
            (
                "penalized_target_reads",
                d.penalized_target_reads,
                penalized,
            ),
            ("current_reads", d.current_reads, current),
            ("extra_reads", d.extra_reads, extra),
        ] {
            if actual != expected {
                return Err(format!("{name} disagrees with the declared formula"));
            }
        }
        let q_gate = raw.dqc_logical_qubits > raw.max_dqc_logical_qubits;
        let s_gate = raw.dqc_shots > raw.max_dqc_shots;
        let c_gate = raw.dqc_num_circuits > raw.max_dqc_circuits;
        for (name, actual, expected) in [
            (
                "dqc_logical_qubits_gate_exceeded",
                d.dqc_logical_qubits_gate_exceeded,
                q_gate,
            ),
            ("dqc_shots_gate_exceeded", d.dqc_shots_gate_exceeded, s_gate),
            (
                "dqc_circuits_gate_exceeded",
                d.dqc_circuits_gate_exceeded,
                c_gate,
            ),
            (
                "size_gate_exceeded",
                d.size_gate_exceeded,
                q_gate || s_gate || c_gate,
            ),
            (
                "relative_amplification_gate_exceeded",
                d.relative_amplification_gate_exceeded,
                relative > raw.max_relative_amplification,
            ),
        ] {
            if actual != expected {
                return Err(format!("{name} disagrees with the declared formula"));
            }
        }
        if (extra == 0 && !self.generated_tasks.is_empty())
            || (extra > 0
                && (self.generated_tasks.len() != 4
                    || self
                        .generated_tasks
                        .iter()
                        .zip(QA_SOURCE_STAGES)
                        .any(|(task, stage)| task.stage != stage)))
        {
            return Err("generated_tasks do not match extra_reads".into());
        }
        for task in &self.generated_tasks {
            validate_generated_task(task)?;
        }
        Ok(())
    }
}
pub(in crate::api) fn ceil_quality(value: f64) -> Result<i64, String> {
    let value = value.ceil();
    if !value.is_finite() || value < i64::MIN as f64 || value >= i64::MAX as f64 {
        return Err("quality read count is outside i64".into());
    }
    Ok(value as i64)
}
fn validate_generated_task(task: &NativeStageTask) -> Result<(), String> {
    if task.stage.is_empty()
        || task.device.is_empty()
        || !task.duration_s.is_finite()
        || task.duration_s < 0.0
        || !task.mem_gb.is_finite()
        || task.mem_gb < 0.0
        || task.qubits < 0
        || task.payload_bytes < 0
        || task.stage_id < 0
        || task.device_base_id < 0
    {
        return Err("generated_tasks contain invalid work facts".into());
    }
    if task
        .meta
        .get("bind_base")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .is_empty()
    {
        return Err("generated_tasks meta is invalid".into());
    }
    let route = ["route_src", "route_dst", "route_mode"];
    let complete = route.iter().all(|key| {
        task.meta
            .get(*key)
            .and_then(|v| v.as_str())
            .is_some_and(|v| !v.is_empty())
    });
    let absent = route.iter().all(|key| !task.meta.contains_key(*key));
    if (task.stage == "RECV_QA" && !complete) || (task.stage != "RECV_QA" && !absent) {
        return Err("generated_tasks route is invalid".into());
    }
    Ok(())
}
