//! Validated materialized-job request schema.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::quality::{DQC_SOURCE_STAGES, PRE_DQC_PROBE_STAGES, QA_SOURCE_STAGES};
use super::{NativeQualityLoadSheddingContract, NativeStageTask};

#[derive(Debug, Clone, Serialize)]
pub struct NativeJobSpec {
    pub job_id: i64,
    pub arrive_time_s: f64,
    pub workload: String,
    pub tasks: Vec<NativeStageTask>,
    #[serde(default)]
    pub meta: HashMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality_load_shedding: Option<NativeQualityLoadSheddingContract>,
}

#[derive(Deserialize)]
struct NativeJobSpecWire {
    job_id: i64,
    arrive_time_s: f64,
    workload: String,
    tasks: Vec<NativeStageTask>,
    #[serde(default)]
    meta: HashMap<String, serde_json::Value>,
    #[serde(default)]
    quality_load_shedding: Option<NativeQualityLoadSheddingContract>,
}

impl<'de> Deserialize<'de> for NativeJobSpec {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let wire = NativeJobSpecWire::deserialize(deserializer)?;
        let job = Self {
            job_id: wire.job_id,
            arrive_time_s: wire.arrive_time_s,
            workload: wire.workload,
            tasks: wire.tasks,
            meta: wire.meta,
            quality_load_shedding: wire.quality_load_shedding,
        };
        job.validate_quality_load_shedding()
            .map_err(D::Error::custom)?;
        Ok(job)
    }
}

impl NativeJobSpec {
    pub fn validate_quality_load_shedding(&self) -> Result<(), String> {
        let Some(contract) = &self.quality_load_shedding else {
            return Ok(());
        };
        contract.validate()?;
        let canonical = quality_source_authority(&self.tasks)?;
        if contract.qa_source_task_ordinals != canonical.0
            || contract.dqc_source_task_ordinals != canonical.1
            || contract.first_pending_pre_dqc_probe_ordinal != canonical.2
        {
            return Err("quality source ordinals or probe are not canonical".into());
        }
        let qa = canonical
            .0
            .iter()
            .map(|ordinal| {
                usize::try_from(*ordinal)
                    .ok()
                    .and_then(|index| self.tasks.get(index))
            })
            .collect::<Option<Vec<_>>>()
            .ok_or("canonical QA source ordinal is out of range")?;
        for (generated, source) in contract.generated_tasks.iter().zip(qa) {
            if generated.stage != source.stage
                || generated.device != source.device
                || generated.mem_gb.to_bits() != source.mem_gb.to_bits()
                || generated.qubits != source.qubits
                || generated.payload_bytes != source.payload_bytes
                || generated.stage_id != source.stage_id
                || generated.device_base_id != source.device_base_id
                || generated.meta != source.meta
            {
                return Err("generated_tasks disagree with source tasks".into());
            }
        }
        let raw = &contract.raw_facts;
        for (name, expected) in [
            ("qa_shots", raw.qa_shots),
            ("qa_baseline_shots", raw.qa_baseline_shots),
            ("qa_logical_qubits", raw.qa_logical_qubits),
            ("dqc_logical_qubits", raw.dqc_logical_qubits),
            ("dqc_shots", raw.dqc_shots),
            ("dqc_num_circuits", raw.dqc_num_circuits),
        ] {
            if self.meta.get(name).and_then(|value| value.as_i64()) != Some(expected) {
                return Err(format!("{name} disagrees with quality raw facts"));
            }
        }
        for (name, expected) in [
            ("dqc_pub_count", raw.dqc_num_circuits),
            ("dqc_shots_per_pub", raw.dqc_shots),
        ] {
            if self
                .meta
                .get(name)
                .is_some_and(|value| value.as_i64() != Some(expected))
            {
                return Err(format!("{name} disagrees with quality raw facts"));
            }
        }
        if self
            .meta
            .get("qa_success_p_source")
            .and_then(|value| value.as_str())
            != Some(raw.qa_success_p_source.as_str())
        {
            return Err("qa_success_p_source disagrees with quality raw facts".into());
        }
        let probability = self
            .meta
            .get("qa_success_p")
            .and_then(|value| value.as_f64())
            .ok_or("qa_success_p is missing or invalid")?;
        if probability.to_bits() != raw.qa_success_p_raw.to_bits() {
            return Err("qa_success_p disagrees with quality raw facts".into());
        }
        Ok(())
    }
}
type QualitySourceOrdinals = ([i64; 4], [i64; 3], Option<i64>);

fn quality_source_authority(tasks: &[NativeStageTask]) -> Result<QualitySourceOrdinals, String> {
    let qa_start = tasks
        .windows(QA_SOURCE_STAGES.len())
        .position(|window| {
            window
                .iter()
                .zip(QA_SOURCE_STAGES)
                .all(|(task, stage)| task.stage == stage)
        })
        .ok_or("canonical QA source tasks are missing")?;
    let mut qa = [0; 4];
    for (offset, ordinal) in qa.iter_mut().enumerate() {
        let index = qa_start
            .checked_add(offset)
            .ok_or("QA source ordinal overflow")?;
        *ordinal = i64::try_from(index).map_err(|_| "QA source ordinal is outside i64")?;
    }
    let mut dqc = [0; 3];
    let mut cursor = qa_start
        .checked_add(QA_SOURCE_STAGES.len())
        .ok_or("source cursor overflow")?;
    for (slot, stage) in dqc.iter_mut().zip(DQC_SOURCE_STAGES) {
        let offset = tasks[cursor..]
            .iter()
            .position(|task| task.stage == stage)
            .ok_or("canonical DQC source tasks are missing")?;
        cursor = cursor.checked_add(offset).ok_or("source cursor overflow")?;
        *slot = i64::try_from(cursor).map_err(|_| "DQC source ordinal is outside i64")?;
        cursor = cursor.checked_add(1).ok_or("source cursor overflow")?;
    }
    let dqc_start = usize::try_from(dqc[0]).map_err(|_| "DQC source ordinal is invalid")?;
    let probe = (qa_start + QA_SOURCE_STAGES.len()..dqc_start)
        .find(|index| PRE_DQC_PROBE_STAGES.contains(&tasks[*index].stage.as_str()))
        .map(i64::try_from)
        .transpose()
        .map_err(|_| "probe ordinal is outside i64")?;
    Ok((qa, dqc, probe))
}
