use std::collections::HashMap;

use crate::api::NativeSummary;

use super::super::{EngineV2Error, SchedulerState, TraceSink};

pub(super) fn build_native_debug_counters(
    state: &SchedulerState,
    summary: &NativeSummary,
) -> Result<HashMap<String, u64>, EngineV2Error> {
    let metadata = state.trace.metadata();
    let mut counters = HashMap::from([
        (
            "canonical_reservation_commits".to_string(),
            metadata.row_count,
        ),
        (
            "qec_start_key_count".to_string(),
            checked_len(summary.qec_start_s.len())?,
        ),
        (
            "qec_final_apply_key_count".to_string(),
            checked_len(summary.qec_final_apply_s.len())?,
        ),
    ]);
    let qec_commits = state
        .accounting
        .stage_count()
        .iter()
        .filter(|(stage, _)| stage.as_str() == "DQC" || stage.starts_with("QEC_"))
        .try_fold(0_u64, |total, (_, count)| {
            total
                .checked_add(*count)
                .ok_or(EngineV2Error::IdentityOverflow("QEC diagnostic count"))
        })?;
    counters.insert("qec_canonical_reservation_commits".to_string(), qec_commits);

    for (stage, prefix) in [
        ("DQC_CTRL_STAGE", "debug_dqc_ctrl_stage"),
        ("DQC_CTRL_READOUT", "debug_dqc_ctrl_readout"),
        ("MID", "debug_mid"),
    ] {
        insert_stage_count(state, &mut counters, stage, prefix);
        insert_stage_wait(state, &mut counters, stage, &format!("{prefix}_wait_ticks"))?;
    }
    for (stage, counter) in [
        ("QEC_READOUT", "debug_explicit_qec_readout_wait_ticks"),
        ("QEC_SYNDROME_TX", "debug_explicit_qec_syndrome_wait_ticks"),
        ("QEC_DECODE", "debug_explicit_qec_decode_wait_ticks"),
        ("QEC_FEEDBACK_TX", "debug_explicit_qec_feedback_wait_ticks"),
        ("QEC_CTRL_APPLY", "debug_explicit_qec_apply_wait_ticks"),
    ] {
        insert_stage_wait(state, &mut counters, stage, counter)?;
    }
    Ok(counters)
}

fn insert_stage_count(
    state: &SchedulerState,
    counters: &mut HashMap<String, u64>,
    stage: &str,
    prefix: &str,
) {
    if let Some(count) = state.accounting.stage_count().get(stage) {
        counters.insert(format!("{prefix}_commit_count"), *count);
    }
}

fn insert_stage_wait(
    state: &SchedulerState,
    counters: &mut HashMap<String, u64>,
    stage: &str,
    counter: &str,
) -> Result<(), EngineV2Error> {
    if let Some(wait) = state.accounting.stage_wait().get(stage).copied() {
        if wait > 0 {
            counters.insert(
                counter.to_string(),
                u64::try_from(wait)
                    .map_err(|_| EngineV2Error::IdentityOverflow("debug wait tick"))?,
            );
        }
    }
    Ok(())
}

fn checked_len(value: usize) -> Result<u64, EngineV2Error> {
    u64::try_from(value).map_err(|_| EngineV2Error::IdentityOverflow("diagnostic key count"))
}
