#[derive(Clone, Debug)]
pub(crate) struct QecJobState {
    pub(crate) total_rounds: i64,
    pub(crate) round_exec_s: f64,
    pub(crate) dqc_device: String,
    pub(crate) ctrl_device: String,
    pub(crate) decode_device: String,
    pub(crate) syndrome_link: String,
    pub(crate) feedback_link: String,
    pub(crate) rounds_done: i64,
    pub(crate) pending: i64,
    pub(crate) wait_round: bool,
    pub(crate) wait_final: bool,
    pub(crate) decode_runs: i64,
    pub(crate) decode_warm: bool,
}

impl QecJobState {
    pub(crate) fn is_drained(&self) -> bool {
        self.total_rounds > 0
            && self.rounds_done >= self.total_rounds
            && self.pending == 0
            && !self.wait_round
            && !self.wait_final
    }
}

pub(crate) fn qec_can_schedule_next_dqc_round(
    pending_qec: i64,
    backlog_limit: i64,
    mode: &str,
) -> bool {
    if mode.trim().eq_ignore_ascii_case("blocking") {
        pending_qec == 0
    } else {
        pending_qec <= backlog_limit
    }
}

pub(crate) fn qec_can_resume_dqc_after_apply(
    pending_qec: i64,
    backlog_limit: i64,
    mode: &str,
) -> bool {
    qec_can_schedule_next_dqc_round(pending_qec, backlog_limit, mode)
}
