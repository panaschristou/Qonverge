#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DenseResourceId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct QueueHeadSignature {
    pub resource: DenseResourceId,
    pub job_id: i64,
    pub task_idx: i32,
    pub stage_id: u16,
    pub qec_kind: u8,
    pub sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PolicyKind {
    Fifo,
    Hoba,
    Abo,
    MaxPressure,
    Gmp,
    TimeoutBatch,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PolicyCandidateSignal {
    pub head: QueueHeadSignature,
    pub age_ticks: i64,
    pub duration_ticks: i64,
    pub task_workload_ticks: i64,
    pub next_workload_ticks: i64,
    pub feeds_qa: bool,
    pub feeds_dqc: bool,
    pub qa_backlog: u16,
    pub dqc_backlog: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PolicyDecisionSignature {
    pub policy: PolicyKind,
    pub resource: DenseResourceId,
    pub selected: Option<QueueHeadSignature>,
    pub candidates: Vec<QueueHeadSignature>,
    pub queue_len: u16,
    pub running_capacity: u16,
    pub policy_param_hash: u64,
    pub pressure_ticks: Vec<i64>,
}

impl PolicyDecisionSignature {
    pub fn stable_param_hash(params: &[(impl AsRef<str>, impl AsRef<str>)]) -> u64 {
        let mut pairs: Vec<(&str, &str)> = params
            .iter()
            .map(|(key, value)| (key.as_ref(), value.as_ref()))
            .collect();
        pairs.sort_unstable_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(b.1)));
        let mut hash = 14_695_981_039_346_656_037_u64;
        for (key, value) in pairs {
            for byte in key
                .as_bytes()
                .iter()
                .chain([0xff].iter())
                .chain(value.as_bytes())
            {
                hash ^= *byte as u64;
                hash = hash.wrapping_mul(1_099_511_628_211);
            }
            hash ^= 0xfe;
            hash = hash.wrapping_mul(1_099_511_628_211);
        }
        hash
    }

    pub fn from_candidates(
        policy: PolicyKind,
        resource: DenseResourceId,
        selected_idx: Option<usize>,
        candidates: &[PolicyCandidateSignal],
        running_capacity: u16,
        policy_params: &[(impl AsRef<str>, impl AsRef<str>)],
    ) -> Self {
        let selected = selected_idx.and_then(|idx| candidates.get(idx).map(|c| c.head.clone()));
        let mut pressure_ticks = Vec::with_capacity(candidates.len() * 9);
        for candidate in candidates {
            pressure_ticks.push(candidate.age_ticks);
            pressure_ticks.push(candidate.duration_ticks);
            pressure_ticks.push(candidate.task_workload_ticks);
            pressure_ticks.push(candidate.next_workload_ticks);
            pressure_ticks.push(candidate.task_workload_ticks - candidate.next_workload_ticks);
            pressure_ticks.push(candidate.feeds_qa as i64);
            pressure_ticks.push(candidate.feeds_dqc as i64);
            pressure_ticks.push(candidate.qa_backlog as i64);
            pressure_ticks.push(candidate.dqc_backlog as i64);
        }
        Self {
            policy,
            resource,
            selected,
            candidates: candidates.iter().map(|c| c.head.clone()).collect(),
            queue_len: candidates.len().min(u16::MAX as usize) as u16,
            running_capacity,
            policy_param_hash: Self::stable_param_hash(policy_params),
            pressure_ticks,
        }
    }

}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CalendarLabel {
    QecReadout,
    QecSyndromeTx,
    QecDecode,
    QecFeedbackTx,
    QecApply,
    QecDqcRound,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ExactStageSignature {
    Stage(String),
    Qec(CalendarLabel),
    Batch(String),
}

pub fn quantize_s(value: f64) -> i64 {
    (value * 1.0e12).round() as i64
}
