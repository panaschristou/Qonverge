//! Stable classifications shared by resource demands and scheduling policy.

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ResourceClass {
    Cpu,
    Gpu,
    Qa,
    Dqc,
    QaCtrl,
    DqcCtrl,
    #[default]
    Other,
}

impl ResourceClass {
    pub(crate) const fn is_qa_or_dqc(self) -> bool {
        matches!(self, Self::Qa | Self::Dqc | Self::QaCtrl | Self::DqcCtrl)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CandidateClass {
    #[default]
    Regular,
    Batch,
    DqcControlStage,
    OwnershipContinuation,
}
