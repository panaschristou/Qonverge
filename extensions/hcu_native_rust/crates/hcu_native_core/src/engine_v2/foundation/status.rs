#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum InstanceStatus {
    Ready,
    Queued,
    Running,
    Blocked,
    Completed,
    Cancelled,
    Failed,
}

impl InstanceStatus {
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}
