use crate::engine_v2::foundation::{InstanceId, InstanceStatus, LogicalOpId, TemplateId};
use crate::engine_v2::resource::WorkAmount;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RuntimeInstance {
    pub id: InstanceId,
    pub identity: LogicalOpId,
    pub template: TemplateId,
    pub status: InstanceStatus,
    pub remaining_work: WorkAmount,
}

impl RuntimeInstance {
    pub(crate) fn has_canonical_identity(&self) -> bool {
        self.identity.template == self.template && self.identity.instance == self.id.0
    }

    pub(crate) fn is_canonical_transition_from(&self, before: &Self) -> bool {
        if self.id != before.id
            || self.identity != before.identity
            || self.template != before.template
        {
            return false;
        }
        match (before.status, self.status) {
            (InstanceStatus::Ready, InstanceStatus::Queued)
            | (InstanceStatus::Queued, InstanceStatus::Running) => {
                self.remaining_work == before.remaining_work
            }
            (InstanceStatus::Running, InstanceStatus::Completed) => {
                self.remaining_work == WorkAmount::ZERO
            }
            (
                InstanceStatus::Ready
                | InstanceStatus::Queued
                | InstanceStatus::Running
                | InstanceStatus::Blocked,
                InstanceStatus::Cancelled | InstanceStatus::Failed,
            ) => self.remaining_work == before.remaining_work,
            _ => false,
        }
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"INS2");
        bytes.extend_from_slice(&self.id.0.to_le_bytes());
        bytes.extend_from_slice(&self.identity.job.0.to_le_bytes());
        bytes.extend_from_slice(&self.identity.template.0.to_le_bytes());
        self.identity.scope.append_signature(bytes);
        bytes.extend_from_slice(&self.identity.iteration.to_le_bytes());
        bytes.extend_from_slice(&self.identity.branch.to_le_bytes());
        bytes.extend_from_slice(&self.identity.attempt.to_le_bytes());
        bytes.extend_from_slice(&self.identity.instance.to_le_bytes());
        bytes.extend_from_slice(&self.template.0.to_le_bytes());
        bytes.push(match self.status {
            InstanceStatus::Ready => 0,
            InstanceStatus::Queued => 1,
            InstanceStatus::Running => 2,
            InstanceStatus::Blocked => 3,
            InstanceStatus::Completed => 4,
            InstanceStatus::Cancelled => 5,
            InstanceStatus::Failed => 6,
        });
        bytes.extend_from_slice(&self.remaining_work.raw().to_le_bytes());
    }
}

#[cfg(test)]
#[path = "../tests/ir/instance.rs"]
mod tests;
