//! Stable public-queue identities shared across scheduler domains.

use super::{CohortId, InstanceId, JobId, ResourceId, SequenceId, TemplateId, Tick, WindowId};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SourceQueueOrigin {
    pub job: JobId,
    pub template: TemplateId,
    pub iteration: u64,
    pub branch: u32,
    pub attempt: u32,
    pub enqueue_instance: InstanceId,
}

impl SourceQueueOrigin {
    fn append_signature(self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.job.0.to_le_bytes());
        bytes.extend_from_slice(&self.template.0.to_le_bytes());
        bytes.extend_from_slice(&self.iteration.to_le_bytes());
        bytes.extend_from_slice(&self.branch.to_le_bytes());
        bytes.extend_from_slice(&self.attempt.to_le_bytes());
        bytes.extend_from_slice(&self.enqueue_instance.0.to_le_bytes());
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchQueueOrigin {
    pub resource: ResourceId,
    pub batch: WindowId,
    pub leader: InstanceId,
    pub compatibility: CohortId,
}

impl BatchQueueOrigin {
    fn append_signature(self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        bytes.extend_from_slice(&self.batch.0.to_le_bytes());
        bytes.extend_from_slice(&self.leader.0.to_le_bytes());
        bytes.extend_from_slice(&self.compatibility.0.to_le_bytes());
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PublicQueueOrigin {
    Source(SourceQueueOrigin),
    Batch(BatchQueueOrigin),
}

impl PublicQueueOrigin {
    fn append_signature(self, bytes: &mut Vec<u8>) {
        match self {
            Self::Source(origin) => {
                bytes.push(0);
                origin.append_signature(bytes);
            }
            Self::Batch(origin) => {
                bytes.push(1);
                origin.append_signature(bytes);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QueueIdentity {
    pub enqueued_at: Tick,
    pub sequence: SequenceId,
    pub origin: PublicQueueOrigin,
}

impl QueueIdentity {
    pub const fn batch(origin: BatchQueueOrigin, enqueued_at: Tick, sequence: SequenceId) -> Self {
        Self {
            enqueued_at,
            sequence,
            origin: PublicQueueOrigin::Batch(origin),
        }
    }

    pub(crate) fn append_signature(self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.enqueued_at.raw().to_le_bytes());
        bytes.extend_from_slice(&self.sequence.0.to_le_bytes());
        self.origin.append_signature(bytes);
    }
}
