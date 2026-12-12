use super::{AllocationId, CohortId, InstanceId, JobId, ResourceId, SequenceId, Tick};

mod topology;

pub use topology::{TopologyChange, TopologyEvent, TopologyTransition};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum EventPhase {
    Topology = 0,
    Completion = 1,
    Materialization = 2,
    Arrival = 3,
    Admission = 4,
    Dispatch = 5,
    Accounting = 6,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct EventKey {
    pub at: Tick,
    pub phase: EventPhase,
    pub sequence: SequenceId,
}

impl EventKey {
    pub const fn new(at: Tick, phase: EventPhase, sequence: SequenceId) -> Self {
        Self {
            at,
            phase,
            sequence,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchTimeoutEvent {
    pub resource: ResourceId,
    pub compatibility: CohortId,
    pub head: AllocationId,
    pub at: Tick,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum EventPayload {
    Topology(TopologyEvent),
    Complete(InstanceId),
    Materialize(InstanceId),
    Retry(JobId),
    Arrive(JobId),
    BatchTimeout(BatchTimeoutEvent),
    Dispatch(ResourceId),
    AccountingCheckpoint,
}

impl EventPayload {
    pub const fn phase(&self) -> EventPhase {
        match self {
            Self::Topology(_) => EventPhase::Topology,
            Self::Complete(_) => EventPhase::Completion,
            Self::Materialize(_) | Self::Retry(_) => EventPhase::Materialization,
            Self::Arrive(_) => EventPhase::Arrival,
            Self::BatchTimeout(_) => EventPhase::Admission,
            Self::Dispatch(_) => EventPhase::Dispatch,
            Self::AccountingCheckpoint => EventPhase::Accounting,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ScheduledEvent {
    pub key: EventKey,
    pub payload: EventPayload,
}

impl ScheduledEvent {
    pub fn new(at: Tick, sequence: SequenceId, payload: EventPayload) -> Self {
        let key = EventKey::new(at, payload.phase(), sequence);
        Self { key, payload }
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"EVE3");
        bytes.extend_from_slice(&self.key.at.raw().to_le_bytes());
        bytes.push(self.key.phase as u8);
        bytes.extend_from_slice(&self.key.sequence.0.to_le_bytes());
        self.payload.append_signature(bytes);
    }
}

impl EventPayload {
    fn append_signature(&self, bytes: &mut Vec<u8>) {
        match self {
            Self::Topology(event) => {
                bytes.push(0);
                event.append_signature(bytes);
            }
            Self::Complete(instance) => {
                bytes.push(1);
                bytes.extend_from_slice(&instance.0.to_le_bytes());
            }
            Self::Materialize(instance) => {
                bytes.push(2);
                bytes.extend_from_slice(&instance.0.to_le_bytes());
            }
            Self::Retry(job) => {
                bytes.push(7);
                bytes.extend_from_slice(&job.0.to_le_bytes());
            }
            Self::Arrive(job) => {
                bytes.push(3);
                bytes.extend_from_slice(&job.0.to_le_bytes());
            }
            Self::BatchTimeout(timeout) => {
                bytes.push(4);
                bytes.extend_from_slice(&timeout.resource.0.to_le_bytes());
                bytes.extend_from_slice(&timeout.compatibility.0.to_le_bytes());
                bytes.extend_from_slice(&timeout.head.0.to_le_bytes());
                bytes.extend_from_slice(&timeout.at.raw().to_le_bytes());
            }
            Self::Dispatch(resource) => {
                bytes.push(5);
                bytes.extend_from_slice(&resource.0.to_le_bytes());
            }
            Self::AccountingCheckpoint => bytes.push(6),
        }
    }
}
