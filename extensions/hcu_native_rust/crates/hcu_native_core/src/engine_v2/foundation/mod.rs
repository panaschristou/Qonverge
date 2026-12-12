//! Exact, deterministic primitives shared by every v2 scheduler domain.
//!
//! # Owns
//!
//! Identity, quantized time, construction limits, stable queues and statuses,
//! topology timelines, deterministic parallel controls, random-key evaluation,
//! and the engine error vocabulary.
//!
//! # Depends on
//!
//! Standard-library and serialization primitives only. Every other v2 domain
//! may depend on foundation.
//!
//! # Does not own
//!
//! Programs, resource or QEC semantics, accounting, scheduling policy, global
//! transitions.
//!
//! # Extension points
//!
//! Add a primitive here only when its meaning is independent of every engine
//! domain. Identity encodings, time arithmetic, random transcripts, and limit
//! accounting are compatibility-sensitive and require deterministic round-trip
//! tests before their visibility is widened.

pub(crate) mod error;
pub(crate) mod ids;
pub(crate) mod limits;
pub(crate) mod ordered;
pub(crate) mod parallel;
pub(crate) mod queue;
pub(crate) mod rng;
pub(crate) mod status;
pub(crate) mod time;
pub(crate) mod timeline;

#[cfg(test)]
#[path = "../tests/support/performance_instrumentation.rs"]
pub(in crate::engine_v2) mod performance_instrumentation;

pub use error::{AdmissionRejection, AdmissionResult, ConstructionLimitKind, EngineV2Error};
pub use ids::{
    AllocationId, CohortId, ControlCoordinate, CursorId, DecisionIdentity, DomainId, ExecutionPath,
    ExecutionScope, InstanceId, InstanceRange, JobId, LaneId, LockId, LogicalOpId, QueueId,
    ResourceId, SequenceId, SequenceRange, SpawnCoordinate, TemplateId, TokenId, WindowId,
};
pub use rng::{
    ArrivalDrawKindV1, ArrivalRandomKeyV1, DeterministicRng, RandomAlgorithm, RandomKey,
    RandomOracle, RandomTranscriptAlgorithmV1, RandomTranscriptEntryV1, RandomTranscriptV1,
};
pub use status::InstanceStatus;
pub use time::{DurationTick, Tick, TICKS_PER_SECOND};
pub use timeline::{
    BatchTimeoutEvent, EventKey, EventPayload, EventPhase, ScheduledEvent, TopologyChange,
    TopologyEvent, TopologyTransition,
};
