//! Shared-resource state machines and atomic resource journals.
//!
//! # Owns
//!
//! Resource demands and classifications, admission, lanes and capacity,
//! routing, buffering, batching, service progression, preemption, completion,
//! cancellation, ownership, and reversible resource-operation journals.
//!
//! # Depends on
//!
//! Exact identities, time, limits, and errors from `foundation`.
//!
//! # Does not own
//!
//! Global event ordering, ready-candidate policy, QEC protocol state,
//! or accounting projection.
//!
//! # Extension points
//!
//! Add resource semantics behind `ResourceArbiter`, express mutations as
//! `ResourceBundleOperation` entries, and provide normalized resource
//! signatures plus exact endpoint projections. A scheduler transition may
//! commit a bundle only after preflight proves that the complete journal can be
//! applied and reverted atomically.

mod arbiter;
mod batch;
mod buffer;
mod classification;
mod demand;
mod divisible;
mod exclusive;
mod lock;
mod operation;
mod ownership;
mod partitioned;
mod preemptive;
mod replicated;
mod route;

#[cfg(test)]
pub(crate) use arbiter::{catalog_hot_path_footprint, reset_catalog_hot_path_footprint};
pub use arbiter::{
    AdmissionDecision, Allocation, Arbiter, BufferDrop, CapacityArbiter, ResourceArbiter,
    ResourceAvailability, ResourceCatalog, ResourceDelta, ResourceSignature,
};
pub(in crate::engine_v2) use arbiter::{
    AppliedCompactResourceAdmission, CompactResourceAdmission, PreparedCompactResourceAdmission,
    PreparedResourceAdmissionAuthority, PreparedResourceAdvance,
    PreparedResourceDependencyAuthority,
};
#[cfg(test)]
pub(crate) use batch::{exchange_batch_validation_footprint, reset_batch_validation_footprint};
pub use batch::{
    ActiveBatchReceipt, BatchCompletionAnchor, BatchCostFunction, BatchDiscipline, BatchFormation,
    BatchFormationEvidence, BatchFormationReason, BatchFormationWitness, BatchMemberStatus,
    BatchMemberView, BatchServer, BatchTraceDescriptor, LinearBatchCost,
};
pub use buffer::{BufferOverflowPolicy, BufferRecordStatus};
pub use classification::{CandidateClass, ResourceClass};
pub use demand::{
    BatchDemand, CapacityVector, ResourceDemand, RouteDemand, ServiceDemand, WorkAmount,
};
pub use divisible::{
    ActiveWork, DivisibleServer, FairShareRate, RateFunction, ServiceModel, ServiceStatus, WorkRate,
};
pub use exclusive::ExclusiveServer;
pub use lock::LockArbiter;
pub use operation::{ResourceBundleOperation, ResourceOperationOutcome, ResourceTransaction};
pub use ownership::OwnershipTemplate;
pub use partitioned::{PartitionSpec, PartitionedDevice};
pub use preemptive::{PreemptionDelta, PreemptiveServer, ResumeDelta};
pub use replicated::ReplicatedServer;
#[cfg(test)]
pub(crate) use route::RouteRecordTestMutation;
pub use route::{
    RouteArbiter, RouteEndpointId, RouteLink, RouteLinkId, RoutePolicy, TransferTemplate,
};

#[cfg(test)]
#[path = "../tests/resource/admission_rejection.rs"]
mod admission_rejection_tests;
#[cfg(test)]
#[path = "../tests/resource/buffer_claim.rs"]
mod buffer_claim_tests;
#[cfg(test)]
#[path = "../tests/resource/cancellation.rs"]
mod cancellation_tests;
#[cfg(test)]
#[path = "../tests/resource/contracts.rs"]
mod contract_tests;
#[cfg(test)]
#[path = "../tests/resource/journal/mod.rs"]
mod journal_tests;
