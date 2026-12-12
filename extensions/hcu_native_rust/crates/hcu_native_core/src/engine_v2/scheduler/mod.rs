//! Canonical exact scheduler state machine.
//!
//! # Owns
//!
//! The sole global event frontier, phase and tie ordering, mutable scheduler
//! state and indexes, ready-candidate ranking, composed transition deltas,
//! atomic preflight/commit, and the scalar boundary kernel.
//!
//! # Depends on
//!
//! The workload, resources, error correction and accounting interfaces.
//!
//! # Does not own
//!
//! Resource arbitration internals, QEC protocol rules, program definitions,
//! accounting representations, or runtime mode selection.
//!
//! # Extension points
//!
//! Put event vocabulary in `event`, ranking-only behavior in `policy`, reversible
//! edits in `delta`, indexed mutable state in `state`, and boundary composition
//! in `kernel`. New scheduler behavior must preserve deterministic tie breaking,
//! global sequence authority, preflight-before-commit, and exact apply/revert.

mod bootstrap;
pub(crate) mod delta;
mod diagnostics;
pub(crate) mod event;
// The verifier checks the same effects independently in tests.
#[allow(dead_code, unused_imports)]
pub(crate) mod executor;
pub(crate) mod kernel;
pub(crate) mod policy;
pub(crate) mod state;

// Scheduler children historically lived directly below `engine_v2` and use
// their parent as a domain prelude. Keep that dependency surface explicit here
// while root aliases preserve the established internal paths.
use super::accounting::{
    AccountingLedger, BufferedTraceSink, TraceConfig, TracePlan, TraceRecord, TraceSink,
};
use super::foundation::limits::{self, ConstructionContext, MaterializationLimits};
use super::foundation::{
    AdmissionRejection, AllocationId, CohortId, CursorId, DurationTick, EngineV2Error,
    ExecutionScope, InstanceId, InstanceRange, JobId, LaneId, LogicalOpId, RandomAlgorithm,
    RandomKey, RandomOracle, ResourceId, SequenceId, SequenceRange, TemplateId, Tick, TokenId,
    WindowId, TICKS_PER_SECOND,
};
#[cfg(test)]
use super::foundation::{ControlCoordinate, ExecutionPath};
#[cfg(test)]
use super::ir::{
    AcquireTemplate, ConditionalTemplate, LoopTemplate, OperationIterationPartition,
    OperationTemplate, ReleaseTemplate, SequenceTemplate, SpawnSpec, SpawnTemplate,
};
use super::ir::{
    AdaptivePredicate, BranchChoice, BranchResolver, CursorState, DqcOwnershipLifecycle,
    InstanceIdAllocator, InstanceStatus, MaterializationBlock, MaterializationChunk, NodeTemplate,
    OperationScheduling, OwnershipTemplate, PlanningAuthority, Program,
    QualityLoadSheddingDecision, ResourceEligibility, RuntimeInstance, SpawnFamilyPlan,
};
use super::qec::{
    FaultAction, QecBufferToken, QecBufferTokenEdit, QecPhase, QecProcessEdit, QecProcessState,
    QecStore, QecTransitionKind, QecWindowStreamId, RetryLockPolicy, RetryScope,
};
use super::resource::{
    ActiveBatchReceipt, Allocation, AppliedCompactResourceAdmission, BatchCompletionAnchor,
    BatchDemand, BatchDiscipline, BatchFormation, BatchFormationEvidence, BatchFormationReason,
    BatchMemberView, CapacityVector, CompactResourceAdmission, PreparedCompactResourceAdmission,
    PreparedResourceAdmissionAuthority, PreparedResourceAdvance,
    PreparedResourceDependencyAuthority, ResourceAvailability, ResourceBundleOperation,
    ResourceCatalog, ResourceDemand, ResourceTransaction, RouteDemand, RouteEndpointId, WorkAmount,
};
use super::workload::structural::family::{
    projected_structural_authority, resident_structural_authority, transient_structural_descriptor,
    StructuralAuthoritySource, StructuralFallbackEdit, StructuralFamilyEdit, StructuralFamilyKey,
    StructuralFamilyStore,
};
use super::workload::structural::recurrence::{
    StructuralBindingProvenance, StructuralCompletionTableEdit, StructuralContinuationEdit,
    StructuralLifecycleEdit, StructuralLifecycleWitness, StructuralRecurrenceEdit,
    StructuralRecurrenceStore, StructuralSourceWitness,
};
use super::workload::structural::sticky_binding::{
    StructuralStickyBindingEdit, StructuralStickyBindingStore,
};
use super::workload::structural::{
    completion_locus, family as structural_family, formula as structural_formula,
    recurrence as structural_recurrence, resource_behavior,
};

pub use super::accounting::{AccountingDelta, TraceCoverage};
pub(crate) use delta::{AdmissionGuard, OwnershipGuard, ResourceBindingGuard};
pub use delta::{
    BatchCompletionAnchorEdit, BatchCompletionDependencyEdit, BatchCompletionIssuanceEdit,
    BatchFormationEdit, BoundaryReason, CompletedAllocation, CursorEdit, InstanceBindingEdit,
    InstanceEdit, OwnershipEdit, ReadyEdit, ResourceBindingEdit, ResourceBindingKey, RunningEdit,
    StartedAllocation, StructuralFallbackReason, TransitionDelta, ValueChange,
};
pub use diagnostics::Diagnostics;

pub(in crate::engine_v2) use event::EventFrontierAuthority;
pub use event::{
    BatchTimeoutEvent, EventFrontier, EventKey, EventPayload, EventPhase, ScheduledEvent,
    TopologyChange, TopologyEvent, TopologyTransition,
};

pub use kernel::{Boundary, Kernel};

pub use super::resource::{CandidateClass, ResourceClass};
pub(crate) use policy::PolicyRankRegime;
pub use policy::{
    Candidate, CandidateEligibility, CandidateRank, OrderedScore, PolicyContext, PolicyKind,
    PolicyPopulation, PolicyState, SchedulingPolicy,
};

pub(crate) use state::DenseCanonicalIdentityView;
pub use state::{
    BatchCompletionAnchorStore, BatchCompletionDependency, BatchCompletionDependencyKey,
    BatchCompletionDependencyStore, BatchCompletionIssuance, BatchCompletionIssuanceMember,
    BatchCompletionIssuanceStore, BatchFormationKey, BatchFormationProvenance, BatchFormationStore,
    BatchQueueOrigin, BatchTraceDescriptor, CursorStore, InstanceStore, OwnershipKey,
    OwnershipRecord, OwnershipStore, PublicQueueOrigin, QueueIdentity, ReadyEntry, ReadyStore,
    RunningEntry, RunningStore, SchedulerState, SourceQueueOrigin,
};
