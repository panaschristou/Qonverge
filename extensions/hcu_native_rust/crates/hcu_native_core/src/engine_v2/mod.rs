//! Event-driven quantum and classical resource simulation.

pub mod accounting;
pub mod foundation;
pub mod ir;
pub mod qec;
pub mod resource;
pub mod runtime;
pub mod scheduler;
pub(crate) mod workload;

#[cfg(test)]
mod tests;

#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use accounting::TracePlan;
pub use accounting::{
    build_native_summary, AccountingDelta, AccountingLedger, BufferedTraceSink, CompactTraceRange,
    ResourceSummaryMetadata, StructuralTraceRange, TraceAggregate, TraceAggregation, TraceConfig,
    TraceConflict, TraceConflictQuery, TraceCoverage, TraceDigest, TraceMetadata, TraceMode,
    TraceRecord, TraceSink, TraceSpan,
};
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use accounting::{
    StructuralTraceAllocationFormula, StructuralTraceLaneFormula, TraceMetricProjection,
};
pub use foundation::error::{
    AdmissionRejection, AdmissionResult, ConstructionLimitKind, EngineV2Error,
};
pub use foundation::ids::{
    AllocationId, CohortId, ControlCoordinate, CursorId, DecisionIdentity, DomainId, ExecutionPath,
    ExecutionScope, InstanceId, InstanceRange, JobId, LaneId, LockId, LogicalOpId, QueueId,
    ResourceId, SequenceId, SequenceRange, SpawnCoordinate, TemplateId, TokenId, WindowId,
};
pub(crate) use foundation::limits::CanonicalSignatureSink;
pub use ir::{
    lower_native_jobs, AcquireTemplate, AdaptivePredicate, ArrivalAuthority, ArrivalProcessV1,
    BarrierTemplate, BranchChoice, BranchResolver, CircuitCuttingSchedulingMode,
    CircuitCuttingSegmentSourceContract, CircuitCuttingSourceContract,
    CompilationCacheSourceContract, CompilationGeneratedTaskSourceContract, ConditionalTemplate,
    CursorState, DecisionSiteId, DeviceProfile, DqcAllocationProfile, DqcOwnershipLifecycle,
    ForkTemplate, InstanceIdAllocator, InstanceStatus, JobArrival, JobSourceContract, JoinTemplate,
    KeyedArrivalProcessV1, LegacyArrivalReplayV1, LoopBound, LoopTemplate, LoweredProgram,
    LoweringMappings, MaterializationAction, MaterializationBlock, Mmpp2ArrivalParamsV1,
    NodeTemplate, OperationIterationPartition, OperationScheduling, OperationTemplate,
    OperationTraceDescriptor, OwnershipTemplate, PlanningAuthority, PlanningCaps, PlanningJobFact,
    PlanningManifest, PlanningRule, PoissonArrivalParamsV1, Probability, ProfileCatalog, Program,
    QemCalibrationSourceContract, QualityGeneratedRole, QualityGeneratedTaskSourceContract,
    QualityLoadSheddingDecision, QualityLoadSheddingSourceContract, ReleaseTemplate,
    ResourceEligibility, RetryTemplate, RouteMode, RouteProfile, RuntimeInstance, SequenceTemplate,
    SourceCatalog, SourceF64, SpawnSpec, SpawnTemplate, TaskRouteDescriptor, TaskSourceContract,
    TransferTemplate, WindowTemplate,
};
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use ir::{MaterializationChunk, SpawnFamilyPlan};
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use scheduler::delta::{AdmissionGuard, OwnershipGuard, ResourceBindingGuard};
pub use scheduler::delta::{
    BatchCompletionAnchorEdit, BatchCompletionDependencyEdit, BatchCompletionIssuanceEdit,
    BatchFormationEdit, BoundaryReason, CompletedAllocation, CursorEdit, InstanceBindingEdit,
    InstanceEdit, OwnershipEdit, ReadyEdit, ResourceBindingEdit, ResourceBindingKey, RunningEdit,
    StartedAllocation, StructuralFallbackReason, TransitionDelta, ValueChange,
};
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use scheduler::event::EventFrontierAuthority;
pub use scheduler::event::{
    BatchTimeoutEvent, EventFrontier, EventKey, EventPayload, EventPhase, ScheduledEvent,
    TopologyChange, TopologyEvent, TopologyTransition,
};
pub use scheduler::kernel::{Boundary, Kernel};
#[doc(hidden)]
pub use workload::structural::family::{StructuralFallbackEdit, StructuralFamilyEdit};
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use workload::structural::recurrence::{
    StructuralBindingProvenance, StructuralLifecycleWitness, StructuralRecurrenceStore,
    StructuralSourceWitness,
};
#[doc(hidden)]
pub use workload::structural::recurrence::{
    StructuralCompletionTableEdit, StructuralContinuationEdit, StructuralLifecycleEdit,
    StructuralRecurrenceEdit,
};
pub use workload::structural::sticky_binding::StructuralStickyBindingEdit;
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use workload::structural::sticky_binding::StructuralStickyBindingStore;

#[cfg(test)]
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use foundation::limits::ConstructionMetrics;
pub use foundation::rng::{
    ArrivalDrawKindV1, ArrivalRandomKeyV1, DeterministicRng, RandomAlgorithm, RandomKey,
    RandomOracle, RandomTranscriptAlgorithmV1, RandomTranscriptEntryV1, RandomTranscriptV1,
};
pub use foundation::time::{DurationTick, Tick, TICKS_PER_SECOND};
pub use qec::{
    DecodeWindow, DecodeWindowStatus, DecoderWarmState, FaultAction, QecAppliedRound, QecBinding,
    QecBufferBinding, QecBufferToken, QecBufferTokenEdit, QecBufferTokenKey, QecBufferTokenRole,
    QecCodeGeometry, QecDecodeRequest, QecDetectionDrawKindV1, QecDetectionDrawV1,
    QecDetectionState, QecFaultPolicy, QecPhase, QecProcessEdit, QecProcessState,
    QecProcessTemplate, QecProfile, QecRoundDetection, QecRoundRandomKeyV1, QecStore, QecTiming,
    QecTransitionKind, QecWindowKey, QecWindowState, QecWindowStreamId, RetryLockPolicy,
    RetryPolicy, RetryScope, WindowAdmission, WindowBoundaryPolicy, WindowPolicy,
    QEC_DETECTION_RANDOM_STREAM_V1,
};
pub use resource::{
    ActiveBatchReceipt, ActiveWork, AdmissionDecision, Allocation, Arbiter, BatchCompletionAnchor,
    BatchCostFunction, BatchDemand, BatchDiscipline, BatchFormation, BatchFormationEvidence,
    BatchFormationReason, BatchFormationWitness, BatchMemberStatus, BatchMemberView, BatchServer,
    BufferDrop, BufferOverflowPolicy, BufferRecordStatus, CandidateClass, CapacityArbiter,
    CapacityVector, DivisibleServer, ExclusiveServer, FairShareRate, LinearBatchCost, LockArbiter,
    PartitionSpec, PartitionedDevice, PreemptionDelta, PreemptiveServer, RateFunction,
    ReplicatedServer, ResourceArbiter, ResourceAvailability, ResourceBundleOperation,
    ResourceCatalog, ResourceClass, ResourceDelta, ResourceDemand, ResourceOperationOutcome,
    ResourceSignature, ResourceTransaction, ResumeDelta, RouteArbiter, RouteDemand,
    RouteEndpointId, RouteLink, RouteLinkId, RoutePolicy, ServiceDemand, ServiceModel,
    ServiceStatus, WorkAmount, WorkRate,
};
pub use runtime::{
    Diagnostics, ObservationArchive, ObservationArchiveOptions, ObservationMetrics,
    ObservationPosition, ObservationRange, ObservationTarget, SegmentIndexEntry, SessionStep,
    SessionStop, SimulationSession,
};
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub(crate) use scheduler::policy::PolicyRankRegime;
pub use scheduler::policy::{
    Candidate, CandidateEligibility, CandidateRank, OrderedScore, PolicyContext, PolicyKind,
    PolicyPopulation, PolicyState, SchedulingPolicy,
};
#[doc(hidden)]
#[allow(unused_imports)] // Internal compatibility path retained during domain migration.
pub use scheduler::state::{
    BatchCompletionAnchorStore, BatchCompletionDependency, BatchCompletionDependencyKey,
    BatchCompletionDependencyStore, BatchCompletionIssuance, BatchCompletionIssuanceMember,
    BatchCompletionIssuanceStore, BatchFormationKey, BatchFormationProvenance, BatchFormationStore,
    BatchQueueOrigin, BatchTraceDescriptor, CursorStore, InstanceStore, OwnershipKey,
    OwnershipRecord, OwnershipStore, PublicQueueOrigin, QueueIdentity, ReadyEntry, ReadyStore,
    RunningEntry, RunningStore, SchedulerState, SourceQueueOrigin,
};

pub use crate::api::NativeSchedulerDiagnostics;

use crate::api::{NativeConfig, NativeJobSpec, NativeSummary};

pub fn simulate_once(
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
) -> Result<NativeSummary, EngineV2Error> {
    let mut canonical = jobs
        .into_iter()
        .map(|job| Ok((Tick::from_seconds(job.arrive_time_s)?, job)))
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    canonical.sort_by_key(|(arrival, job)| (*arrival, job.job_id));
    runtime::execute(config, canonical.into_iter().map(|(_, job)| job).collect())
}
