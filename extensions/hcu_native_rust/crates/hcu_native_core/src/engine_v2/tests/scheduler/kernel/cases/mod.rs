use std::cmp::Reverse;

use serde_json::{json, Value};

use crate::engine_v2::{
    AccountingDelta, AcquireTemplate, ActiveBatchReceipt, AdaptivePredicate, AllocationId,
    BatchCompletionDependency, BatchCompletionDependencyEdit, BatchCompletionDependencyKey,
    BatchFormationEvidence, BatchFormationKey, BatchFormationWitness, BatchMemberStatus,
    BoundaryReason, BranchResolver, CandidateClass, CandidateEligibility, CandidateRank,
    CapacityVector, CohortId, ConditionalTemplate, CursorId, DecisionSiteId, DqcOwnershipLifecycle,
    DurationTick, EventPayload, EventPhase, InstanceBindingEdit, InstanceEdit, InstanceId,
    InstanceStatus, JobId, Kernel, LaneId, LogicalOpId, NodeTemplate, OperationScheduling,
    OperationTemplate, OrderedScore, OwnershipTemplate, PolicyKind, PolicyState, Probability,
    QualityLoadSheddingDecision, ReadyEntry, ReleaseTemplate, ResourceBindingEdit,
    ResourceBindingKey, ResourceClass, ResourceDemand, ResourceEligibility, ResourceId,
    RouteEndpointId, RouteLink, RouteLinkId, RoutePolicy, RuntimeInstance, ScheduledEvent,
    SchedulerState, SchedulingPolicy, SequenceId, SequenceTemplate, ServiceDemand, ServiceStatus,
    SpawnSpec, SpawnTemplate, TemplateId, Tick, TraceSink, TransferTemplate, TransitionDelta,
    ValueChange, WorkAmount, WorkRate,
};

use super::fixtures;
use crate::engine_v2::resource::{
    catalog_hot_path_footprint, exchange_batch_validation_footprint,
    reset_batch_validation_footprint, reset_catalog_hot_path_footprint, RouteRecordTestMutation,
};
use crate::engine_v2::scheduler::state::{
    reset_scheduler_lookup_footprint, reset_scheduler_preflight_footprint,
    scheduler_lookup_footprint, scheduler_preflight_footprint,
};

const SCALE: i128 = 1_000_000_000_000;

mod batch_formation;
mod batch_issuance;
mod batch_receipts;
mod binding;
mod dispatch;
mod lifecycle;
mod materialization;
mod policy;
mod provenance;
mod structural_frontier;
mod topology;
