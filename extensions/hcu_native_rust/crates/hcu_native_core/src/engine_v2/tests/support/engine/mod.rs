use std::collections::BTreeMap;

use serde_json::Value;

use crate::engine_v2::{
    AcquireTemplate, Allocation, Candidate, CandidateClass, CandidateEligibility, CapacityVector,
    CohortId, DqcOwnershipLifecycle, DurationTick, EventPayload, FairShareRate, InstanceId,
    InstanceStatus, JobId, LaneId, LogicalOpId, NodeTemplate, OperationScheduling,
    OperationTemplate, OwnershipTemplate, PartitionSpec, PolicyContext, PolicyKind, PolicyState,
    ReadyEntry, ReleaseTemplate, ResourceClass, ResourceDemand, ResourceEligibility, ResourceId,
    RouteEndpointId, RouteLink, RouteLinkId, RoutePolicy, RunningEntry, RuntimeInstance,
    ScheduledEvent, SchedulerState, SequenceId, SequenceTemplate, ServiceDemand, ServiceModel,
    TemplateId, Tick, TopologyEvent, TransferTemplate, WorkAmount, WorkRate,
};

mod builders;
mod scheduler_scenarios;
mod topology_scenarios;

pub(super) use builders::*;
pub(super) use scheduler_scenarios::*;
pub(super) use topology_scenarios::*;
