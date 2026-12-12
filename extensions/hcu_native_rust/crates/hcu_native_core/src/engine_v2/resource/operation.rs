use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::{Deref, DerefMut};

#[cfg(test)]
use std::cell::Cell;

use crate::engine_v2::foundation::BatchTimeoutEvent;
use crate::engine_v2::foundation::{
    AllocationId, EngineV2Error, InstanceId, LaneId, LockId, LogicalOpId, ResourceId, Tick,
    WindowId,
};

use super::arbiter::{
    Allocation, Arbiter, BufferDrop, ResourceArbiter, ResourceAvailability, ResourceDelta,
};
use super::batch::{
    ActiveBatchReceipt, BatchCompletionAnchor, BatchDiscipline, BatchFormation,
    BatchFormationWitness, BatchMemberRecord, BatchMemberStatus, BatchServer, BatchTransition,
};
use super::buffer::{BufferRecord, BufferTransitionPlan};
use super::demand::{CapacityVector, ResourceDemand};
use super::divisible::{
    DivisibleTransition, ExactWork, ServiceModel, ServiceRecord, ServiceRequest, ServiceStatus,
    WorkRate,
};
use super::preemptive::{PreemptiveRecord, PreemptiveTransition};
use super::replicated::ReplicatedServer;
#[cfg(test)]
use super::route::RouteRecordTestMutation;
use super::route::{RouteAllocation, RouteLink, RouteLinkId};

mod bundle;
mod cancellation;
mod commit;
mod model;
mod placement;
mod queued;
mod service;
mod validation;

use bundle::{
    rebase_inactive_clock_endpoint, rebase_inserted_allocations, rebase_new_allocation,
    rebase_optional_tick, rebase_tick,
};
use commit::apply_set_edits;
use placement::{apply_replicated, endpoint, preflight_replicated};
use queued::{batch_effect, batch_global_boundary, buffer_effect};
use service::{
    apply_divisible, apply_preemptive, apply_reserved_divisible, divisible_journal,
    preemptive_journal, preflight_divisible, preflight_preemptive, preflight_reserved_divisible,
};
use validation::set_endpoint_matches;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ResourceOperationKind {
    Topology,
    Admit,
    BufferClaim,
    Cancel,
    Complete,
    Advance,
    Preempt,
    Resume,
    OwnershipRelease,
    BatchFormation,
    BatchServiceStart,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResourceOperationOutcome {
    pub started: Vec<Allocation>,
    pub boundary_completed: Vec<AllocationId>,
    pub released: Vec<Allocation>,
    pub dropped: Vec<BufferDrop>,
    pub formed_batches: Vec<BatchFormation>,
    pub next_boundary: Option<Tick>,
    pub preempted: Vec<AllocationId>,
    pub resumed: Vec<AllocationId>,
}

impl ResourceOperationOutcome {
    pub(super) fn absorb(&mut self, delta: ResourceDelta) {
        self.boundary_completed.extend(delta.completed);
        self.released.extend(delta.released);
        self.dropped.extend(delta.dropped);
        self.formed_batches.extend(delta.formed_batches);
        self.next_boundary = delta.next_boundary;
    }

    pub(super) fn as_delta(&self) -> ResourceDelta {
        ResourceDelta {
            completed: self.boundary_completed.clone(),
            released: self.released.clone(),
            dropped: self.dropped.clone(),
            formed_batches: self.formed_batches.clone(),
            next_boundary: self.next_boundary,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ResourceEntry {
    pub revision: u64,
    pub availability: ResourceAvailability,
    pub arbiter: ResourceArbiter,
}

impl ResourceEntry {
    pub(super) fn ensure_admission_available(
        &self,
        resource: ResourceId,
    ) -> Result<(), EngineV2Error> {
        if self.availability.permits_admission() {
            Ok(())
        } else {
            Err(EngineV2Error::AdmissionRejected(
                crate::engine_v2::AdmissionRejection::ResourceUnavailable { resource },
            ))
        }
    }
}

impl Deref for ResourceEntry {
    type Target = ResourceArbiter;

    fn deref(&self) -> &Self::Target {
        &self.arbiter
    }
}

impl DerefMut for ResourceEntry {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.arbiter
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct MapEdit<K, V> {
    key: K,
    before: Option<V>,
    after: Option<V>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct IndexedEdit<T> {
    index: usize,
    before: T,
    after: T,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SetEdit<T> {
    value: T,
    before: bool,
    after: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SequenceEdit<T> {
    value: T,
    before_position: Option<usize>,
    after_position: Option<usize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CapacityEffect {
    used_before: CapacityVector,
    used_after: CapacityVector,
    allocations: Vec<MapEdit<AllocationId, Allocation>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AvailabilityEffect {
    before: ResourceAvailability,
    after: ResourceAvailability,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReplicatedEffect {
    lanes: Vec<IndexedEdit<Option<Allocation>>>,
    affinity: Vec<MapEdit<LogicalOpId, crate::engine_v2::LaneId>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PartitionedEffect {
    topology_version: u64,
    allocations: Vec<MapEdit<LaneId, Allocation>>,
    affinity: Vec<MapEdit<LogicalOpId, LaneId>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RouteEffect {
    topology_version: u64,
    path_links: Vec<RouteLink>,
    now_before: Tick,
    now_after: Tick,
    used: Vec<MapEdit<RouteLinkId, CapacityVector>>,
    allocations: Vec<MapEdit<AllocationId, RouteAllocation>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct BufferEffect {
    now_before: Tick,
    now_after: Tick,
    queue: Vec<SequenceEdit<AllocationId>>,
    records: Vec<MapEdit<AllocationId, BufferRecord>>,
    pending_drops: Vec<SetEdit<AllocationId>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct BatchEffect {
    discipline: super::batch::BatchDiscipline,
    now_before: Tick,
    now_after: Tick,
    queue: Vec<SequenceEdit<AllocationId>>,
    records: Vec<MapEdit<AllocationId, BatchMemberRecord>>,
    next_boundary_before: Option<Tick>,
    next_boundary_after: Option<Tick>,
    next_batch_before: u64,
    next_batch_after: u64,
    issued_timeouts: Vec<SetEdit<crate::engine_v2::BatchTimeoutEvent>>,
    active_receipts: Vec<MapEdit<crate::engine_v2::WindowId, ActiveBatchReceipt>>,
    formation_witnesses: Vec<MapEdit<crate::engine_v2::WindowId, BatchFormationWitness>>,
    completion_anchors: Vec<MapEdit<crate::engine_v2::WindowId, BatchCompletionAnchor>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreemptiveEffect {
    now_before: Tick,
    now_after: Tick,
    allocations: Vec<MapEdit<AllocationId, Allocation>>,
    pending_completions: Vec<SetEdit<AllocationId>>,
    records: Vec<MapEdit<InstanceId, PreemptiveRecord>>,
    running_before: Option<InstanceId>,
    running_after: Option<InstanceId>,
    next_boundary_before: Option<Tick>,
    next_boundary_after: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DivisibleEffect {
    now_before: Tick,
    now_after: Tick,
    allocations: Vec<MapEdit<AllocationId, Allocation>>,
    pending_completions: Vec<SetEdit<AllocationId>>,
    records: Vec<MapEdit<InstanceId, ServiceRecord>>,
    next_boundary_before: Option<Tick>,
    next_boundary_after: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReservedProgressEdit {
    instance: InstanceId,
    allocation: AllocationId,
    request: ServiceRequest,
    rate: WorkRate,
    consumed: ExactWork,
    after_remaining: ExactWork,
    before_status: ServiceStatus,
    after_status: ServiceStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReservedDivisibleEffect {
    now_before: Tick,
    now_after: Tick,
    allocations: Vec<MapEdit<AllocationId, Allocation>>,
    pending_completions: Vec<SetEdit<AllocationId>>,
    entries: Vec<MapEdit<InstanceId, ServiceRecord>>,
    progress: Vec<ReservedProgressEdit>,
    next_boundary_before: Option<Tick>,
    next_boundary_after: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ResourceJournal {
    Availability(AvailabilityEffect),
    Capacity(CapacityEffect),
    Exclusive(ReplicatedEffect),
    Replicated(ReplicatedEffect),
    DivisibleReserved(ReservedDivisibleEffect),
    DivisibleShared(DivisibleEffect),
    Preemptive(PreemptiveEffect),
    Partitioned(PartitionedEffect),
    Route(RouteEffect),
    Buffer(BufferEffect),
    Batch(BatchEffect),
    Lock(Vec<MapEdit<LockId, Allocation>>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ResourceEffect {
    pub resource: ResourceId,
    pub before_revision: u64,
    journal: ResourceJournal,
}

type SpecializedAdmissionPlan = Result<(Allocation, ResourceEffect, Option<Tick>), EngineV2Error>;
type SpecializedCompletionPlan =
    Result<(ResourceDelta, ResourceEffect, Option<Tick>), EngineV2Error>;
type SpecializedResumePlan = Result<(AllocationId, ResourceEffect, Option<Tick>), EngineV2Error>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveReplacementIds {
    pub preempted: AllocationId,
    pub started: AllocationId,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct JournalBuildFootprint {
    pub arbiter_snapshots: usize,
    pub collection_diff_scans: usize,
    pub sequence_diff_scans: usize,
    pub set_diff_scans: usize,
    pub allocation_lookup_scans: usize,
}

#[cfg(test)]
thread_local! {
    static JOURNAL_BUILD_FOOTPRINT: Cell<JournalBuildFootprint> = const {
        Cell::new(JournalBuildFootprint {
            arbiter_snapshots: 0,
            collection_diff_scans: 0,
            sequence_diff_scans: 0,
            set_diff_scans: 0,
            allocation_lookup_scans: 0,
        })
    };
}

#[cfg(test)]
pub(crate) fn reset_journal_build_footprint() {
    JOURNAL_BUILD_FOOTPRINT.set(JournalBuildFootprint::default());
}

#[cfg(test)]
pub(crate) fn journal_build_footprint() -> JournalBuildFootprint {
    JOURNAL_BUILD_FOOTPRINT.get()
}

#[cfg(test)]
pub(super) fn record_allocation_lookup_scan() {
    JOURNAL_BUILD_FOOTPRINT.with(|counter| {
        let mut footprint = counter.get();
        footprint.allocation_lookup_scans += 1;
        counter.set(footprint);
    });
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct AllocationOwner {
    pub resource: ResourceId,
    pub instance: InstanceId,
    pub lock: Option<LockId>,
}

impl AllocationOwner {
    pub(super) fn from_allocation(allocation: &Allocation) -> Self {
        Self {
            resource: allocation.resource,
            instance: allocation.instance,
            lock: allocation.lock,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct AllocationMappingEdit {
    pub allocation: AllocationId,
    pub before: Option<AllocationOwner>,
    pub after: Option<AllocationOwner>,
}

type AllocationMappingEndpoint = (
    AllocationId,
    Option<(ResourceId, InstanceId, Option<LockId>)>,
    Option<(ResourceId, InstanceId, Option<LockId>)>,
);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResourceBundleOperation {
    pub(super) kind: ResourceOperationKind,
    pub(super) instance: Option<InstanceId>,
    pub(super) allocations: Vec<Allocation>,
    pub(super) advance_frontier_before: Tick,
    pub(super) advance_frontier_after: Tick,
    pub(super) next_allocation_before: u64,
    pub(super) next_allocation_after: u64,
    pub(super) effects: Vec<ResourceEffect>,
    pub(super) mappings: Vec<AllocationMappingEdit>,
    pub(super) outcome: ResourceOperationOutcome,
}

/// A preflighted, reversible resource-catalog transaction.
pub type ResourceTransaction = ResourceBundleOperation;

pub(super) fn map_endpoint_matches<K, V>(
    map: &BTreeMap<K, V>,
    edits: &[MapEdit<K, V>],
    applied: bool,
) -> bool
where
    K: Ord,
    V: Eq,
{
    edits.iter().all(|edit| {
        map.get(&edit.key)
            == if applied {
                edit.after.as_ref()
            } else {
                edit.before.as_ref()
            }
    })
}

pub(super) fn apply_map_edits<K, V>(
    map: &mut BTreeMap<K, V>,
    edits: &[MapEdit<K, V>],
    forward: bool,
) where
    K: Clone + Ord,
    V: Clone,
{
    for edit in edits {
        let endpoint = if forward { &edit.after } else { &edit.before };
        match endpoint {
            Some(value) => {
                map.insert(edit.key.clone(), value.clone());
            }
            None => {
                map.remove(&edit.key);
            }
        }
    }
}

pub(super) fn invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "resource-journal",
        message: message.to_string(),
    }
}
