use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Deref, DerefMut},
    sync::Arc,
};

use smallvec::SmallVec;

use crate::engine_v2::foundation::ordered::InlineOrderedSet;
use crate::engine_v2::foundation::{
    AdmissionRejection, AdmissionResult, AllocationId, BatchTimeoutEvent, DurationTick,
    EngineV2Error, InstanceId, InstanceStatus, LaneId, LockId, LogicalOpId, ResourceId, Tick,
    TokenId, WindowId,
};

use super::batch::{
    ActiveBatchReceipt, AdditiveBatchCost, BatchCompletionAnchor, BatchCostFunction,
    BatchDiscipline, BatchFormation, BatchFormationWitness, BatchMemberStatus, BatchMemberView,
    BatchServer, LinearBatchCost,
};
use super::buffer::{BufferArbiter, BufferOverflowPolicy};
use super::demand::{CapacityVector, ResourceDemand, RouteDemand, WorkAmount};
use super::divisible::{DivisibleServer, ServiceModel, ServiceStatus, WorkRate};
use super::exclusive::ExclusiveServer;
use super::lock::LockArbiter;
#[cfg(test)]
use super::operation::record_allocation_lookup_scan;
use super::operation::{
    invariant as resource_operation_invariant, AllocationMappingEdit, AllocationOwner,
    PreemptiveReplacementIds, ResourceBundleOperation, ResourceEffect, ResourceEntry,
    ResourceOperationKind, ResourceOperationOutcome, ResourceTransaction,
};
use super::ownership::OwnershipTemplate;
use super::partitioned::{PartitionSpec, PartitionedDevice};
use super::preemptive::{PreemptionDelta, PreemptiveServer, ResumeDelta};
use super::replicated::ReplicatedServer;
use super::route::{RouteArbiter, RouteEndpointId, RouteLink, RouteLinkId, TransferTemplate};

mod buffer_claim;
mod cancellation;
mod catalog;
#[cfg(test)]
#[path = "../tests/support/resource_instrumentation.rs"]
mod instrumentation;
mod placement;
pub(in crate::engine_v2) use placement::{
    AppliedCompactResourceAdmission, CompactResourceAdmission, PreparedCompactResourceAdmission,
};
mod preemption;
mod query;
mod service;
mod topology;
mod validation;

#[cfg(test)]
pub(crate) use instrumentation::{
    catalog_hot_path_footprint, reset_catalog_hot_path_footprint, CatalogHotPathFootprint,
};
#[cfg(test)]
use instrumentation::{
    compact_admission_stage_snapshot, record_admission_planning_arbiter,
    record_admission_planning_call, record_admission_planning_resource_lookup,
    record_admission_validation_arbiter_call, record_admission_validation_call,
    record_admission_validation_resource_lookup, record_allocation_owner_visit,
    record_arbiter_clone, record_boundary_index_mutation, record_boundary_index_set,
    record_bundle_structure_validation, record_catalog_clone, record_compact_admission_stage,
    record_endpoint_validation, record_full_catalog_scan, record_resource_entry_visit,
};

#[cfg(test)]
thread_local! {
    static LEGACY_CERTIFIED_RESOURCE_ADMISSION_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static LEGACY_UNCHANGED_BOUNDARY_INDEX_CHURN_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(crate) fn configure_certified_resource_admission_for_test(legacy_control: bool) {
    LEGACY_CERTIFIED_RESOURCE_ADMISSION_CONTROL.set(legacy_control);
}

#[cfg(test)]
pub(crate) fn configure_unchanged_boundary_index_churn_for_test(legacy_control: bool) {
    LEGACY_UNCHANGED_BOUNDARY_INDEX_CHURN_CONTROL.set(legacy_control);
}

#[cfg(test)]
fn legacy_certified_resource_admission_control_enabled() -> bool {
    LEGACY_CERTIFIED_RESOURCE_ADMISSION_CONTROL.get()
}

#[cfg(test)]
fn legacy_unchanged_boundary_index_churn_control_enabled() -> bool {
    LEGACY_UNCHANGED_BOUNDARY_INDEX_CHURN_CONTROL.get()
}

pub type AdmissionDecision = AdmissionResult<()>;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ResourceAvailability {
    #[default]
    Available,
    Draining,
}

impl ResourceAvailability {
    pub const fn permits_admission(self) -> bool {
        matches!(self, Self::Available)
    }

    pub(crate) const fn signature_tag(self) -> u8 {
        match self {
            Self::Available => 0,
            Self::Draining => 1,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Allocation {
    pub id: AllocationId,
    pub resource: ResourceId,
    pub instance: InstanceId,
    pub capacity: CapacityVector,
    pub lane: Option<LaneId>,
    pub lock: Option<LockId>,
    pub affinity: Option<LogicalOpId>,
    pub started_at: Tick,
}

impl Allocation {
    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.id.0.to_le_bytes());
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        bytes.extend_from_slice(&self.instance.0.to_le_bytes());
        self.capacity.append_signature(bytes);
        match self.lane {
            Some(lane) => {
                bytes.push(1);
                bytes.extend_from_slice(&lane.0.to_le_bytes());
            }
            None => bytes.push(0),
        }
        match self.lock {
            Some(lock) => {
                bytes.push(1);
                bytes.extend_from_slice(&lock.0.to_le_bytes());
            }
            None => bytes.push(0),
        }
        match &self.affinity {
            Some(identity) => {
                bytes.push(1);
                bytes.extend_from_slice(&identity.job.0.to_le_bytes());
                bytes.extend_from_slice(&identity.template.0.to_le_bytes());
                identity.scope.append_signature(bytes);
                bytes.extend_from_slice(&identity.iteration.to_le_bytes());
                bytes.extend_from_slice(&identity.branch.to_le_bytes());
                bytes.extend_from_slice(&identity.attempt.to_le_bytes());
                bytes.extend_from_slice(&identity.instance.to_le_bytes());
            }
            None => bytes.push(0),
        }
        bytes.extend_from_slice(&self.started_at.raw().to_le_bytes());
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BufferDrop {
    pub allocation: AllocationId,
    pub token: TokenId,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResourceDelta {
    pub completed: Vec<AllocationId>,
    pub released: Vec<Allocation>,
    pub dropped: Vec<BufferDrop>,
    pub formed_batches: Vec<BatchFormation>,
    pub next_boundary: Option<Tick>,
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ResourceSignature(pub Vec<u8>);

pub trait Arbiter {
    fn resource_id(&self) -> ResourceId;
    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision;
    fn validate_admission(&self, demand: &ResourceDemand) -> Result<(), EngineV2Error> {
        match self.can_admit(demand) {
            AdmissionDecision::Fault(error) => Err(error),
            AdmissionDecision::Prepared(()) | AdmissionDecision::Rejected(_) => Ok(()),
        }
    }
    fn prepare_admission(
        &self,
        _instance: InstanceId,
        demand: &ResourceDemand,
        _now: Tick,
    ) -> AdmissionDecision {
        self.can_admit(demand)
    }
    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error>;
    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error>;
    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        Ok(ResourceDelta {
            next_boundary: self.next_internal_boundary(target),
            ..ResourceDelta::default()
        })
    }
    fn next_internal_boundary(&self, now: Tick) -> Option<Tick>;
    fn normalized_signature(&self) -> ResourceSignature;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapacityArbiter {
    pub(super) resource: ResourceId,
    pub(super) capacity: CapacityVector,
    pub(super) used: CapacityVector,
    pub(super) allocations: BTreeMap<AllocationId, Allocation>,
}

impl CapacityArbiter {
    pub fn new(resource: ResourceId, capacity: CapacityVector) -> Self {
        Self {
            resource,
            capacity,
            used: CapacityVector::ZERO,
            allocations: BTreeMap::new(),
        }
    }

    pub fn capacity(&self) -> CapacityVector {
        self.capacity
    }

    pub fn used(&self) -> CapacityVector {
        self.used
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        if self.allocations.contains_key(&id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        self.used.checked_add(demand.capacity)?;
        Ok(Allocation {
            id,
            resource: self.resource,
            instance,
            capacity: demand.capacity,
            lane: demand.preferred_lane,
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        })
    }
}

impl Arbiter for CapacityArbiter {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        if demand.resource != self.resource {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                "demand targets resource {} but arbiter owns {}",
                demand.resource.0, self.resource.0
            )));
        }
        if demand.preferred_lane.is_some() {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                "resource {} is a capacity pool without lane placement",
                self.resource.0
            )));
        }
        if demand.has_specialized_metadata() || demand.service.is_some() {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(
                "capacity demand contains metadata for another arbiter".to_string(),
            ));
        }
        if self.capacity.can_fit(self.used, demand.capacity) {
            AdmissionDecision::Prepared(())
        } else {
            AdmissionDecision::Rejected(AdmissionRejection::CapacityUnavailable {
                resource: self.resource,
            })
        }
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        let allocation = self.plan_admission(id, instance, demand, now)?;
        self.used = self.used.checked_add(allocation.capacity)?;
        self.allocations.insert(id, allocation.clone());
        Ok(allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        _now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        let record = self.allocations.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!(
                    "allocation {} is not active on resource {}",
                    allocation.0, self.resource.0
                ),
            }
        })?;
        let next_used = self.used.checked_sub(record.capacity)?;
        self.allocations.remove(&allocation);
        self.used = next_used;
        Ok(ResourceDelta {
            released: vec![record],
            next_boundary: None,
            ..ResourceDelta::default()
        })
    }

    fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        None
    }

    fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        self.capacity.append_signature(&mut bytes);
        self.used.append_signature(&mut bytes);
        bytes.extend_from_slice(&signature_len(self.allocations.len()).to_le_bytes());
        for allocation in self.allocations.values() {
            append_allocation_signature(allocation, &mut bytes);
        }
        ResourceSignature(bytes)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
// Resource catalogs keep arbiters value-based and pattern-match them on transition hot paths.
// Changing that layout requires dedicated allocation and throughput benchmarks, not a lint pass.
#[allow(clippy::large_enum_variant)]
pub enum ResourceArbiter {
    Capacity(CapacityArbiter),
    Exclusive(ExclusiveServer),
    Replicated(ReplicatedServer),
    Divisible(DivisibleServer),
    Preemptive(PreemptiveServer),
    Partitioned(PartitionedDevice),
    Route(RouteArbiter),
    Buffer(BufferArbiter),
    Batch(BatchServer),
    Lock(LockArbiter),
}

impl Arbiter for ResourceArbiter {
    fn resource_id(&self) -> ResourceId {
        match self {
            Self::Capacity(arbiter) => arbiter.resource_id(),
            Self::Exclusive(arbiter) => arbiter.resource_id(),
            Self::Replicated(arbiter) => arbiter.resource_id(),
            Self::Divisible(arbiter) => arbiter.resource_id(),
            Self::Preemptive(arbiter) => arbiter.resource_id(),
            Self::Partitioned(arbiter) => arbiter.resource_id(),
            Self::Route(arbiter) => arbiter.resource_id(),
            Self::Buffer(arbiter) => arbiter.resource_id(),
            Self::Batch(arbiter) => arbiter.resource_id(),
            Self::Lock(arbiter) => arbiter.resource_id(),
        }
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        match self {
            Self::Capacity(arbiter) => arbiter.can_admit(demand),
            Self::Exclusive(arbiter) => match arbiter.can_admit(demand) {
                AdmissionDecision::Rejected(AdmissionRejection::LaneUnavailable {
                    resource,
                    ..
                }) => AdmissionDecision::Rejected(AdmissionRejection::OwnershipUnavailable {
                    resource,
                }),
                outcome => outcome,
            },
            Self::Replicated(arbiter) => arbiter.can_admit(demand),
            Self::Divisible(arbiter) => arbiter.can_admit(demand),
            Self::Preemptive(arbiter) => arbiter.can_admit(demand),
            Self::Partitioned(arbiter) => arbiter.can_admit(demand),
            Self::Route(arbiter) => arbiter.can_admit(demand),
            Self::Buffer(arbiter) => arbiter.can_admit(demand),
            Self::Batch(arbiter) => arbiter.can_admit(demand),
            Self::Lock(arbiter) => arbiter.can_admit(demand),
        }
    }

    fn validate_admission(&self, demand: &ResourceDemand) -> Result<(), EngineV2Error> {
        match self {
            Self::Capacity(arbiter) => arbiter.validate_admission(demand),
            Self::Exclusive(arbiter) => arbiter.validate_admission(demand),
            Self::Replicated(arbiter) => arbiter.validate_admission(demand),
            Self::Divisible(arbiter) => arbiter.validate_admission(demand),
            Self::Preemptive(arbiter) => arbiter.validate_admission(demand),
            Self::Partitioned(arbiter) => arbiter.validate_admission(demand),
            Self::Route(arbiter) => arbiter.validate_admission(demand),
            Self::Buffer(arbiter) => arbiter.validate_admission(demand),
            Self::Batch(arbiter) => arbiter.validate_admission(demand),
            Self::Lock(arbiter) => arbiter.validate_admission(demand),
        }
    }

    fn prepare_admission(
        &self,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> AdmissionDecision {
        match self {
            Self::Capacity(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Exclusive(arbiter) => match arbiter.prepare_admission(instance, demand, now) {
                AdmissionDecision::Rejected(AdmissionRejection::LaneUnavailable {
                    resource,
                    ..
                }) => AdmissionDecision::Rejected(AdmissionRejection::OwnershipUnavailable {
                    resource,
                }),
                outcome => outcome,
            },
            Self::Replicated(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Divisible(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Preemptive(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Partitioned(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Route(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Buffer(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Batch(arbiter) => arbiter.prepare_admission(instance, demand, now),
            Self::Lock(arbiter) => arbiter.prepare_admission(instance, demand, now),
        }
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        match self {
            Self::Capacity(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Exclusive(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Replicated(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Divisible(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Preemptive(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Partitioned(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Route(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Buffer(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Batch(arbiter) => arbiter.admit(id, instance, demand, now),
            Self::Lock(arbiter) => arbiter.admit(id, instance, demand, now),
        }
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        match self {
            Self::Capacity(arbiter) => arbiter.complete(allocation, now),
            Self::Exclusive(arbiter) => arbiter.complete(allocation, now),
            Self::Replicated(arbiter) => arbiter.complete(allocation, now),
            Self::Divisible(arbiter) => arbiter.complete(allocation, now),
            Self::Preemptive(arbiter) => arbiter.complete(allocation, now),
            Self::Partitioned(arbiter) => arbiter.complete(allocation, now),
            Self::Route(arbiter) => arbiter.complete(allocation, now),
            Self::Buffer(arbiter) => arbiter.complete(allocation, now),
            Self::Batch(arbiter) => arbiter.complete(allocation, now),
            Self::Lock(arbiter) => arbiter.complete(allocation, now),
        }
    }

    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        match self {
            Self::Capacity(arbiter) => arbiter.advance_to(target),
            Self::Exclusive(arbiter) => arbiter.advance_to(target),
            Self::Replicated(arbiter) => arbiter.advance_to(target),
            Self::Divisible(arbiter) => arbiter.advance_to(target),
            Self::Preemptive(arbiter) => arbiter.advance_to(target),
            Self::Partitioned(arbiter) => arbiter.advance_to(target),
            Self::Route(arbiter) => arbiter.advance_to(target),
            Self::Buffer(arbiter) => arbiter.advance_to(target),
            Self::Batch(arbiter) => arbiter.advance_to(target),
            Self::Lock(arbiter) => arbiter.advance_to(target),
        }
    }

    fn next_internal_boundary(&self, now: Tick) -> Option<Tick> {
        match self {
            Self::Capacity(arbiter) => arbiter.next_internal_boundary(now),
            Self::Exclusive(arbiter) => arbiter.next_internal_boundary(now),
            Self::Replicated(arbiter) => arbiter.next_internal_boundary(now),
            Self::Divisible(arbiter) => Arbiter::next_internal_boundary(arbiter, now),
            Self::Preemptive(arbiter) => Arbiter::next_internal_boundary(arbiter, now),
            Self::Partitioned(arbiter) => arbiter.next_internal_boundary(now),
            Self::Route(arbiter) => arbiter.next_internal_boundary(now),
            Self::Buffer(arbiter) => arbiter.next_internal_boundary(now),
            Self::Batch(arbiter) => arbiter.next_internal_boundary(now),
            Self::Lock(arbiter) => arbiter.next_internal_boundary(now),
        }
    }

    fn normalized_signature(&self) -> ResourceSignature {
        let (tag, signature) = match self {
            Self::Capacity(arbiter) => (0_u8, arbiter.normalized_signature()),
            Self::Exclusive(arbiter) => (1_u8, arbiter.normalized_signature()),
            Self::Replicated(arbiter) => (2_u8, arbiter.normalized_signature()),
            Self::Divisible(arbiter) => (3_u8, arbiter.normalized_signature()),
            Self::Preemptive(arbiter) => (4_u8, arbiter.normalized_signature()),
            Self::Partitioned(arbiter) => (5_u8, arbiter.normalized_signature()),
            Self::Route(arbiter) => (6_u8, arbiter.normalized_signature()),
            Self::Buffer(arbiter) => (7_u8, arbiter.normalized_signature()),
            Self::Batch(arbiter) => (8_u8, arbiter.normalized_signature()),
            Self::Lock(arbiter) => (9_u8, arbiter.normalized_signature()),
        };
        let mut bytes = vec![tag];
        bytes.extend_from_slice(&signature.0);
        ResourceSignature(bytes)
    }
}

impl ResourceArbiter {
    fn may_have_nonzero_used_capacity(&self) -> bool {
        match self {
            Self::Capacity(arbiter) => {
                arbiter.used != CapacityVector::ZERO || !arbiter.allocations.is_empty()
            }
            Self::Exclusive(arbiter) => arbiter.inner.lanes.iter().any(Option::is_some),
            Self::Replicated(arbiter) => arbiter.lanes.iter().any(Option::is_some),
            Self::Divisible(arbiter) => {
                !arbiter.records.is_empty() || !arbiter.allocations.is_empty()
            }
            Self::Preemptive(arbiter) => {
                arbiter.running.is_some()
                    || !arbiter.records.is_empty()
                    || !arbiter.allocations.is_empty()
            }
            Self::Partitioned(arbiter) => !arbiter.allocations.is_empty(),
            Self::Route(_) | Self::Buffer(_) | Self::Batch(_) | Self::Lock(_) => false,
        }
    }

    fn is_time_inert_placement(&self) -> bool {
        matches!(
            self,
            Self::Capacity(_)
                | Self::Exclusive(_)
                | Self::Replicated(_)
                | Self::Partitioned(_)
                | Self::Lock(_)
        )
    }

    fn clock(&self) -> Option<Tick> {
        match self {
            Self::Divisible(arbiter) => Some(arbiter.now),
            Self::Preemptive(arbiter) => Some(arbiter.now),
            Self::Route(arbiter) => Some(arbiter.now),
            Self::Buffer(arbiter) => Some(arbiter.now),
            Self::Batch(arbiter) => Some(arbiter.now),
            _ => None,
        }
    }

    fn has_active_clock(&self) -> bool {
        match self {
            Self::Divisible(arbiter) => {
                arbiter.next_boundary.is_some()
                    || !arbiter.pending_completions.is_empty()
                    || arbiter
                        .records
                        .values()
                        .any(|record| record.status == ServiceStatus::Running)
            }
            Self::Preemptive(arbiter) => {
                arbiter.next_boundary.is_some()
                    || !arbiter.pending_completions.is_empty()
                    || arbiter.running.is_some()
            }
            Self::Route(arbiter) => !arbiter.allocations.is_empty(),
            Self::Buffer(arbiter) => !arbiter.pending_drops.is_empty(),
            Self::Batch(arbiter) => arbiter.next_boundary.is_some(),
            _ => false,
        }
    }

    fn validate(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::Partitioned(partitioned) => partitioned.validate(),
            Self::Route(route) => route.validate(),
            Self::Buffer(buffer) => buffer.validate_canonical_state(),
            Self::Batch(batch) => batch.validate_canonical_state(),
            Self::Lock(lock) => lock.validate(),
            _ => Ok(()),
        }
    }

    fn validate_at(&self, now: Tick) -> Result<(), EngineV2Error> {
        self.validate()?;
        let Some(clock) = self.clock() else {
            return Ok(());
        };
        if clock > now {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} clock {} is ahead of scheduler tick {}",
                self.resource_id().0,
                clock.raw(),
                now.raw()
            )));
        }
        if self.has_active_clock() && clock != now {
            return Err(EngineV2Error::ModelValidation(format!(
                "active resource {} clock {} does not match scheduler tick {}",
                self.resource_id().0,
                clock.raw(),
                now.raw()
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ResourcePlanningClock {
    local: Tick,
    requested: Tick,
}

impl ResourcePlanningClock {
    const fn new(local: Tick, requested: Tick) -> Self {
        Self { local, requested }
    }

    const fn now(self) -> Tick {
        self.local
    }

    fn needs_catch_up(self) -> bool {
        self.local != self.requested
    }

    fn rebase_effect(self, effect: &mut ResourceEffect) -> Result<(), EngineV2Error> {
        if self.needs_catch_up() {
            effect.rebase_inactive_clock(self.local, self.requested)?;
        }
        Ok(())
    }

    fn rebase_new_allocation(self, allocation: &mut Allocation) -> Result<(), EngineV2Error> {
        if !self.needs_catch_up() {
            return Ok(());
        }
        if allocation.started_at != self.local {
            return Err(resource_operation_invariant(
                "inactive resource planner returned a nonlocal allocation start",
            ));
        }
        allocation.started_at = self.requested;
        Ok(())
    }

    fn rebase_boundary(self, boundary: &mut Option<Tick>) -> Result<(), EngineV2Error> {
        if !self.needs_catch_up() {
            return Ok(());
        }
        if let Some(current) = boundary {
            *current = self
                .requested
                .checked_add(current.checked_duration_since(self.local)?)?;
        }
        Ok(())
    }
}

impl ResourceArbiter {
    pub(super) fn allocation_count(&self) -> usize {
        match self {
            Self::Capacity(arbiter) => arbiter.allocations.len(),
            Self::Exclusive(arbiter) => arbiter.inner.lanes.iter().flatten().count(),
            Self::Replicated(arbiter) => arbiter.lanes.iter().flatten().count(),
            Self::Divisible(arbiter) => arbiter.allocations.len(),
            Self::Preemptive(arbiter) => arbiter.allocations.len(),
            Self::Partitioned(arbiter) => arbiter.allocations.len(),
            Self::Route(arbiter) => arbiter.allocations.len(),
            Self::Buffer(arbiter) => arbiter.records.len(),
            Self::Batch(arbiter) => arbiter.records.len(),
            Self::Lock(arbiter) => arbiter.owners.len(),
        }
    }

    fn allocation(&self, allocation: AllocationId) -> Option<&Allocation> {
        match self {
            Self::Capacity(arbiter) => arbiter.allocations.get(&allocation),
            Self::Exclusive(arbiter) => arbiter
                .inner
                .lanes
                .iter()
                .flatten()
                .find(|record| record.id == allocation),
            Self::Replicated(arbiter) => arbiter
                .lanes
                .iter()
                .flatten()
                .find(|record| record.id == allocation),
            Self::Divisible(arbiter) => arbiter.allocations.get(&allocation),
            Self::Preemptive(arbiter) => arbiter.allocations.get(&allocation),
            Self::Partitioned(arbiter) => arbiter
                .allocations
                .values()
                .find(|record| record.id == allocation),
            Self::Route(arbiter) => arbiter
                .allocations
                .get(&allocation)
                .map(|record| &record.allocation),
            Self::Buffer(arbiter) => arbiter
                .records
                .get(&allocation)
                .map(|record| &record.allocation),
            Self::Batch(arbiter) => arbiter
                .records
                .get(&allocation)
                .map(|record| &record.allocation),
            Self::Lock(arbiter) => {
                #[cfg(test)]
                record_allocation_lookup_scan();
                arbiter
                    .owners
                    .values()
                    .find(|record| record.id == allocation)
            }
        }
    }

    fn service_completion_status(
        &self,
        allocation: AllocationId,
    ) -> Result<Option<ServiceStatus>, EngineV2Error> {
        match self {
            Self::Divisible(arbiter) => arbiter.service_status(allocation).map(Some),
            Self::Preemptive(arbiter) => arbiter.service_status(allocation).map(Some),
            _ => Ok(None),
        }
    }

    // Staged policy integration admits a higher-priority request through atomic preemption.
    #[allow(dead_code)]
    fn preempt_and_admit(
        &mut self,
        preempted: AllocationId,
        started: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<PreemptionDelta, EngineV2Error> {
        match self {
            Self::Preemptive(arbiter) => {
                arbiter.preempt_and_admit(preempted, started, instance, demand, now)
            }
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not configured for preemption",
                other.resource_id().0
            ))),
        }
    }

    fn preemption_victim(
        &self,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Option<AllocationId>, EngineV2Error> {
        match self {
            Self::Preemptive(arbiter) => arbiter.preemption_victim(demand, now),
            _ => Ok(None),
        }
    }

    fn remaining(&self, allocation: AllocationId) -> Result<WorkAmount, EngineV2Error> {
        match self {
            Self::Divisible(arbiter) => arbiter.remaining(allocation),
            Self::Preemptive(arbiter) => arbiter.remaining(allocation),
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} does not track divisible remaining work",
                other.resource_id().0
            ))),
        }
    }

    fn remaining_exact(&self, allocation: AllocationId) -> Result<(u128, u128), EngineV2Error> {
        match self {
            Self::Divisible(arbiter) => arbiter.remaining_exact(allocation),
            Self::Preemptive(arbiter) => arbiter.remaining_exact(allocation),
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} does not track divisible remaining work",
                other.resource_id().0
            ))),
        }
    }

    fn service_identity(&self, allocation: AllocationId) -> Result<LogicalOpId, EngineV2Error> {
        match self {
            Self::Divisible(arbiter) => arbiter.service_identity(allocation),
            Self::Preemptive(arbiter) => arbiter.service_identity(allocation),
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} does not provide a service identity",
                other.resource_id().0
            ))),
        }
    }

    fn service_status(&self, allocation: AllocationId) -> Result<ServiceStatus, EngineV2Error> {
        match self {
            Self::Divisible(arbiter) => arbiter.service_status(allocation),
            Self::Preemptive(arbiter) => arbiter.service_status(allocation),
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} does not provide service status",
                other.resource_id().0
            ))),
        }
    }

    fn route_path(&self, allocation: AllocationId) -> Result<Vec<RouteLinkId>, EngineV2Error> {
        match self {
            Self::Route(arbiter) => arbiter.path(allocation),
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a route arbiter",
                other.resource_id().0
            ))),
        }
    }

    fn batch_status(&self, allocation: AllocationId) -> Result<BatchMemberStatus, EngineV2Error> {
        match self {
            Self::Batch(arbiter) => arbiter.status(allocation),
            other => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                other.resource_id().0
            ))),
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ResourceBoundaryIndex {
    by_resource: BTreeMap<ResourceId, Tick>,
    by_tick: BTreeMap<Tick, InlineOrderedSet<ResourceId, 16>>,
}

impl ResourceBoundaryIndex {
    fn get(&self, resource: ResourceId) -> Option<Tick> {
        self.by_resource.get(&resource).copied()
    }

    fn set(&mut self, resource: ResourceId, boundary: Option<Tick>) {
        let unchanged = self.get(resource) == boundary;
        #[cfg(test)]
        record_boundary_index_set(unchanged);
        if unchanged {
            #[cfg(test)]
            if legacy_unchanged_boundary_index_churn_control_enabled() {
                // The same-binary ablation below replays the superseded
                // canonical B-tree teardown/rebuild exactly.
            } else {
                return;
            }
            #[cfg(not(test))]
            return;
        }
        #[cfg(test)]
        record_boundary_index_mutation();
        if let Some(previous) = self.by_resource.remove(&resource) {
            let remove_tick = self.by_tick.get_mut(&previous).is_some_and(|resources| {
                resources.remove(&resource);
                resources.is_empty()
            });
            if remove_tick {
                self.by_tick.remove(&previous);
            }
        }
        if let Some(boundary) = boundary {
            self.by_resource.insert(resource, boundary);
            self.by_tick.entry(boundary).or_default().insert(resource);
        }
    }

    fn minimum(&self) -> Option<Tick> {
        self.by_tick.first_key_value().map(|(tick, _)| *tick)
    }

    // Staged single-resource preemption queries the next unaffected resource boundary.
    #[allow(dead_code)]
    fn minimum_excluding(&self, excluded: ResourceId) -> Option<Tick> {
        self.by_tick.iter().find_map(|(tick, resources)| {
            resources
                .iter()
                .any(|resource| *resource != excluded)
                .then_some(*tick)
        })
    }

    fn minimum_excluding_set(&self, excluded: &BTreeSet<ResourceId>) -> Option<Tick> {
        self.by_tick.iter().find_map(|(tick, resources)| {
            resources
                .iter()
                .any(|resource| !excluded.contains(resource))
                .then_some(*tick)
        })
    }

    fn minimum_with_overrides(
        &self,
        overrides: &BTreeMap<ResourceId, Option<Tick>>,
    ) -> Option<Tick> {
        let indexed = self.by_tick.iter().find_map(|(tick, resources)| {
            resources
                .iter()
                .any(|resource| !overrides.contains_key(resource))
                .then_some(*tick)
        });
        let overridden = overrides.values().copied().flatten().min();
        match (indexed, overridden) {
            (Some(indexed), Some(overridden)) => Some(indexed.min(overridden)),
            (Some(indexed), None) => Some(indexed),
            (None, overridden) => overridden,
        }
    }

    fn minimum_with_sorted_overrides(
        &self,
        overrides: &[(ResourceId, Option<Tick>)],
    ) -> Option<Tick> {
        debug_assert!(overrides.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let indexed = self.by_tick.iter().find_map(|(tick, resources)| {
            resources
                .iter()
                .any(|resource| {
                    overrides
                        .binary_search_by_key(resource, |(resource, _)| *resource)
                        .is_err()
                })
                .then_some(*tick)
        });
        let overridden = overrides.iter().filter_map(|(_, boundary)| *boundary).min();
        match (indexed, overridden) {
            (Some(indexed), Some(overridden)) => Some(indexed.min(overridden)),
            (Some(indexed), None) => Some(indexed),
            (None, overridden) => overridden,
        }
    }

    fn validate_against(
        &self,
        resources: &BTreeMap<ResourceId, SharedResourceEntry>,
    ) -> Result<(), EngineV2Error> {
        let expected = resources
            .iter()
            .filter_map(|(resource, entry)| {
                entry
                    .arbiter
                    .next_internal_boundary(Tick::ZERO)
                    .map(|boundary| (*resource, boundary))
            })
            .collect::<BTreeMap<_, _>>();
        if self.by_resource != expected {
            return Err(EngineV2Error::ModelValidation(
                "resource boundary index diverges from arbiter state".to_string(),
            ));
        }
        let expected_by_tick = expected.into_iter().fold(
            BTreeMap::<Tick, BTreeSet<ResourceId>>::new(),
            |mut by_tick, (resource, tick)| {
                by_tick.entry(tick).or_default().insert(resource);
                by_tick
            },
        );
        if self.by_tick.len() != expected_by_tick.len()
            || self.by_tick.iter().any(|(tick, resources)| {
                expected_by_tick
                    .get(tick)
                    .is_none_or(|expected| resources != expected)
            })
        {
            return Err(EngineV2Error::ModelValidation(
                "resource boundary index reverse map is noncanonical".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ActiveClockIndex {
    resources: BTreeSet<ResourceId>,
}

impl ActiveClockIndex {
    fn len(&self) -> usize {
        self.resources.len()
    }

    fn contains(&self, resource: ResourceId) -> bool {
        self.resources.contains(&resource)
    }

    fn iter(&self) -> impl Iterator<Item = ResourceId> + '_ {
        self.resources.iter().copied()
    }

    fn set(&mut self, resource: ResourceId, active: bool) {
        if active {
            self.resources.insert(resource);
        } else {
            self.resources.remove(&resource);
        }
    }

    fn validate_resource(
        &self,
        resource: ResourceId,
        arbiter: &ResourceArbiter,
    ) -> Result<(), EngineV2Error> {
        if self.contains(resource) != arbiter.has_active_clock() {
            return Err(EngineV2Error::ModelValidation(format!(
                "active-clock index diverges from resource {}",
                resource.0
            )));
        }
        Ok(())
    }

    fn validate_against(
        &self,
        resources: &BTreeMap<ResourceId, SharedResourceEntry>,
    ) -> Result<(), EngineV2Error> {
        let expected = resources
            .iter()
            .filter_map(|(resource, entry)| entry.arbiter.has_active_clock().then_some(*resource))
            .collect::<BTreeSet<_>>();
        if self.resources != expected {
            return Err(EngineV2Error::ModelValidation(
                "active-clock index diverges from canonical arbiters".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CapacityOccupancyIndex {
    resources: SmallVec<[ResourceId; 8]>,
}

impl CapacityOccupancyIndex {
    fn iter(&self) -> impl Iterator<Item = ResourceId> + '_ {
        self.resources.iter().copied()
    }

    fn set(&mut self, resource: ResourceId, candidate: bool) {
        match (self.resources.binary_search(&resource), candidate) {
            (Err(index), true) => self.resources.insert(index, resource),
            (Ok(index), false) => {
                self.resources.remove(index);
            }
            (Ok(_), true) | (Err(_), false) => {}
        }
    }

    fn validate_against(
        &self,
        resources: &BTreeMap<ResourceId, SharedResourceEntry>,
    ) -> Result<(), EngineV2Error> {
        let expected = resources
            .iter()
            .filter_map(|(resource, entry)| {
                entry
                    .arbiter
                    .may_have_nonzero_used_capacity()
                    .then_some(*resource)
            })
            .collect::<SmallVec<[ResourceId; 8]>>();
        if self.resources != expected {
            return Err(EngineV2Error::ModelValidation(
                "capacity-occupancy index diverges from canonical arbiters".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ResourceLookupIndex {
    routes_by_endpoint: BTreeMap<RouteEndpointId, BTreeSet<ResourceId>>,
    cohorts_by_device: BTreeMap<ResourceId, BTreeSet<ResourceId>>,
    clocked_resources: BTreeSet<ResourceId>,
}

impl ResourceLookupIndex {
    fn insert(&mut self, resource: ResourceId, arbiter: &ResourceArbiter) {
        if let ResourceArbiter::Route(route) = arbiter {
            for endpoint in &route.endpoints {
                self.routes_by_endpoint
                    .entry(*endpoint)
                    .or_default()
                    .insert(resource);
            }
        }
        if let ResourceArbiter::Batch(BatchServer {
            discipline: BatchDiscipline::DrainBeforeRefill { device },
            ..
        }) = arbiter
        {
            self.cohorts_by_device
                .entry(*device)
                .or_default()
                .insert(resource);
        }
        if !arbiter.is_time_inert_placement() {
            self.clocked_resources.insert(resource);
        }
    }

    fn validate_against(
        &self,
        resources: &BTreeMap<ResourceId, SharedResourceEntry>,
    ) -> Result<(), EngineV2Error> {
        let mut expected = Self::default();
        for (resource, entry) in resources {
            expected.insert(*resource, &entry.arbiter);
        }
        if self != &expected {
            return Err(EngineV2Error::ModelValidation(
                "resource lookup indexes diverge from canonical arbiters".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SharedResourceEntry(Arc<ResourceEntry>);

impl SharedResourceEntry {
    fn shares_storage_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl From<ResourceEntry> for SharedResourceEntry {
    fn from(entry: ResourceEntry) -> Self {
        Self(Arc::new(entry))
    }
}

impl Deref for SharedResourceEntry {
    type Target = ResourceEntry;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SharedResourceEntry {
    fn deref_mut(&mut self) -> &mut Self::Target {
        #[cfg(test)]
        if Arc::strong_count(&self.0) > 1 {
            record_arbiter_clone();
        }
        Arc::make_mut(&mut self.0)
    }
}

/// Collision-free, bounded authority for one internally planned admission.
///
/// Retaining each touched entry's shared storage identity forces any official
/// resource mutation through `SharedResourceEntry`'s copy-on-write boundary.
/// Validation can therefore reject a stale plan by identity without replaying
/// the rich arbiter endpoint journal. The authority must be dropped before
/// commit so it never induces a copy-on-write clone on the success path.
#[derive(Debug)]
pub(in crate::engine_v2) struct PreparedResourceAdmissionAuthority {
    advance_frontier: Tick,
    next_allocation: u64,
    entries: SmallVec<[(ResourceId, SharedResourceEntry); 4]>,
    mappings: SmallVec<[(AllocationId, Option<AllocationOwner>); 8]>,
}

/// Opaque planner-issued authority for one exact resource clock advance.
///
/// The canonical operation cannot be edited outside the resource subsystem.
/// Stable shared-entry identities plus exact active-clock and occupancy index
/// sets prove that the planner inputs remain current without rebuilding rich
/// projected `ResourceEntry` endpoints.
#[derive(Debug)]
pub(in crate::engine_v2) struct PreparedResourceAdvance {
    operation: ResourceBundleOperation,
    active_resources: Vec<ResourceId>,
    authority: PreparedResourceAdvanceAuthority,
}

#[derive(Debug)]
struct PreparedResourceAdvanceAuthority {
    advance_frontier: Tick,
    next_allocation: u64,
    allocation_count: usize,
    active_clock_resources: SmallVec<[ResourceId; 8]>,
    occupancy_resources: SmallVec<[ResourceId; 8]>,
    entries: SmallVec<[(ResourceId, SharedResourceEntry); 8]>,
}

/// Collision-free resource-generation authority for a bounded read-only
/// dependency set.
///
/// Retained entry handles force every official mutation through the catalog's
/// copy-on-write boundary. Callers can therefore validate an unchanged
/// negative planning result by identity without rebuilding semantic
/// signatures. The authority contains no allocation or scheduling outcome.
#[derive(Debug)]
pub(in crate::engine_v2) struct PreparedResourceDependencyAuthority {
    entries: SmallVec<[(ResourceId, SharedResourceEntry); 4]>,
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct ResourceCatalog {
    resources: BTreeMap<ResourceId, SharedResourceEntry>,
    allocation_owners: BTreeMap<AllocationId, AllocationOwner>,
    advance_frontier: Tick,
    next_allocation: u64,
    boundary_index: ResourceBoundaryIndex,
    active_clock_index: ActiveClockIndex,
    capacity_occupancy_index: CapacityOccupancyIndex,
    lookup_index: ResourceLookupIndex,
}

impl Clone for ResourceCatalog {
    fn clone(&self) -> Self {
        #[cfg(test)]
        record_catalog_clone(self.resources.len(), self.allocation_owners.len());
        Self {
            resources: self.resources.clone(),
            allocation_owners: self.allocation_owners.clone(),
            advance_frontier: self.advance_frontier,
            next_allocation: self.next_allocation,
            boundary_index: self.boundary_index.clone(),
            active_clock_index: self.active_clock_index.clone(),
            capacity_occupancy_index: self.capacity_occupancy_index.clone(),
            lookup_index: self.lookup_index.clone(),
        }
    }
}

fn validate_bundle_identity(
    instance: InstanceId,
    allocations: &[Allocation],
) -> Result<(), EngineV2Error> {
    let mut ids = BTreeSet::new();
    let mut resources = BTreeSet::new();
    for allocation in allocations {
        if allocation.instance != instance {
            return Err(resource_operation_invariant(
                "resource bundle contains an allocation for another instance",
            ));
        }
        if !ids.insert(allocation.id) || !resources.insert(allocation.resource) {
            return Err(resource_operation_invariant(
                "resource bundle contains duplicate allocation membership",
            ));
        }
    }
    Ok(())
}

fn validate_cancellation_identity(
    instance: InstanceId,
    allocations: &[Allocation],
) -> Result<(), EngineV2Error> {
    let mut ids = BTreeSet::new();
    for allocation in allocations {
        if allocation.instance != instance {
            return Err(resource_operation_invariant(
                "resource cancellation contains an allocation for another instance",
            ));
        }
        if !ids.insert(allocation.id) {
            return Err(resource_operation_invariant(
                "resource cancellation repeats an allocation",
            ));
        }
    }
    Ok(())
}

fn validate_planned_allocation(
    expected_id: AllocationId,
    expected_instance: InstanceId,
    expected_resource: ResourceId,
    allocation: &Allocation,
) -> Result<(), EngineV2Error> {
    if allocation.id != expected_id
        || allocation.instance != expected_instance
        || allocation.resource != expected_resource
    {
        return Err(resource_operation_invariant(
            "resource admission returned a noncanonical allocation identity",
        ));
    }
    Ok(())
}

struct OwnershipBundleShapeContext {
    device_capacity: Option<CapacityVector>,
    cohort_resource: Option<ResourceId>,
    cohort_member: Option<(BatchMemberView, BatchMemberStatus)>,
}

fn validate_ownership_bundle_shape(
    template: &OwnershipTemplate,
    owner: InstanceId,
    logical: LogicalOpId,
    owner_status: InstanceStatus,
    allocations: &[Allocation],
    context: OwnershipBundleShapeContext,
) -> Result<(), EngineV2Error> {
    let invalid = |message: &str| resource_operation_invariant(message);
    let expected_count = usize::from(matches!(template, OwnershipTemplate::DqcCohort { .. })) + 1;
    if allocations.len() != expected_count {
        return Err(invalid(
            "ownership allocation bundle has noncanonical cardinality",
        ));
    }
    let device = template.device();
    let primary = &allocations[0];
    let expected_capacity = match template {
        OwnershipTemplate::DqcExclusive { .. } => context
            .device_capacity
            .ok_or_else(|| invalid("exclusive DQC ownership is not capacity-backed"))?,
        _ => CapacityVector::new(0, 0, 0, 0, template.qubits()),
    };
    if primary.resource != device
        || primary.instance != owner
        || primary.capacity != expected_capacity
        || primary.affinity != Some(logical)
        || (primary.lane.is_some() != matches!(template, OwnershipTemplate::DqcPartition { .. }))
    {
        return Err(invalid(
            "ownership primary device allocation has a noncanonical shape",
        ));
    }
    let OwnershipTemplate::DqcCohort { cohort, .. } = template else {
        return Ok(());
    };
    let secondary = &allocations[1];
    let expected_resource = context
        .cohort_resource
        .ok_or_else(|| invalid("cohort ownership has no canonical cohort resource"))?;
    if secondary.resource != expected_resource
        || secondary.instance != owner
        || secondary.capacity != CapacityVector::ZERO
        || secondary.lane.is_some()
        || secondary.affinity.is_some()
    {
        return Err(invalid(
            "cohort ownership secondary allocation has a noncanonical shape",
        ));
    }
    let expected_view = BatchMemberView {
        allocation: secondary.id,
        instance: owner,
        compatibility: *cohort,
        enqueued_at: secondary.started_at,
        work: WorkAmount::ZERO,
    };
    let Some((member, status)) = context.cohort_member else {
        return Err(invalid(
            "cohort ownership secondary allocation has no live BatchServer member",
        ));
    };
    let status_is_valid = match owner_status {
        InstanceStatus::Running => {
            matches!(status, BatchMemberStatus::Queued | BatchMemberStatus::Ready)
        }
        InstanceStatus::Completed => status == BatchMemberStatus::Ready,
        _ => false,
    };
    if member != expected_view || !status_is_valid {
        return Err(invalid(
            "cohort ownership member identity or lifecycle state is noncanonical",
        ));
    }
    Ok(())
}

fn set_mapping(
    mappings: &mut BTreeMap<AllocationId, AllocationOwner>,
    allocation: AllocationId,
    owner: Option<AllocationOwner>,
) {
    match owner {
        Some(owner) => {
            mappings.insert(allocation, owner);
        }
        None => {
            mappings.remove(&allocation);
        }
    }
}

pub(super) fn append_allocation_signature(allocation: &Allocation, bytes: &mut Vec<u8>) {
    allocation.append_signature(bytes);
}

fn signature_len(value: usize) -> u64 {
    u64::try_from(value).expect("usize is representable in the u64 signature schema")
}

#[cfg(test)]
#[path = "../tests/resource/arbiter.rs"]
mod tests;
