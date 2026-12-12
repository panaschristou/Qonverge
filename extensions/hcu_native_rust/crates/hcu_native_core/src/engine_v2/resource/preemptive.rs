//! Preemptive single-server resource model.
//!
//! Planning is side-effect free. Every accepted operation produces
//! a checked [`PreemptiveTransition`] whose forward and reverse endpoints cover service records,
//! paused work, completion authority, and the resource clock.

use std::collections::{BTreeMap, BTreeSet};

use crate::engine_v2::foundation::{
    AdmissionRejection, AllocationId, EngineV2Error, InstanceId, LogicalOpId, ResourceId, Tick,
};

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, ResourceDelta,
    ResourceSignature,
};
use super::demand::{CapacityVector, ResourceDemand, ServiceDemand, WorkAmount};
use super::divisible::{
    append_identity, append_optional_tick, append_rate, ExactWork, ServiceRequest, ServiceStatus,
    WorkRate,
};

mod cancellation;
mod planning;
mod service;
mod transition;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PreemptionDelta {
    pub preempted: Vec<AllocationId>,
    pub started: Vec<Allocation>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ResumeDelta {
    pub resumed: AllocationId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveRecord {
    pub(super) allocation: AllocationId,
    pub(super) request: ServiceRequest,
    pub(super) remaining: ExactWork,
    pub(super) status: ServiceStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveAllocationEdit {
    pub(super) allocation: AllocationId,
    pub(super) before: Option<Allocation>,
    pub(super) after: Option<Allocation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PreemptivePendingCompletionEdit {
    pub(super) allocation: AllocationId,
    pub(super) before: bool,
    pub(super) after: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveRecordEdit {
    pub(super) instance: InstanceId,
    pub(super) before: Option<PreemptiveRecord>,
    pub(super) after: Option<PreemptiveRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveTransition {
    pub(super) resource: ResourceId,
    pub(super) rate_before: WorkRate,
    pub(super) rate_after: WorkRate,
    pub(super) now_before: Tick,
    pub(super) now_after: Tick,
    pub(super) allocations: Vec<PreemptiveAllocationEdit>,
    pub(super) pending_completions: Vec<PreemptivePendingCompletionEdit>,
    pub(super) records: Vec<PreemptiveRecordEdit>,
    pub(super) running_before: Option<InstanceId>,
    pub(super) running_after: Option<InstanceId>,
    pub(super) next_boundary_before: Option<Tick>,
    pub(super) next_boundary_after: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveAdmissionPlan {
    pub(super) allocation: Allocation,
    pub(super) transition: PreemptiveTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveCompletionPlan {
    pub(super) released: Allocation,
    pub(super) next_boundary: Option<Tick>,
    pub(super) transition: PreemptiveTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveAdvancePlan {
    pub(super) completed: Vec<AllocationId>,
    pub(super) next_boundary: Option<Tick>,
    pub(super) transition: PreemptiveTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptivePreemptionPlan {
    pub(super) preempted: AllocationId,
    pub(super) started: Allocation,
    pub(super) transition: PreemptiveTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PreemptiveResumePlan {
    pub(super) resumed: AllocationId,
    pub(super) next_boundary: Option<Tick>,
    pub(super) transition: PreemptiveTransition,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PreemptivePlanningFootprint {
    pub(crate) server_clones: usize,
    pub(crate) allocation_lookups: usize,
    pub(crate) record_lookups: usize,
    pub(crate) pending_completion_visits: usize,
}

#[cfg(test)]
thread_local! {
    static PREEMPTIVE_PLANNING_FOOTPRINT: std::cell::Cell<PreemptivePlanningFootprint> =
        const { std::cell::Cell::new(PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 0,
            record_lookups: 0,
            pending_completion_visits: 0,
        }) };
}

#[cfg(test)]
pub(crate) fn reset_preemptive_planning_footprint() {
    PREEMPTIVE_PLANNING_FOOTPRINT.set(PreemptivePlanningFootprint::default());
}

#[cfg(test)]
pub(crate) fn preemptive_planning_footprint() -> PreemptivePlanningFootprint {
    PREEMPTIVE_PLANNING_FOOTPRINT.get()
}

fn record_server_clone() {
    #[cfg(test)]
    PREEMPTIVE_PLANNING_FOOTPRINT.with(|counter| {
        let mut footprint = counter.get();
        footprint.server_clones += 1;
        counter.set(footprint);
    });
}

fn record_allocation_lookup() {
    #[cfg(test)]
    PREEMPTIVE_PLANNING_FOOTPRINT.with(|counter| {
        let mut footprint = counter.get();
        footprint.allocation_lookups += 1;
        counter.set(footprint);
    });
}

fn record_record_lookup() {
    #[cfg(test)]
    PREEMPTIVE_PLANNING_FOOTPRINT.with(|counter| {
        let mut footprint = counter.get();
        footprint.record_lookups += 1;
        counter.set(footprint);
    });
}

fn record_pending_completion_visit() {
    #[cfg(test)]
    PREEMPTIVE_PLANNING_FOOTPRINT.with(|counter| {
        let mut footprint = counter.get();
        footprint.pending_completion_visits += 1;
        counter.set(footprint);
    });
}

#[derive(Debug, Eq, PartialEq)]
pub struct PreemptiveServer {
    pub(super) resource: ResourceId,
    pub(super) rate: WorkRate,
    pub(super) now: Tick,
    pub(super) allocations: BTreeMap<AllocationId, Allocation>,
    pub(super) pending_completions: BTreeSet<AllocationId>,
    pub(super) records: BTreeMap<InstanceId, PreemptiveRecord>,
    pub(super) running: Option<InstanceId>,
    pub(super) next_boundary: Option<Tick>,
}

impl Clone for PreemptiveServer {
    fn clone(&self) -> Self {
        record_server_clone();
        Self {
            resource: self.resource,
            rate: self.rate,
            now: self.now,
            allocations: self.allocations.clone(),
            pending_completions: self.pending_completions.clone(),
            records: self.records.clone(),
            running: self.running,
            next_boundary: self.next_boundary,
        }
    }
}

impl PreemptiveServer {
    pub fn new(resource: ResourceId, rate: WorkRate) -> Self {
        Self {
            resource,
            rate,
            now: Tick::ZERO,
            allocations: BTreeMap::new(),
            pending_completions: BTreeSet::new(),
            records: BTreeMap::new(),
            running: None,
            next_boundary: None,
        }
    }

    pub(super) fn remaining(&self, allocation: AllocationId) -> Result<WorkAmount, EngineV2Error> {
        self.record_for_allocation(allocation)?
            .remaining
            .ceil_amount()
    }

    pub(super) fn remaining_exact(
        &self,
        allocation: AllocationId,
    ) -> Result<(u128, u128), EngineV2Error> {
        Ok(self.record_for_allocation(allocation)?.remaining.pair())
    }

    pub(super) fn service_status(
        &self,
        allocation: AllocationId,
    ) -> Result<ServiceStatus, EngineV2Error> {
        Ok(self.record_for_allocation(allocation)?.status)
    }

    #[cfg(test)]
    pub(super) fn running(&self) -> Option<AllocationId> {
        let instance = self.running?;
        let allocation = self.records.get(&instance)?.allocation;
        self.allocations
            .contains_key(&allocation)
            .then_some(allocation)
    }

    pub(super) fn preemption_victim(
        &self,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Option<AllocationId>, EngineV2Error> {
        if demand.resource != self.resource {
            return Err(EngineV2Error::ModelValidation(format!(
                "preemption demand targets resource {} instead of {}",
                demand.resource.0, self.resource.0
            )));
        }
        if self.now != now {
            return Err(EngineV2Error::ModelValidation(format!(
                "preemptive resource {} is at tick {}, not {}",
                self.resource.0,
                self.now.raw(),
                now.raw()
            )));
        }
        let Some(incoming) = demand.service.as_ref() else {
            return Ok(None);
        };
        let Some(instance) = self.running else {
            return Ok(None);
        };
        let record = self.record(instance)?;
        if record.status != ServiceStatus::Running || incoming.priority <= record.request.priority {
            return Ok(None);
        }
        let allocation = self.allocations.get(&record.allocation).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "preemptive-victim",
                message: format!(
                    "running instance {} has no allocation {}",
                    instance.0, record.allocation.0
                ),
            }
        })?;
        if allocation.instance != instance || allocation.resource != self.resource {
            return Err(EngineV2Error::KernelInvariant {
                phase: "preemptive-victim",
                message: "running allocation identity diverges from the service record".to_string(),
            });
        }
        Ok(Some(allocation.id))
    }

    pub(super) fn service_identity(
        &self,
        allocation: AllocationId,
    ) -> Result<LogicalOpId, EngineV2Error> {
        Ok(self
            .record_for_allocation(allocation)?
            .request
            .identity
            .clone())
    }

    pub(super) fn used(&self) -> Result<CapacityVector, EngineV2Error> {
        match self.running {
            Some(instance) => Ok(self.record(instance)?.request.capacity),
            None => Ok(CapacityVector::ZERO),
        }
    }

    pub fn next_internal_boundary(&self) -> Option<Tick> {
        self.next_boundary
    }

    pub fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        append_rate(self.rate, &mut bytes);
        bytes.extend_from_slice(&self.now.raw().to_le_bytes());
        append_optional_tick(self.next_boundary, &mut bytes);
        match self.running {
            Some(instance) => {
                bytes.push(1);
                bytes.extend_from_slice(&instance.0.to_le_bytes());
            }
            None => bytes.push(0),
        }
        bytes.extend_from_slice(&(self.allocations.len() as u64).to_le_bytes());
        for allocation in self.allocations.values() {
            append_allocation_signature(allocation, &mut bytes);
        }
        bytes.extend_from_slice(&(self.pending_completions.len() as u64).to_le_bytes());
        for allocation in &self.pending_completions {
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
        }
        bytes.extend_from_slice(&(self.records.len() as u64).to_le_bytes());
        for record in self.records.values() {
            append_preemptive_record(record, &mut bytes);
        }
        ResourceSignature(bytes)
    }

    fn boundary_for(
        now: Tick,
        rate: WorkRate,
        running: Option<&PreemptiveRecord>,
        has_pending_completion: bool,
    ) -> Result<Option<Tick>, EngineV2Error> {
        let running_boundary = match running {
            Some(record) => {
                if record.status != ServiceStatus::Running || record.remaining.is_zero() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "preemptive-plan",
                        message: format!(
                            "running instance {} has no runnable remaining work",
                            record.request.instance.0
                        ),
                    });
                }
                let duration = record.remaining.ticks_to_complete(rate)?;
                Some(now.checked_add(duration)?)
            }
            None => None,
        };
        Ok(if has_pending_completion {
            Some(now)
        } else {
            running_boundary
        })
    }

    fn validated_service<'a>(
        &self,
        demand: &'a ResourceDemand,
        replacement: bool,
    ) -> Result<&'a ServiceDemand, EngineV2Error> {
        if demand.resource != self.resource {
            let subject = if replacement {
                "replacement demand"
            } else {
                "demand"
            };
            return Err(EngineV2Error::ModelValidation(format!(
                "{} targets resource {} but server owns {}",
                subject, demand.resource.0, self.resource.0
            )));
        }
        if demand.has_specialized_metadata() {
            let subject = if replacement {
                "preemptive replacement"
            } else {
                "preemptive demand"
            };
            return Err(EngineV2Error::ModelValidation(format!(
                "{} contains metadata for another arbiter",
                subject
            )));
        }
        if demand.preferred_lane.is_some() {
            return Err(EngineV2Error::ModelValidation(format!(
                "preemptive resource {} does not accept lane placement",
                self.resource.0
            )));
        }
        let service = demand.service.as_ref().ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "preemptive resource {} requires service metadata",
                self.resource.0
            ))
        })?;
        if service.weight == 0 {
            return Err(EngineV2Error::InvalidRate(
                "service weight must be positive".to_string(),
            ));
        }
        Ok(service)
    }

    fn planning_allocation(&self, allocation: AllocationId) -> Option<&Allocation> {
        record_allocation_lookup();
        self.allocations.get(&allocation)
    }

    fn planning_record(&self, instance: InstanceId) -> Option<&PreemptiveRecord> {
        record_record_lookup();
        self.records.get(&instance)
    }

    fn record(&self, instance: InstanceId) -> Result<&PreemptiveRecord, EngineV2Error> {
        self.records
            .get(&instance)
            .ok_or(EngineV2Error::UnknownInstance(instance.0))
    }

    fn record_for_allocation(
        &self,
        allocation: AllocationId,
    ) -> Result<&PreemptiveRecord, EngineV2Error> {
        let allocation_record =
            self.allocations
                .get(&allocation)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "resource-service",
                    message: format!(
                        "allocation {} is not active on resource {}",
                        allocation.0, self.resource.0
                    ),
                })?;
        let record = self.record(allocation_record.instance)?;
        if record.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-service",
                message: format!(
                    "instance {} diverges from allocation {}",
                    allocation_record.instance.0, allocation.0
                ),
            });
        }
        Ok(record)
    }

    fn require_current_tick(&self, requested: Tick) -> Result<(), EngineV2Error> {
        if requested == self.now {
            Ok(())
        } else {
            Err(EngineV2Error::ModelValidation(format!(
                "resource {} is at tick {} but operation requested tick {}; advance the global boundary first",
                self.resource.0,
                self.now.raw(),
                requested.raw()
            )))
        }
    }
}

impl Arbiter for PreemptiveServer {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        if let Err(error) = self.validated_service(demand, false) {
            return AdmissionDecision::Fault(error);
        }
        if self.running.is_none() {
            AdmissionDecision::Prepared(())
        } else {
            AdmissionDecision::Rejected(AdmissionRejection::OwnershipUnavailable {
                resource: self.resource,
            })
        }
    }

    fn prepare_admission(
        &self,
        _instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> AdmissionDecision {
        let outcome = self.can_admit(demand);
        if matches!(&outcome, AdmissionDecision::Fault(_)) {
            return outcome;
        }
        if now != self.now {
            return AdmissionDecision::Rejected(AdmissionRejection::TimingUnavailable {
                resource: self.resource,
                current: self.now,
                requested: now,
            });
        }
        outcome
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        let plan = self.plan_admission(id, instance, demand, now)?;
        plan.transition.apply(self)?;
        Ok(plan.allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        let plan = self.plan_completion(allocation, now)?;
        plan.transition.apply(self)?;
        Ok(ResourceDelta {
            released: vec![plan.released],
            next_boundary: plan.next_boundary,
            ..ResourceDelta::default()
        })
    }

    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        let plan = self.plan_advance_to(target)?;
        plan.transition.apply(self)?;
        Ok(ResourceDelta {
            completed: plan.completed,
            next_boundary: plan.next_boundary,
            ..ResourceDelta::default()
        })
    }

    fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        self.next_boundary
    }

    fn normalized_signature(&self) -> ResourceSignature {
        PreemptiveServer::normalized_signature(self)
    }
}

fn append_preemptive_record(record: &PreemptiveRecord, bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&record.allocation.0.to_le_bytes());
    bytes.extend_from_slice(&record.request.instance.0.to_le_bytes());
    append_identity(&record.request.identity, bytes);
    bytes.extend_from_slice(&record.request.work.0.to_le_bytes());
    record.request.capacity.append_signature(bytes);
    bytes.extend_from_slice(&record.request.priority.to_le_bytes());
    bytes.extend_from_slice(&record.request.weight.to_le_bytes());
    let (numerator, denominator) = record.remaining.pair();
    bytes.extend_from_slice(&numerator.to_le_bytes());
    bytes.extend_from_slice(&denominator.to_le_bytes());
    bytes.push(match record.status {
        ServiceStatus::Running => 0,
        ServiceStatus::Paused => 1,
        ServiceStatus::Completed => 2,
    });
}

#[cfg(test)]
#[path = "../tests/resource/preemptive.rs"]
mod tests;
