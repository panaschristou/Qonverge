//! Divisible-capacity service authority.
//!
//! Admission, completion, cancellation, and advancement first produce sparse
//! endpoint edits. Transition application verifies the complete expected endpoint before mutating
//! allocations, records, pending completions, or time, preserving exact replay and rollback.

use super::{
    append_allocation_signature, ActiveWork, AdmissionDecision, AdmissionRejection, Allocation,
    AllocationId, Arbiter, BTreeMap, BTreeSet, CapacityVector, DurationTick, EngineV2Error,
    ExactWork, InstanceId, LogicalOpId, ResourceDelta, ResourceDemand, ResourceId,
    ResourceSignature, ServiceModel, ServiceRequest, ServiceStatus, Tick, WorkAmount, WorkRate,
};

mod planning;
mod transition;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct ServiceRecord {
    pub(in crate::engine_v2::resource) allocation: AllocationId,
    pub(in crate::engine_v2::resource) request: ServiceRequest,
    pub(in crate::engine_v2::resource) remaining: ExactWork,
    pub(in crate::engine_v2::resource) rate: WorkRate,
    pub(in crate::engine_v2::resource) status: ServiceStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisibleAllocationEdit {
    pub(in crate::engine_v2::resource) allocation: AllocationId,
    pub(in crate::engine_v2::resource) before: Option<Allocation>,
    pub(in crate::engine_v2::resource) after: Option<Allocation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisibleRecordEdit {
    pub(in crate::engine_v2::resource) instance: InstanceId,
    pub(in crate::engine_v2::resource) before: Option<ServiceRecord>,
    pub(in crate::engine_v2::resource) after: Option<ServiceRecord>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisiblePendingCompletionEdit {
    pub(in crate::engine_v2::resource) allocation: AllocationId,
    pub(in crate::engine_v2::resource) before: bool,
    pub(in crate::engine_v2::resource) after: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisibleTransition {
    pub(in crate::engine_v2::resource) resource: ResourceId,
    pub(in crate::engine_v2::resource) now_before: Tick,
    pub(in crate::engine_v2::resource) now_after: Tick,
    pub(in crate::engine_v2::resource) allocations: Vec<DivisibleAllocationEdit>,
    pub(in crate::engine_v2::resource) pending_completions: Vec<DivisiblePendingCompletionEdit>,
    pub(in crate::engine_v2::resource) records: Vec<DivisibleRecordEdit>,
    pub(in crate::engine_v2::resource) next_boundary_before: Option<Tick>,
    pub(in crate::engine_v2::resource) next_boundary_after: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisibleAdmissionPlan {
    pub(in crate::engine_v2::resource) allocation: Allocation,
    pub(in crate::engine_v2::resource) transition: DivisibleTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisibleCompletionPlan {
    pub(in crate::engine_v2::resource) released: Allocation,
    pub(in crate::engine_v2::resource) next_boundary: Option<Tick>,
    pub(in crate::engine_v2::resource) transition: DivisibleTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct DivisibleAdvancePlan {
    pub(in crate::engine_v2::resource) completed: Vec<AllocationId>,
    pub(in crate::engine_v2::resource) next_boundary: Option<Tick>,
    pub(in crate::engine_v2::resource) transition: DivisibleTransition,
}

#[cfg(test)]
thread_local! {
    static DIVISIBLE_SERVER_CLONES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static DIVISIBLE_ACTIVE_SET_PROJECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn reset_divisible_server_clones() {
    DIVISIBLE_SERVER_CLONES.set(0);
}

#[cfg(test)]
pub(super) fn divisible_server_clones() -> usize {
    DIVISIBLE_SERVER_CLONES.get()
}

#[cfg(test)]
pub(super) fn reset_divisible_active_set_projections() {
    DIVISIBLE_ACTIVE_SET_PROJECTIONS.set(0);
}

#[cfg(test)]
pub(super) fn divisible_active_set_projections() -> usize {
    DIVISIBLE_ACTIVE_SET_PROJECTIONS.get()
}

#[derive(Debug, Eq, PartialEq)]
pub struct DivisibleServer {
    pub(in crate::engine_v2::resource) resource: ResourceId,
    pub(in crate::engine_v2::resource) capacity: CapacityVector,
    pub(in crate::engine_v2::resource) model: ServiceModel,
    pub(in crate::engine_v2::resource) now: Tick,
    pub(in crate::engine_v2::resource) allocations: BTreeMap<AllocationId, Allocation>,
    pub(in crate::engine_v2::resource) pending_completions: BTreeSet<AllocationId>,
    pub(in crate::engine_v2::resource) records: BTreeMap<InstanceId, ServiceRecord>,
    pub(in crate::engine_v2::resource) next_boundary: Option<Tick>,
}

impl Clone for DivisibleServer {
    fn clone(&self) -> Self {
        #[cfg(test)]
        DIVISIBLE_SERVER_CLONES.set(DIVISIBLE_SERVER_CLONES.get() + 1);
        Self {
            resource: self.resource,
            capacity: self.capacity,
            model: self.model.clone(),
            now: self.now,
            allocations: self.allocations.clone(),
            pending_completions: self.pending_completions.clone(),
            records: self.records.clone(),
            next_boundary: self.next_boundary,
        }
    }
}

impl DivisibleServer {
    pub fn new(resource: ResourceId, capacity: CapacityVector, model: ServiceModel) -> Self {
        Self {
            resource,
            capacity,
            model,
            now: Tick::ZERO,
            allocations: BTreeMap::new(),
            pending_completions: BTreeSet::new(),
            records: BTreeMap::new(),
            next_boundary: None,
        }
    }

    pub(in crate::engine_v2::resource) fn remaining(
        &self,
        allocation: AllocationId,
    ) -> Result<WorkAmount, EngineV2Error> {
        self.record_for_allocation(allocation)?
            .remaining
            .ceil_amount()
    }

    pub(in crate::engine_v2::resource) fn remaining_exact(
        &self,
        allocation: AllocationId,
    ) -> Result<(u128, u128), EngineV2Error> {
        Ok(self.record_for_allocation(allocation)?.remaining.pair())
    }

    pub(in crate::engine_v2::resource) fn service_status(
        &self,
        allocation: AllocationId,
    ) -> Result<ServiceStatus, EngineV2Error> {
        Ok(self.record_for_allocation(allocation)?.status)
    }

    pub(in crate::engine_v2::resource) fn service_identity(
        &self,
        allocation: AllocationId,
    ) -> Result<LogicalOpId, EngineV2Error> {
        Ok(self
            .record_for_allocation(allocation)?
            .request
            .identity
            .clone())
    }

    pub fn next_internal_boundary(&self) -> Option<Tick> {
        self.next_boundary
    }

    pub(in crate::engine_v2::resource) fn used(&self) -> Result<CapacityVector, EngineV2Error> {
        self.used_capacity()
    }

    pub fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        self.capacity.append_signature(&mut bytes);
        bytes.extend_from_slice(&self.now.raw().to_le_bytes());
        let model = self.model.signature();
        bytes.extend_from_slice(&(model.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&model);
        append_optional_tick(self.next_boundary, &mut bytes);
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
            append_service_record(record, &mut bytes);
        }
        ResourceSignature(bytes)
    }

    fn running_records(&self) -> BTreeMap<InstanceId, ServiceRecord> {
        #[cfg(test)]
        DIVISIBLE_ACTIVE_SET_PROJECTIONS.set(DIVISIBLE_ACTIVE_SET_PROJECTIONS.get() + 1);
        self.records
            .iter()
            .filter_map(|(instance, record)| {
                (record.status == ServiceStatus::Running).then_some((*instance, record.clone()))
            })
            .collect()
    }

    fn project_rates(
        &self,
        now: Tick,
        running: &BTreeMap<InstanceId, ServiceRecord>,
    ) -> Result<(BTreeMap<InstanceId, WorkRate>, Option<Tick>), EngineV2Error> {
        if running.is_empty() {
            return Ok((BTreeMap::new(), None));
        }
        let active = running
            .iter()
            .map(|(instance, record)| {
                Ok(ActiveWork {
                    instance: *instance,
                    identity: record.request.identity.clone(),
                    remaining: record.remaining.ceil_amount()?,
                    remaining_numerator: record.remaining.numerator,
                    remaining_denominator: record.remaining.denominator,
                    capacity: record.request.capacity,
                    priority: record.request.priority,
                    weight: record.request.weight,
                })
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        let calculated = self.model.rates(self.capacity, &active)?;
        if calculated.len() != running.len() {
            return Err(EngineV2Error::InvalidRate(format!(
                "rate function returned {} rates for {} active operations",
                calculated.len(),
                running.len()
            )));
        }

        let mut rates = BTreeMap::new();
        let mut next_boundary: Option<Tick> = None;
        for ((instance, record), rate) in running.iter().zip(calculated) {
            let rate = rate.normalized()?;
            if rate.is_zero() {
                return Err(EngineV2Error::InvalidRate(format!(
                    "instance {} received zero service rate",
                    instance.0
                )));
            }
            let duration = record.remaining.ticks_to_complete(rate)?;
            let boundary = now.checked_add(duration)?;
            next_boundary = Some(match next_boundary {
                Some(current) => current.min(boundary),
                None => boundary,
            });
            rates.insert(*instance, rate);
        }
        Ok((rates, next_boundary))
    }

    fn used_capacity(&self) -> Result<CapacityVector, EngineV2Error> {
        self.records
            .values()
            .filter(|record| record.status == ServiceStatus::Running)
            .try_fold(CapacityVector::ZERO, |used, record| {
                used.checked_add(record.request.capacity)
            })
    }

    fn record(&self, instance: InstanceId) -> Result<&ServiceRecord, EngineV2Error> {
        self.records
            .get(&instance)
            .ok_or(EngineV2Error::UnknownInstance(instance.0))
    }

    fn record_for_allocation(
        &self,
        allocation: AllocationId,
    ) -> Result<&ServiceRecord, EngineV2Error> {
        let instance = self
            .allocations
            .get(&allocation)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-service",
                message: format!(
                    "allocation {} is not active on resource {}",
                    allocation.0, self.resource.0
                ),
            })?
            .instance;
        let record = self.record(instance)?;
        if record.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-service",
                message: format!(
                    "allocation {} diverges from service record {}",
                    allocation.0, record.allocation.0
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

impl Arbiter for DivisibleServer {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        if demand.resource != self.resource {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                "demand targets resource {} but server owns {}",
                demand.resource.0, self.resource.0
            )));
        }
        if demand.has_specialized_metadata() {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(
                "divisible demand contains metadata for another arbiter".to_string(),
            ));
        }
        if demand.preferred_lane.is_some() {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                "divisible resource {} does not accept lane placement",
                self.resource.0
            )));
        }
        let Some(service) = demand.service.as_ref() else {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                "divisible resource {} requires service metadata",
                self.resource.0
            )));
        };
        if service.weight == 0 {
            return AdmissionDecision::Fault(EngineV2Error::InvalidRate(
                "service weight must be positive".to_string(),
            ));
        }
        let used = match self.used_capacity() {
            Ok(used) => used,
            Err(error) => return AdmissionDecision::Fault(error),
        };
        if self.capacity.can_fit(used, demand.capacity) {
            AdmissionDecision::Prepared(())
        } else {
            AdmissionDecision::Rejected(AdmissionRejection::CapacityUnavailable {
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
        DivisibleServer::normalized_signature(self)
    }
}

fn append_service_record(record: &ServiceRecord, bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&record.allocation.0.to_le_bytes());
    bytes.extend_from_slice(&record.request.instance.0.to_le_bytes());
    append_identity(&record.request.identity, bytes);
    bytes.extend_from_slice(&record.request.work.0.to_le_bytes());
    record.request.capacity.append_signature(bytes);
    bytes.extend_from_slice(&record.request.priority.to_le_bytes());
    bytes.extend_from_slice(&record.request.weight.to_le_bytes());
    bytes.extend_from_slice(&record.remaining.numerator.to_le_bytes());
    bytes.extend_from_slice(&record.remaining.denominator.to_le_bytes());
    append_rate(record.rate, bytes);
    bytes.push(match record.status {
        ServiceStatus::Running => 0,
        ServiceStatus::Paused => 1,
        ServiceStatus::Completed => 2,
    });
}

pub(crate) fn append_identity(identity: &LogicalOpId, bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&identity.job.0.to_le_bytes());
    bytes.extend_from_slice(&identity.template.0.to_le_bytes());
    identity.scope.append_signature(bytes);
    bytes.extend_from_slice(&identity.iteration.to_le_bytes());
    bytes.extend_from_slice(&identity.branch.to_le_bytes());
    bytes.extend_from_slice(&identity.attempt.to_le_bytes());
    bytes.extend_from_slice(&identity.instance.to_le_bytes());
}

pub(crate) fn append_rate(rate: WorkRate, bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&rate.numerator.to_le_bytes());
    bytes.extend_from_slice(&rate.denominator.to_le_bytes());
}

pub(crate) fn append_optional_tick(tick: Option<Tick>, bytes: &mut Vec<u8>) {
    match tick {
        Some(tick) => {
            bytes.push(1);
            bytes.extend_from_slice(&tick.raw().to_le_bytes());
        }
        None => bytes.push(0),
    }
}
