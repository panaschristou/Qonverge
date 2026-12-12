use std::collections::{BTreeMap, BTreeSet};

use crate::engine_v2::foundation::{
    AdmissionRejection, AllocationId, EngineV2Error, InstanceId, LockId, ResourceId, Tick,
};

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, ResourceDelta,
    ResourceSignature,
};
use super::demand::{CapacityVector, ResourceDemand};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LockArbiter {
    pub(super) resource: ResourceId,
    pub(super) owners: BTreeMap<LockId, Allocation>,
}

impl LockArbiter {
    pub const fn new(resource: ResourceId) -> Self {
        Self {
            resource,
            owners: BTreeMap::new(),
        }
    }

    pub fn owner(&self, lock: LockId) -> Option<AllocationId> {
        self.owners.get(&lock).map(|allocation| allocation.id)
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        let mut allocations = BTreeSet::new();
        for (lock, allocation) in &self.owners {
            if allocation.resource != self.resource
                || allocation.capacity != CapacityVector::ZERO
                || allocation.lane.is_some()
                || allocation.lock != Some(*lock)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "lock {} has a noncanonical allocation record",
                    lock.0
                )));
            }
            if !allocations.insert(allocation.id) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "allocation {} owns multiple locks",
                    allocation.id.0
                )));
            }
        }
        Ok(())
    }

    fn demand_lock(&self, demand: &ResourceDemand) -> Result<LockId, String> {
        if demand.resource != self.resource {
            return Err(format!(
                "demand targets resource {} but lock arbiter owns {}",
                demand.resource.0, self.resource.0
            ));
        }
        if demand.capacity != CapacityVector::ZERO
            || demand.preferred_lane.is_some()
            || demand.service.is_some()
            || demand.token.is_some()
            || demand.route.is_some()
            || demand.batch.is_some()
        {
            return Err("lock demand contains incompatible resource metadata".to_string());
        }
        demand
            .lock
            .ok_or_else(|| "lock demand is missing a lock id".to_string())
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<(LockId, Allocation), EngineV2Error> {
        if self.owners.values().any(|allocation| allocation.id == id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let lock = self
            .demand_lock(demand)
            .map_err(EngineV2Error::ModelValidation)?;
        Ok((
            lock,
            Allocation {
                id,
                resource: self.resource,
                instance,
                capacity: CapacityVector::ZERO,
                lane: None,
                lock: Some(lock),
                affinity: demand.affinity.clone(),
                started_at: now,
            },
        ))
    }
}

impl Arbiter for LockArbiter {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        let lock = match self.demand_lock(demand) {
            Ok(lock) => lock,
            Err(reason) => {
                return AdmissionDecision::Fault(EngineV2Error::ModelValidation(reason));
            }
        };
        if self.owners.contains_key(&lock) {
            AdmissionDecision::Rejected(AdmissionRejection::LockUnavailable {
                resource: self.resource,
                lock,
            })
        } else {
            AdmissionDecision::Prepared(())
        }
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        let (lock, allocation) = self.plan_admission(id, instance, demand, now)?;
        self.owners.insert(lock, allocation.clone());
        Ok(allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        _now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        let lock = self
            .owners
            .iter()
            .find_map(|(lock, owner)| (owner.id == allocation).then_some(*lock))
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} does not own a lock", allocation.0),
            })?;
        let released = self
            .owners
            .remove(&lock)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("lock {} unexpectedly became free", lock.0),
            })?;
        Ok(ResourceDelta {
            released: vec![released],
            ..ResourceDelta::default()
        })
    }

    fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        None
    }

    fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        bytes.extend_from_slice(&(self.owners.len() as u64).to_le_bytes());
        for (lock, allocation) in &self.owners {
            bytes.extend_from_slice(&lock.0.to_le_bytes());
            append_allocation_signature(allocation, &mut bytes);
        }
        ResourceSignature(bytes)
    }
}

#[cfg(test)]
#[path = "../tests/resource/lock.rs"]
mod tests;
