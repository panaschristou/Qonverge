use std::collections::BTreeMap;

use crate::engine_v2::foundation::{
    AdmissionRejection, AllocationId, EngineV2Error, InstanceId, LaneId, LogicalOpId, ResourceId,
    Tick,
};

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, ResourceDelta,
    ResourceSignature,
};
use super::demand::{CapacityVector, ResourceDemand};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicatedServer {
    pub(super) resource: ResourceId,
    pub(super) per_lane_capacity: CapacityVector,
    pub(super) lanes: Vec<Option<Allocation>>,
    pub(super) affinity: BTreeMap<LogicalOpId, LaneId>,
}

impl ReplicatedServer {
    pub fn new(resource: ResourceId, lane_count: u16) -> Result<Self, EngineV2Error> {
        Self::with_lane_capacity(
            resource,
            lane_count,
            CapacityVector::new(1, u32::MAX, u64::MAX, u64::MAX, u32::MAX),
        )
    }

    pub fn with_lane_capacity(
        resource: ResourceId,
        lane_count: u16,
        per_lane_capacity: CapacityVector,
    ) -> Result<Self, EngineV2Error> {
        if lane_count == 0 {
            return Err(EngineV2Error::ModelValidation(format!(
                "replicated resource {} must have at least one lane",
                resource.0
            )));
        }
        Ok(Self {
            resource,
            per_lane_capacity,
            lanes: vec![None; usize::from(lane_count)],
            affinity: BTreeMap::new(),
        })
    }

    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    pub fn used(&self) -> Result<CapacityVector, EngineV2Error> {
        self.lanes
            .iter()
            .filter_map(Option::as_ref)
            .try_fold(CapacityVector::ZERO, |used, allocation| {
                used.checked_add(allocation.capacity)
            })
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        if self
            .lanes
            .iter()
            .flatten()
            .any(|allocation| allocation.id == id)
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let lane = self.select_lane(demand).ok_or({
            EngineV2Error::AdmissionRejected(AdmissionRejection::LaneUnavailable {
                resource: self.resource,
                preferred: demand.preferred_lane,
            })
        })?;
        Ok(Allocation {
            id,
            resource: self.resource,
            instance,
            capacity: demand.capacity,
            lane: Some(lane),
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        })
    }

    fn select_lane(&self, demand: &ResourceDemand) -> Option<LaneId> {
        demand
            .preferred_lane
            .filter(|lane| self.is_free(*lane))
            .or_else(|| {
                demand
                    .affinity
                    .as_ref()
                    .and_then(|key| self.affinity.get(key).copied())
                    .filter(|lane| self.is_free(*lane))
            })
            .or_else(|| {
                self.lanes
                    .iter()
                    .position(Option::is_none)
                    .and_then(|index| u16::try_from(index).ok())
                    .map(LaneId)
            })
    }

    fn is_free(&self, lane: LaneId) -> bool {
        self.lanes
            .get(usize::from(lane.0))
            .is_some_and(Option::is_none)
    }
}

impl Arbiter for ReplicatedServer {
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
        if demand.has_specialized_metadata() || demand.service.is_some() {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(
                "replicated demand contains metadata for another arbiter".to_string(),
            ));
        }
        if let Some(lane) = demand.preferred_lane {
            if usize::from(lane.0) >= self.lanes.len() {
                return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                    "preferred lane {} is out of range",
                    lane.0
                )));
            }
        }
        if !self
            .per_lane_capacity
            .can_fit(CapacityVector::ZERO, demand.capacity)
        {
            return AdmissionDecision::Rejected(AdmissionRejection::LaneUnavailable {
                resource: self.resource,
                preferred: demand.preferred_lane,
            });
        }
        if self.select_lane(demand).is_some() {
            AdmissionDecision::Prepared(())
        } else {
            AdmissionDecision::Rejected(AdmissionRejection::LaneUnavailable {
                resource: self.resource,
                preferred: demand.preferred_lane,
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
        let lane = allocation
            .lane
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: "replicated placement omitted its selected lane".to_string(),
            })?;
        self.lanes[usize::from(lane.0)] = Some(allocation.clone());
        if let Some(key) = &allocation.affinity {
            self.affinity.insert(key.clone(), lane);
        }
        Ok(allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        _now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        let lane_index = self
            .lanes
            .iter()
            .position(|slot| slot.as_ref().is_some_and(|record| record.id == allocation))
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!(
                    "allocation {} is not active on resource {}",
                    allocation.0, self.resource.0
                ),
            })?;
        let record =
            self.lanes[lane_index]
                .take()
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "resource-completion",
                    message: format!("lane {} unexpectedly became free", lane_index),
                })?;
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
        self.per_lane_capacity.append_signature(&mut bytes);
        bytes.extend_from_slice(&(self.lanes.len() as u64).to_le_bytes());
        for slot in &self.lanes {
            match slot {
                Some(allocation) => {
                    bytes.push(1);
                    append_allocation_signature(allocation, &mut bytes);
                }
                None => bytes.push(0),
            }
        }
        bytes.extend_from_slice(&(self.affinity.len() as u64).to_le_bytes());
        for (identity, lane) in &self.affinity {
            bytes.extend_from_slice(&identity.job.0.to_le_bytes());
            bytes.extend_from_slice(&identity.template.0.to_le_bytes());
            identity.scope.append_signature(&mut bytes);
            bytes.extend_from_slice(&identity.iteration.to_le_bytes());
            bytes.extend_from_slice(&identity.branch.to_le_bytes());
            bytes.extend_from_slice(&identity.attempt.to_le_bytes());
            bytes.extend_from_slice(&identity.instance.to_le_bytes());
            bytes.extend_from_slice(&lane.0.to_le_bytes());
        }
        ResourceSignature(bytes)
    }
}

#[cfg(test)]
#[path = "../tests/resource/replicated.rs"]
mod tests;
