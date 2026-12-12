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

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PartitionSpec {
    pub id: LaneId,
    pub capacity: CapacityVector,
}

impl PartitionSpec {
    pub const fn new(id: LaneId, capacity: CapacityVector) -> Self {
        Self { id, capacity }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PartitionedDevice {
    pub(super) resource: ResourceId,
    pub(super) topology_version: u64,
    pub(super) partitions: BTreeMap<LaneId, PartitionSpec>,
    pub(super) allocations: BTreeMap<LaneId, Allocation>,
    pub(super) affinity: BTreeMap<LogicalOpId, LaneId>,
}

impl PartitionedDevice {
    pub fn new(
        resource: ResourceId,
        specs: Vec<PartitionSpec>,
        topology_version: u64,
    ) -> Result<Self, EngineV2Error> {
        if specs.is_empty() {
            return Err(EngineV2Error::ModelValidation(format!(
                "partitioned resource {} requires at least one partition",
                resource.0
            )));
        }
        let mut partitions = BTreeMap::new();
        for spec in specs {
            if partitions.insert(spec.id, spec).is_some() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "partition {} is duplicated on resource {}",
                    spec.id.0, resource.0
                )));
            }
        }
        Ok(Self {
            resource,
            topology_version,
            partitions,
            allocations: BTreeMap::new(),
            affinity: BTreeMap::new(),
        })
    }

    pub fn topology_version(&self) -> u64 {
        self.topology_version
    }

    pub fn used(&self) -> Result<CapacityVector, EngineV2Error> {
        self.allocations
            .values()
            .try_fold(CapacityVector::ZERO, |used, allocation| {
                used.checked_add(allocation.capacity)
            })
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::ModelValidation(message.to_string());
        if self.partitions.is_empty()
            || self
                .partitions
                .iter()
                .any(|(lane, specification)| specification.id != *lane)
        {
            return Err(invalid(
                "partition specifications have noncanonical lane keys",
            ));
        }
        if self
            .affinity
            .values()
            .any(|lane| !self.partitions.contains_key(lane))
        {
            return Err(invalid("partition affinity references an unknown lane"));
        }
        let mut allocation_ids = std::collections::BTreeSet::new();
        for (lane, allocation) in &self.allocations {
            let specification = self
                .partitions
                .get(lane)
                .ok_or_else(|| invalid("partition allocation uses an unknown lane"))?;
            if allocation.resource != self.resource
                || allocation.lane != Some(*lane)
                || !specification
                    .capacity
                    .can_fit(CapacityVector::ZERO, allocation.capacity)
                || !allocation_ids.insert(allocation.id)
                || allocation
                    .affinity
                    .as_ref()
                    .is_some_and(|identity| self.affinity.get(identity) != Some(lane))
            {
                return Err(invalid(
                    "partition allocation diverges from its exact lane authority",
                ));
            }
        }
        self.used()?;
        Ok(())
    }

    pub(super) fn validate_allocation(&self, allocation: &Allocation) -> Result<(), EngineV2Error> {
        self.validate()?;
        let lane = allocation.lane.ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "partition ownership allocation has no canonical lane".to_string(),
            )
        })?;
        if self.allocations.get(&lane) != Some(allocation) {
            return Err(EngineV2Error::ModelValidation(
                "partition ownership allocation diverges from lane authority".to_string(),
            ));
        }
        Ok(())
    }

    fn select_partition(&self, demand: &ResourceDemand) -> Option<LaneId> {
        demand
            .preferred_lane
            .and_then(|preferred| {
                self.partitions
                    .get(&preferred)
                    .filter(|spec| {
                        !self.allocations.contains_key(&preferred)
                            && spec.capacity.can_fit(CapacityVector::ZERO, demand.capacity)
                    })
                    .map(|_| preferred)
            })
            .or_else(|| {
                demand.affinity.as_ref().and_then(|identity| {
                    let partition = *self.affinity.get(identity)?;
                    self.partitions
                        .get(&partition)
                        .filter(|spec| {
                            !self.allocations.contains_key(&partition)
                                && spec.capacity.can_fit(CapacityVector::ZERO, demand.capacity)
                        })
                        .map(|_| partition)
                })
            })
            .or_else(|| {
                self.partitions
                    .values()
                    .filter(|spec| {
                        !self.allocations.contains_key(&spec.id)
                            && spec.capacity.can_fit(CapacityVector::ZERO, demand.capacity)
                    })
                    .min_by_key(|spec| {
                        (
                            spec.capacity.qubits,
                            spec.capacity.lanes,
                            spec.capacity.compute_milli,
                            spec.capacity.memory_bytes,
                            spec.capacity.bandwidth_bytes_per_s,
                            spec.id,
                        )
                    })
                    .map(|spec| spec.id)
            })
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        self.validate()?;
        if self.allocations.values().any(|record| record.id == id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let lane = self.select_partition(demand).ok_or({
            EngineV2Error::AdmissionRejected(AdmissionRejection::PartitionUnavailable {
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
}

impl Arbiter for PartitionedDevice {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        if let Err(error) = self.validate() {
            return AdmissionDecision::Fault(error);
        }
        if demand.resource != self.resource {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                "demand targets resource {} but partitioned device owns {}",
                demand.resource.0, self.resource.0
            )));
        }
        if demand.has_specialized_metadata() || demand.service.is_some() {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(
                "partition demand contains metadata for another arbiter".to_string(),
            ));
        }
        if let Some(preferred) = demand.preferred_lane {
            if !self.partitions.contains_key(&preferred) {
                return AdmissionDecision::Fault(EngineV2Error::ModelValidation(format!(
                    "preferred partition {} does not exist on resource {}",
                    preferred.0, self.resource.0
                )));
            }
        }
        if self.select_partition(demand).is_some() {
            AdmissionDecision::Prepared(())
        } else {
            AdmissionDecision::Rejected(AdmissionRejection::PartitionUnavailable {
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
                message: "partition placement omitted its selected lane".to_string(),
            })?;
        self.allocations.insert(lane, allocation.clone());
        if let Some(identity) = &allocation.affinity {
            self.affinity.insert(identity.clone(), lane);
        }
        self.validate()?;
        Ok(allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        _now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        self.validate()?;
        let lane = self
            .allocations
            .iter()
            .find_map(|(lane, record)| (record.id == allocation).then_some(*lane))
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} is not active", allocation.0),
            })?;
        let released =
            self.allocations
                .remove(&lane)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "resource-completion",
                    message: format!("partition {} unexpectedly became free", lane.0),
                })?;
        self.validate()?;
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
        bytes.extend_from_slice(&self.topology_version.to_le_bytes());
        bytes.extend_from_slice(&(self.partitions.len() as u64).to_le_bytes());
        for spec in self.partitions.values() {
            bytes.extend_from_slice(&spec.id.0.to_le_bytes());
            spec.capacity.append_signature(&mut bytes);
            match self.allocations.get(&spec.id) {
                Some(allocation) => {
                    bytes.push(1);
                    append_allocation_signature(allocation, &mut bytes);
                }
                None => bytes.push(0),
            }
        }
        bytes.extend_from_slice(&(self.affinity.len() as u64).to_le_bytes());
        for (identity, partition) in &self.affinity {
            bytes.extend_from_slice(&identity.job.0.to_le_bytes());
            bytes.extend_from_slice(&identity.template.0.to_le_bytes());
            identity.scope.append_signature(&mut bytes);
            bytes.extend_from_slice(&identity.iteration.to_le_bytes());
            bytes.extend_from_slice(&identity.branch.to_le_bytes());
            bytes.extend_from_slice(&identity.attempt.to_le_bytes());
            bytes.extend_from_slice(&identity.instance.to_le_bytes());
            bytes.extend_from_slice(&partition.0.to_le_bytes());
        }
        ResourceSignature(bytes)
    }
}

#[cfg(test)]
#[path = "../tests/resource/partitioned_signature.rs"]
mod signature_tests;
