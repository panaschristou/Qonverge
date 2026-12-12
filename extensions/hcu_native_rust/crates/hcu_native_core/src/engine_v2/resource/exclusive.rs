use crate::engine_v2::foundation::{
    AdmissionRejection, AdmissionResult, AllocationId, EngineV2Error, InstanceId, ResourceId, Tick,
};

use super::arbiter::{AdmissionDecision, Allocation, Arbiter, ResourceDelta, ResourceSignature};
use super::demand::{CapacityVector, ResourceDemand};
use super::replicated::ReplicatedServer;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExclusiveServer {
    pub(super) inner: ReplicatedServer,
}

impl ExclusiveServer {
    pub fn new(resource: ResourceId) -> Self {
        Self::with_capacity(
            resource,
            CapacityVector::new(1, u32::MAX, u64::MAX, u64::MAX, u32::MAX),
        )
    }

    pub fn with_capacity(resource: ResourceId, capacity: CapacityVector) -> Self {
        Self {
            inner: ReplicatedServer::with_lane_capacity(resource, 1, capacity)
                .expect("one exclusive lane is always valid"),
        }
    }

    pub fn used(&self) -> Result<CapacityVector, EngineV2Error> {
        self.inner.used()
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        match self.inner.plan_admission(id, instance, demand, now) {
            Err(EngineV2Error::AdmissionRejected(AdmissionRejection::LaneUnavailable {
                resource,
                ..
            })) => Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable { resource },
            )),
            result => result,
        }
    }
}

impl Arbiter for ExclusiveServer {
    fn resource_id(&self) -> ResourceId {
        self.inner.resource_id()
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        match self.inner.can_admit(demand) {
            AdmissionResult::Rejected(AdmissionRejection::LaneUnavailable { resource, .. }) => {
                AdmissionResult::Rejected(AdmissionRejection::OwnershipUnavailable { resource })
            }
            outcome => outcome,
        }
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        match self.inner.admit(id, instance, demand, now) {
            Err(EngineV2Error::AdmissionRejected(AdmissionRejection::LaneUnavailable {
                resource,
                ..
            })) => Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable { resource },
            )),
            result => result,
        }
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        self.inner.complete(allocation, now)
    }

    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        self.inner.advance_to(target)
    }

    fn next_internal_boundary(&self, now: Tick) -> Option<Tick> {
        self.inner.next_internal_boundary(now)
    }

    fn normalized_signature(&self) -> ResourceSignature {
        self.inner.normalized_signature()
    }
}

#[cfg(test)]
#[path = "../tests/resource/exclusive.rs"]
mod tests;
