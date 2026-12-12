use super::{
    AllocationId, BatchCompletionAnchor, BatchFormationWitness, BatchMemberStatus,
    BatchTimeoutEvent, CapacityVector, ResourceArbiter, ResourceBundleOperation, ResourceCatalog,
    ResourceId, WindowId,
};
use crate::engine_v2::foundation::LaneId;
use crate::engine_v2::resource::RouteRecordTestMutation;

impl ResourceCatalog {
    #[cfg(test)]
    pub(crate) fn mutate_route_record_for_test(
        &mut self,
        allocation: AllocationId,
        mutation: RouteRecordTestMutation,
    ) -> bool {
        let Some(owner) = self.allocation_owners.get(&allocation).copied() else {
            return false;
        };
        let Some(entry) = self.resources.get_mut(&owner.resource) else {
            return false;
        };
        let ResourceArbiter::Route(route) = &mut entry.arbiter else {
            return false;
        };
        if matches!(mutation, RouteRecordTestMutation::WrongAggregate) {
            let Some(link) = route
                .allocations
                .get(&allocation)
                .and_then(|record| record.path.first())
            else {
                return false;
            };
            route.used.insert(*link, CapacityVector::ZERO);
            return true;
        }
        let Some(record) = route.allocations.get_mut(&allocation) else {
            return false;
        };
        record.apply_test_mutation(mutation);
        true
    }

    #[cfg(test)]
    pub(crate) fn relocate_batch_allocation_for_test(
        &mut self,
        allocation: AllocationId,
        target: ResourceId,
    ) -> bool {
        let Some(owner) = self.allocation_owners.get(&allocation).copied() else {
            return false;
        };
        let Some(source_entry) = self.resources.get_mut(&owner.resource) else {
            return false;
        };
        let ResourceArbiter::Batch(source) = &mut source_entry.arbiter else {
            return false;
        };
        let Some(mut record) = source.records.remove(&allocation) else {
            return false;
        };
        source.queue.retain(|candidate| *candidate != allocation);
        let queued = record.status == BatchMemberStatus::Queued;
        record.allocation.resource = target;
        let Some(target_entry) = self.resources.get_mut(&target) else {
            return false;
        };
        let ResourceArbiter::Batch(target_server) = &mut target_entry.arbiter else {
            return false;
        };
        if target_server.records.insert(allocation, record).is_some() {
            return false;
        }
        if queued {
            target_server.queue.push_back(allocation);
        }
        self.allocation_owners
            .get_mut(&allocation)
            .unwrap()
            .resource = target;
        true
    }

    #[cfg(test)]
    pub(crate) fn insert_issued_timeout_for_test(
        &mut self,
        resource: ResourceId,
        timeout: BatchTimeoutEvent,
    ) -> bool {
        let Some(entry) = self.resources.get_mut(&resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return false;
        };
        server.issued_timeouts.insert(timeout)
    }

    #[cfg(test)]
    pub(crate) fn remove_issued_timeout_for_test(
        &mut self,
        resource: ResourceId,
        timeout: BatchTimeoutEvent,
    ) -> bool {
        let Some(entry) = self.resources.get_mut(&resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return false;
        };
        server.issued_timeouts.remove(&timeout)
    }

    #[cfg(test)]
    pub(crate) fn issued_timeout_count_for_test(&self, resource: ResourceId) -> Option<usize> {
        let entry = self.resources.get(&resource)?;
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return None;
        };
        Some(server.issued_timeouts.len())
    }

    #[cfg(test)]
    pub(crate) fn active_batch_anchor_mut(
        &mut self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Option<&mut BatchCompletionAnchor> {
        let entry = self.resources.get_mut(&resource)?;
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return None;
        };
        server.completion_anchors.get_mut(&batch)
    }

    #[cfg(test)]
    pub(crate) fn remove_active_batch_anchor(
        &mut self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Option<BatchCompletionAnchor> {
        let entry = self.resources.get_mut(&resource)?;
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return None;
        };
        server.completion_anchors.remove(&batch)
    }

    #[cfg(test)]
    pub(crate) fn insert_active_batch_anchor(
        &mut self,
        resource: ResourceId,
        batch: WindowId,
        anchor: BatchCompletionAnchor,
    ) -> bool {
        let Some(entry) = self.resources.get_mut(&resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return false;
        };
        server.completion_anchors.insert(batch, anchor).is_none()
    }

    #[cfg(test)]
    pub(crate) fn set_batch_member_status(
        &mut self,
        resource: ResourceId,
        allocation: AllocationId,
        status: BatchMemberStatus,
    ) -> bool {
        let Some(entry) = self.resources.get_mut(&resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return false;
        };
        let Some(record) = server.records.get_mut(&allocation) else {
            return false;
        };
        record.status = status;
        true
    }

    #[cfg(test)]
    pub(crate) fn set_batch_member_ready_endpoint_for_test(
        &self,
        operation: &mut ResourceBundleOperation,
        applying: bool,
        resource: ResourceId,
        allocation: AllocationId,
    ) -> bool {
        let Some(entry) = self.resources.get(&resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return false;
        };
        let Some(record) = server.records.get(&allocation).cloned() else {
            return false;
        };
        let Some(position) = server
            .queue
            .iter()
            .position(|candidate| *candidate == allocation)
        else {
            return false;
        };
        operation.set_batch_member_ready_endpoint_for_test(applying, record, position)
    }

    #[cfg(test)]
    pub(crate) fn mutate_partitioned_lane_for_test(
        &mut self,
        allocation: AllocationId,
        lane: LaneId,
    ) -> bool {
        let Some(owner) = self.allocation_owners.get(&allocation).copied() else {
            return false;
        };
        let Some(entry) = self.resources.get_mut(&owner.resource) else {
            return false;
        };
        let ResourceArbiter::Partitioned(device) = &mut entry.arbiter else {
            return false;
        };
        let Some(record) = device
            .allocations
            .values_mut()
            .find(|record| record.id == allocation)
        else {
            return false;
        };
        record.lane = Some(lane);
        true
    }

    #[cfg(test)]
    pub(crate) fn remove_batch_member_record(
        &mut self,
        resource: ResourceId,
        allocation: AllocationId,
    ) -> bool {
        let Some(entry) = self.resources.get_mut(&resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return false;
        };
        server.records.remove(&allocation).is_some()
    }

    #[cfg(test)]
    pub(crate) fn remove_active_batch_witness(
        &mut self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Option<BatchFormationWitness> {
        let entry = self.resources.get_mut(&resource)?;
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return None;
        };
        server.formation_witnesses.remove(&batch)
    }
}
