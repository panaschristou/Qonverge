#[cfg(test)]
use super::{record_allocation_owner_visit, record_full_catalog_scan, record_resource_entry_visit};
use super::{
    resource_operation_invariant, signature_len, Allocation, AllocationId, AllocationOwner,
    Arbiter, BatchMemberStatus, CapacityVector, EngineV2Error, InstanceId, LaneId, LockId,
    LogicalOpId, ResourceArbiter, ResourceBundleOperation, ResourceCatalog, ResourceEntry,
    ResourceId, ResourceSignature, RouteLinkId, ServiceStatus, Tick, TokenId, TransferTemplate,
    WorkAmount,
};
use crate::engine_v2::resource::BufferRecordStatus;

impl ResourceCatalog {
    pub fn remaining(&self, allocation: AllocationId) -> Result<WorkAmount, EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        self.resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?
            .remaining(allocation)
    }

    pub fn remaining_exact(&self, allocation: AllocationId) -> Result<(u128, u128), EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        self.resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?
            .remaining_exact(allocation)
    }

    pub fn service_identity(&self, allocation: AllocationId) -> Result<LogicalOpId, EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        self.resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?
            .service_identity(allocation)
    }

    pub fn service_status(&self, allocation: AllocationId) -> Result<ServiceStatus, EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        self.resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?
            .service_status(allocation)
    }

    pub fn route_path(&self, allocation: AllocationId) -> Result<Vec<RouteLinkId>, EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        self.resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?
            .route_path(allocation)
    }

    pub(crate) fn validate_transfer_allocation(
        &self,
        allocation: AllocationId,
        transfer: &TransferTemplate,
    ) -> Result<(), EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let ResourceArbiter::Route(route) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(
                "transfer allocation is not owned by a route arbiter".to_string(),
            ));
        };
        route.validate()?;
        route.validate_transfer(allocation, transfer)
    }

    pub(crate) fn validate_projected_transfer_allocation(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        allocation: &Allocation,
        transfer: &TransferTemplate,
    ) -> Result<(), EngineV2Error> {
        let mut entry = self
            .resources
            .get(&allocation.resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(allocation.resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == allocation.resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == allocation.resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Route(route) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(
                "projected transfer allocation is not route-owned".to_string(),
            ));
        };
        route.validate()?;
        route.validate_transfer(allocation.id, transfer)
    }

    pub(crate) fn validate_buffer_allocation(
        &self,
        allocation: &Allocation,
        token: Option<TokenId>,
    ) -> Result<(), EngineV2Error> {
        self.validate_projected_buffer_allocation(&[], true, allocation, token)
    }

    pub(crate) fn validate_projected_buffer_allocation(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        allocation: &Allocation,
        token: Option<TokenId>,
    ) -> Result<(), EngineV2Error> {
        let mut entry = self
            .resources
            .get(&allocation.resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(allocation.resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == allocation.resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == allocation.resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Buffer(buffer) = &entry.arbiter else {
            return Err(resource_operation_invariant(
                "projected QEC buffer allocation is not buffer-owned",
            ));
        };
        let record = buffer.records.get(&allocation.id).ok_or_else(|| {
            resource_operation_invariant("projected QEC buffer allocation has no physical record")
        })?;
        if record.allocation != *allocation
            || record.status != BufferRecordStatus::Queued
            || token.is_some_and(|token| record.token != token)
        {
            return Err(resource_operation_invariant(
                "projected QEC buffer allocation diverges from its physical token record",
            ));
        }
        Ok(())
    }

    pub fn batch_status(
        &self,
        allocation: AllocationId,
    ) -> Result<BatchMemberStatus, EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        self.resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?
            .batch_status(allocation)
    }

    pub fn lock_owner(
        &self,
        resource: ResourceId,
        lock: LockId,
    ) -> Result<Option<AllocationId>, EngineV2Error> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Lock(arbiter)) => Ok(arbiter.owner(lock)),
            Some(_) => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a lock arbiter",
                resource.0
            ))),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub fn buffer_front(
        &self,
        resource: ResourceId,
    ) -> Result<Option<(AllocationId, TokenId)>, EngineV2Error> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Buffer(arbiter)) => Ok(arbiter.front()),
            Some(_) => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a buffer arbiter",
                resource.0
            ))),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub fn buffer_tokens(&self, resource: ResourceId) -> Result<Vec<TokenId>, EngineV2Error> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Buffer(arbiter)) => Ok(arbiter.tokens()),
            Some(_) => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a buffer arbiter",
                resource.0
            ))),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub fn buffer_capacity(&self, resource: ResourceId) -> Result<usize, EngineV2Error> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Buffer(arbiter)) => Ok(arbiter.capacity()),
            Some(_) => Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a buffer arbiter",
                resource.0
            ))),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub fn used(&self, resource: ResourceId) -> Result<CapacityVector, EngineV2Error> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Capacity(arbiter)) => Ok(arbiter.used()),
            Some(ResourceArbiter::Exclusive(arbiter)) => arbiter.used(),
            Some(ResourceArbiter::Replicated(arbiter)) => arbiter.used(),
            Some(ResourceArbiter::Divisible(arbiter)) => arbiter.used(),
            Some(ResourceArbiter::Preemptive(arbiter)) => arbiter.used(),
            Some(ResourceArbiter::Partitioned(arbiter)) => arbiter.used(),
            Some(ResourceArbiter::Route(_))
            | Some(ResourceArbiter::Buffer(_))
            | Some(ResourceArbiter::Batch(_))
            | Some(ResourceArbiter::Lock(_)) => Ok(CapacityVector::ZERO),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub(crate) fn active_capacity_resources(&self) -> Result<Vec<ResourceId>, EngineV2Error> {
        self.capacity_occupancy_index
            .iter()
            .filter_map(|resource| match self.used(resource) {
                Ok(CapacityVector::ZERO) => None,
                Ok(_) => Some(Ok(resource)),
                Err(error) => Some(Err(error)),
            })
            .collect()
    }

    pub fn capacity(&self, resource: ResourceId) -> Result<Option<CapacityVector>, EngineV2Error> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Capacity(arbiter)) => Ok(Some(arbiter.capacity())),
            Some(_) => Ok(None),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub fn allocation_count(&self) -> usize {
        self.allocation_owners.len()
    }

    pub(crate) fn allocation_records(&self) -> Result<Vec<&Allocation>, EngineV2Error> {
        self.allocation_owners
            .iter()
            .map(|(allocation, owner)| {
                self.allocation_record_for_owner(*allocation, *owner)
                    .ok_or_else(|| {
                        resource_operation_invariant(
                            "resource allocation index references a missing canonical record",
                        )
                    })
            })
            .collect()
    }

    pub(crate) fn allocation_owner(&self, allocation: AllocationId) -> Option<InstanceId> {
        self.allocation_owners
            .get(&allocation)
            .map(|owner| owner.instance)
    }

    pub(crate) fn allocation_record(&self, allocation: AllocationId) -> Option<&Allocation> {
        let owner = *self.allocation_owners.get(&allocation)?;
        self.allocation_record_for_owner(allocation, owner)
    }

    pub(super) fn allocation_record_for_owner(
        &self,
        allocation: AllocationId,
        owner: AllocationOwner,
    ) -> Option<&Allocation> {
        let arbiter = &self.resources.get(&owner.resource)?.arbiter;
        let record = match arbiter {
            ResourceArbiter::Lock(arbiter) => arbiter
                .owners
                .get(&owner.lock?)
                .filter(|record| record.id == allocation),
            other if owner.lock.is_none() => other.allocation(allocation),
            _ => None,
        }?;
        (record.resource == owner.resource
            && record.instance == owner.instance
            && record.lock == owner.lock)
            .then_some(record)
    }

    pub(crate) fn bundle_ready_to_complete(
        &self,
        allocations: &[Allocation],
    ) -> Result<bool, EngineV2Error> {
        let mut has_internal_completion = false;
        for allocation in allocations {
            if self.allocation_record(allocation.id) != Some(allocation) {
                return Err(resource_operation_invariant(
                    "completion readiness allocation diverges from canonical resource record",
                ));
            }
            let entry = self
                .resources
                .get(&allocation.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(allocation.resource.0.to_string()))?;
            if let Some(status) = entry.arbiter.service_completion_status(allocation.id)? {
                has_internal_completion = true;
                if status != ServiceStatus::Completed {
                    return Ok(false);
                }
            }
            match &entry.arbiter {
                ResourceArbiter::Route(route) => {
                    has_internal_completion = true;
                    if !route.is_complete(allocation.id)? {
                        return Ok(false);
                    }
                }
                ResourceArbiter::Batch(batch) => {
                    has_internal_completion = true;
                    if batch.status(allocation.id)? != BatchMemberStatus::Ready {
                        return Ok(false);
                    }
                }
                _ => {}
            }
        }
        Ok(has_internal_completion)
    }

    pub fn owner(&self, resource: ResourceId, lane: LaneId) -> Option<InstanceId> {
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Exclusive(arbiter)) => arbiter
                .inner
                .lanes
                .get(usize::from(lane.0))
                .and_then(Option::as_ref)
                .map(|allocation| allocation.instance),
            Some(ResourceArbiter::Replicated(arbiter)) => arbiter
                .lanes
                .get(usize::from(lane.0))
                .and_then(Option::as_ref)
                .map(|allocation| allocation.instance),
            Some(ResourceArbiter::Partitioned(arbiter)) => arbiter
                .allocations
                .get(&lane)
                .map(|allocation| allocation.instance),
            _ => None,
        }
    }

    pub(crate) fn resource_revision(&self, resource: ResourceId) -> Result<u64, EngineV2Error> {
        self.resources
            .get(&resource)
            .map(|entry| entry.revision)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
    }

    pub(crate) fn resource_semantic_signature(
        &self,
        resource: ResourceId,
    ) -> Result<ResourceSignature, EngineV2Error> {
        self.resources
            .get(&resource)
            .map(|entry| resource_entry_signature(entry))
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
    }

    pub(crate) fn resource_version_fingerprint(
        &self,
        resource: ResourceId,
    ) -> Result<(u64, ResourceSignature), EngineV2Error> {
        #[cfg(test)]
        record_resource_entry_visit();
        self.resources
            .get(&resource)
            .map(|entry| (entry.revision, resource_entry_signature(entry)))
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
    }

    pub(crate) fn validate_admission_headroom(
        &self,
        demand_count: usize,
    ) -> Result<(), EngineV2Error> {
        let demand_count = u64::try_from(demand_count)
            .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
        self.next_allocation
            .checked_add(demand_count)
            .ok_or(EngineV2Error::IdentityOverflow("allocation"))?;
        Ok(())
    }

    pub(crate) const fn next_allocation_frontier(&self) -> u64 {
        self.next_allocation
    }

    pub(crate) const fn advance_frontier(&self) -> Tick {
        self.advance_frontier
    }

    #[cfg(test)]
    pub(crate) fn bump_resource_revision_for_test(
        &mut self,
        resource: ResourceId,
    ) -> Result<u64, EngineV2Error> {
        let entry = self
            .resources
            .get_mut(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        entry.revision = entry
            .revision
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("resource revision"))?;
        Ok(entry.revision)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn replace_resource_entry_with_equal_clone_for_test(
        &mut self,
        resource: ResourceId,
    ) -> Result<(), EngineV2Error> {
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let replacement = super::SharedResourceEntry::from((**entry).clone());
        self.resources.insert(resource, replacement);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_active_clock_membership_for_test(
        &mut self,
        resource: ResourceId,
        active: bool,
    ) {
        self.active_clock_index.set(resource, active);
    }

    #[cfg(test)]
    pub(crate) const fn next_allocation_for_test(&self) -> u64 {
        self.next_allocation_frontier()
    }

    pub fn normalized_signature(&self) -> ResourceSignature {
        #[cfg(test)]
        record_full_catalog_scan();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.advance_frontier.raw().to_le_bytes());
        bytes.extend_from_slice(&self.next_allocation.to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.resources.len()).to_le_bytes());
        for (resource, entry) in &self.resources {
            #[cfg(test)]
            record_resource_entry_visit();
            bytes.extend_from_slice(&resource.0.to_le_bytes());
            let signature = resource_entry_signature(entry);
            bytes.extend_from_slice(&signature_len(signature.0.len()).to_le_bytes());
            bytes.extend_from_slice(&signature.0);
        }
        bytes.extend_from_slice(&signature_len(self.allocation_owners.len()).to_le_bytes());
        for (allocation, owner) in &self.allocation_owners {
            #[cfg(test)]
            record_allocation_owner_visit();
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
            bytes.extend_from_slice(&owner.resource.0.to_le_bytes());
            bytes.extend_from_slice(&owner.instance.0.to_le_bytes());
            match owner.lock {
                Some(lock) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&lock.0.to_le_bytes());
                }
                None => bytes.push(0),
            }
        }
        ResourceSignature(bytes)
    }
}

fn resource_entry_signature(entry: &ResourceEntry) -> ResourceSignature {
    let arbiter = entry.arbiter.normalized_signature();
    let mut bytes = Vec::with_capacity(1 + arbiter.0.len());
    bytes.push(entry.availability.signature_tag());
    bytes.extend_from_slice(&arbiter.0);
    ResourceSignature(bytes)
}
