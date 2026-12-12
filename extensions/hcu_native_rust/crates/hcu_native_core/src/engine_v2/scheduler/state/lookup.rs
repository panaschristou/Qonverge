#[cfg(test)]
use super::RunningEntry;
use super::{
    Allocation, EngineV2Error, ExecutionScope, InstanceId, JobId, OwnershipKey, OwnershipRecord,
    ResourceBindingKey, ResourceBundleOperation, ResourceId, SchedulerState,
};

impl SchedulerState {
    pub fn bound_resource(&self, job: JobId, base: &str) -> Option<ResourceId> {
        self.bound_resource_in_scope(job, &ExecutionScope::root(), base)
    }

    pub fn bound_resource_in_scope(
        &self,
        job: JobId,
        scope: &ExecutionScope,
        base: &str,
    ) -> Option<ResourceId> {
        self.try_bound_resource_in_scope(job, scope, base)
            .ok()
            .flatten()
    }

    pub(crate) fn try_bound_resource_in_scope(
        &self,
        job: JobId,
        scope: &ExecutionScope,
        base: &str,
    ) -> Result<Option<ResourceId>, EngineV2Error> {
        let scalar = self
            .resource_bindings
            .get(&ResourceBindingKey::in_scope(job, scope.clone(), base))
            .copied();
        let compact = self
            .structural_sticky_bindings
            .binding_in_scope(job, scope, base)?;
        match (scalar, compact) {
            (Some(_), Some(_)) => Err(EngineV2Error::KernelInvariant {
                phase: "resource-binding",
                message: "scalar and compact sticky resource bindings overlap".to_string(),
            }),
            (Some(resource), None) | (None, Some(resource)) => Ok(Some(resource)),
            (None, None) => Ok(None),
        }
    }

    pub fn bound_instance_resource(&self, instance: InstanceId) -> Option<ResourceId> {
        self.instance_bindings.get(&instance).copied()
    }

    pub fn running_count(&self) -> usize {
        self.running.0.len()
    }

    pub fn running_allocation_count(&self) -> usize {
        self.running_allocation_count
    }

    pub fn ownership_count(&self) -> usize {
        self.ownerships.0.len()
    }

    pub fn ownership(&self, job: JobId, device: ResourceId) -> Option<&OwnershipRecord> {
        self.ownerships.0.get(&OwnershipKey::new(job, device))
    }

    pub fn ownership_in_scope(
        &self,
        job: JobId,
        scope: &ExecutionScope,
        device: ResourceId,
    ) -> Option<&OwnershipRecord> {
        self.ownerships
            .0
            .get(&OwnershipKey::in_scope(job, scope.clone(), device))
    }

    #[cfg(test)]
    pub(crate) fn insert_running_for_setup(&mut self, running: RunningEntry) {
        if let Some(previous) = self.running.0.insert(running.instance, running.clone()) {
            self.running_allocation_count = self
                .running_allocation_count
                .checked_sub(previous.allocations.len())
                .expect("setup running count includes the replaced entry");
        }
        self.running_allocation_count = self
            .running_allocation_count
            .checked_add(running.allocations.len())
            .expect("setup running allocation count fits usize");
    }

    pub(super) fn allocation_bundle_is_paused(
        &self,
        allocations: &[Allocation],
    ) -> Result<bool, EngineV2Error> {
        self.projected_allocation_bundle_is_paused(allocations, &[], true)
    }

    pub(super) fn allocation_bundle_has_preemptive_service(
        &self,
        allocations: &[Allocation],
    ) -> Result<bool, EngineV2Error> {
        for allocation in allocations {
            if self
                .resources
                .allocation_pause_state(allocation.id)?
                .is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn projected_allocation_bundle_has_preemptive_service(
        &self,
        allocations: &[Allocation],
        operations: &[ResourceBundleOperation],
        applying: bool,
    ) -> Result<bool, EngineV2Error> {
        for allocation in allocations {
            if self
                .resources
                .projected_allocation_pause_state(operations, applying, allocation.id)?
                .is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn projected_allocation_bundle_is_paused(
        &self,
        allocations: &[Allocation],
        operations: &[ResourceBundleOperation],
        applying: bool,
    ) -> Result<bool, EngineV2Error> {
        let mut paused = 0_usize;
        for allocation in allocations {
            if self.resources.projected_allocation_pause_state(
                operations,
                applying,
                allocation.id,
            )? == Some(true)
            {
                paused = paused
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("paused allocation count"))?;
            }
        }
        if paused != 0 && paused != allocations.len() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "scheduler-pause",
                message: "running allocation bundle is only partially paused".to_string(),
            });
        }
        Ok(!allocations.is_empty() && paused == allocations.len())
    }
}
