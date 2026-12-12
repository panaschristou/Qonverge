#[cfg(test)]
use super::super::record_resource_entry_visit;
use super::{
    resource_operation_invariant, AllocationId, BTreeMap, EngineV2Error, PreparedResourceAdvance,
    PreparedResourceAdvanceAuthority, ResourceBundleOperation, ResourceCatalog, ResourceDelta,
    ResourceEffect, ResourceId, ResourceOperationKind, ResourceOperationOutcome, SmallVec, Tick,
};

impl ResourceCatalog {
    pub fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        let owner = self
            .allocation_owners
            .get(&allocation)
            .copied()
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("unknown allocation id {}", allocation.0),
            })?;
        let record = self.allocation_record(allocation).cloned().ok_or_else(|| {
            resource_operation_invariant(
                "single completion allocation has no canonical resource record",
            )
        })?;
        let (operation, local_boundaries) = self.plan_complete_atomic_with_local_boundaries(
            owner.instance,
            std::slice::from_ref(&record),
            None,
            now,
        )?;
        let mut delta = operation.outcome.as_delta();
        delta.next_boundary = local_boundaries.into_iter().next().ok_or_else(|| {
            resource_operation_invariant("single completion omitted its local boundary")
        })?;
        self.apply_bundle_operation(&operation)?;
        Ok(delta)
    }

    pub fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        let operation = self.plan_advance_to(target)?;
        let delta = operation.outcome.as_delta();
        self.apply_bundle_operation(&operation)?;
        Ok(delta)
    }

    pub(crate) fn plan_advance_to(
        &self,
        target: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        if target < self.advance_frontier {
            return Err(EngineV2Error::TimeRegression {
                current: self.advance_frontier.raw(),
                requested: target.raw(),
            });
        }
        let mut effects = Vec::new();
        let mut boundary_overrides = BTreeMap::new();
        let mut outcome = ResourceOperationOutcome::default();
        for resource in self.active_clock_index.iter() {
            #[cfg(test)]
            record_resource_entry_visit();
            let entry = self.resources.get(&resource).ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "active-clock index references an unknown resource".to_string(),
                )
            })?;
            if !self.lookup_index.clocked_resources.contains(&resource)
                || entry.arbiter.is_time_inert_placement()
                || !entry.arbiter.has_active_clock()
            {
                return Err(EngineV2Error::ModelValidation(
                    "active-clock index references a non-active arbiter".to_string(),
                ));
            }
            if let Some(planned) = ResourceEffect::prepare_routed_or_queued_advance(
                resource,
                entry.revision,
                &entry.arbiter,
                target,
            ) {
                let (delta, effect) = planned?;
                outcome.boundary_completed.extend(delta.completed);
                outcome.dropped.extend(delta.dropped);
                outcome.formed_batches.extend(delta.formed_batches);
                boundary_overrides.insert(resource, delta.next_boundary);
                effects.extend(effect);
                continue;
            }
            if let Some(planned) = ResourceEffect::prepare_service_advance(
                resource,
                entry.revision,
                &entry.arbiter,
                target,
            ) {
                let (delta, effect) = planned?;
                outcome.boundary_completed.extend(delta.completed);
                boundary_overrides.insert(resource, delta.next_boundary);
                effects.extend(effect);
                continue;
            }
            return Err(resource_operation_invariant(
                "resource arbiter has no direct advance journal planner",
            ));
        }
        outcome.boundary_completed.sort_unstable();
        outcome
            .dropped
            .sort_by_key(|notification| notification.allocation);
        outcome.next_boundary = self.next_boundary_with_overrides(&boundary_overrides);
        Ok(ResourceBundleOperation {
            kind: ResourceOperationKind::Advance,
            instance: None,
            allocations: Vec::new(),
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: target,
            next_allocation_before: self.next_allocation,
            next_allocation_after: self.next_allocation,
            effects,
            mappings: Vec::new(),
            outcome,
        })
    }

    /// Plans one resource advance and seals the exact changed-domain authority
    /// consumed by the scheduler's typed B8 transaction.
    pub(in crate::engine_v2) fn plan_prepared_advance_to(
        &self,
        target: Tick,
    ) -> Result<PreparedResourceAdvance, EngineV2Error> {
        let active_resources = if target == self.advance_frontier {
            Vec::new()
        } else {
            self.active_capacity_resources()?
        };
        let operation = self.plan_advance_to(target)?;
        let active_clock_resources = self.active_clock_index.iter().collect::<SmallVec<_>>();
        let occupancy_resources = self
            .capacity_occupancy_index
            .iter()
            .collect::<SmallVec<_>>();
        let mut entry_ids = active_clock_resources.clone();
        entry_ids.extend(occupancy_resources.iter().copied());
        entry_ids.extend(operation.touched_resource_ids());
        entry_ids.sort_unstable();
        entry_ids.dedup();
        let mut entries = SmallVec::with_capacity(entry_ids.len());
        for resource in entry_ids {
            let entry = self
                .resources
                .get(&resource)
                .cloned()
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
            entries.push((resource, entry));
        }
        Ok(PreparedResourceAdvance {
            operation,
            active_resources,
            authority: PreparedResourceAdvanceAuthority {
                advance_frontier: self.advance_frontier,
                next_allocation: self.next_allocation,
                allocation_count: self.allocation_owners.len(),
                active_clock_resources,
                occupancy_resources,
                entries,
            },
        })
    }
}

impl PreparedResourceAdvance {
    pub(in crate::engine_v2) const fn operation(&self) -> &ResourceBundleOperation {
        &self.operation
    }

    pub(in crate::engine_v2) fn active_resources(&self) -> &[ResourceId] {
        &self.active_resources
    }

    pub(in crate::engine_v2) const fn allocation_count(&self) -> usize {
        self.authority.allocation_count
    }
}
