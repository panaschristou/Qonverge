mod compact_admission;
mod scratch;

pub(in crate::engine_v2) use compact_admission::{
    AppliedCompactResourceAdmission, CompactResourceAdmission, PreparedCompactResourceAdmission,
};

#[cfg(test)]
use super::{
    compact_admission_stage_snapshot, legacy_certified_resource_admission_control_enabled,
    record_admission_planning_arbiter, record_admission_planning_call,
    record_admission_planning_resource_lookup, record_admission_validation_arbiter_call,
    record_admission_validation_call, record_admission_validation_resource_lookup,
    record_arbiter_clone, record_compact_admission_stage, record_resource_entry_visit,
};
use super::{
    resource_operation_invariant, set_mapping, validate_bundle_identity,
    validate_planned_allocation, AdmissionResult, Allocation, AllocationId, AllocationMappingEdit,
    AllocationOwner, Arbiter, BTreeMap, BTreeSet, EngineV2Error, InstanceId,
    PreparedResourceAdmissionAuthority, PreparedResourceAdvance, ResourceArbiter,
    ResourceBundleOperation, ResourceCatalog, ResourceDemand, ResourceEffect, ResourceEntry,
    ResourceId, ResourceOperationKind, ResourceOperationOutcome, ResourceTransaction, Tick,
    WindowId,
};
#[cfg(test)]
use scratch::compact_admission_planner_control_enabled;
use scratch::{
    CanonicalDemandOrder, CompactCanonicalDemandOrder, InlineDemandResources,
    PlannedAdmissionOutputs, INLINE_ATOMIC_DEMANDS,
};

impl ResourceCatalog {
    pub fn admit_atomic(
        &mut self,
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> Result<Vec<Allocation>, EngineV2Error> {
        let operation = self
            .prepare_admit_atomic(instance, demands, now)
            .into_result()?;
        let allocations = operation.allocations.clone();
        self.apply_bundle_operation(&operation)?;
        Ok(allocations)
    }

    pub fn prepare_admit_atomic(
        &self,
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> AdmissionResult<ResourceTransaction> {
        let canonical = match self.validate_admit_atomic(demands) {
            Ok(canonical) => canonical,
            Err(error) => return AdmissionResult::Fault(error),
        };
        AdmissionResult::from(self.plan_admit_atomic_preflighted(
            instance,
            demands,
            now,
            canonical.as_ref(),
            self.next_allocation,
        ))
    }

    pub fn plan_admit_atomic(
        &self,
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> Result<ResourceTransaction, EngineV2Error> {
        self.prepare_admit_atomic(instance, demands, now)
            .into_result()
    }

    pub(crate) fn plan_admit_atomic_at_frontier(
        &self,
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
        allocation_frontier: u64,
    ) -> Result<ResourceTransaction, EngineV2Error> {
        let canonical = self.validate_admit_atomic(demands)?;
        if allocation_frontier < self.next_allocation {
            return Err(resource_operation_invariant(
                "reserved admission allocation frontier regressed",
            ));
        }
        let allocation_count = u64::try_from(demands.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
        allocation_frontier
            .checked_add(allocation_count)
            .ok_or(EngineV2Error::IdentityOverflow("allocation"))?;
        self.plan_admit_atomic_preflighted(
            instance,
            demands,
            now,
            canonical.as_ref(),
            allocation_frontier,
        )
    }

    fn validate_admit_atomic(
        &self,
        demands: &[ResourceDemand],
    ) -> Result<CanonicalDemandOrder, EngineV2Error> {
        #[cfg(test)]
        record_admission_validation_call();
        let allocation_count = u64::try_from(demands.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
        if self.next_allocation.checked_add(allocation_count).is_none() {
            return Err(EngineV2Error::IdentityOverflow("allocation"));
        }

        #[cfg(test)]
        if compact_admission_planner_control_enabled() {
            return self.validate_admit_atomic_legacy(demands);
        }
        if demands.len() <= INLINE_ATOMIC_DEMANDS {
            let mut resources = InlineDemandResources::new();
            for demand in demands {
                if resources.contains(&demand.resource) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "resource {} appears more than once in an atomic bundle",
                        demand.resource.0
                    )));
                }
                resources.push(demand.resource);
            }
        } else {
            self.validate_unique_admission_resources(demands)?;
        }

        let mut canonical = (0..demands.len()).collect::<CompactCanonicalDemandOrder>();
        canonical.sort_by_key(|index| demands[*index].resource);
        self.validate_canonical_admission_order(demands, &canonical)?;
        Ok(CanonicalDemandOrder::Compact(canonical))
    }

    fn validate_unique_admission_resources(
        &self,
        demands: &[ResourceDemand],
    ) -> Result<(), EngineV2Error> {
        let mut resources = BTreeSet::new();
        for demand in demands {
            if !resources.insert(demand.resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource {} appears more than once in an atomic bundle",
                    demand.resource.0
                )));
            }
        }
        Ok(())
    }

    fn validate_canonical_admission_order(
        &self,
        demands: &[ResourceDemand],
        canonical: &[usize],
    ) -> Result<(), EngineV2Error> {
        for &index in canonical {
            #[cfg(test)]
            record_admission_validation_resource_lookup();
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical admission index is out of bounds")
            })?;
            if !self.resources.contains_key(&demand.resource) {
                return Err(EngineV2Error::UnknownResource(
                    demand.resource.0.to_string(),
                ));
            }
        }
        for &index in canonical {
            #[cfg(test)]
            record_admission_validation_arbiter_call();
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical admission index is out of bounds")
            })?;
            self.resources
                .get(&demand.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(demand.resource.0.to_string()))?
                .arbiter
                .validate_admission(demand)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn validate_admit_atomic_legacy(
        &self,
        demands: &[ResourceDemand],
    ) -> Result<CanonicalDemandOrder, EngineV2Error> {
        self.validate_unique_admission_resources(demands)?;
        let mut canonical = (0..demands.len()).collect::<Vec<_>>();
        canonical.sort_by_key(|index| demands[*index].resource);
        self.validate_canonical_admission_order(demands, &canonical)?;
        Ok(CanonicalDemandOrder::Legacy(canonical))
    }

    pub(super) fn plan_admit_atomic_preflighted(
        &self,
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
        canonical: &[usize],
        allocation_frontier: u64,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        #[cfg(test)]
        record_admission_planning_call();
        let allocation_count = u64::try_from(demands.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
        let next_allocation_after = allocation_frontier
            .checked_add(allocation_count)
            .ok_or(EngineV2Error::IdentityOverflow("allocation"))?;
        let mut outputs = PlannedAdmissionOutputs::new(demands.len(), canonical);
        let mut boundary_overrides = BTreeMap::new();
        let mut first_rejection = None;
        for &index in canonical {
            #[cfg(test)]
            {
                record_resource_entry_visit();
                record_admission_planning_resource_lookup();
            }
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical admission index is out of bounds")
            })?;
            let entry = self
                .resources
                .get(&demand.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(demand.resource.0.to_string()))?;
            #[cfg(test)]
            record_admission_planning_arbiter(&entry.arbiter);
            entry.ensure_admission_available(demand.resource)?;
            let planning_clock = self.planning_clock_at(demand.resource, entry, now)?;
            let offset =
                u64::try_from(index).map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
            let id = AllocationId(
                allocation_frontier
                    .checked_add(offset)
                    .ok_or(EngineV2Error::IdentityOverflow("allocation"))?,
            );
            let planned = match ResourceEffect::prepare_placement_admission(
                demand.resource,
                entry.revision,
                &entry.arbiter,
                id,
                instance,
                demand,
                planning_clock.now(),
            ) {
                Some(result) => result.map(|(allocation, effect)| (allocation, effect, None)),
                None => match ResourceEffect::prepare_routed_or_queued_admission(
                    demand.resource,
                    entry.revision,
                    &entry.arbiter,
                    id,
                    instance,
                    demand,
                    planning_clock.now(),
                ) {
                    Some(result) => result.map(|(allocation, effect, next_boundary)| {
                        (allocation, effect, Some(next_boundary))
                    }),
                    None => match ResourceEffect::prepare_service_admission(
                        demand.resource,
                        entry.revision,
                        &entry.arbiter,
                        id,
                        instance,
                        demand,
                        planning_clock.now(),
                    ) {
                        Some(result) => result.map(|(allocation, effect, next_boundary)| {
                            (allocation, effect, Some(next_boundary))
                        }),
                        None => Err(resource_operation_invariant(
                            "resource arbiter has no direct admission journal planner",
                        )),
                    },
                },
            };
            let (mut allocation, mut effect, mut boundary_override) = match planned {
                Ok(planned) => planned,
                Err(EngineV2Error::AdmissionRejected(rejection)) => {
                    first_rejection.get_or_insert(rejection);
                    continue;
                }
                Err(error) => return Err(error),
            };
            planning_clock.rebase_new_allocation(&mut allocation)?;
            planning_clock.rebase_effect(&mut effect)?;
            if let Some(next_boundary) = boundary_override.as_mut() {
                planning_clock.rebase_boundary(next_boundary)?;
            }
            validate_planned_allocation(id, instance, demand.resource, &allocation)?;
            let mapping = AllocationMappingEdit {
                allocation: id,
                before: None,
                after: Some(AllocationOwner::from_allocation(&allocation)),
            };
            if let Some(next_boundary) = boundary_override {
                boundary_overrides.insert(demand.resource, next_boundary);
            }
            outputs.insert(index, allocation, effect, mapping);
        }
        if let Some(rejection) = first_rejection {
            return Err(EngineV2Error::AdmissionRejected(rejection));
        }
        let (allocations, effects, mappings) = outputs.finish(demands.len())?;
        validate_bundle_identity(instance, &allocations)?;
        Ok(ResourceBundleOperation {
            kind: ResourceOperationKind::Admit,
            instance: Some(instance),
            outcome: ResourceOperationOutcome {
                started: allocations.clone(),
                next_boundary: self.next_boundary_with_overrides(&boundary_overrides),
                ..ResourceOperationOutcome::default()
            },
            allocations,
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: self.advance_frontier,
            next_allocation_before: allocation_frontier,
            next_allocation_after,
            effects,
            mappings,
        })
    }

    pub fn plan_complete_atomic(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        self.plan_complete_atomic_with_local_boundaries(instance, allocations, None, now)
            .map(|(operation, _)| operation)
    }

    pub(crate) fn plan_complete_atomic_for_batch(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
        resource: ResourceId,
        batch: WindowId,
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        if !matches!(&entry.arbiter, ResourceArbiter::Batch(_)) {
            return Err(resource_operation_invariant(
                "batch completion authority identifies a non-batch resource",
            ));
        }
        self.plan_complete_atomic_with_local_boundaries(
            instance,
            allocations,
            Some((resource, batch)),
            now,
        )
        .map(|(operation, _)| operation)
    }

    pub(super) fn plan_complete_atomic_with_local_boundaries(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
        batch_authority: Option<(ResourceId, WindowId)>,
        now: Tick,
    ) -> Result<(ResourceBundleOperation, Vec<Option<Tick>>), EngineV2Error> {
        validate_bundle_identity(instance, allocations)?;
        if let Some((resource, _)) = batch_authority {
            let matching_allocations = allocations
                .iter()
                .filter(|allocation| allocation.resource == resource)
                .count();
            if matching_allocations != 1 {
                return Err(resource_operation_invariant(
                    "batch completion authority must identify exactly one bundle allocation",
                ));
            }
        }
        let mut effects = Vec::with_capacity(allocations.len());
        let mut mappings = Vec::with_capacity(allocations.len());
        let mut local_boundaries = Vec::with_capacity(allocations.len());
        let mut outcome = ResourceOperationOutcome::default();
        let mut boundary_overrides = BTreeMap::new();
        for allocation in allocations {
            if self.allocation_record(allocation.id) != Some(allocation) {
                return Err(resource_operation_invariant(
                    "completion allocation record does not match the requested bundle",
                ));
            }
            let owner = self
                .allocation_owners
                .get(&allocation.id)
                .copied()
                .ok_or_else(|| {
                    resource_operation_invariant(
                        "completion allocation has no canonical reverse owner mapping",
                    )
                })?;
            if owner != AllocationOwner::from_allocation(allocation) {
                return Err(resource_operation_invariant(
                    "completion allocation diverges from its reverse owner mapping",
                ));
            }
            let entry = self
                .resources
                .get(&allocation.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(allocation.resource.0.to_string()))?;
            let planning_clock = self.planning_clock_at(allocation.resource, entry, now)?;
            let planned = match ResourceEffect::prepare_placement_completion(
                allocation.resource,
                entry.revision,
                &entry.arbiter,
                allocation,
            ) {
                Some(result) => result.map(|(delta, effect)| (delta, effect, None)),
                None => match ResourceEffect::prepare_routed_or_queued_completion(
                    allocation.resource,
                    entry.revision,
                    &entry.arbiter,
                    allocation,
                    batch_authority.and_then(|(resource, batch)| {
                        (resource == allocation.resource).then_some(batch)
                    }),
                    planning_clock.now(),
                ) {
                    Some(result) => result
                        .map(|(delta, effect, next_boundary)| (delta, effect, Some(next_boundary))),
                    None => match ResourceEffect::prepare_service_completion(
                        allocation.resource,
                        entry.revision,
                        &entry.arbiter,
                        allocation,
                        planning_clock.now(),
                    ) {
                        Some(result) => result.map(|(delta, effect, next_boundary)| {
                            (delta, effect, Some(next_boundary))
                        }),
                        None => Err(resource_operation_invariant(
                            "resource arbiter has no direct completion journal planner",
                        )),
                    },
                },
            }?;
            let (mut delta, mut effect, mut boundary_override) = planned;
            planning_clock.rebase_effect(&mut effect)?;
            planning_clock.rebase_boundary(&mut delta.next_boundary)?;
            if let Some(next_boundary) = boundary_override.as_mut() {
                planning_clock.rebase_boundary(next_boundary)?;
            }
            if delta.released.as_slice() != std::slice::from_ref(allocation) {
                return Err(resource_operation_invariant(
                    "completion released allocations outside the requested bundle",
                ));
            }
            local_boundaries.push(delta.next_boundary);
            outcome.absorb(delta);
            effects.push(effect);
            mappings.push(AllocationMappingEdit {
                allocation: allocation.id,
                before: Some(owner),
                after: None,
            });
            if let Some(next_boundary) = boundary_override {
                boundary_overrides.insert(allocation.resource, next_boundary);
            }
        }
        outcome.released = allocations.to_vec();
        outcome.next_boundary = self.next_boundary_with_overrides(&boundary_overrides);
        Ok((
            ResourceBundleOperation {
                kind: ResourceOperationKind::Complete,
                instance: Some(instance),
                allocations: allocations.to_vec(),
                advance_frontier_before: self.advance_frontier,
                advance_frontier_after: self.advance_frontier,
                next_allocation_before: self.next_allocation,
                next_allocation_after: self.next_allocation,
                effects,
                mappings,
                outcome,
            },
            local_boundaries,
        ))
    }

    pub(crate) fn plan_release_ownership(
        &self,
        owner: InstanceId,
        allocations: &[Allocation],
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        let mut operation = self.plan_complete_atomic(owner, allocations, now)?;
        operation.mark_ownership_release();
        Ok(operation)
    }

    pub(crate) fn apply_bundle_operation(
        &mut self,
        operation: &ResourceBundleOperation,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        for _ in &operation.effects {
            record_resource_entry_visit();
        }
        self.validate_bundle_endpoint(operation, false)?;
        self.commit_bundle_operation(operation);
        if let Err(error) = self.validate_bundle_endpoint(operation, true) {
            self.revert_bundle_operation_preflighted(operation);
            return Err(error);
        }
        Ok(())
    }

    /// Commits an operation from a kernel-owned prepared-admission receipt whose exact journal
    /// has already been sealed. This still performs the complete before-endpoint validation and
    /// the derived global-boundary postcondition, but does not rescan after-images installed by
    /// the private deterministic journal commit. Generic, replay, recovery, and
    /// chain callers use `commit_prepared_bundle_operation_chain` instead.
    pub(crate) fn commit_sealed_preflighted_bundle_operation(
        &mut self,
        operation: &ResourceBundleOperation,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        let validate_after_images = sealed_resource_postvalidation_control_enabled();
        #[cfg(not(test))]
        let validate_after_images = false;
        self.commit_preflighted_bundle_operation_with_mode(operation, validate_after_images)
    }

    /// Commits the exact operation that owns a compact scalar-admission
    /// authority. Authority validation happens while its shared entry handles
    /// are alive; the handles are then dropped before mutation so the commit
    /// never triggers copy-on-write merely because it was certified.
    pub(in crate::engine_v2) fn commit_certified_resource_admission(
        &mut self,
        operation: &ResourceBundleOperation,
        authority: PreparedResourceAdmissionAuthority,
    ) -> Result<(), EngineV2Error> {
        self.validate_resource_admission_authority(operation, &authority)?;
        drop(authority);
        #[cfg(test)]
        if legacy_certified_resource_admission_control_enabled() {
            return self.commit_sealed_preflighted_bundle_operation(operation);
        }
        self.commit_preflighted_bundle_operation_chain(std::slice::from_ref(&operation), false);
        if self.boundary_index.minimum() != operation.outcome.next_boundary {
            self.commit_preflighted_bundle_operation_chain(std::slice::from_ref(&operation), true);
            return Err(resource_operation_invariant(
                "resource operation global next boundary is stale",
            ));
        }
        Ok(())
    }

    /// Executes a resource-operation chain whose complete projected endpoints
    /// were already preflighted by the compact scheduler transaction. Each
    /// operation retains the exact global-boundary postcondition; any failure
    /// reverses the just-applied operation and every prior chain member.
    pub(in crate::engine_v2) fn commit_certified_preflighted_resource_admission_chain(
        &mut self,
        operations: &[&ResourceBundleOperation],
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        if legacy_certified_resource_admission_control_enabled() {
            return self.commit_prepared_bundle_operation_ref_chain(operations);
        }
        self.commit_certified_preflighted_resource_chain(operations)
    }

    /// Executes a resource-operation chain whose complete projected endpoints
    /// were preflighted by its owning typed scheduler transaction.
    ///
    /// This is the general B8 direct executor. It retains the exact global
    /// boundary postcondition after every operation and reverses the committed
    /// prefix on any mismatch.
    pub(in crate::engine_v2) fn commit_certified_preflighted_resource_chain(
        &mut self,
        operations: &[&ResourceBundleOperation],
    ) -> Result<(), EngineV2Error> {
        for (committed, operation) in operations.iter().enumerate() {
            self.commit_bundle_operation(operation);
            if self.boundary_index.minimum() != operation.outcome.next_boundary {
                self.revert_bundle_operation_preflighted(operation);
                for prior in operations[..committed].iter().rev() {
                    self.revert_bundle_operation_preflighted(prior);
                }
                return Err(resource_operation_invariant(
                    "resource operation global next boundary is stale",
                ));
            }
        }
        Ok(())
    }

    /// Owned-slice form used by planner-issued compact scheduler frames.
    ///
    /// Every operation was preflighted by the canonical resource planner at
    /// construction time. The commit still checks the derived global boundary
    /// after each member and reverses the entire committed prefix on failure.
    pub(in crate::engine_v2) fn commit_planner_issued_resource_chain(
        &mut self,
        operations: &[ResourceBundleOperation],
    ) -> Result<(), EngineV2Error> {
        for (committed, operation) in operations.iter().enumerate() {
            self.commit_bundle_operation(operation);
            if self.boundary_index.minimum() != operation.outcome.next_boundary {
                self.revert_bundle_operation_preflighted(operation);
                for prior in operations[..committed].iter().rev() {
                    self.revert_bundle_operation_preflighted(prior);
                }
                return Err(resource_operation_invariant(
                    "resource operation global next boundary is stale",
                ));
            }
        }
        Ok(())
    }

    /// Commits the opaque resource advance immediately after its scheduler
    /// transaction validated the planner-issued changed-domain authority.
    pub(in crate::engine_v2) fn commit_preflighted_resource_advance(
        &mut self,
        prepared: PreparedResourceAdvance,
    ) -> Result<(ResourceBundleOperation, Vec<ResourceId>), EngineV2Error> {
        let PreparedResourceAdvance {
            operation,
            active_resources,
            authority,
        } = prepared;
        drop(authority);
        self.commit_bundle_operation(&operation);
        if self.boundary_index.minimum() != operation.outcome.next_boundary {
            self.revert_bundle_operation_preflighted(&operation);
            return Err(resource_operation_invariant(
                "resource advance global next boundary is stale",
            ));
        }
        Ok((operation, active_resources))
    }

    fn commit_preflighted_bundle_operation_with_mode(
        &mut self,
        operation: &ResourceBundleOperation,
        validate_after_images: bool,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        for _ in &operation.effects {
            record_resource_entry_visit();
        }
        self.validate_prepared_bundle_endpoint(operation, false)?;
        self.commit_preflighted_bundle_operation_chain(std::slice::from_ref(&operation), false);
        let post_commit = (if validate_after_images {
            self.validate_prepared_bundle_endpoint(operation, true)
        } else {
            Ok(())
        })
        .and_then(|()| {
            (self.boundary_index.minimum() == operation.outcome.next_boundary)
                .then_some(())
                .ok_or_else(|| {
                    resource_operation_invariant("resource operation global next boundary is stale")
                })
        });
        if let Err(error) = post_commit {
            self.commit_preflighted_bundle_operation_chain(std::slice::from_ref(&operation), true);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn commit_prepared_bundle_operation_chain(
        &mut self,
        operations: &[ResourceBundleOperation],
    ) -> Result<(), EngineV2Error> {
        for (committed, operation) in operations.iter().enumerate() {
            if let Err(error) = self.commit_preflighted_bundle_operation_with_mode(operation, true)
            {
                for prior in operations[..committed].iter().rev() {
                    self.revert_bundle_operation_preflighted(prior);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn commit_prepared_bundle_operation_ref_chain(
        &mut self,
        operations: &[&ResourceBundleOperation],
    ) -> Result<(), EngineV2Error> {
        for (committed, operation) in operations.iter().enumerate() {
            if let Err(error) = self.commit_preflighted_bundle_operation_with_mode(operation, true)
            {
                for prior in operations[..committed].iter().rev() {
                    self.revert_bundle_operation_preflighted(prior);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    pub(super) fn commit_bundle_operation(&mut self, operation: &ResourceBundleOperation) {
        for effect in &operation.effects {
            let (boundary, active, occupancy_candidate) =
                if let Some(entry) = self.resources.get_mut(&effect.resource) {
                    effect.commit(entry);
                    (
                        entry.arbiter.next_internal_boundary(Tick::ZERO),
                        entry.arbiter.has_active_clock(),
                        entry.arbiter.may_have_nonzero_used_capacity(),
                    )
                } else {
                    continue;
                };
            self.boundary_index.set(effect.resource, boundary);
            self.active_clock_index.set(effect.resource, active);
            self.capacity_occupancy_index
                .set(effect.resource, occupancy_candidate);
        }
        for edit in &operation.mappings {
            set_mapping(&mut self.allocation_owners, edit.allocation, edit.after);
        }
        self.advance_frontier = operation.advance_frontier_after;
        self.next_allocation = operation.next_allocation_after;
    }

    // Staged external transactional callers can explicitly revert a committed resource bundle.
    #[allow(dead_code)]
    pub(crate) fn revert_bundle_operation(
        &mut self,
        operation: &ResourceBundleOperation,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        for _ in &operation.effects {
            record_resource_entry_visit();
        }
        self.validate_bundle_endpoint(operation, true)?;
        self.revert_bundle_operation_preflighted(operation);
        if let Err(error) = self.validate_bundle_endpoint(operation, false) {
            self.commit_bundle_operation(operation);
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn revert_bundle_operation_preflighted(
        &mut self,
        operation: &ResourceBundleOperation,
    ) {
        for effect in operation.effects.iter().rev() {
            let (boundary, active, occupancy_candidate) =
                if let Some(entry) = self.resources.get_mut(&effect.resource) {
                    effect.revert(entry);
                    (
                        entry.arbiter.next_internal_boundary(Tick::ZERO),
                        entry.arbiter.has_active_clock(),
                        entry.arbiter.may_have_nonzero_used_capacity(),
                    )
                } else {
                    continue;
                };
            self.boundary_index.set(effect.resource, boundary);
            self.active_clock_index.set(effect.resource, active);
            self.capacity_occupancy_index
                .set(effect.resource, occupancy_candidate);
        }
        for edit in operation.mappings.iter().rev() {
            set_mapping(&mut self.allocation_owners, edit.allocation, edit.before);
        }
        self.advance_frontier = operation.advance_frontier_before;
        self.next_allocation = operation.next_allocation_before;
    }

    pub(crate) fn commit_preflighted_bundle_operation_chain(
        &mut self,
        operations: &[&ResourceBundleOperation],
        reverting: bool,
    ) {
        for operation in operations {
            if reverting {
                self.revert_bundle_operation_preflighted(operation);
            } else {
                self.commit_bundle_operation(operation);
            }
        }
    }

    pub(crate) fn preflight_bundle_operation_chain(
        &self,
        operations: &[&ResourceBundleOperation],
        reverting: bool,
        _record_projection_clones: bool,
    ) -> Result<(), EngineV2Error> {
        let mut projected_entries = BTreeMap::<ResourceId, ResourceEntry>::new();
        let mut projected_mappings = BTreeMap::new();
        let mut projected_advance_frontier = self.advance_frontier;
        let mut projected_next_allocation = self.next_allocation;

        for operation in operations {
            self.validate_bundle_structure(operation)?;
            let expected_advance_frontier = if reverting {
                operation.advance_frontier_after
            } else {
                operation.advance_frontier_before
            };
            if projected_advance_frontier != expected_advance_frontier {
                return Err(resource_operation_invariant(
                    "operation chain advance frontiers are not contiguous",
                ));
            }
            let next_projected_advance_frontier = if reverting {
                operation.advance_frontier_before
            } else {
                operation.advance_frontier_after
            };
            let expected_next = if reverting {
                operation.next_allocation_after
            } else {
                operation.next_allocation_before
            };
            if projected_next_allocation != expected_next {
                return Err(resource_operation_invariant(
                    "operation chain allocation counters are not contiguous",
                ));
            }

            for effect in &operation.effects {
                if let std::collections::btree_map::Entry::Vacant(vacant) =
                    projected_entries.entry(effect.resource)
                {
                    #[cfg(test)]
                    if _record_projection_clones {
                        record_arbiter_clone();
                    }
                    let projected = self
                        .resources
                        .get(&effect.resource)
                        .map(|entry| (**entry).clone())
                        .ok_or_else(|| {
                            EngineV2Error::UnknownResource(effect.resource.0.to_string())
                        })?;
                    vacant.insert(projected);
                }
            }
            self.validate_bundle_admission_availability(operation, Some(&projected_entries))?;
            for effect in &operation.effects {
                let entry = projected_entries.get_mut(&effect.resource).ok_or_else(|| {
                    resource_operation_invariant("operation chain lost a projected resource")
                })?;
                effect.preflight(entry, reverting)?;
                if reverting {
                    effect.revert(entry);
                } else {
                    effect.commit(entry);
                }
                entry.arbiter.validate_at(next_projected_advance_frontier)?;
            }

            for edit in &operation.mappings {
                let current = projected_mappings
                    .get(&edit.allocation)
                    .copied()
                    .unwrap_or_else(|| self.allocation_owners.get(&edit.allocation).copied());
                let expected = if reverting { edit.after } else { edit.before };
                if current != expected {
                    return Err(resource_operation_invariant(
                        "operation chain allocation mappings are not contiguous",
                    ));
                }
                projected_mappings.insert(
                    edit.allocation,
                    if reverting { edit.before } else { edit.after },
                );
            }
            projected_next_allocation = if reverting {
                operation.next_allocation_before
            } else {
                operation.next_allocation_after
            };
            projected_advance_frontier = next_projected_advance_frontier;
        }
        Ok(())
    }
}

#[cfg(test)]
fn sealed_resource_postvalidation_control_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_SEALED_RESOURCE_POSTVALIDATION_CONTROL")
            .is_some_and(|value| value == "1")
    })
}
