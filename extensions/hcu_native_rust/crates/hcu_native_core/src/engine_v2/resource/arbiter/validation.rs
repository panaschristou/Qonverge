#[cfg(test)]
use super::{record_bundle_structure_validation, record_endpoint_validation};
use super::{
    resource_operation_invariant, validate_bundle_identity, validate_cancellation_identity,
    AllocationId, AllocationOwner, Arbiter, BTreeMap, EngineV2Error,
    PreparedResourceAdmissionAuthority, PreparedResourceAdvance,
    PreparedResourceDependencyAuthority, ResourceArbiter, ResourceAvailability,
    ResourceBundleOperation, ResourceCatalog, ResourceEntry, ResourceId, ResourceOperationKind,
    ResourceOperationOutcome, ResourcePlanningClock, Tick,
};
use smallvec::SmallVec;

type InlineResourceIds = SmallVec<[ResourceId; 4]>;
type InlineAllocationIds = SmallVec<[AllocationId; 8]>;

fn sorted_unique_resource_ids(resources: impl Iterator<Item = ResourceId>) -> InlineResourceIds {
    let mut resources = resources.collect::<InlineResourceIds>();
    resources.sort_unstable();
    resources.dedup();
    resources
}

fn sorted_unique_allocation_ids(
    allocations: impl Iterator<Item = AllocationId>,
) -> InlineAllocationIds {
    let mut allocations = allocations.collect::<InlineAllocationIds>();
    allocations.sort_unstable();
    allocations.dedup();
    allocations
}

impl ResourceCatalog {
    pub(in crate::engine_v2) fn prepare_resource_dependency_authority(
        &self,
        resources: &[ResourceId],
    ) -> Result<PreparedResourceDependencyAuthority, EngineV2Error> {
        let resources = sorted_unique_resource_ids(resources.iter().copied());
        let mut entries = SmallVec::with_capacity(resources.len());
        for resource in resources {
            let entry = self
                .resources
                .get(&resource)
                .cloned()
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
            entries.push((resource, entry));
        }
        Ok(PreparedResourceDependencyAuthority { entries })
    }

    pub(in crate::engine_v2) fn resource_dependency_authority_is_current(
        &self,
        authority: &PreparedResourceDependencyAuthority,
    ) -> bool {
        authority.entries.iter().all(|(resource, prepared)| {
            self.resources
                .get(resource)
                .is_some_and(|current| current.shares_storage_with(prepared))
        })
    }

    pub(in crate::engine_v2) fn prepare_resource_admission_authority(
        &self,
        operation: &ResourceBundleOperation,
    ) -> Result<PreparedResourceAdmissionAuthority, EngineV2Error> {
        if operation.kind != ResourceOperationKind::Admit
            || self.advance_frontier != operation.advance_frontier_before
            || self.next_allocation != operation.next_allocation_before
        {
            return Err(resource_operation_invariant(
                "prepared admission resource frontier is stale",
            ));
        }
        let mut entries = SmallVec::new();
        for effect in &operation.effects {
            if entries
                .iter()
                .any(|(resource, _)| *resource == effect.resource)
            {
                return Err(resource_operation_invariant(
                    "prepared admission repeats a resource generation operand",
                ));
            }
            let entry = self
                .resources
                .get(&effect.resource)
                .cloned()
                .ok_or_else(|| EngineV2Error::UnknownResource(effect.resource.0.to_string()))?;
            entry.ensure_admission_available(effect.resource)?;
            entries.push((effect.resource, entry));
        }
        let mut mappings = SmallVec::new();
        for edit in &operation.mappings {
            if mappings
                .iter()
                .any(|(allocation, _)| *allocation == edit.allocation)
            {
                return Err(resource_operation_invariant(
                    "prepared admission repeats an allocation generation operand",
                ));
            }
            let current = self.allocation_owners.get(&edit.allocation).copied();
            if current != edit.before {
                return Err(resource_operation_invariant(
                    "allocation mapping does not match bundle endpoint",
                ));
            }
            mappings.push((edit.allocation, current));
        }
        Ok(PreparedResourceAdmissionAuthority {
            advance_frontier: self.advance_frontier,
            next_allocation: self.next_allocation,
            entries,
            mappings,
        })
    }

    pub(in crate::engine_v2) fn validate_resource_admission_authority(
        &self,
        operation: &ResourceBundleOperation,
        authority: &PreparedResourceAdmissionAuthority,
    ) -> Result<(), EngineV2Error> {
        if operation.kind != ResourceOperationKind::Admit
            || operation.advance_frontier_before != authority.advance_frontier
            || operation.next_allocation_before != authority.next_allocation
            || self.advance_frontier != authority.advance_frontier
            || self.next_allocation != authority.next_allocation
            || operation.effects.len() != authority.entries.len()
            || operation.mappings.len() != authority.mappings.len()
        {
            return Err(resource_operation_invariant(
                "prepared admission resource frontier is stale",
            ));
        }
        for (effect, (resource, prepared)) in operation.effects.iter().zip(&authority.entries) {
            if effect.resource != *resource {
                return Err(resource_operation_invariant(
                    "prepared admission resource generation shape changed",
                ));
            }
            let current = self
                .resources
                .get(resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
            if !current.shares_storage_with(prepared) {
                return Err(resource_operation_invariant(
                    "resource generation does not match prepared admission authority",
                ));
            }
            current.ensure_admission_available(*resource)?;
            if self.boundary_index.get(*resource)
                != current.arbiter.next_internal_boundary(Tick::ZERO)
            {
                return Err(resource_operation_invariant(
                    "resource boundary index diverges from the touched arbiter",
                ));
            }
            self.active_clock_index
                .validate_resource(*resource, &current.arbiter)
                .map_err(|_| {
                    resource_operation_invariant(
                        "active-clock index diverges from the touched arbiter",
                    )
                })?;
        }
        for (edit, (allocation, prepared)) in operation.mappings.iter().zip(&authority.mappings) {
            if edit.allocation != *allocation
                || edit.before != *prepared
                || self.allocation_owners.get(allocation).copied() != *prepared
            {
                return Err(resource_operation_invariant(
                    "allocation mapping does not match bundle endpoint",
                ));
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2) fn validate_prepared_resource_advance(
        &self,
        prepared: &PreparedResourceAdvance,
    ) -> Result<(), EngineV2Error> {
        let authority = &prepared.authority;
        let operation = &prepared.operation;
        if self.advance_frontier != authority.advance_frontier
            || self.next_allocation != authority.next_allocation
            || self.allocation_owners.len() != authority.allocation_count
            || operation.advance_frontier()
                != Some((authority.advance_frontier, operation.advance_frontier_after))
            || operation.allocation_frontier()
                != (authority.next_allocation, authority.next_allocation)
            || self
                .active_clock_index
                .iter()
                .ne(authority.active_clock_resources.iter().copied())
            || self
                .capacity_occupancy_index
                .iter()
                .ne(authority.occupancy_resources.iter().copied())
            || prepared
                .active_resources
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
            || (operation.advance_frontier_after == authority.advance_frontier
                && !prepared.active_resources.is_empty())
        {
            return Err(resource_operation_invariant(
                "prepared resource advance authority is stale",
            ));
        }
        for resource in &prepared.active_resources {
            if authority
                .occupancy_resources
                .binary_search(resource)
                .is_err()
            {
                return Err(resource_operation_invariant(
                    "prepared resource advance accounting has a foreign resource",
                ));
            }
        }
        for (resource, retained) in &authority.entries {
            let current = self
                .resources
                .get(resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
            let expected_clocked = authority
                .active_clock_resources
                .binary_search(resource)
                .is_ok();
            let expected_occupied = authority
                .occupancy_resources
                .binary_search(resource)
                .is_ok();
            if !current.shares_storage_with(retained)
                || current.arbiter.has_active_clock() != expected_clocked
                || (expected_clocked && !self.lookup_index.clocked_resources.contains(resource))
                || current.arbiter.may_have_nonzero_used_capacity() != expected_occupied
                || self.boundary_index.get(*resource)
                    != current.arbiter.next_internal_boundary(Tick::ZERO)
            {
                return Err(resource_operation_invariant(
                    "prepared resource advance changed-domain authority is stale",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn insert_arbiter(
        &mut self,
        resource: ResourceId,
        arbiter: ResourceArbiter,
    ) -> Result<(), EngineV2Error> {
        if self.resources.contains_key(&resource) {
            return Err(EngineV2Error::ModelValidation(format!(
                "duplicate resource id {}",
                resource.0
            )));
        }
        let boundary = arbiter.next_internal_boundary(Tick::ZERO);
        self.resources.insert(
            resource,
            ResourceEntry {
                revision: 0,
                availability: ResourceAvailability::Available,
                arbiter,
            }
            .into(),
        );
        self.boundary_index.set(resource, boundary);
        let entry = self
            .resources
            .get(&resource)
            .expect("inserted resource entry is present");
        self.active_clock_index
            .set(resource, entry.arbiter.has_active_clock());
        self.capacity_occupancy_index
            .set(resource, entry.arbiter.may_have_nonzero_used_capacity());
        self.lookup_index.insert(resource, &entry.arbiter);
        Ok(())
    }

    pub(super) fn resource_for_allocation(
        &self,
        allocation: AllocationId,
    ) -> Result<ResourceId, EngineV2Error> {
        self.allocation_owners
            .get(&allocation)
            .map(|owner| owner.resource)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-command",
                message: format!("unknown allocation id {}", allocation.0),
            })
    }

    pub(super) fn planning_clock_at(
        &self,
        resource: ResourceId,
        entry: &ResourceEntry,
        now: Tick,
    ) -> Result<ResourcePlanningClock, EngineV2Error> {
        self.active_clock_index
            .validate_resource(resource, &entry.arbiter)?;
        let Some(current) = entry.arbiter.clock() else {
            return Ok(ResourcePlanningClock::new(now, now));
        };
        if current > now {
            return Err(EngineV2Error::TimeRegression {
                current: current.raw(),
                requested: now.raw(),
            });
        }
        if current == now {
            return Ok(ResourcePlanningClock::new(now, now));
        }
        if entry.arbiter.has_active_clock() {
            // Preserve each arbiter's typed stale-timing rejection without projecting
            // or mutating its active state.
            return Ok(ResourcePlanningClock::new(now, now));
        }
        if now != self.advance_frontier {
            // Catch-up is authorized only by an applied catalog advance. Passing the
            // requested tick through preserves the arbiter's typed stale-time result.
            return Ok(ResourcePlanningClock::new(now, now));
        }
        Ok(ResourcePlanningClock::new(current, now))
    }

    pub(super) fn next_boundary_with_overrides(
        &self,
        boundary_overrides: &BTreeMap<ResourceId, Option<Tick>>,
    ) -> Option<Tick> {
        self.boundary_index
            .minimum_with_overrides(boundary_overrides)
    }

    pub(crate) fn validate_bundle_endpoint(
        &self,
        operation: &ResourceBundleOperation,
        applied: bool,
    ) -> Result<(), EngineV2Error> {
        self.validate_bundle_endpoint_with_scope(operation, applied, true)
    }

    pub(super) fn validate_prepared_bundle_endpoint(
        &self,
        operation: &ResourceBundleOperation,
        applied: bool,
    ) -> Result<(), EngineV2Error> {
        self.validate_bundle_endpoint_with_scope(operation, applied, false)
    }

    pub(super) fn validate_bundle_endpoint_with_scope(
        &self,
        operation: &ResourceBundleOperation,
        applied: bool,
        exhaustive_arbiter: bool,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_endpoint_validation(operation, applied);
        self.validate_bundle_structure(operation)?;
        self.validate_bundle_admission_availability(operation, None)?;
        let expected_advance_frontier = if applied {
            operation.advance_frontier_after
        } else {
            operation.advance_frontier_before
        };
        if self.advance_frontier != expected_advance_frontier {
            return Err(resource_operation_invariant(
                "resource advance frontier does not match bundle endpoint",
            ));
        }
        let expected_next = if applied {
            operation.next_allocation_after
        } else {
            operation.next_allocation_before
        };
        if self.next_allocation != expected_next {
            return Err(resource_operation_invariant(
                "allocation counter does not match bundle endpoint",
            ));
        }
        for effect in &operation.effects {
            let entry = self
                .resources
                .get(&effect.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(effect.resource.0.to_string()))?;
            let local_boundary = entry.arbiter.next_internal_boundary(Tick::ZERO);
            if self.boundary_index.get(effect.resource) != local_boundary {
                return Err(resource_operation_invariant(
                    "resource boundary index diverges from the touched arbiter",
                ));
            }
            self.active_clock_index
                .validate_resource(effect.resource, &entry.arbiter)
                .map_err(|_| {
                    resource_operation_invariant(
                        "active-clock index diverges from the touched arbiter",
                    )
                })?;
            if exhaustive_arbiter {
                entry.arbiter.validate_at(expected_advance_frontier)?;
            }
            effect.preflight(entry, applied)?;
        }
        for edit in &operation.mappings {
            let expected = if applied { edit.after } else { edit.before };
            if self.allocation_owners.get(&edit.allocation).copied() != expected {
                return Err(resource_operation_invariant(
                    "allocation mapping does not match bundle endpoint",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn validate_bundle_structure(
        &self,
        operation: &ResourceBundleOperation,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_bundle_structure_validation(operation);
        operation.validate_batch_anchor_lifecycle()?;
        if operation.kind == ResourceOperationKind::Advance {
            if operation.advance_frontier_after < operation.advance_frontier_before {
                return Err(resource_operation_invariant(
                    "time-advancing operation regresses the catalog frontier",
                ));
            }
        } else if operation.advance_frontier_after != operation.advance_frontier_before {
            return Err(resource_operation_invariant(
                "non-advance operation changes the catalog frontier",
            ));
        }
        let effect_resources =
            sorted_unique_resource_ids(operation.effects.iter().map(|effect| effect.resource));
        if effect_resources.len() != operation.effects.len() {
            return Err(resource_operation_invariant(
                "operation contains more than one effect for a resource",
            ));
        }
        let mapping_allocations =
            sorted_unique_allocation_ids(operation.mappings.iter().map(|edit| edit.allocation));
        if mapping_allocations.len() != operation.mappings.len() {
            return Err(resource_operation_invariant(
                "operation contains duplicate allocation mapping edits",
            ));
        }

        match operation.kind {
            ResourceOperationKind::Topology => {
                if operation.instance.is_some()
                    || !operation.allocations.is_empty()
                    || operation.effects.is_empty()
                    || !operation.mappings.is_empty()
                    || operation.next_allocation_after != operation.next_allocation_before
                    || operation.outcome
                        != (ResourceOperationOutcome {
                            next_boundary: operation.outcome.next_boundary,
                            ..ResourceOperationOutcome::default()
                        })
                    || operation
                        .effects
                        .iter()
                        .any(|effect| !effect.is_availability_transition())
                {
                    return Err(resource_operation_invariant(
                        "topology operation has invalid availability authority",
                    ));
                }
            }
            ResourceOperationKind::BufferClaim => {
                let allocation_resources = sorted_unique_resource_ids(
                    operation
                        .allocations
                        .iter()
                        .map(|allocation| allocation.resource),
                );
                if operation.instance.is_some()
                    || operation.allocations.is_empty()
                    || operation.effects.len() != 1
                    || allocation_resources.len() != 1
                    || allocation_resources != effect_resources
                    || operation.mappings.len() != operation.allocations.len()
                    || operation.next_allocation_after != operation.next_allocation_before
                    || operation.outcome.released != operation.allocations
                    || !operation.outcome.started.is_empty()
                    || !operation.outcome.boundary_completed.is_empty()
                    || !operation.outcome.dropped.is_empty()
                    || !operation.outcome.formed_batches.is_empty()
                    || !operation.outcome.preempted.is_empty()
                    || !operation.outcome.resumed.is_empty()
                    || operation
                        .allocations
                        .windows(2)
                        .any(|pair| pair[0].id >= pair[1].id)
                {
                    return Err(resource_operation_invariant(
                        "buffer claim has invalid aggregate membership",
                    ));
                }
                for allocation in &operation.allocations {
                    let edit = operation
                        .mappings
                        .iter()
                        .find(|edit| edit.allocation == allocation.id)
                        .ok_or_else(|| {
                            resource_operation_invariant("buffer claim omits an allocation mapping")
                        })?;
                    let owner = AllocationOwner::from_allocation(allocation);
                    if (edit.before, edit.after) != (Some(owner), None) {
                        return Err(resource_operation_invariant(
                            "buffer claim mapping has the wrong direction",
                        ));
                    }
                }
            }
            ResourceOperationKind::Admit
            | ResourceOperationKind::BatchServiceStart
            | ResourceOperationKind::Cancel
            | ResourceOperationKind::Complete
            | ResourceOperationKind::OwnershipRelease
            | ResourceOperationKind::Preempt => {
                let instance = operation.instance.ok_or_else(|| {
                    resource_operation_invariant("allocation operation has no instance")
                })?;
                if operation.kind == ResourceOperationKind::Cancel
                    && operation.allocations.is_empty()
                {
                    return Err(resource_operation_invariant(
                        "cancellation operation has no live allocations",
                    ));
                }
                if operation.kind == ResourceOperationKind::Cancel {
                    validate_cancellation_identity(instance, &operation.allocations)?;
                } else {
                    validate_bundle_identity(instance, &operation.allocations)?;
                }
                let allocation_resources = sorted_unique_resource_ids(
                    operation
                        .allocations
                        .iter()
                        .map(|allocation| allocation.resource),
                );
                if effect_resources != allocation_resources
                    || operation.effects.len() != allocation_resources.len()
                    || operation.mappings.len() != operation.allocations.len()
                {
                    return Err(resource_operation_invariant(
                        "allocation operation changes unrelated resources or mappings",
                    ));
                }
                for allocation in &operation.allocations {
                    let edit = operation
                        .mappings
                        .iter()
                        .find(|edit| edit.allocation == allocation.id)
                        .ok_or_else(|| {
                            resource_operation_invariant("bundle omits an allocation mapping")
                        })?;
                    let owner = AllocationOwner::from_allocation(allocation);
                    if owner.instance != instance {
                        return Err(resource_operation_invariant(
                            "bundle allocation owner diverges from its operation instance",
                        ));
                    }
                    let expected = match operation.kind {
                        ResourceOperationKind::Cancel
                        | ResourceOperationKind::Complete
                        | ResourceOperationKind::OwnershipRelease => (Some(owner), None),
                        ResourceOperationKind::Admit
                        | ResourceOperationKind::BatchServiceStart
                        | ResourceOperationKind::Preempt => (None, Some(owner)),
                        _ => unreachable!(),
                    };
                    if (edit.before, edit.after) != expected {
                        return Err(resource_operation_invariant(
                            "bundle allocation mapping has the wrong direction",
                        ));
                    }
                }

                let allocation_count = u64::try_from(operation.allocations.len())
                    .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
                let expected_counter = match operation.kind {
                    ResourceOperationKind::Cancel
                    | ResourceOperationKind::Complete
                    | ResourceOperationKind::OwnershipRelease => operation.next_allocation_before,
                    ResourceOperationKind::Admit
                    | ResourceOperationKind::BatchServiceStart
                    | ResourceOperationKind::Preempt => operation
                        .next_allocation_before
                        .checked_add(allocation_count)
                        .ok_or(EngineV2Error::IdentityOverflow("allocation"))?,
                    _ => unreachable!(),
                };
                if operation.next_allocation_after != expected_counter {
                    return Err(resource_operation_invariant(
                        "allocation operation has a non-conserving counter",
                    ));
                }
                match operation.kind {
                    ResourceOperationKind::Cancel
                    | ResourceOperationKind::Complete
                    | ResourceOperationKind::OwnershipRelease
                        if operation.outcome.released != operation.allocations =>
                    {
                        return Err(resource_operation_invariant(
                            "completion outcome membership diverged",
                        ));
                    }
                    ResourceOperationKind::Admit
                    | ResourceOperationKind::BatchServiceStart
                    | ResourceOperationKind::Preempt
                        if operation.outcome.started != operation.allocations =>
                    {
                        return Err(resource_operation_invariant(
                            "admission outcome membership diverged",
                        ));
                    }
                    ResourceOperationKind::Preempt if operation.outcome.preempted.is_empty() => {
                        return Err(resource_operation_invariant(
                            "preemption outcome omits its victims",
                        ));
                    }
                    ResourceOperationKind::Cancel
                        if !operation.outcome.started.is_empty()
                            || !operation.outcome.boundary_completed.is_empty()
                            || !operation.outcome.dropped.is_empty()
                            || !operation.outcome.formed_batches.is_empty()
                            || !operation.outcome.preempted.is_empty()
                            || !operation.outcome.resumed.is_empty() =>
                    {
                        return Err(resource_operation_invariant(
                            "cancellation outcome contains completion accounting",
                        ));
                    }
                    _ => {}
                }
            }
            ResourceOperationKind::Advance => {
                if operation.instance.is_some()
                    || !operation.allocations.is_empty()
                    || !operation.mappings.is_empty()
                    || operation.next_allocation_after != operation.next_allocation_before
                    || !operation.outcome.started.is_empty()
                    || !operation.outcome.released.is_empty()
                    || !operation.outcome.preempted.is_empty()
                    || !operation.outcome.resumed.is_empty()
                {
                    return Err(resource_operation_invariant(
                        "advance operation contains non-boundary effects",
                    ));
                }
            }
            ResourceOperationKind::BatchFormation => {
                if operation.instance.is_some()
                    || !operation.allocations.is_empty()
                    || !operation.mappings.is_empty()
                    || operation.next_allocation_after != operation.next_allocation_before
                    || operation.outcome.formed_batches.len() > 1
                {
                    return Err(resource_operation_invariant(
                        "batch formation operation has invalid membership",
                    ));
                }
            }
            ResourceOperationKind::Resume => {
                let instance = operation.instance.ok_or_else(|| {
                    resource_operation_invariant("resume operation has no instance")
                })?;
                validate_bundle_identity(instance, &operation.allocations)?;
                let allocation_resources = sorted_unique_resource_ids(
                    operation
                        .allocations
                        .iter()
                        .map(|allocation| allocation.resource),
                );
                let allocation_ids = operation
                    .allocations
                    .iter()
                    .map(|allocation| allocation.id)
                    .collect::<Vec<_>>();
                if operation.allocations.is_empty()
                    || !operation.mappings.is_empty()
                    || effect_resources != allocation_resources
                    || operation.effects.len() != operation.allocations.len()
                    || operation.outcome.resumed != allocation_ids
                    || operation.next_allocation_after != operation.next_allocation_before
                {
                    return Err(resource_operation_invariant(
                        "resume operation has invalid membership",
                    ));
                }
            }
        }
        if operation
            .effects
            .iter()
            .any(|effect| !self.resources.contains_key(&effect.resource))
        {
            return Err(resource_operation_invariant(
                "operation references an unknown resource",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_bundle_admission_availability(
        &self,
        operation: &ResourceBundleOperation,
        projected_entries: Option<&BTreeMap<ResourceId, ResourceEntry>>,
    ) -> Result<(), EngineV2Error> {
        for owner in operation
            .mappings
            .iter()
            .filter_map(|edit| match (edit.before, edit.after) {
                (None, Some(owner)) => Some(owner),
                _ => None,
            })
        {
            projected_entries
                .and_then(|entries| entries.get(&owner.resource))
                .or_else(|| self.resources.get(&owner.resource).map(|entry| &**entry))
                .ok_or_else(|| {
                    resource_operation_invariant(
                        "operation starts an allocation on an unknown resource",
                    )
                })?
                .ensure_admission_available(owner.resource)?;
        }
        Ok(())
    }
}
