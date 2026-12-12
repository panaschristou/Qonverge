#[cfg(test)]
use super::record_arbiter_clone;
use super::{
    resource_operation_invariant, validate_cancellation_identity, Allocation,
    AllocationMappingEdit, AllocationOwner, Arbiter, BTreeMap, EngineV2Error, InstanceId,
    ResourceBundleOperation, ResourceCatalog, ResourceEffect, ResourceEntry, ResourceId,
    ResourceOperationKind, ResourceOperationOutcome, ResourcePlanningClock, ResourceTransaction,
    Tick,
};

impl ResourceCatalog {
    pub fn plan_cancel_atomic(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
        now: Tick,
    ) -> Result<ResourceTransaction, EngineV2Error> {
        self.plan_cancel_atomic_after(&[], instance, allocations, now)
    }

    pub fn plan_cancel_atomic_after(
        &self,
        prior_operations: &[&ResourceBundleOperation],
        instance: InstanceId,
        allocations: &[Allocation],
        now: Tick,
    ) -> Result<ResourceTransaction, EngineV2Error> {
        if allocations.is_empty() {
            return Err(resource_operation_invariant(
                "cancellation bundle has no live allocations",
            ));
        }
        validate_cancellation_identity(instance, allocations)?;
        self.preflight_bundle_operation_chain(prior_operations, false, true)?;

        let advance_frontier_before = prior_operations
            .last()
            .map_or(self.advance_frontier, |op| op.advance_frontier_after);
        let next_allocation_before = prior_operations
            .last()
            .map_or(self.next_allocation, |op| op.next_allocation_after);
        let projected_entries = self.project_cancellation_entries(prior_operations)?;
        let mut groups = BTreeMap::<ResourceId, Vec<&Allocation>>::new();
        let mut mappings = Vec::with_capacity(allocations.len());

        for allocation in allocations {
            let record = prior_operations.iter().fold(
                self.allocation_record(allocation.id).cloned(),
                |record, operation| {
                    operation.project_allocation_record(allocation.id, record, true)
                },
            );
            if record.as_ref() != Some(allocation) {
                return Err(resource_operation_invariant(
                    "cancellation allocation record does not match the projected bundle",
                ));
            }
            let owner = prior_operations.iter().fold(
                self.allocation_owners.get(&allocation.id).copied(),
                |owner, operation| {
                    operation
                        .mappings
                        .iter()
                        .find(|edit| edit.allocation == allocation.id)
                        .map_or(owner, |edit| edit.after)
                },
            );
            let owner = owner.ok_or_else(|| {
                resource_operation_invariant(
                    "cancellation allocation has no projected reverse owner mapping",
                )
            })?;
            if owner != AllocationOwner::from_allocation(allocation) {
                return Err(resource_operation_invariant(
                    "cancellation allocation diverges from its projected owner mapping",
                ));
            }
            groups
                .entry(allocation.resource)
                .or_default()
                .push(allocation);
            mappings.push(AllocationMappingEdit {
                allocation: allocation.id,
                before: Some(owner),
                after: None,
            });
        }

        let mut boundary_overrides = projected_entries
            .iter()
            .map(|(resource, entry)| (*resource, entry.arbiter.next_internal_boundary(Tick::ZERO)))
            .collect::<BTreeMap<_, _>>();
        let mut effects = Vec::with_capacity(groups.len());
        for (resource, mut resource_allocations) in groups {
            resource_allocations.sort_by_key(|allocation| allocation.id);
            let entry = match projected_entries.get(&resource) {
                Some(entry) => entry,
                None => self
                    .resources
                    .get(&resource)
                    .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?,
            };
            let planning_clock = if prior_operations.is_empty() {
                self.planning_clock_at(resource, entry, now)?
            } else {
                projected_planning_clock(entry, now, advance_frontier_before)?
            };
            let (effect, next_boundary) = self.prepare_resource_cancellations(
                resource,
                entry,
                &resource_allocations,
                planning_clock,
                now,
            )?;
            effects.push(effect);
            boundary_overrides.insert(resource, next_boundary);
        }

        let operation = ResourceBundleOperation {
            kind: ResourceOperationKind::Cancel,
            instance: Some(instance),
            allocations: allocations.to_vec(),
            advance_frontier_before,
            advance_frontier_after: advance_frontier_before,
            next_allocation_before,
            next_allocation_after: next_allocation_before,
            effects,
            mappings,
            outcome: ResourceOperationOutcome {
                released: allocations.to_vec(),
                next_boundary: self.next_boundary_with_overrides(&boundary_overrides),
                ..ResourceOperationOutcome::default()
            },
        };
        self.validate_bundle_structure(&operation)?;
        if prior_operations.is_empty() {
            self.validate_prepared_bundle_endpoint(&operation, false)?;
        } else {
            let mut chain = Vec::with_capacity(prior_operations.len().saturating_add(1));
            chain.extend_from_slice(prior_operations);
            chain.push(&operation);
            self.preflight_bundle_operation_chain(&chain, false, true)?;
        }
        Ok(operation)
    }

    fn project_cancellation_entries(
        &self,
        prior_operations: &[&ResourceBundleOperation],
    ) -> Result<BTreeMap<ResourceId, ResourceEntry>, EngineV2Error> {
        let mut projected = BTreeMap::<ResourceId, ResourceEntry>::new();
        for operation in prior_operations {
            for effect in &operation.effects {
                if let std::collections::btree_map::Entry::Vacant(entry) =
                    projected.entry(effect.resource)
                {
                    #[cfg(test)]
                    record_arbiter_clone();
                    entry.insert(
                        self.resources
                            .get(&effect.resource)
                            .map(|entry| (**entry).clone())
                            .ok_or_else(|| {
                                EngineV2Error::UnknownResource(effect.resource.0.to_string())
                            })?,
                    );
                }
                let entry = projected.get_mut(&effect.resource).ok_or_else(|| {
                    resource_operation_invariant(
                        "cancellation projection lost a touched resource endpoint",
                    )
                })?;
                effect.commit(entry);
            }
        }
        Ok(projected)
    }

    fn prepare_resource_cancellations(
        &self,
        resource: ResourceId,
        entry: &ResourceEntry,
        allocations: &[&Allocation],
        planning_clock: ResourcePlanningClock,
        now: Tick,
    ) -> Result<(ResourceEffect, Option<Tick>), EngineV2Error> {
        if allocations.len() == 1 {
            let (mut effect, mut next_boundary) = ResourceEffect::prepare_cancellation(
                resource,
                entry.revision,
                &entry.arbiter,
                allocations[0],
                planning_clock.now(),
            )?;
            planning_clock.rebase_effect(&mut effect)?;
            planning_clock.rebase_boundary(&mut next_boundary)?;
            return Ok((effect, next_boundary));
        }

        #[cfg(test)]
        record_arbiter_clone();
        let mut endpoint = entry.clone();
        let mut effects = Vec::with_capacity(allocations.len());
        let mut next_boundary = None;
        for (index, allocation) in allocations.iter().enumerate() {
            let local_now = if index == 0 {
                planning_clock.now()
            } else {
                now
            };
            let (mut effect, mut local_boundary) = ResourceEffect::prepare_cancellation(
                resource,
                endpoint.revision,
                &endpoint.arbiter,
                allocation,
                local_now,
            )?;
            if index == 0 {
                planning_clock.rebase_effect(&mut effect)?;
                planning_clock.rebase_boundary(&mut local_boundary)?;
            }
            effect.preflight(&endpoint, false)?;
            effect.commit(&mut endpoint);
            effects.push(effect);
            next_boundary = local_boundary;
        }
        endpoint.arbiter.validate_at(now)?;
        Ok((
            ResourceEffect::coalesce_cancellations(effects)?,
            next_boundary,
        ))
    }
}

fn projected_planning_clock(
    entry: &ResourceEntry,
    now: Tick,
    advance_frontier: Tick,
) -> Result<ResourcePlanningClock, EngineV2Error> {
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
    if entry.arbiter.has_active_clock() || now != advance_frontier {
        return Ok(ResourcePlanningClock::new(now, now));
    }
    Ok(ResourcePlanningClock::new(current, now))
}
