use super::{
    resource_operation_invariant, AllocationMappingEdit, AllocationOwner, BTreeMap, EngineV2Error,
    ResourceArbiter, ResourceBundleOperation, ResourceCatalog, ResourceEffect, ResourceId,
    ResourceOperationKind, ResourceOperationOutcome, ResourceTransaction, Tick, TokenId,
};

impl ResourceCatalog {
    pub fn plan_buffer_claim(
        &self,
        resource: ResourceId,
        required_tokens: &[TokenId],
        released_tokens: &[TokenId],
        now: Tick,
    ) -> Result<ResourceTransaction, EngineV2Error> {
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let ResourceArbiter::Buffer(arbiter) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a buffer arbiter",
                resource.0
            )));
        };
        let planning_clock = self.planning_clock_at(resource, entry, now)?;
        let (released, transition) =
            arbiter.plan_claim(required_tokens, released_tokens, planning_clock.now())?;
        let mut next_boundary = transition.next_boundary;
        let mut effect = ResourceEffect::prepare_buffer_claim(resource, entry.revision, transition);
        planning_clock.rebase_effect(&mut effect)?;
        planning_clock.rebase_boundary(&mut next_boundary)?;

        let mappings = released
            .iter()
            .map(|allocation| {
                let owner = self
                    .allocation_owners
                    .get(&allocation.id)
                    .copied()
                    .ok_or_else(|| {
                        resource_operation_invariant(
                            "buffer claim allocation has no reverse owner mapping",
                        )
                    })?;
                if self.allocation_record(allocation.id) != Some(allocation)
                    || owner != AllocationOwner::from_allocation(allocation)
                {
                    return Err(resource_operation_invariant(
                        "buffer claim allocation diverges from catalog ownership",
                    ));
                }
                Ok(AllocationMappingEdit {
                    allocation: allocation.id,
                    before: Some(owner),
                    after: None,
                })
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;

        let mut boundary_overrides = BTreeMap::new();
        boundary_overrides.insert(resource, next_boundary);
        let operation = ResourceBundleOperation {
            kind: ResourceOperationKind::BufferClaim,
            instance: None,
            allocations: released.clone(),
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: self.advance_frontier,
            next_allocation_before: self.next_allocation,
            next_allocation_after: self.next_allocation,
            effects: vec![effect],
            mappings,
            outcome: ResourceOperationOutcome {
                released,
                next_boundary: self.next_boundary_with_overrides(&boundary_overrides),
                ..ResourceOperationOutcome::default()
            },
        };
        self.validate_bundle_structure(&operation)?;
        Ok(operation)
    }
}
