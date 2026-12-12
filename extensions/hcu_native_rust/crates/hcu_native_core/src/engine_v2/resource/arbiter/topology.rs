use super::{
    EngineV2Error, ResourceAvailability, ResourceBundleOperation, ResourceCatalog, ResourceEffect,
    ResourceId, ResourceOperationKind, ResourceOperationOutcome,
};

impl ResourceCatalog {
    pub fn resource_availability(
        &self,
        resource: ResourceId,
    ) -> Result<ResourceAvailability, EngineV2Error> {
        self.resources
            .get(&resource)
            .map(|entry| entry.availability)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
    }

    pub fn plan_topology_transition(
        &self,
        changes: &[(ResourceId, ResourceAvailability)],
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        if changes.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "resource topology transition has no changes".to_string(),
            ));
        }
        if changes.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return Err(EngineV2Error::ModelValidation(
                "resource topology changes must have unique increasing resource ids".to_string(),
            ));
        }

        let effects = changes
            .iter()
            .map(|(resource, after)| {
                let entry = self
                    .resources
                    .get(resource)
                    .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
                ResourceEffect::prepare_availability(
                    *resource,
                    entry.revision,
                    entry.availability,
                    *after,
                )
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        let operation = ResourceBundleOperation {
            kind: ResourceOperationKind::Topology,
            instance: None,
            allocations: Vec::new(),
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: self.advance_frontier,
            next_allocation_before: self.next_allocation,
            next_allocation_after: self.next_allocation,
            effects,
            mappings: Vec::new(),
            outcome: ResourceOperationOutcome {
                next_boundary: self.next_internal_boundary(self.advance_frontier),
                ..ResourceOperationOutcome::default()
            },
        };
        self.validate_bundle_structure(&operation)?;
        self.preflight_bundle_operation_chain(&[&operation], false, true)?;
        Ok(operation)
    }
}
