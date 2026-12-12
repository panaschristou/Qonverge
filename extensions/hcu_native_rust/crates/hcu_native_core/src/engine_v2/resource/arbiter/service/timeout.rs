use super::{
    resource_operation_invariant, BTreeSet, BatchDiscipline, BatchTimeoutEvent, EngineV2Error,
    ResourceArbiter, ResourceBundleOperation, ResourceCatalog, ResourceEffect, ResourceId,
    ResourceOperationKind, ResourceOperationOutcome, Tick,
};

impl ResourceCatalog {
    pub(crate) fn due_controller_batches(
        &self,
        controller: ResourceId,
        now: Tick,
    ) -> Result<Vec<BatchTimeoutEvent>, EngineV2Error> {
        let compatibility = crate::engine_v2::CohortId(u64::from(controller.0));
        self.resources
            .values()
            .filter_map(|entry| match &entry.arbiter {
                ResourceArbiter::Batch(batch)
                    if batch.discipline == BatchDiscipline::EventDrivenIndependent =>
                {
                    Some(
                        batch
                            .compatibility_is_due(compatibility, now)
                            .and_then(|due| if due { batch.timeout_event() } else { Ok(None) }),
                    )
                }
                _ => None,
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|resources| resources.into_iter().flatten().collect())
    }

    pub(crate) fn batch_timeout_event(
        &self,
        resource: ResourceId,
    ) -> Result<Option<BatchTimeoutEvent>, EngineV2Error> {
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let ResourceArbiter::Batch(batch) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        batch.timeout_event()
    }

    pub(crate) fn validate_batch_timeout_identity(
        &self,
        timeout: BatchTimeoutEvent,
    ) -> Result<(), EngineV2Error> {
        let entry = self
            .resources
            .get(&timeout.resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(timeout.resource.0.to_string()))?;
        let ResourceArbiter::Batch(batch) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                timeout.resource.0
            )));
        };
        if !batch.issued_timeout(timeout) {
            return Err(EngineV2Error::ModelValidation(format!(
                "batch timeout identity for resource {} was never issued",
                timeout.resource.0
            )));
        }
        Ok(())
    }

    pub(crate) fn validate_batch_timeout_tokens(
        &self,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<(), EngineV2Error> {
        let mut covered = BTreeSet::new();
        for entry in self.resources.values() {
            let ResourceArbiter::Batch(server) = &entry.arbiter else {
                continue;
            };
            server.validate_timeout_tokens(frontier)?;
            covered.extend(
                frontier
                    .iter()
                    .copied()
                    .filter(|timeout| timeout.resource == server.resource),
            );
        }
        if &covered != frontier {
            return Err(EngineV2Error::ModelValidation(
                "timeout frontier references an unknown or non-batch resource".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_projected_batch_timeout_tokens(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<(), EngineV2Error> {
        let mut covered = BTreeSet::new();
        for (resource, current) in &self.resources {
            let ResourceArbiter::Batch(_) = &current.arbiter else {
                continue;
            };
            let mut entry = current.clone();
            if applying {
                for effect in operations
                    .iter()
                    .flat_map(|operation| &operation.effects)
                    .filter(|effect| effect.resource == *resource)
                {
                    effect.preflight(&entry, false)?;
                    effect.commit(&mut entry);
                }
            } else {
                for effect in operations
                    .iter()
                    .rev()
                    .flat_map(|operation| operation.effects.iter().rev())
                    .filter(|effect| effect.resource == *resource)
                {
                    effect.preflight(&entry, true)?;
                    effect.revert(&mut entry);
                }
            }
            let ResourceArbiter::Batch(server) = &entry.arbiter else {
                return Err(resource_operation_invariant(
                    "batch resource changed arbiter kind during projection",
                ));
            };
            server.validate_timeout_tokens(frontier)?;
            covered.extend(
                frontier
                    .iter()
                    .copied()
                    .filter(|timeout| timeout.resource == *resource),
            );
        }
        if &covered != frontier {
            return Err(resource_operation_invariant(
                "projected timeout frontier references an unknown batch resource",
            ));
        }
        Ok(())
    }

    pub(crate) fn reconcile_local_batch_timeout_authority(
        &self,
        operations: &mut Vec<ResourceBundleOperation>,
        resource: ResourceId,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<Vec<BatchTimeoutEvent>, EngineV2Error> {
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        let matching = operations
            .iter()
            .enumerate()
            .filter_map(|(index, operation)| {
                operation
                    .batch_resource_ids()
                    .contains(&resource)
                    .then_some(index)
            })
            .collect::<Vec<_>>();
        let index = match matching.as_slice() {
            [] => {
                let transition = server.plan_timeout_reconciliation(frontier)?;
                let Some(effect) =
                    ResourceEffect::prepare_batch_transition(resource, entry.revision, transition)
                else {
                    server.validate_timeout_tokens(frontier)?;
                    return Ok(Vec::new());
                };
                let next_allocation = operations.last().map_or(self.next_allocation, |operation| {
                    operation.next_allocation_after
                });
                let advance_frontier = operations
                    .last()
                    .map_or(self.advance_frontier, |operation| {
                        operation.advance_frontier_after
                    });
                let next_boundary = operations.last().map_or_else(
                    || self.boundary_index.minimum(),
                    |operation| operation.outcome.next_boundary,
                );
                operations.push(ResourceBundleOperation {
                    kind: ResourceOperationKind::Advance,
                    instance: None,
                    allocations: Vec::new(),
                    advance_frontier_before: advance_frontier,
                    advance_frontier_after: advance_frontier,
                    next_allocation_before: next_allocation,
                    next_allocation_after: next_allocation,
                    effects: vec![effect],
                    mappings: Vec::new(),
                    outcome: ResourceOperationOutcome {
                        next_boundary,
                        ..ResourceOperationOutcome::default()
                    },
                });
                operations.len() - 1
            }
            [index] => *index,
            _ => {
                return Err(resource_operation_invariant(
                    "local timeout reconciliation spans multiple operations for one batch resource",
                ))
            }
        };
        operations[index].reconcile_batch_timeout_authority(resource, entry, frontier)?;
        Ok(operations[index]
            .newly_issued_batch_timeouts()?
            .into_iter()
            .filter(|timeout| timeout.resource == resource)
            .collect())
    }

    pub(crate) fn operations_touch_batch_resource(
        &self,
        operations: &[ResourceBundleOperation],
    ) -> bool {
        operations
            .iter()
            .flat_map(|operation| operation.effects.iter())
            .any(|effect| {
                self.resources
                    .get(&effect.resource)
                    .is_some_and(|entry| matches!(entry.arbiter, ResourceArbiter::Batch(_)))
            })
    }

    pub(crate) fn validate_batch_timeout_frontier(
        &self,
        resource: ResourceId,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<(), EngineV2Error> {
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        server.validate_timeout_tokens(frontier)
    }

    pub(crate) fn validate_projected_batch_timeout_identity(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        timeout: BatchTimeoutEvent,
    ) -> Result<(), EngineV2Error> {
        let mut entry = self
            .resources
            .get(&timeout.resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(timeout.resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == timeout.resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == timeout.resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Batch(batch) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                timeout.resource.0
            )));
        };
        if !batch.issued_timeout(timeout) {
            return Err(EngineV2Error::ModelValidation(format!(
                "projected batch timeout identity for resource {} was never issued",
                timeout.resource.0
            )));
        }
        Ok(())
    }
}
