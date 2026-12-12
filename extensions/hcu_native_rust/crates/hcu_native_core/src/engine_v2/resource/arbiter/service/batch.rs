#[cfg(test)]
use super::super::record_full_catalog_scan;
use super::{
    resource_operation_invariant, validate_ownership_bundle_shape, ActiveBatchReceipt, Allocation,
    AllocationId, BTreeSet, BatchCompletionAnchor, BatchDiscipline, BatchFormationWitness,
    BatchMemberStatus, BatchMemberView, BatchTimeoutEvent, CapacityVector, EngineV2Error,
    InstanceId, InstanceStatus, LogicalOpId, OwnershipBundleShapeContext, OwnershipTemplate,
    ResourceArbiter, ResourceBundleOperation, ResourceCatalog, ResourceDemand, ResourceEffect,
    ResourceId, ResourceOperationKind, ResourceOperationOutcome, Tick, WindowId,
};

impl ResourceCatalog {
    pub(crate) fn plan_batch_timeout(
        &self,
        timeout: BatchTimeoutEvent,
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        let resource = timeout.resource;
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        let planning_clock = self.planning_clock_at(resource, entry, now)?;
        let ResourceArbiter::Batch(batch) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        if batch.discipline != BatchDiscipline::EventDrivenIndependent {
            return Err(EngineV2Error::ModelValidation(
                "explicit batch timeout targets a cohort server".to_string(),
            ));
        }
        let plan = batch.plan_timeout_formation(timeout, planning_clock.now())?;
        let mut effect =
            ResourceEffect::prepare_batch_transition(resource, entry.revision, plan.transition);
        if let Some(effect) = &mut effect {
            planning_clock.rebase_effect(effect)?;
        }
        let effects = effect.into_iter().collect();
        Ok(ResourceBundleOperation {
            kind: ResourceOperationKind::BatchFormation,
            instance: None,
            allocations: Vec::new(),
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: self.advance_frontier,
            next_allocation_before: self.next_allocation,
            next_allocation_after: self.next_allocation,
            effects,
            mappings: Vec::new(),
            outcome: ResourceOperationOutcome {
                formed_batches: plan.formation.into_iter().collect(),
                ..ResourceOperationOutcome::default()
            },
        })
    }

    pub(crate) fn plan_batch_service_start(
        &self,
        instance: InstanceId,
        controller: ResourceId,
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        let mut operation = self.plan_admit_atomic(
            instance,
            &[ResourceDemand::new(
                controller,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            now,
        )?;
        operation.mark_batch_service_start();
        Ok(operation)
    }

    pub(crate) fn bind_active_batch_receipt(
        &self,
        operation: &mut ResourceBundleOperation,
        receipt: ActiveBatchReceipt,
        eligible_members: Vec<BatchMemberView>,
    ) -> Result<(), EngineV2Error> {
        if operation.kind != ResourceOperationKind::BatchFormation {
            return Err(resource_operation_invariant(
                "active batch receipt must be bound to its formation operation",
            ));
        }
        let formation = operation
            .outcome
            .formed_batches
            .iter()
            .find(|formation| {
                formation.resource == receipt.resource && formation.id == receipt.batch
            })
            .cloned()
            .ok_or_else(|| {
                resource_operation_invariant(
                    "active batch receipt has no exact formation authority",
                )
            })?;
        let entry = self
            .resources
            .get(&receipt.resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(receipt.resource.0.to_string()))?;
        let index = operation
            .effects
            .iter()
            .position(|effect| effect.resource == receipt.resource)
            .ok_or_else(|| {
                resource_operation_invariant(
                    "active batch receipt formation has no BatchServer effect",
                )
            })?;
        operation.effects[index].preflight(entry, false)?;
        let ResourceArbiter::Batch(batch) = &entry.arbiter else {
            return Err(resource_operation_invariant(
                "active batch receipt targets a non-batch resource",
            ));
        };
        let attachment =
            batch.plan_formation_receipt_attachment(&formation, receipt, eligible_members)?;
        operation.effects[index].append_batch_receipt_transition(attachment.transition)?;
        Ok(())
    }

    pub(crate) fn active_batch_receipt(
        &self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Result<Option<&ActiveBatchReceipt>, EngineV2Error> {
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
        Ok(server.active_receipts.get(&batch))
    }

    pub(crate) fn active_batch_receipt_keys(&self) -> Vec<(ResourceId, WindowId)> {
        #[cfg(test)]
        record_full_catalog_scan();
        self.resources
            .values()
            .filter_map(|entry| match &entry.arbiter {
                ResourceArbiter::Batch(server) => Some(
                    server
                        .active_receipts
                        .keys()
                        .chain(server.formation_witnesses.keys())
                        .chain(server.completion_anchors.keys())
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .map(|batch| (server.resource, batch)),
                ),
                _ => None,
            })
            .flatten()
            .collect()
    }

    pub(crate) fn validate_active_batch_receipt(
        &self,
        receipt: &ActiveBatchReceipt,
    ) -> Result<(), EngineV2Error> {
        let entry = self
            .resources
            .get(&receipt.resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(receipt.resource.0.to_string()))?;
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                receipt.resource.0
            )));
        };
        server.validate_active_receipt(receipt)
    }

    pub(crate) fn active_batch_completion_anchor(
        &self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Result<Option<&BatchCompletionAnchor>, EngineV2Error> {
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
        Ok(server.completion_anchors.get(&batch))
    }

    #[allow(dead_code)]
    pub(crate) fn active_batch_witness(
        &self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Result<Option<&BatchFormationWitness>, EngineV2Error> {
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
        Ok(server.formation_witnesses.get(&batch))
    }

    pub(crate) fn batch_issuance_bound(
        &self,
        resource: ResourceId,
    ) -> Result<WindowId, EngineV2Error> {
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
        Ok(WindowId(server.next_batch))
    }

    pub(crate) fn active_batch_member(
        &self,
        resource: ResourceId,
        allocation: AllocationId,
    ) -> Result<Option<(BatchMemberView, BatchMemberStatus)>, EngineV2Error> {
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
        Ok(server
            .records
            .get(&allocation)
            .map(|record| (record.view(), record.status)))
    }

    pub(crate) fn is_independent_ready_batch_member(
        &self,
        allocation: AllocationId,
        instance: InstanceId,
    ) -> bool {
        let Some(owner) = self.allocation_owners.get(&allocation) else {
            return false;
        };
        let Some(entry) = self.resources.get(&owner.resource) else {
            return false;
        };
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return false;
        };
        server.discipline == BatchDiscipline::Independent
            && server.records.get(&allocation).is_some_and(|record| {
                record.allocation.instance == instance && record.status == BatchMemberStatus::Ready
            })
    }

    pub(crate) fn batch_discipline(
        &self,
        resource: ResourceId,
    ) -> Result<BatchDiscipline, EngineV2Error> {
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
        Ok(server.discipline)
    }

    pub(crate) fn validate_ownership_bundle(
        &self,
        template: &OwnershipTemplate,
        owner: InstanceId,
        logical: LogicalOpId,
        owner_status: InstanceStatus,
        allocations: &[Allocation],
    ) -> Result<(), EngineV2Error> {
        for allocation in allocations {
            if self.allocation_record(allocation.id) != Some(allocation) {
                return Err(resource_operation_invariant(
                    "ownership allocation diverges from its canonical resource record",
                ));
            }
        }
        if let (OwnershipTemplate::DqcPartition { .. }, Some(allocation)) =
            (template, allocations.first())
        {
            let entry = self
                .resources
                .get(&allocation.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(allocation.resource.0.to_string()))?;
            let ResourceArbiter::Partitioned(device) = &entry.arbiter else {
                return Err(resource_operation_invariant(
                    "partition ownership is not backed by a partition arbiter",
                ));
            };
            device.validate_allocation(allocation)?;
        }
        let cohort_resource = matches!(template, OwnershipTemplate::DqcCohort { .. })
            .then(|| self.cohort_resource(template.device()))
            .transpose()?;
        let cohort_member = match (template, allocations.get(1)) {
            (OwnershipTemplate::DqcCohort { .. }, Some(allocation)) => {
                self.active_batch_member(allocation.resource, allocation.id)?
            }
            _ => None,
        };
        validate_ownership_bundle_shape(
            template,
            owner,
            logical,
            owner_status,
            allocations,
            OwnershipBundleShapeContext {
                device_capacity: self.capacity(template.device())?,
                cohort_resource,
                cohort_member,
            },
        )
    }

    pub(crate) fn validate_projected_ownership_bundle(
        &self,
        projection: (&[ResourceBundleOperation], bool),
        template: &OwnershipTemplate,
        owner: InstanceId,
        logical: LogicalOpId,
        owner_status: InstanceStatus,
        allocations: &[Allocation],
    ) -> Result<(), EngineV2Error> {
        let (operations, applying) = projection;
        for allocation in allocations {
            let mut projected = self.allocation_record(allocation.id).cloned();
            if applying {
                for operation in operations {
                    projected = operation.project_allocation_record(allocation.id, projected, true);
                }
            } else {
                for operation in operations.iter().rev() {
                    projected =
                        operation.project_allocation_record(allocation.id, projected, false);
                }
            }
            if projected.as_ref() != Some(allocation) {
                return Err(resource_operation_invariant(
                    "projected ownership allocation diverges from its canonical resource record",
                ));
            }
        }
        if let (OwnershipTemplate::DqcPartition { .. }, Some(allocation)) =
            (template, allocations.first())
        {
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
            let ResourceArbiter::Partitioned(device) = &entry.arbiter else {
                return Err(resource_operation_invariant(
                    "projected partition ownership is not partition-backed",
                ));
            };
            device.validate_allocation(allocation)?;
        }
        let cohort_resource = matches!(template, OwnershipTemplate::DqcCohort { .. })
            .then(|| self.cohort_resource(template.device()))
            .transpose()?;
        let cohort_member = match (template, allocations.get(1)) {
            (OwnershipTemplate::DqcCohort { .. }, Some(allocation)) => self
                .projected_active_batch_member(
                    operations,
                    applying,
                    allocation.resource,
                    allocation.id,
                )?,
            _ => None,
        };
        validate_ownership_bundle_shape(
            template,
            owner,
            logical,
            owner_status,
            allocations,
            OwnershipBundleShapeContext {
                device_capacity: self.capacity(template.device())?,
                cohort_resource,
                cohort_member,
            },
        )
    }

    pub(crate) fn projected_active_batch_receipt(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        resource: ResourceId,
        batch: WindowId,
    ) -> Result<Option<ActiveBatchReceipt>, EngineV2Error> {
        let mut entry = self
            .resources
            .get(&resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        server.validate_active_receipts()?;
        Ok(server.active_receipts.get(&batch).cloned())
    }

    pub(crate) fn projected_active_batch_completion_anchor(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        resource: ResourceId,
        batch: WindowId,
    ) -> Result<Option<BatchCompletionAnchor>, EngineV2Error> {
        let mut entry = self
            .resources
            .get(&resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        server.validate_active_receipts()?;
        Ok(server.completion_anchors.get(&batch).cloned())
    }

    pub(crate) fn projected_active_batch_member(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        resource: ResourceId,
        allocation: AllocationId,
    ) -> Result<Option<(BatchMemberView, BatchMemberStatus)>, EngineV2Error> {
        let mut entry = self
            .resources
            .get(&resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        Ok(server
            .records
            .get(&allocation)
            .map(|record| (record.view(), record.status)))
    }

    pub(crate) fn projected_is_independent_ready_batch_member(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        resource: ResourceId,
        allocation: AllocationId,
        instance: InstanceId,
    ) -> Result<bool, EngineV2Error> {
        if self.batch_discipline(resource)? != BatchDiscipline::Independent {
            return Ok(false);
        }
        Ok(self
            .projected_active_batch_member(operations, applying, resource, allocation)?
            .is_some_and(|(member, status)| {
                member.instance == instance && status == BatchMemberStatus::Ready
            }))
    }

    pub(crate) fn projected_active_batch_witness(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        resource: ResourceId,
        batch: WindowId,
    ) -> Result<Option<BatchFormationWitness>, EngineV2Error> {
        let mut entry = self
            .resources
            .get(&resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        server.validate_active_receipts()?;
        Ok(server.formation_witnesses.get(&batch).cloned())
    }

    pub(crate) fn projected_batch_issuance_bound(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        resource: ResourceId,
    ) -> Result<WindowId, EngineV2Error> {
        let mut entry = self
            .resources
            .get(&resource)
            .cloned()
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        if applying {
            for effect in operations
                .iter()
                .flat_map(|operation| &operation.effects)
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, false)?;
                effect.commit(&mut entry);
            }
        } else {
            for effect in operations
                .iter()
                .rev()
                .flat_map(|operation| operation.effects.iter().rev())
                .filter(|effect| effect.resource == resource)
            {
                effect.preflight(&entry, true)?;
                effect.revert(&mut entry);
            }
        }
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not a batch server",
                resource.0
            )));
        };
        Ok(WindowId(server.next_batch))
    }

    #[cfg(test)]
    pub(crate) fn active_batch_receipt_mut(
        &mut self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Option<&mut ActiveBatchReceipt> {
        let entry = self.resources.get_mut(&resource)?;
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return None;
        };
        server.active_receipts.get_mut(&batch)
    }

    #[cfg(test)]
    pub(crate) fn active_batch_witness_mut(
        &mut self,
        resource: ResourceId,
        batch: WindowId,
    ) -> Option<&mut BatchFormationWitness> {
        let entry = self.resources.get_mut(&resource)?;
        let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
            return None;
        };
        server.formation_witnesses.get_mut(&batch)
    }
}
