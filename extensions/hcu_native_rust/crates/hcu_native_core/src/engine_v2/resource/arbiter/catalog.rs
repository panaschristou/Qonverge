#[cfg(test)]
use super::{record_arbiter_clone, record_full_catalog_scan, record_resource_entry_visit};
use super::{
    resource_operation_invariant, AdditiveBatchCost, Arbiter, BatchCostFunction, BatchDiscipline,
    BatchServer, BufferArbiter, BufferOverflowPolicy, CapacityArbiter, CapacityVector,
    DivisibleServer, DurationTick, EngineV2Error, ExclusiveServer, LinearBatchCost, LockArbiter,
    PartitionSpec, PartitionedDevice, PreemptiveServer, ReplicatedServer, ResourceArbiter,
    ResourceBundleOperation, ResourceCatalog, ResourceId, RouteArbiter, RouteDemand,
    RouteEndpointId, RouteLink, ServiceModel, Tick, TransferTemplate, WorkAmount, WorkRate,
};

impl ResourceCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn resource_count(&self) -> usize {
        self.resources.len()
    }

    pub fn contains(&self, resource: ResourceId) -> bool {
        self.resources.contains_key(&resource)
    }

    pub fn resource_ids(&self) -> impl Iterator<Item = ResourceId> + '_ {
        self.resources.keys().copied()
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        self.validate_entries(None)
    }

    pub fn validate_at(&self, now: Tick) -> Result<(), EngineV2Error> {
        if self.advance_frontier != now {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource catalog advance frontier {} does not match scheduler tick {}",
                self.advance_frontier.raw(),
                now.raw()
            )));
        }
        self.validate_entries(Some(now))
    }

    pub(super) fn validate_entries(&self, now: Option<Tick>) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_full_catalog_scan();
        let mut arbiter_allocations = 0_usize;
        for (resource, entry) in &self.resources {
            #[cfg(test)]
            record_resource_entry_visit();
            if entry.arbiter.resource_id() != *resource {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource catalog key {} disagrees with arbiter id {}",
                    resource.0,
                    entry.arbiter.resource_id().0
                )));
            }
            match now {
                Some(now) => entry.arbiter.validate_at(now)?,
                None => entry.arbiter.validate()?,
            }
            arbiter_allocations = arbiter_allocations
                .checked_add(entry.arbiter.allocation_count())
                .ok_or(EngineV2Error::IdentityOverflow("resource allocation count"))?;
        }
        for (allocation, owner) in &self.allocation_owners {
            if allocation.0 >= self.next_allocation {
                return Err(EngineV2Error::ModelValidation(format!(
                    "allocation {} is outside the global admission-order frontier",
                    allocation.0
                )));
            }
            if !self.resources.contains_key(&owner.resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "allocation {} names unknown resource {}",
                    allocation.0, owner.resource.0
                )));
            }
            let record = self
                .allocation_record_for_owner(*allocation, *owner)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "allocation {} has no canonical resource record",
                        allocation.0
                    ))
                })?;
            if record.instance != owner.instance {
                return Err(EngineV2Error::ModelValidation(format!(
                    "allocation {} owner instance disagrees with resource record",
                    allocation.0
                )));
            }
        }
        if arbiter_allocations != self.allocation_owners.len() {
            return Err(EngineV2Error::ModelValidation(
                "arbiter allocations and reverse owner mappings differ".to_string(),
            ));
        }
        self.boundary_index.validate_against(&self.resources)?;
        self.active_clock_index.validate_against(&self.resources)?;
        self.capacity_occupancy_index
            .validate_against(&self.resources)?;
        self.lookup_index.validate_against(&self.resources)?;
        Ok(())
    }

    pub(crate) fn validate_projected_at(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        now: Tick,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_full_catalog_scan();
        let mut projected_advance_frontier = self.advance_frontier;
        if applying {
            for operation in operations {
                if projected_advance_frontier != operation.advance_frontier_before {
                    return Err(resource_operation_invariant(
                        "projected resource advance frontiers are not contiguous",
                    ));
                }
                projected_advance_frontier = operation.advance_frontier_after;
            }
        } else {
            for operation in operations.iter().rev() {
                if projected_advance_frontier != operation.advance_frontier_after {
                    return Err(resource_operation_invariant(
                        "reverted resource advance frontiers are not contiguous",
                    ));
                }
                projected_advance_frontier = operation.advance_frontier_before;
            }
        }
        if projected_advance_frontier != now {
            return Err(resource_operation_invariant(
                "projected resource advance frontier does not match scheduler tick",
            ));
        }
        for (resource, current) in &self.resources {
            #[cfg(test)]
            record_arbiter_clone();
            let mut projected = current.clone();
            if applying {
                for effect in operations
                    .iter()
                    .flat_map(|operation| &operation.effects)
                    .filter(|effect| effect.resource == *resource)
                {
                    effect.preflight(&projected, false)?;
                    effect.commit(&mut projected);
                }
            } else {
                for effect in operations
                    .iter()
                    .rev()
                    .flat_map(|operation| operation.effects.iter().rev())
                    .filter(|effect| effect.resource == *resource)
                {
                    effect.preflight(&projected, true)?;
                    effect.revert(&mut projected);
                }
            }
            projected.arbiter.validate_at(now)?;
        }
        Ok(())
    }

    pub fn insert_capacity(
        &mut self,
        resource: ResourceId,
        capacity: CapacityVector,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Capacity(CapacityArbiter::new(resource, capacity)),
        )
    }

    pub fn insert_exclusive(&mut self, resource: ResourceId) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Exclusive(ExclusiveServer::new(resource)),
        )
    }

    pub fn insert_replicated(
        &mut self,
        resource: ResourceId,
        lanes: u16,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Replicated(ReplicatedServer::new(resource, lanes)?),
        )
    }

    pub fn insert_divisible(
        &mut self,
        resource: ResourceId,
        capacity: CapacityVector,
        model: ServiceModel,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Divisible(DivisibleServer::new(resource, capacity, model)),
        )
    }

    pub fn insert_preemptive(
        &mut self,
        resource: ResourceId,
        rate: WorkRate,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Preemptive(PreemptiveServer::new(resource, rate)),
        )
    }

    pub fn insert_partitioned(
        &mut self,
        resource: ResourceId,
        partitions: Vec<PartitionSpec>,
        topology_version: u64,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Partitioned(PartitionedDevice::new(
                resource,
                partitions,
                topology_version,
            )?),
        )
    }

    pub fn insert_route(
        &mut self,
        resource: ResourceId,
        topology_version: u64,
        links: Vec<RouteLink>,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Route(RouteArbiter::new(resource, topology_version, links)?),
        )
    }

    pub fn insert_route_with_endpoints(
        &mut self,
        resource: ResourceId,
        topology_version: u64,
        endpoints: Vec<RouteEndpointId>,
        links: Vec<RouteLink>,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Route(RouteArbiter::with_endpoints(
                resource,
                topology_version,
                endpoints,
                links,
            )?),
        )
    }

    pub fn insert_buffer(
        &mut self,
        resource: ResourceId,
        capacity: usize,
        policy: BufferOverflowPolicy,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Buffer(BufferArbiter::new(resource, capacity, policy)?),
        )
    }

    pub fn insert_batch(
        &mut self,
        resource: ResourceId,
        max_size: usize,
        timeout: DurationTick,
        cost: impl BatchCostFunction + 'static,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Batch(BatchServer::new(
                resource,
                max_size,
                timeout,
                Box::new(cost),
            )?),
        )
    }

    pub fn insert_additive_batch(
        &mut self,
        resource: ResourceId,
        max_size: usize,
        timeout: DurationTick,
    ) -> Result<(), EngineV2Error> {
        self.insert_batch(resource, max_size, timeout, AdditiveBatchCost)
    }

    #[cfg(test)]
    pub(crate) fn insert_event_driven_additive_batch(
        &mut self,
        resource: ResourceId,
        max_size: usize,
        timeout: DurationTick,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Batch(BatchServer::with_discipline(
                resource,
                max_size,
                timeout,
                Box::new(AdditiveBatchCost),
                BatchDiscipline::EventDrivenIndependent,
            )?),
        )
    }

    pub fn insert_fixed_batch(
        &mut self,
        resource: ResourceId,
        max_size: usize,
        timeout: DurationTick,
        cost: WorkAmount,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Batch(BatchServer::with_discipline(
                resource,
                max_size,
                timeout,
                Box::new(LinearBatchCost::new(cost, WorkAmount::ZERO, 1)),
                BatchDiscipline::EventDrivenIndependent,
            )?),
        )
    }

    pub fn insert_cohort_batch(
        &mut self,
        resource: ResourceId,
        device: ResourceId,
    ) -> Result<(), EngineV2Error> {
        self.insert_arbiter(
            resource,
            ResourceArbiter::Batch(BatchServer::with_discipline(
                resource,
                usize::MAX,
                DurationTick::ZERO,
                Box::new(LinearBatchCost::new(WorkAmount::ZERO, WorkAmount::ZERO, 1)),
                BatchDiscipline::DrainBeforeRefill { device },
            )?),
        )
    }

    pub fn route_resource(
        &self,
        source: ResourceId,
        destination: ResourceId,
    ) -> Result<ResourceId, EngineV2Error> {
        let source = RouteEndpointId(source.0);
        let destination = RouteEndpointId(destination.0);
        let source_routes = self.lookup_index.routes_by_endpoint.get(&source);
        let destination_routes = self.lookup_index.routes_by_endpoint.get(&destination);
        if let (Some(source_routes), Some(destination_routes)) = (source_routes, destination_routes)
        {
            for resource in source_routes.intersection(destination_routes) {
                #[cfg(test)]
                record_resource_entry_visit();
                let entry = self.resources.get(resource).ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "route lookup index references an unknown resource".to_string(),
                    )
                })?;
                let ResourceArbiter::Route(route) = &entry.arbiter else {
                    return Err(EngineV2Error::ModelValidation(
                        "route lookup index references a non-route resource".to_string(),
                    ));
                };
                if !route.endpoints.contains(&source) || !route.endpoints.contains(&destination) {
                    return Err(EngineV2Error::ModelValidation(
                        "route lookup index references the wrong endpoints".to_string(),
                    ));
                }
                if route.can_reach(source, destination) {
                    return Ok(*resource);
                }
            }
        }
        Err(EngineV2Error::ModelValidation(format!(
            "no route resource connects {} to {}",
            source.0, destination.0
        )))
    }

    pub fn projected_transfer_duration(
        &self,
        transfer: &TransferTemplate,
    ) -> Result<DurationTick, EngineV2Error> {
        let resource = self.route_resource(transfer.source, transfer.destination)?;
        let request = RouteDemand::new(
            RouteEndpointId(transfer.source.0),
            RouteEndpointId(transfer.destination.0),
        )
        .with_transfer(transfer.payload_bytes, transfer.route_policy)
        .with_duration_override(transfer.duration_override);
        match self.resources.get(&resource).map(|entry| &entry.arbiter) {
            Some(ResourceArbiter::Route(route)) => route.projected_transfer_duration(request),
            Some(_) => Err(EngineV2Error::KernelInvariant {
                phase: "route-projection",
                message: format!("resource {} is not a route arbiter", resource.0),
            }),
            None => Err(EngineV2Error::UnknownResource(resource.0.to_string())),
        }
    }

    pub fn cohort_resource(&self, device: ResourceId) -> Result<ResourceId, EngineV2Error> {
        if let Some(resources) = self.lookup_index.cohorts_by_device.get(&device) {
            if let Some(resource) = resources.first() {
                #[cfg(test)]
                record_resource_entry_visit();
                let entry = self.resources.get(resource).ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "cohort lookup index references an unknown resource".to_string(),
                    )
                })?;
                match &entry.arbiter {
                    ResourceArbiter::Batch(BatchServer {
                        discipline: BatchDiscipline::DrainBeforeRefill { device: target },
                        ..
                    }) if *target == device => return Ok(*resource),
                    _ => {
                        return Err(EngineV2Error::ModelValidation(
                            "cohort lookup index references the wrong arbiter".to_string(),
                        ));
                    }
                }
            }
        }
        Err(EngineV2Error::ModelValidation(format!(
            "DQC resource {} has no cohort arbiter",
            device.0
        )))
    }

    pub fn insert_locks(&mut self, resource: ResourceId) -> Result<(), EngineV2Error> {
        self.insert_arbiter(resource, ResourceArbiter::Lock(LockArbiter::new(resource)))
    }
}
