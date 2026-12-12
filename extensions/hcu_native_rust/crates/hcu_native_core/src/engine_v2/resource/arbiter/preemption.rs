use super::{
    resource_operation_invariant, validate_bundle_identity, validate_planned_allocation,
    AdmissionResult, AllocationId, AllocationMappingEdit, AllocationOwner, Arbiter, BTreeMap,
    BTreeSet, EngineV2Error, InstanceId, PreemptionDelta, PreemptiveReplacementIds,
    ResourceArbiter, ResourceBundleOperation, ResourceCatalog, ResourceDemand, ResourceEffect,
    ResourceId, ResourceOperationKind, ResourceOperationOutcome, ResumeDelta, ServiceStatus, Tick,
};

impl ResourceCatalog {
    pub fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        self.boundary_index.minimum()
    }

    // Staged preemption planning exposes the next boundary outside one affected resource.
    #[allow(dead_code)]
    pub(crate) fn next_internal_boundary_excluding(&self, excluded: ResourceId) -> Option<Tick> {
        self.boundary_index.minimum_excluding(excluded)
    }

    pub(crate) fn next_internal_boundary_excluding_set(
        &self,
        excluded: &BTreeSet<ResourceId>,
    ) -> Option<Tick> {
        self.boundary_index.minimum_excluding_set(excluded)
    }

    pub(crate) fn preemption_victims(
        &self,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> Result<Vec<AllocationId>, EngineV2Error> {
        let mut victims = Vec::new();
        let mut resources = BTreeSet::new();
        for demand in demands {
            if !resources.insert(demand.resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource {} appears more than once in a preemption query",
                    demand.resource.0
                )));
            }
            let entry = self
                .resources
                .get(&demand.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(demand.resource.0.to_string()))?;
            entry.ensure_admission_available(demand.resource)?;
            if let Some(victim) = entry.arbiter.preemption_victim(demand, now)? {
                victims.push(victim);
            }
        }
        victims.sort_unstable();
        Ok(victims)
    }

    pub(crate) fn allocation_pause_state(
        &self,
        allocation: AllocationId,
    ) -> Result<Option<bool>, EngineV2Error> {
        let resource = self.resource_for_allocation(allocation)?;
        let entry = self
            .resources
            .get(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        match &entry.arbiter {
            ResourceArbiter::Preemptive(server) => Ok(Some(
                server.service_status(allocation)? == ServiceStatus::Paused,
            )),
            _ => Ok(None),
        }
    }

    pub(crate) fn projected_allocation_pause_state(
        &self,
        operations: &[ResourceBundleOperation],
        applying: bool,
        allocation: AllocationId,
    ) -> Result<Option<bool>, EngineV2Error> {
        let mut paused = if self.allocation_record(allocation).is_some() {
            self.allocation_pause_state(allocation)?
        } else {
            None
        };
        if applying {
            for operation in operations {
                paused = operation.projects_pause_state(allocation, paused, true);
            }
        } else {
            for operation in operations.iter().rev() {
                paused = operation.projects_pause_state(allocation, paused, false);
            }
        }
        Ok(paused)
    }

    // Staged priority policies use this all-or-nothing cross-resource preemption transaction.
    #[allow(dead_code)]
    pub(crate) fn preempt_and_admit_atomic(
        &mut self,
        preempted: &[AllocationId],
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> Result<PreemptionDelta, EngineV2Error> {
        let operation = self
            .prepare_preempt_and_admit_atomic(preempted, instance, demands, now)
            .into_result()?;
        let delta = PreemptionDelta {
            preempted: operation.outcome.preempted.clone(),
            started: operation.outcome.started.clone(),
        };
        self.apply_bundle_operation(&operation)?;
        Ok(delta)
    }

    pub(crate) fn prepare_preempt_and_admit_atomic(
        &self,
        preempted: &[AllocationId],
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> AdmissionResult<ResourceBundleOperation> {
        AdmissionResult::from(
            self.plan_preempt_and_admit_atomic_preflighted(preempted, instance, demands, now),
        )
    }

    pub(crate) fn plan_preempt_and_admit_atomic(
        &self,
        preempted: &[AllocationId],
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        self.prepare_preempt_and_admit_atomic(preempted, instance, demands, now)
            .into_result()
    }

    pub(super) fn plan_preempt_and_admit_atomic_preflighted(
        &self,
        preempted: &[AllocationId],
        instance: InstanceId,
        demands: &[ResourceDemand],
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        if preempted.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "preemptive admission requires at least one victim".to_string(),
            ));
        }
        let demand_count = u64::try_from(demands.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
        let next_allocation_after = self
            .next_allocation
            .checked_add(demand_count)
            .ok_or(EngineV2Error::IdentityOverflow("allocation"))?;
        let mut victim_resources = BTreeMap::new();
        for allocation in preempted {
            let resource = self.resource_for_allocation(*allocation)?;
            if victim_resources.insert(resource, *allocation).is_some() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "more than one preemption victim targets resource {}",
                    resource.0
                )));
            }
        }

        let mut seen_demands = BTreeSet::new();
        for demand in demands {
            if !seen_demands.insert(demand.resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource {} appears more than once in a preemptive bundle",
                    demand.resource.0
                )));
            }
        }

        let mut canonical = (0..demands.len()).collect::<Vec<_>>();
        canonical.sort_by_key(|index| demands[*index].resource);
        for &index in &canonical {
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical preemptive index is out of bounds")
            })?;
            if !self.resources.contains_key(&demand.resource) {
                return Err(EngineV2Error::UnknownResource(
                    demand.resource.0.to_string(),
                ));
            }
        }
        for resource in victim_resources.keys() {
            if !seen_demands.contains(resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "preempted resource {} has no replacement demand",
                    resource.0
                )));
            }
        }
        for &index in &canonical {
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical preemptive index is out of bounds")
            })?;
            self.resources
                .get(&demand.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(demand.resource.0.to_string()))?
                .arbiter
                .validate_admission(demand)?;
        }

        let mut effects = (0..demands.len()).map(|_| None).collect::<Vec<_>>();
        let mut mappings = (0..demands.len()).map(|_| None).collect::<Vec<_>>();
        let mut boundary_overrides = BTreeMap::new();
        let mut started = (0..demands.len()).map(|_| None).collect::<Vec<_>>();
        let mut first_rejection = None;
        for &index in &canonical {
            let demand = demands.get(index).ok_or_else(|| {
                resource_operation_invariant("canonical preemptive index is out of bounds")
            })?;
            let offset =
                u64::try_from(index).map_err(|_| EngineV2Error::IdentityOverflow("allocation"))?;
            let id = AllocationId(
                self.next_allocation
                    .checked_add(offset)
                    .ok_or(EngineV2Error::IdentityOverflow("allocation"))?,
            );
            let entry = self
                .resources
                .get(&demand.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(demand.resource.0.to_string()))?;
            entry.ensure_admission_available(demand.resource)?;
            let planning_clock = self.planning_clock_at(demand.resource, entry, now)?;
            let result = match victim_resources.get(&demand.resource) {
                Some(victim) => match ResourceEffect::prepare_preemptive_replacement(
                    demand.resource,
                    entry.revision,
                    &entry.arbiter,
                    PreemptiveReplacementIds {
                        preempted: *victim,
                        started: id,
                    },
                    instance,
                    demand,
                    planning_clock.now(),
                ) {
                    Some(result) => result.map(|(allocation, effect, next_boundary)| {
                        (allocation, effect, Some(next_boundary))
                    }),
                    None => Err(resource_operation_invariant(
                        "preemptive arbiter has no direct replacement journal planner",
                    )),
                },
                None => match ResourceEffect::prepare_placement_admission(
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
                },
            };
            match result {
                Ok((mut allocation, mut effect, mut boundary_override)) => {
                    planning_clock.rebase_new_allocation(&mut allocation)?;
                    planning_clock.rebase_effect(&mut effect)?;
                    if let Some(next_boundary) = boundary_override.as_mut() {
                        planning_clock.rebase_boundary(next_boundary)?;
                    }
                    validate_planned_allocation(id, instance, demand.resource, &allocation)?;
                    effects[index] = Some(effect);
                    mappings[index] = Some(AllocationMappingEdit {
                        allocation: id,
                        before: None,
                        after: Some(AllocationOwner::from_allocation(&allocation)),
                    });
                    if let Some(next_boundary) = boundary_override {
                        boundary_overrides.insert(demand.resource, next_boundary);
                    }
                    started[index] = Some(allocation);
                }
                Err(EngineV2Error::AdmissionRejected(rejection)) => {
                    first_rejection.get_or_insert(rejection);
                }
                Err(error) => return Err(error),
            }
        }

        if let Some(rejection) = first_rejection {
            return Err(EngineV2Error::AdmissionRejected(rejection));
        }
        let started = started
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                resource_operation_invariant("canonical preemption omitted an allocation")
            })?;
        let effects = effects
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                resource_operation_invariant("canonical preemption omitted a resource effect")
            })?;
        let mappings = mappings
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                resource_operation_invariant("canonical preemption omitted an allocation mapping")
            })?;
        validate_bundle_identity(instance, &started)?;
        Ok(ResourceBundleOperation {
            kind: ResourceOperationKind::Preempt,
            instance: Some(instance),
            allocations: started.clone(),
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: self.advance_frontier,
            next_allocation_before: self.next_allocation,
            next_allocation_after,
            effects,
            mappings,
            outcome: ResourceOperationOutcome {
                started,
                preempted: preempted.to_vec(),
                next_boundary: self.next_boundary_with_overrides(&boundary_overrides),
                ..ResourceOperationOutcome::default()
            },
        })
    }

    // Staged priority policies resume suspended work through the reversible transition path.
    #[allow(dead_code)]
    pub(crate) fn resume_preempted(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResumeDelta, EngineV2Error> {
        let operation = self.plan_resume_preempted(allocation, now)?;
        self.apply_bundle_operation(&operation)?;
        Ok(ResumeDelta {
            resumed: allocation,
        })
    }

    // Staged priority policies inspect resumability before committing a suspended allocation.
    #[allow(dead_code)]
    pub(crate) fn plan_resume_preempted(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        let instance = self
            .allocation_record(allocation)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "allocation {} is not present in the resource catalog",
                    allocation.0
                ))
            })?
            .instance;
        self.plan_resume_preempted_atomic(instance, &[allocation], now)
    }

    pub(crate) fn plan_resume_preempted_atomic(
        &self,
        instance: InstanceId,
        resumed: &[AllocationId],
        now: Tick,
    ) -> Result<ResourceBundleOperation, EngineV2Error> {
        if resumed.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "preemptive resume requires at least one allocation".to_string(),
            ));
        }
        let mut records = Vec::with_capacity(resumed.len());
        let mut ids = BTreeSet::new();
        let mut resources = BTreeSet::new();
        for allocation in resumed {
            if !ids.insert(*allocation) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "allocation {} appears more than once in a resume bundle",
                    allocation.0
                )));
            }
            let record = self
                .allocation_record(*allocation)
                .cloned()
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "allocation {} is not present in the resource catalog",
                        allocation.0
                    ))
                })?;
            if record.instance != instance {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resume allocation {} belongs to instance {}, not {}",
                    allocation.0, record.instance.0, instance.0
                )));
            }
            if !resources.insert(record.resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resume bundle has more than one allocation on resource {}",
                    record.resource.0
                )));
            }
            records.push(record);
        }
        records.sort_by_key(|record| record.resource);

        let mut effects = Vec::with_capacity(records.len());
        let mut boundary_overrides = BTreeMap::new();
        let mut resumed_ids = Vec::with_capacity(records.len());
        for record in &records {
            let entry = self
                .resources
                .get(&record.resource)
                .ok_or_else(|| EngineV2Error::UnknownResource(record.resource.0.to_string()))?;
            entry.ensure_admission_available(record.resource)?;
            let planning_clock = self.planning_clock_at(record.resource, entry, now)?;
            let (actual, mut effect, mut next_boundary) =
                ResourceEffect::prepare_preemptive_resume(
                    record.resource,
                    entry.revision,
                    &entry.arbiter,
                    record.id,
                    planning_clock.now(),
                )
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "resource {} does not support preemptive resume",
                        record.resource.0
                    ))
                })??;
            planning_clock.rebase_effect(&mut effect)?;
            planning_clock.rebase_boundary(&mut next_boundary)?;
            if actual != record.id {
                return Err(resource_operation_invariant(
                    "resume outcome does not match its requested allocation",
                ));
            }
            effects.push(effect);
            boundary_overrides.insert(record.resource, next_boundary);
            resumed_ids.push(actual);
        }

        Ok(ResourceBundleOperation {
            kind: ResourceOperationKind::Resume,
            instance: Some(instance),
            allocations: records,
            advance_frontier_before: self.advance_frontier,
            advance_frontier_after: self.advance_frontier,
            next_allocation_before: self.next_allocation,
            next_allocation_after: self.next_allocation,
            effects,
            mappings: Vec::new(),
            outcome: ResourceOperationOutcome {
                resumed: resumed_ids,
                next_boundary: self.next_boundary_with_overrides(&boundary_overrides),
                ..ResourceOperationOutcome::default()
            },
        })
    }
}
