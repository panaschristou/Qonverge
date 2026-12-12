use super::{
    duration_ticks, BTreeMap, BTreeSet, BatchFormationProvenance, EngineV2Error, InstanceId, JobId,
    NodeTemplate, OwnershipRecord, ResourceEligibility, ResourceId, RuntimeInstance,
    SchedulerState, TemplateId,
};

impl SchedulerState {
    pub fn projected_resource_work_ticks(
        &self,
        resource: ResourceId,
    ) -> Result<u128, EngineV2Error> {
        if !self.resources.contains(resource) {
            return Err(EngineV2Error::UnknownResource(resource.0.to_string()));
        }
        self.projected_resource_work_ticks_by_resource()?
            .get(&resource)
            .copied()
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
    }

    pub fn projected_resource_work_ticks_by_resource(
        &self,
    ) -> Result<BTreeMap<ResourceId, u128>, EngineV2Error> {
        let mut ticks = self
            .resources
            .resource_ids()
            .map(|resource| (resource, 0_u128))
            .collect::<BTreeMap<_, _>>();
        let ownerships = self.protected_service_ownership_index();
        let active_batches = self.active_batches_by_member()?;

        for ready in self.ready.0.values() {
            let runtime = self
                .instances
                .0
                .get(&ready.instance)
                .ok_or(EngineV2Error::UnknownInstance(ready.instance.0))?;
            if let Some((queued_resources, duration)) =
                self.queued_resource_work(runtime, &ownerships)?
            {
                for resource in queued_resources {
                    Self::add_projected_resource_work(&mut ticks, resource, duration)?;
                }
            }
        }

        let mut counted_batches = BTreeSet::new();
        for running in self.running.0.values() {
            let runtime = self
                .instances
                .0
                .get(&running.instance)
                .ok_or(EngineV2Error::UnknownInstance(running.instance.0))?;
            if let Some(batch) = active_batches.get(&running.instance).copied() {
                if counted_batches.insert(batch.key) {
                    Self::add_projected_resource_work(
                        &mut ticks,
                        batch.controller,
                        self.active_batch_remainder_ticks(batch)?,
                    )?;
                }
                continue;
            }
            let Some(resources) = self.operation_resources(runtime, &ownerships)? else {
                continue;
            };
            if resources.is_empty() {
                continue;
            }
            let duration = if self.is_unformed_batch_member(runtime)? {
                self.operation_duration_ticks(runtime)?
            } else {
                self.running_remainder_ticks(running.instance)?
            };
            for resource in resources {
                Self::add_projected_resource_work(&mut ticks, resource, duration)?;
            }
        }
        Ok(ticks)
    }

    pub(super) fn add_projected_resource_work(
        projected: &mut BTreeMap<ResourceId, u128>,
        resource: ResourceId,
        duration: u128,
    ) -> Result<(), EngineV2Error> {
        let ticks = projected
            .get_mut(&resource)
            .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))?;
        *ticks = ticks
            .checked_add(duration)
            .ok_or(EngineV2Error::TickOverflow)?;
        Ok(())
    }

    pub(super) fn protected_service_ownership_index(
        &self,
    ) -> BTreeMap<(JobId, TemplateId), Vec<&OwnershipRecord>> {
        let mut index = BTreeMap::new();
        for record in self.ownerships.0.values() {
            for service in &record.service_templates {
                index
                    .entry((record.key.job, *service))
                    .or_insert_with(Vec::new)
                    .push(record);
            }
        }
        index
    }

    pub(super) fn active_batches_by_member(
        &self,
    ) -> Result<BTreeMap<InstanceId, &BatchFormationProvenance>, EngineV2Error> {
        let mut index = BTreeMap::new();
        for batch in self.batch_formations.0.values() {
            for member in &batch.members {
                if index.insert(*member, batch).is_some() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "work-projection",
                        message: format!(
                            "instance {} belongs to multiple active batches",
                            member.0
                        ),
                    });
                }
            }
        }
        Ok(index)
    }

    pub(super) fn active_batch_remainder_ticks(
        &self,
        batch: &BatchFormationProvenance,
    ) -> Result<u128, EngineV2Error> {
        let anchor = self
            .batch_completion_anchors
            .0
            .get(&batch.key)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "active batch {} has no completion anchor",
                    batch.key.batch.0
                ),
            })?;
        if anchor.members != batch.members
            || anchor.events.len() != batch.members.len()
            || anchor
                .events
                .iter()
                .any(|event| event.key.at != batch.completion_at || !self.events.contains(event))
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "active batch {} has noncanonical completion authority",
                    batch.key.batch.0
                ),
            });
        }
        duration_ticks(batch.completion_at.checked_duration_since(self.now)?)
    }

    pub(super) fn is_unformed_batch_member(
        &self,
        runtime: &RuntimeInstance,
    ) -> Result<bool, EngineV2Error> {
        Ok(matches!(
            self.program.template(runtime.template)?,
            NodeTemplate::Operation(operation)
                if operation.scheduling.class == crate::engine_v2::CandidateClass::Batch
        ))
    }

    pub(super) fn queued_resource_work(
        &self,
        runtime: &RuntimeInstance,
        ownerships: &BTreeMap<(JobId, TemplateId), Vec<&OwnershipRecord>>,
    ) -> Result<Option<(BTreeSet<ResourceId>, u128)>, EngineV2Error> {
        match self.program.template(runtime.template)? {
            NodeTemplate::Operation(_) => Ok(Some((
                self.operation_resources(runtime, ownerships)?
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "work-projection",
                        message: format!("instance {} lost operation authority", runtime.id.0),
                    })?,
                self.operation_duration_ticks(runtime)?,
            ))),
            NodeTemplate::Acquire(_) => Ok(Some((
                BTreeSet::from([self.queued_acquire_resource(runtime)?]),
                self.first_protected_service_duration_ticks(runtime)?,
            ))),
            _ => Ok(None),
        }
    }

    pub(super) fn queued_acquire_resource(
        &self,
        runtime: &RuntimeInstance,
    ) -> Result<ResourceId, EngineV2Error> {
        match self.program.acquire_eligibility(runtime.template)? {
            ResourceEligibility::Exact(resource) => Ok(resource),
            ResourceEligibility::SameBase { candidates, .. } => {
                let resource = self.bound_instance_resource(runtime.id).ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "work-projection",
                        message: format!(
                            "same-base acquire instance {} has no canonical binding",
                            runtime.id.0
                        ),
                    }
                })?;
                if !candidates.contains(&resource) {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "work-projection",
                        message: format!(
                            "same-base acquire instance {} is bound outside its candidates",
                            runtime.id.0
                        ),
                    });
                }
                self.validate_instance_binding(runtime, Some(resource), |identity, base| {
                    self.bound_resource_in_scope(identity.job, &identity.scope, base)
                })?;
                Ok(resource)
            }
            ResourceEligibility::StaticDemands => Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "acquire instance {} has invalid static-demand eligibility",
                    runtime.id.0
                ),
            }),
        }
    }

    pub(super) fn first_protected_service_duration_ticks(
        &self,
        runtime: &RuntimeInstance,
    ) -> Result<u128, EngineV2Error> {
        let service = self
            .program
            .dqc_lifecycle(runtime.template)?
            .services
            .first()
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "protected acquire {} has no first service",
                    runtime.template.0
                ),
            })?;
        let NodeTemplate::Operation(operation) = self.program.template(*service)? else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "protected lifecycle service {} is not an operation",
                    service.0
                ),
            });
        };
        duration_ticks(
            operation
                .effective_scalars_at(runtime.identity.iteration)?
                .1,
        )
    }

    pub(super) fn operation_duration_ticks(
        &self,
        runtime: &RuntimeInstance,
    ) -> Result<u128, EngineV2Error> {
        let NodeTemplate::Operation(operation) = self.program.template(runtime.template)? else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!("instance {} is not an operation", runtime.id.0),
            });
        };
        duration_ticks(
            operation
                .effective_scalars_at(runtime.identity.iteration)?
                .1,
        )
    }

    pub(super) fn operation_resources(
        &self,
        runtime: &RuntimeInstance,
        ownerships: &BTreeMap<(JobId, TemplateId), Vec<&OwnershipRecord>>,
    ) -> Result<Option<BTreeSet<ResourceId>>, EngineV2Error> {
        let NodeTemplate::Operation(operation) = self.program.template(runtime.template)? else {
            return Ok(None);
        };
        if operation.scheduling.resource == crate::engine_v2::ResourceClass::Dqc
            && operation.scheduling.demands.is_empty()
        {
            let lifecycle = self.program.dqc_lifecycle(runtime.template)?;
            let mut matches = ownerships
                .get(&(runtime.identity.job, runtime.template))
                .into_iter()
                .flat_map(|records| records.iter().copied())
                .filter(|record| {
                    record.key.authorizes_service_identity(&runtime.identity)
                        && record.acquire_template == lifecycle.acquire
                        && record.service_templates == lifecycle.services
                        && record.release_template == lifecycle.release
                });
            let resource = matches.next().map(|record| record.key.device);
            if matches.next().is_some() {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "work-projection",
                    message: format!(
                        "protected DQC instance {} has ambiguous ownership",
                        runtime.id.0
                    ),
                });
            }
            let resource = resource.ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!("protected DQC instance {} has no ownership", runtime.id.0),
            })?;
            if !self.resources.contains(resource) {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "work-projection",
                    message: format!(
                        "operation instance {} references unknown resource {}",
                        runtime.id.0, resource.0
                    ),
                });
            }
            return Ok(Some(BTreeSet::from([resource])));
        }
        operation
            .scheduling
            .eligibility
            .validate(&operation.scheduling.demands)?;
        if let Some(demand) = operation
            .scheduling
            .demands
            .iter()
            .find(|demand| !self.resources.contains(demand.resource))
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "operation instance {} references unknown resource {}",
                    runtime.id.0, demand.resource.0
                ),
            });
        }
        let mut resources = operation
            .scheduling
            .demands
            .iter()
            .skip(1)
            .filter(|demand| demand.batch.is_none())
            .map(|demand| demand.resource)
            .collect::<BTreeSet<_>>();
        match &operation.scheduling.eligibility {
            ResourceEligibility::StaticDemands => {
                if let Some(principal) = operation
                    .scheduling
                    .demands
                    .first()
                    .filter(|demand| demand.batch.is_none())
                {
                    resources.insert(principal.resource);
                }
            }
            ResourceEligibility::Exact(resource) => {
                resources.insert(*resource);
            }
            ResourceEligibility::SameBase { .. } => {
                let resource = self.bound_instance_resource(runtime.id).ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "work-projection",
                        message: format!(
                            "same-base instance {} has no canonical binding",
                            runtime.id.0
                        ),
                    }
                })?;
                self.validate_instance_binding(runtime, Some(resource), |identity, base| {
                    self.bound_resource_in_scope(identity.job, &identity.scope, base)
                })?;
                resources.insert(resource);
            }
        }
        if let Some(resource) = resources
            .iter()
            .find(|resource| !self.resources.contains(**resource))
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "operation instance {} references unknown resource {}",
                    runtime.id.0, resource.0
                ),
            });
        }
        Ok(Some(resources))
    }

    pub(super) fn running_remainder_ticks(
        &self,
        instance: InstanceId,
    ) -> Result<u128, EngineV2Error> {
        let completions = self.events.completion_keys(instance).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!("running instance {} has no completion event", instance.0),
            }
        })?;
        if completions.len() != 1 {
            return Err(EngineV2Error::KernelInvariant {
                phase: "work-projection",
                message: format!(
                    "running instance {} has multiple completion events",
                    instance.0
                ),
            });
        }
        let completion = completions.first().expect("unique completion key exists");
        duration_ticks(completion.at.checked_duration_since(self.now)?)
    }
}
