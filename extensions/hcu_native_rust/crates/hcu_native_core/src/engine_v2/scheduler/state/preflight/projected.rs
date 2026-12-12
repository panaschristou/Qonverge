use super::super::{
    delta_invariant, executable_index_invariant, projected_edit_value, BTreeMap, BTreeSet,
    DurationTick, EngineV2Error, InstanceId, InstanceStatus, NodeTemplate, OwnershipRecord,
    ReadyEntry, ResourceBindingKey, ResourceEligibility, ResourceId, RunningEntry, RuntimeInstance,
    SchedulerState, TransitionDelta,
};
#[cfg(test)]
use super::super::{record_scheduler_preflight_footprint, SequenceClaimProjection};
use crate::engine_v2::qec::QecPhase;

// Callers validate edit endpoints first, so repeated-key changes telescope exactly.
fn project_allocation_count(
    mut count: usize,
    changes: impl Iterator<Item = (usize, usize)>,
    underflow_error: &'static str,
    overflow_error: &'static str,
) -> Result<usize, EngineV2Error> {
    for (before, after) in changes {
        count = count
            .checked_sub(before)
            .ok_or_else(|| delta_invariant(underflow_error))?;
        count = count
            .checked_add(after)
            .ok_or(EngineV2Error::IdentityOverflow(overflow_error))?;
    }
    Ok(count)
}

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_diagnostics(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let mut counts = BTreeMap::<crate::engine_v2::BoundaryReason, u64>::new();
        for reason in delta.diagnostic_reasons() {
            let count = counts.entry(reason.clone()).or_default();
            *count = count
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        }
        for (reason, change) in counts {
            let current = self
                .diagnostics
                .boundary_reasons
                .get(&reason)
                .copied()
                .unwrap_or(0);
            if applying {
                current
                    .checked_add(change)
                    .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
            } else if current < change {
                return Err(delta_invariant("missing boundary diagnostic"));
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_projected_invariants(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        validate_projected_resources: bool,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.projected_invariant_entries += 1;
            footprint.instance_store_visits += self.instances.0.len();
            footprint.ready_store_visits += self.ready.0.len();
            footprint.running_store_visits += self.running.0.len();
            footprint.ownership_store_visits += self.ownerships.0.len();
            footprint.resource_binding_store_visits += self.resource_bindings.len();
            footprint.instance_binding_store_visits += self.instance_bindings.len();
        });
        let projected_structural_sticky_binding_store =
            (!delta.structural_sticky_bindings.is_empty())
                .then(|| {
                    self.structural_sticky_bindings
                        .projected(&delta.structural_sticky_bindings, applying)
                })
                .transpose()?;
        let projected_structural_sticky_bindings = projected_structural_sticky_binding_store
            .as_ref()
            .unwrap_or(&self.structural_sticky_bindings);
        for key in self
            .resource_bindings
            .keys()
            .cloned()
            .chain(delta.resource_bindings.iter().map(|edit| edit.key.clone()))
            .collect::<BTreeSet<_>>()
        {
            let scalar = projected_edit_value(
                &self.resource_bindings,
                &delta.resource_bindings,
                key.clone(),
                applying,
                |edit| edit.key.clone(),
                |edit| (&edit.before, &edit.after),
            );
            if scalar.is_some()
                && projected_structural_sticky_bindings
                    .binding_in_scope(key.job, &key.scope, &key.base)?
                    .is_some()
            {
                return Err(delta_invariant(
                    "projected scalar and compact sticky resource bindings overlap",
                ));
            }
        }
        let mut touched = delta
            .instances
            .iter()
            .map(|edit| edit.instance)
            .chain(delta.ready.iter().map(|edit| edit.instance))
            .chain(delta.running.iter().map(|edit| edit.instance))
            .chain(delta.instance_bindings.iter().map(|edit| edit.instance))
            .collect::<BTreeSet<_>>();
        touched.extend(self.instances.0.keys().copied());
        if !delta.resource_bindings.is_empty() {
            touched.extend(self.instance_bindings.keys().copied());
        }
        for (_, before, after) in delta
            .resource_operations
            .iter()
            .flat_map(|operation| operation.allocation_mapping_endpoints())
        {
            touched.extend(
                before
                    .into_iter()
                    .chain(after)
                    .map(|(_, instance, _)| instance),
            );
        }

        for id in touched.iter().copied() {
            let instance = projected_edit_value(
                &self.instances.0,
                &delta.instances,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let ready = projected_edit_value(
                &self.ready.0,
                &delta.ready,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let running = projected_edit_value(
                &self.running.0,
                &delta.running,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let binding = projected_edit_value(
                &self.instance_bindings,
                &delta.instance_bindings,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );

            if let Some(ready) = &ready {
                let canonical_membership = match (instance.as_ref(), running.as_ref()) {
                    (Some(runtime), None) => runtime.status == InstanceStatus::Queued,
                    (Some(runtime), Some(running)) if runtime.status == InstanceStatus::Running => {
                        self.projected_allocation_bundle_is_paused(
                            &running.allocations,
                            &delta.resource_operations,
                            applying,
                        )?
                    }
                    _ => false,
                };
                if ready.instance != id || !canonical_membership {
                    return Err(delta_invariant(
                        "projected ready membership violates scheduler invariants",
                    ));
                }
            }
            if let Some(running) = &running {
                if running.instance != id
                    || instance
                        .as_ref()
                        .is_none_or(|runtime| runtime.status != InstanceStatus::Running)
                    || running
                        .allocations
                        .iter()
                        .any(|allocation| allocation.instance != id)
                {
                    return Err(delta_invariant(
                        "projected running ownership violates scheduler invariants",
                    ));
                }
                for allocation in &running.allocations {
                    let mut record = self.resources.allocation_record(allocation.id).cloned();
                    if applying {
                        for operation in &delta.resource_operations {
                            record =
                                operation.project_allocation_record(allocation.id, record, true);
                        }
                    } else {
                        for operation in delta.resource_operations.iter().rev() {
                            record =
                                operation.project_allocation_record(allocation.id, record, false);
                        }
                    }
                    if record.as_ref() != Some(allocation) {
                        return Err(delta_invariant(
                            "projected running allocation diverges from canonical resource record",
                        ));
                    }
                }
                let paused = self.projected_allocation_bundle_is_paused(
                    &running.allocations,
                    &delta.resource_operations,
                    applying,
                )?;
                if ready.is_some() != paused {
                    return Err(delta_invariant(
                        "projected running pause state diverges from the policy frontier",
                    ));
                }
                let has_preemptive_service = self
                    .projected_allocation_bundle_has_preemptive_service(
                        &running.allocations,
                        &delta.resource_operations,
                        applying,
                    )?;
                if has_preemptive_service
                    && running.service_started_at.is_some()
                    && paused != running.active_since.is_none()
                {
                    return Err(delta_invariant(
                        "projected running pause state diverges from its active-time journal",
                    ));
                }
                if running.active_service_ticks != DurationTick::ZERO
                    && running.service_started_at.is_none()
                {
                    return Err(delta_invariant(
                        "projected running active service lacks a service origin",
                    ));
                }
                if validate_projected_resources {
                    if let Some(runtime) = &instance {
                        if let NodeTemplate::Transfer(transfer) =
                            self.program.template(runtime.template)?
                        {
                            let route = self
                                .resources
                                .route_resource(transfer.source, transfer.destination)?;
                            let route_allocations = running
                                .allocations
                                .iter()
                                .filter(|allocation| allocation.resource == route)
                                .collect::<Vec<_>>();
                            let [allocation] = route_allocations.as_slice() else {
                                return Err(delta_invariant(
                                    "projected transfer does not own one canonical route allocation",
                                ));
                            };
                            self.resources.validate_projected_transfer_allocation(
                                &delta.resource_operations,
                                applying,
                                allocation,
                                transfer,
                            )?;
                            let buffer_allocations = running
                                .allocations
                                .iter()
                                .filter(|allocation| allocation.resource != route)
                                .collect::<Vec<_>>();
                            let qec_transfer = self
                                .program
                                .qec_phase(runtime.template)
                                .is_some_and(|(_, phase)| {
                                    matches!(
                                        phase,
                                        QecPhase::SyndromeTransfer | QecPhase::FeedbackTransfer
                                    )
                                });
                            if !buffer_allocations.is_empty() {
                                let [buffer] = buffer_allocations.as_slice() else {
                                    return Err(delta_invariant(
                                        "projected QEC transfer has multiple buffer allocations",
                                    ));
                                };
                                if !qec_transfer {
                                    return Err(delta_invariant(
                                        "projected non-QEC transfer owns a buffer allocation",
                                    ));
                                }
                                self.resources.validate_projected_buffer_allocation(
                                    &delta.resource_operations,
                                    applying,
                                    buffer,
                                    None,
                                )?;
                            }
                        }
                    }
                }
            }
            if let Some(instance) = &instance {
                self.validate_runtime_instance(id, instance)?;
                if (instance.status == InstanceStatus::Queued && ready.is_none())
                    || (instance.status == InstanceStatus::Running && running.is_none())
                {
                    return Err(delta_invariant(
                        "projected instance status lacks canonical ownership",
                    ));
                }
                self.validate_instance_binding(instance, binding, |identity, base| {
                    let key =
                        ResourceBindingKey::in_scope(identity.job, identity.scope.clone(), base);
                    projected_edit_value(
                        &self.resource_bindings,
                        &delta.resource_bindings,
                        key.clone(),
                        applying,
                        |edit| edit.key.clone(),
                        |edit| (&edit.before, &edit.after),
                    )
                    .or_else(|| {
                        projected_structural_sticky_bindings
                            .binding_in_scope(identity.job, &identity.scope, base)
                            .ok()
                            .flatten()
                    })
                })?;
            } else if binding.is_some() {
                return Err(delta_invariant(
                    "projected instance binding has no runtime instance",
                ));
            }
        }

        for key in self
            .resource_bindings
            .keys()
            .cloned()
            .chain(delta.resource_bindings.iter().map(|edit| edit.key.clone()))
            .collect::<BTreeSet<_>>()
        {
            let Some(resource) = projected_edit_value(
                &self.resource_bindings,
                &delta.resource_bindings,
                key.clone(),
                applying,
                |edit| edit.key.clone(),
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            let owned = self
                .instances
                .0
                .keys()
                .copied()
                .chain(delta.instances.iter().map(|edit| edit.instance))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .filter_map(|id| {
                    projected_edit_value(
                        &self.instances.0,
                        &delta.instances,
                        id,
                        applying,
                        |edit| edit.instance,
                        |edit| (&edit.before, &edit.after),
                    )
                })
                .any(|instance| {
                    let concrete_binding = projected_edit_value(
                        &self.instance_bindings,
                        &delta.instance_bindings,
                        instance.id,
                        applying,
                        |edit| edit.instance,
                        |edit| (&edit.before, &edit.after),
                    );
                    self.runtime_owns_sticky_binding(&instance, concrete_binding, &key, resource)
                });
            if !owned {
                return Err(delta_invariant(
                    "projected sticky resource binding has no matching materialized runtime owner",
                ));
            }
        }

        let mut projected_ownership_lanes = BTreeSet::new();
        for key in self
            .ownerships
            .0
            .keys()
            .cloned()
            .chain(delta.ownerships.iter().map(|edit| edit.key.clone()))
            .collect::<BTreeSet<_>>()
        {
            let Some(record) = projected_edit_value(
                &self.ownerships.0,
                &delta.ownerships,
                key.clone(),
                applying,
                |edit| edit.key.clone(),
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            if record.key != key || record.template.device() != key.device {
                return Err(delta_invariant("projected ownership key is invalid"));
            }
            let lifecycle = self.program.dqc_lifecycle(record.acquire_template)?;
            let projected_next_queue =
                delta
                    .queue_sequence
                    .as_ref()
                    .map_or(self.next_queue_sequence, |change| {
                        if applying {
                            change.after
                        } else {
                            change.before
                        }
                    });
            let projected_now = delta.time.as_ref().map_or(self.now, |change| {
                if applying {
                    change.after
                } else {
                    change.before
                }
            });
            let owner = projected_edit_value(
                &self.instances.0,
                &delta.instances,
                record.owner_instance,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            )
            .ok_or_else(|| delta_invariant("projected ownership has no acquire runtime"))?;
            let NodeTemplate::Acquire(acquire) = self.program.template(lifecycle.acquire)? else {
                return Err(delta_invariant(
                    "projected lifecycle acquire endpoint changed",
                ));
            };
            let NodeTemplate::Release(release) = self.program.template(lifecycle.release)? else {
                return Err(delta_invariant(
                    "projected lifecycle release endpoint changed",
                ));
            };
            if lifecycle.acquire != record.acquire_template
                || lifecycle.services != record.service_templates
                || lifecycle.release != record.release_template
                || !key.matches_identity(&owner.identity)
                || owner.template != lifecycle.acquire
                || !matches!(
                    owner.status,
                    InstanceStatus::Running | InstanceStatus::Completed
                )
                || !acquire
                    .ownership
                    .same_contract_ignoring_device(&record.template)
                || !release
                    .ownership
                    .same_contract_ignoring_device(&record.template)
                || record
                    .allocations
                    .first()
                    .map(|allocation| allocation.resource)
                    != Some(key.device)
                || record.service_queues.is_empty()
                || !record
                    .service_queues
                    .contains_key(&record.service_templates[0])
                || record
                    .service_queues
                    .keys()
                    .any(|service| !record.service_templates.contains(service))
                || record.service_queues.values().any(|queue| {
                    queue.enqueued_at > projected_now || queue.sequence >= projected_next_queue
                })
                || !projected_ownership_lanes.insert((key.device, record.public_lane))
            {
                return Err(delta_invariant(
                    "projected ownership diverges from its exact lifecycle",
                ));
            }
            if validate_projected_resources {
                self.resources.validate_projected_ownership_bundle(
                    (&delta.resource_operations, applying),
                    &record.template,
                    record.owner_instance,
                    owner.identity,
                    owner.status,
                    &record.allocations,
                )?;
            }
            for allocation in &record.allocations {
                let mut projected = self.resources.allocation_record(allocation.id).cloned();
                if applying {
                    for operation in &delta.resource_operations {
                        projected =
                            operation.project_allocation_record(allocation.id, projected, true);
                    }
                } else {
                    for operation in delta.resource_operations.iter().rev() {
                        projected =
                            operation.project_allocation_record(allocation.id, projected, false);
                    }
                }
                if allocation.instance != record.owner_instance
                    || projected.as_ref() != Some(allocation)
                {
                    return Err(delta_invariant(
                        "projected ownership allocation diverges from canonical resource record",
                    ));
                }
            }
        }

        for instance in self
            .instances
            .0
            .keys()
            .copied()
            .chain(delta.instances.iter().map(|edit| edit.instance))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|id| {
                projected_edit_value(
                    &self.instances.0,
                    &delta.instances,
                    id,
                    applying,
                    |edit| edit.instance,
                    |edit| (&edit.before, &edit.after),
                )
            })
        {
            if !matches!(
                instance.status,
                InstanceStatus::Queued | InstanceStatus::Running
            ) {
                continue;
            }
            let protected_service = match self.program.template(instance.template)? {
                NodeTemplate::Operation(operation) => {
                    operation.scheduling.resource == crate::engine_v2::ResourceClass::Dqc
                        && operation.scheduling.demands.is_empty()
                }
                _ => false,
            };
            let protected_release = matches!(
                self.program.template(instance.template)?,
                NodeTemplate::Release(_)
            );
            if !protected_service && !protected_release {
                continue;
            }
            let lifecycle = self.program.dqc_lifecycle(instance.template)?;
            let mut matches = 0_usize;
            let mut matching_queue = None;
            for key in self
                .ownerships
                .0
                .keys()
                .cloned()
                .chain(delta.ownerships.iter().map(|edit| edit.key.clone()))
                .collect::<BTreeSet<_>>()
            {
                let Some(record) = projected_edit_value(
                    &self.ownerships.0,
                    &delta.ownerships,
                    key,
                    applying,
                    |edit| edit.key.clone(),
                    |edit| (&edit.before, &edit.after),
                ) else {
                    continue;
                };
                let identity_matches = if protected_service {
                    record.key.authorizes_service_identity(&instance.identity)
                } else {
                    record.key.matches_identity(&instance.identity)
                };
                if identity_matches
                    && record.acquire_template == lifecycle.acquire
                    && record.service_templates == lifecycle.services
                    && record.release_template == lifecycle.release
                {
                    matches = matches
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow(
                            "projected ownership matches",
                        ))?;
                    matching_queue = record.service_queues.get(&instance.template).copied();
                }
            }
            if matches != 1 {
                return Err(delta_invariant(
                    "projected protected endpoint lacks one active ownership",
                ));
            }
            if instance.status == InstanceStatus::Running
                && matches!(
                    self.program.template(instance.template)?,
                    NodeTemplate::Operation(_)
                )
            {
                let running = projected_edit_value(
                    &self.running.0,
                    &delta.running,
                    instance.id,
                    applying,
                    |edit| edit.instance,
                    |edit| (&edit.before, &edit.after),
                )
                .ok_or_else(|| delta_invariant("projected protected service is not running"))?;
                if matching_queue != running.public_queue {
                    return Err(delta_invariant(
                        "projected protected service queue identity diverges from ownership",
                    ));
                }
            }
        }

        let projected_qec_buffer_tokens = if delta.qec_buffer_tokens.is_empty() {
            None
        } else {
            Some(self.qec.projected_buffer_tokens(
                &self.program,
                &delta.qec_buffer_tokens,
                applying,
            )?)
        };
        if validate_projected_resources {
            if let Some(tokens) = projected_qec_buffer_tokens.as_ref() {
                for token in tokens.values() {
                    self.resources.validate_projected_buffer_allocation(
                        &delta.resource_operations,
                        applying,
                        token.allocation(),
                        Some(token.token()),
                    )?;
                }
            } else {
                for token in self.qec.active_buffer_tokens() {
                    self.resources.validate_projected_buffer_allocation(
                        &delta.resource_operations,
                        applying,
                        token.allocation(),
                        Some(token.token()),
                    )?;
                }
            }
        }
        let running_allocations = self.projected_running_allocation_count(delta, applying)?;
        let ownership_allocations = self.projected_ownership_allocation_count(delta, applying)?;
        let qec_buffer_allocations = projected_qec_buffer_tokens
            .as_ref()
            .map_or_else(|| self.qec.buffer_allocation_count(), BTreeMap::len);

        let mut resource_allocations = self.resources.allocation_count();
        if applying {
            for operation in &delta.resource_operations {
                resource_allocations =
                    operation.update_allocation_count(resource_allocations, true)?;
            }
        } else {
            for operation in delta.resource_operations.iter().rev() {
                resource_allocations =
                    operation.update_allocation_count(resource_allocations, false)?;
            }
        }
        if resource_allocations
            != running_allocations
                .checked_add(ownership_allocations)
                .and_then(|count| count.checked_add(qec_buffer_allocations))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "projected allocation count",
                ))?
        {
            return Err(delta_invariant(
                "projected resource allocations diverge from runtime ownership",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn projected_running_allocation_count(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<usize, EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.running_allocation_projections += 1;
        });
        let allocation_len = |running: &Option<RunningEntry>| {
            running
                .as_ref()
                .map_or(0, |running| running.allocations.len())
        };
        if applying {
            project_allocation_count(
                self.running_allocation_count,
                delta
                    .running
                    .iter()
                    .map(|edit| (allocation_len(&edit.before), allocation_len(&edit.after))),
                "running allocation count underflow",
                "running allocation count",
            )
        } else {
            project_allocation_count(
                self.running_allocation_count,
                delta
                    .running
                    .iter()
                    .rev()
                    .map(|edit| (allocation_len(&edit.after), allocation_len(&edit.before))),
                "running allocation count underflow",
                "running allocation count",
            )
        }
    }

    pub(in crate::engine_v2::scheduler::state) fn projected_ownership_allocation_count(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<usize, EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.ownership_allocation_projections += 1;
        });
        let allocation_len = |record: &Option<OwnershipRecord>| {
            record.as_ref().map_or(0, |record| record.allocations.len())
        };
        if applying {
            project_allocation_count(
                self.ownership_allocation_count,
                delta
                    .ownerships
                    .iter()
                    .map(|edit| (allocation_len(&edit.before), allocation_len(&edit.after))),
                "ownership allocation count underflow",
                "ownership allocation count",
            )
        } else {
            project_allocation_count(
                self.ownership_allocation_count,
                delta
                    .ownerships
                    .iter()
                    .rev()
                    .map(|edit| (allocation_len(&edit.after), allocation_len(&edit.before))),
                "ownership allocation count underflow",
                "ownership allocation count",
            )
        }
    }

    pub(in crate::engine_v2) fn ready_resources_for_endpoint(
        &self,
        instance: InstanceId,
        runtime: Option<&RuntimeInstance>,
        ready: Option<&ReadyEntry>,
        binding: Option<ResourceId>,
    ) -> Result<BTreeSet<ResourceId>, EngineV2Error> {
        let Some(ready) = ready else {
            return Ok(BTreeSet::new());
        };
        if ready.instance != instance {
            return Err(executable_index_invariant(
                "ready entry key disagrees with its instance",
            ));
        }
        let runtime = runtime.ok_or_else(|| {
            executable_index_invariant(&format!(
                "ready-resource index for instance {} is missing its runtime instance",
                instance.0
            ))
        })?;
        let eligibility = match self.program.template(runtime.template)? {
            NodeTemplate::Operation(operation) => &operation.scheduling.eligibility,
            NodeTemplate::Acquire(_) => {
                let eligibility = self.program.acquire_eligibility(runtime.template)?;
                return Ok(match eligibility {
                    ResourceEligibility::Exact(resource) => BTreeSet::from([resource]),
                    ResourceEligibility::SameBase { .. } => binding.into_iter().collect(),
                    ResourceEligibility::StaticDemands => BTreeSet::new(),
                });
            }
            _ => return Ok(BTreeSet::new()),
        };
        Ok(match eligibility {
            ResourceEligibility::Exact(resource) => BTreeSet::from([*resource]),
            ResourceEligibility::SameBase { .. } => binding.into_iter().collect(),
            ResourceEligibility::StaticDemands => {
                let NodeTemplate::Operation(operation) = self.program.template(runtime.template)?
                else {
                    unreachable!("operation eligibility came from an operation template")
                };
                operation
                    .scheduling
                    .demands
                    .iter()
                    .map(|demand| demand.resource)
                    .collect()
            }
        })
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::state) fn preflight_scalar_sequence_occupancy(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<SequenceClaimProjection, EngineV2Error> {
        let (outgoing_claims, incoming_claims) =
            self.scalar_sequence_claim_transition(delta, applying);
        self.scalar_sequence_occupancy.projected_transition_claims(
            &outgoing_claims.scheduler,
            &incoming_claims.scheduler,
            &outgoing_claims.public,
            &incoming_claims.public,
        )
    }
}
