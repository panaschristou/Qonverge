use super::{
    delta_invariant, validate_binding_chain, validate_edit_chain, BTreeSet, EventPayload,
    EventPhase, InstanceStatus, RuntimeInstance, TransitionDelta,
};

impl TransitionDelta {
    pub(super) fn validate_store_chains(&self) -> Result<(), crate::engine_v2::EngineV2Error> {
        for edit in &self.instances {
            let endpoints_match_key = edit
                .before
                .as_ref()
                .is_none_or(|value| value.id == edit.instance)
                && edit
                    .after
                    .as_ref()
                    .is_none_or(|value| value.id == edit.instance);
            let endpoints_are_canonical = edit
                .before
                .as_ref()
                .is_none_or(RuntimeInstance::has_canonical_identity)
                && edit
                    .after
                    .as_ref()
                    .is_none_or(RuntimeInstance::has_canonical_identity);
            if !endpoints_match_key || !endpoints_are_canonical {
                return Err(delta_invariant(
                    "instance edit endpoint has a noncanonical identity",
                ));
            }
            match (&edit.before, &edit.after) {
                (None, Some(after)) if after.status == InstanceStatus::Ready => {}
                (Some(before), Some(after)) if after.is_canonical_transition_from(before) => {}
                (Some(before), None) if before.status.is_terminal() => {}
                _ => {
                    return Err(delta_invariant(
                        "instance edit is not an owned canonical lifecycle transition",
                    ))
                }
            }
        }
        for edit in &self.ready {
            if edit
                .before
                .as_ref()
                .is_some_and(|value| value.instance != edit.instance)
                || edit
                    .after
                    .as_ref()
                    .is_some_and(|value| value.instance != edit.instance)
            {
                return Err(delta_invariant(
                    "ready edit endpoint has the wrong identity",
                ));
            }
        }
        for edit in &self.running {
            if edit.before.as_ref().is_some_and(|value| {
                value.instance != edit.instance
                    || value
                        .allocations
                        .iter()
                        .any(|allocation| allocation.instance != edit.instance)
            }) || edit.after.as_ref().is_some_and(|value| {
                value.instance != edit.instance
                    || value
                        .allocations
                        .iter()
                        .any(|allocation| allocation.instance != edit.instance)
            }) {
                return Err(delta_invariant(
                    "running edit endpoint has the wrong ownership identity",
                ));
            }
            for running in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if let Some(trace) = &running.batch_trace {
                    let expected_capacity = running.allocations.first().map(|allocation| {
                        u128::from(
                            allocation
                                .capacity
                                .qubits
                                .max(allocation.capacity.lanes)
                                .max(1),
                        )
                    });
                    if !running.batch_leader
                        || running.batch.as_deref() != Some("DQC_BATCH")
                        || running.service_started_at != Some(trace.started_at)
                        || trace.source != "batch"
                        || trace.stage_signature != "batch:DQC_BATCH"
                        || trace.resource_label.is_empty()
                        || trace.queue.enqueued_at > trace.started_at
                        || trace.queue_area_ticks != 0
                        || expected_capacity != Some(trace.capacity_units)
                    {
                        return Err(delta_invariant(
                            "running edit has an invalid public batch descriptor",
                        ));
                    }
                }
            }
            if edit
                .before
                .as_ref()
                .and_then(|running| running.batch_formation)
                .is_some()
                && edit
                    .after
                    .as_ref()
                    .and_then(|running| running.batch_formation)
                    .is_some()
            {
                return Err(delta_invariant(
                    "active batch running provenance cannot be rewritten in place",
                ));
            }
        }
        for edit in &self.ownerships {
            for record in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if record.key != edit.key
                    || record.template.device() != edit.key.device
                    || record.allocations.is_empty()
                    || record.allocations[0].resource != edit.key.device
                    || record
                        .allocations
                        .iter()
                        .any(|allocation| allocation.instance != record.owner_instance)
                    || record.service_templates.is_empty()
                    || record.service_templates.contains(&record.acquire_template)
                    || record.service_templates.contains(&record.release_template)
                    || record.acquire_template == record.release_template
                    || record
                        .service_templates
                        .iter()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .len()
                        != record.service_templates.len()
                    || record.service_queues.is_empty()
                    || !record
                        .service_queues
                        .contains_key(&record.service_templates[0])
                    || record
                        .service_queues
                        .keys()
                        .any(|service| !record.service_templates.contains(service))
                {
                    return Err(delta_invariant(
                        "ownership edit endpoint has an invalid closed lifecycle identity",
                    ));
                }
            }
            let coupled = match (&edit.before, &edit.after) {
                (None, Some(record)) => self.resource_operations.iter().any(|operation| {
                    operation.matches_admission(record.owner_instance, &record.allocations)
                }),
                (Some(record), None) => self.resource_operations.iter().any(|operation| {
                    operation.matches_ownership_release(record.owner_instance, &record.allocations)
                }),
                (Some(before), Some(after)) => {
                    before.owner_instance == after.owner_instance
                        && before.template == after.template
                        && before.allocations == after.allocations
                }
                (None, None) => false,
            };
            if !coupled {
                return Err(delta_invariant(
                    "ownership edit is not coupled to its exact acquired allocation bundle",
                ));
            }
        }
        for edit in &self.batch_formations {
            if !matches!(
                (&edit.before, &edit.after),
                (None, Some(_)) | (Some(_), None)
            ) {
                return Err(delta_invariant(
                    "batch formation provenance must be created or removed exactly once",
                ));
            }
            for provenance in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if provenance.key != edit.key
                    || provenance.members.is_empty()
                    || provenance.leader != provenance.members[0]
                    || provenance.member_allocations.len() != provenance.members.len()
                    || provenance.completion_sequences.len() != provenance.members.len()
                    || provenance.physical_allocation.instance != provenance.leader
                    || provenance.physical_allocation.resource != provenance.controller
                    || provenance.formed_at.checked_add(provenance.duration)?
                        != provenance.completion_at
                    || provenance.resource_label.is_empty()
                    || provenance.capacity_units == 0
                {
                    return Err(delta_invariant(
                        "batch formation edit has invalid provenance shape",
                    ));
                }
            }
        }
        for edit in &self.batch_completion_anchors {
            if !matches!(
                (&edit.before, &edit.after),
                (None, Some(_)) | (Some(_), None)
            ) {
                return Err(delta_invariant(
                    "batch completion anchor must be created or removed exactly once",
                ));
            }
            for anchor in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if anchor.resource != edit.key.resource
                    || anchor.batch != edit.key.batch
                    || anchor.members.is_empty()
                    || anchor.eligible_count
                        < u64::try_from(anchor.members.len()).map_err(|_| {
                            delta_invariant("batch completion anchor member count overflows")
                        })?
                    || anchor.members.len() != anchor.events.len()
                    || anchor
                        .members
                        .iter()
                        .zip(&anchor.events)
                        .any(|(member, event)| {
                            event.payload != EventPayload::Complete(*member)
                                || event.key.phase != EventPhase::Completion
                        })
                {
                    return Err(delta_invariant(
                        "batch completion anchor edit has invalid identity",
                    ));
                }
            }
        }
        for edit in &self.batch_completion_issuances {
            if !matches!(
                (&edit.before, &edit.after),
                (None, Some(_)) | (Some(_), None)
            ) {
                return Err(delta_invariant(
                    "batch completion issuance must be created or removed exactly once",
                ));
            }
            for issuance in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if issuance.key != edit.key
                    || issuance.members.is_empty()
                    || issuance.members.iter().any(|member| {
                        member.event.payload != EventPayload::Complete(member.member.instance)
                            || member.event.key.phase != EventPhase::Completion
                    })
                {
                    return Err(delta_invariant(
                        "batch completion issuance edit has invalid identity",
                    ));
                }
            }
        }
        for edit in &self.batch_completion_dependencies {
            if !matches!(
                (&edit.before, &edit.after),
                (None, Some(_)) | (Some(_), None)
            ) {
                return Err(delta_invariant(
                    "batch completion dependency must be created or removed exactly once",
                ));
            }
            for dependency in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if dependency.key != edit.key
                    || dependency.member.allocation != edit.key.allocation
                    || dependency.event.payload
                        != EventPayload::Complete(dependency.member.instance)
                    || dependency.event.key.phase != EventPhase::Completion
                {
                    return Err(delta_invariant(
                        "batch completion dependency edit has invalid identity",
                    ));
                }
            }
        }
        for edit in &self.instance_bindings {
            let lifecycle_matches = match (&edit.before, &edit.after) {
                (None, Some(_)) => self.instances.iter().any(|instance| {
                    instance.instance == edit.instance
                        && instance
                            .before
                            .as_ref()
                            .is_some_and(|before| before.status == InstanceStatus::Ready)
                        && instance
                            .after
                            .as_ref()
                            .is_some_and(|after| after.status == InstanceStatus::Queued)
                }),
                (Some(_), None) => self.instances.iter().any(|instance| {
                    instance.instance == edit.instance
                        && instance.before.as_ref().is_some_and(|before| {
                            matches!(
                                before.status,
                                InstanceStatus::Ready
                                    | InstanceStatus::Queued
                                    | InstanceStatus::Running
                                    | InstanceStatus::Blocked
                            )
                        })
                        && instance.after.as_ref().is_some_and(|after| {
                            matches!(
                                after.status,
                                InstanceStatus::Completed
                                    | InstanceStatus::Cancelled
                                    | InstanceStatus::Failed
                            )
                        })
                }),
                _ => false,
            };
            if !lifecycle_matches {
                return Err(delta_invariant(
                    "instance binding edits must coincide with canonical enqueue or completion",
                ));
            }
        }
        validate_edit_chain(
            "instance",
            self.instances
                .iter()
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "ready",
            self.ready
                .iter()
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "running",
            self.running
                .iter()
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "cursor",
            self.cursors
                .iter()
                .map(|edit| (edit.cursor, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "structural family",
            self.structural_families
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "structural fallback",
            self.structural_fallbacks
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "structural completion table",
            self.structural_completion_tables.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (*edit.key(), before, after)
            }),
        )?;
        validate_edit_chain(
            "structural recurrence",
            self.structural_recurrences.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (edit.key().clone(), before, after)
            }),
        )?;
        validate_edit_chain(
            "structural lifecycle",
            self.structural_lifecycles.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (edit.instance(), before, after)
            }),
        )?;
        validate_edit_chain(
            "structural continuation",
            self.structural_continuations.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (edit.instance(), before, after)
            }),
        )?;
        for edit in &self.structural_sticky_bindings {
            edit.validate()?;
        }
        validate_edit_chain(
            "structural sticky binding",
            self.structural_sticky_bindings.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (edit.key().clone(), before, after)
            }),
        )?;
        validate_edit_chain(
            "ownership",
            self.ownerships
                .iter()
                .map(|edit| (edit.key.clone(), &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch formation",
            self.batch_formations
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch completion anchor",
            self.batch_completion_anchors
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch completion issuance",
            self.batch_completion_issuances
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch completion dependency",
            self.batch_completion_dependencies
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_binding_chain(self.resource_bindings.iter())?;
        validate_edit_chain(
            "instance binding",
            self.instance_bindings
                .iter()
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "QEC process",
            self.qec_processes
                .iter()
                .map(|edit| (edit.job, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "QEC buffer token",
            self.qec_buffer_tokens.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (*edit.key(), before, after)
            }),
        )?;
        self.validate_resource_binding_creation_closure()
    }

    pub(super) fn validate_resource_binding_creation_closure(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        for binding in &self.resource_bindings {
            let resource = binding.after.ok_or_else(|| {
                delta_invariant("sticky resource binding creation has no resource")
            })?;
            let coupled = self.instances.iter().any(|instance| {
                let Some(before) = instance.before.as_ref() else {
                    return false;
                };
                let Some(after) = instance.after.as_ref() else {
                    return false;
                };
                before.status == InstanceStatus::Ready
                    && after.status == InstanceStatus::Queued
                    && binding.key.matches_identity(&before.identity)
                    && self.instance_bindings.iter().any(|concrete| {
                        concrete.instance == instance.instance
                            && concrete.before.is_none()
                            && concrete.after == Some(resource)
                    })
            });
            if !coupled {
                return Err(delta_invariant(
                    "sticky resource binding creation lacks its matching enqueue and concrete binding",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn validate_combined_store_chains(
        &self,
        other: &Self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        validate_edit_chain(
            "instance",
            self.instances
                .iter()
                .chain(&other.instances)
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "ready",
            self.ready
                .iter()
                .chain(&other.ready)
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "running",
            self.running
                .iter()
                .chain(&other.running)
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "cursor",
            self.cursors
                .iter()
                .chain(&other.cursors)
                .map(|edit| (edit.cursor, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "structural family",
            self.structural_families
                .iter()
                .chain(&other.structural_families)
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "structural fallback",
            self.structural_fallbacks
                .iter()
                .chain(&other.structural_fallbacks)
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "structural completion table",
            self.structural_completion_tables
                .iter()
                .chain(&other.structural_completion_tables)
                .map(|edit| {
                    let (before, after) = edit.endpoints();
                    (*edit.key(), before, after)
                }),
        )?;
        validate_edit_chain(
            "structural recurrence",
            self.structural_recurrences
                .iter()
                .chain(&other.structural_recurrences)
                .map(|edit| {
                    let (before, after) = edit.endpoints();
                    (edit.key().clone(), before, after)
                }),
        )?;
        validate_edit_chain(
            "structural lifecycle",
            self.structural_lifecycles
                .iter()
                .chain(&other.structural_lifecycles)
                .map(|edit| {
                    let (before, after) = edit.endpoints();
                    (edit.instance(), before, after)
                }),
        )?;
        validate_edit_chain(
            "structural continuation",
            self.structural_continuations
                .iter()
                .chain(&other.structural_continuations)
                .map(|edit| {
                    let (before, after) = edit.endpoints();
                    (edit.instance(), before, after)
                }),
        )?;
        validate_edit_chain(
            "structural sticky binding",
            self.structural_sticky_bindings
                .iter()
                .chain(&other.structural_sticky_bindings)
                .map(|edit| {
                    let (before, after) = edit.endpoints();
                    (edit.key().clone(), before, after)
                }),
        )?;
        validate_edit_chain(
            "ownership",
            self.ownerships
                .iter()
                .chain(&other.ownerships)
                .map(|edit| (edit.key.clone(), &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch formation",
            self.batch_formations
                .iter()
                .chain(&other.batch_formations)
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch completion anchor",
            self.batch_completion_anchors
                .iter()
                .chain(&other.batch_completion_anchors)
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch completion issuance",
            self.batch_completion_issuances
                .iter()
                .chain(&other.batch_completion_issuances)
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "batch completion dependency",
            self.batch_completion_dependencies
                .iter()
                .chain(&other.batch_completion_dependencies)
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        validate_binding_chain(
            self.resource_bindings
                .iter()
                .chain(&other.resource_bindings),
        )?;
        validate_edit_chain(
            "instance binding",
            self.instance_bindings
                .iter()
                .chain(&other.instance_bindings)
                .map(|edit| (edit.instance, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "QEC process",
            self.qec_processes
                .iter()
                .chain(&other.qec_processes)
                .map(|edit| (edit.job, &edit.before, &edit.after)),
        )?;
        validate_edit_chain(
            "QEC buffer token",
            self.qec_buffer_tokens
                .iter()
                .chain(&other.qec_buffer_tokens)
                .map(|edit| {
                    let (before, after) = edit.endpoints();
                    (*edit.key(), before, after)
                }),
        )
    }
}
