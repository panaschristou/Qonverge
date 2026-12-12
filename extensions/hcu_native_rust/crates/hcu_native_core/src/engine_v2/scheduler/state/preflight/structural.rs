#[cfg(test)]
use super::super::record_scheduler_preflight_footprint;
use super::super::{
    delta_invariant, journal_structural_descriptor, preflight_map_edits,
    preflight_structural_authority_edits, projected_edit_value, projected_structural_authority,
    transition_target, BTreeMap, BTreeSet, ConstructionContext, CursorId, CursorState,
    EngineV2Error, InstanceId, InstanceStatus, MaterializationLimits, OwnershipRecord,
    QueueIdentity, ReadyEntry, RunningEntry, RuntimeInstance, SchedulerState, SequenceId,
    StructuralAuthorityPreflight, StructuralBindingProvenance, StructuralFamilyDescriptor,
    StructuralFamilyKey, StructuralLifecycleWitness, StructuralRecurrencePreflight, TemplateId,
    TransitionDelta,
};

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;

fn has_structural_authority_edits(delta: &TransitionDelta) -> bool {
    !delta.structural_families.is_empty()
        || !delta.structural_fallbacks.is_empty()
        || !delta.structural_completion_tables.is_empty()
        || !delta.structural_recurrences.is_empty()
        || !delta.structural_lifecycles.is_empty()
        || !delta.structural_continuations.is_empty()
        || !delta.structural_sticky_bindings.is_empty()
}

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_structural_family_edits(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        if !has_structural_authority_edits(delta)
            && self.structural_families.is_empty()
            && self.structural_fallbacks.is_empty()
            && self.structural_recurrence.is_empty()
            && self.structural_sticky_bindings.is_empty()
        {
            return Ok(());
        }
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.structural_authority_projections += 1;
        });
        if !delta.structural_families.is_empty() {
            preflight_map_edits(
                &self.cursors.0,
                &delta.cursors,
                applying,
                "cursor",
                |edit| edit.cursor,
                |edit, forward| {
                    if forward {
                        (&edit.before, &edit.after)
                    } else {
                        (&edit.after, &edit.before)
                    }
                },
            )?;
        }
        let mut projected_cursors = BTreeMap::<CursorId, Option<CursorState>>::new();
        let mut cursor_checkpoints = BTreeMap::<CursorId, Vec<CursorState>>::new();
        if applying {
            for edit in &delta.cursors {
                if let Some(after) = edit.after.as_ref() {
                    cursor_checkpoints
                        .entry(edit.cursor)
                        .or_default()
                        .push(after.clone());
                }
                projected_cursors.insert(edit.cursor, edit.after.clone());
            }
        } else {
            for edit in delta.cursors.iter().rev() {
                if let Some(before) = edit.before.as_ref() {
                    cursor_checkpoints
                        .entry(edit.cursor)
                        .or_default()
                        .push(before.clone());
                }
                projected_cursors.insert(edit.cursor, edit.before.clone());
            }
        }
        preflight_structural_authority_edits(StructuralAuthorityPreflight::new(
            (&self.structural_families, &self.structural_fallbacks),
            (&delta.structural_families, &delta.structural_fallbacks),
            applying,
            &self.program,
            &self.cursors.0,
            &projected_cursors,
            &cursor_checkpoints,
        ))?;
        self.structural_recurrence
            .preflight_edits(StructuralRecurrencePreflight::new(
                (
                    &delta.structural_completion_tables,
                    &delta.structural_recurrences,
                    &delta.structural_lifecycles,
                    &delta.structural_continuations,
                ),
                (&delta.structural_families, &delta.structural_fallbacks),
                applying,
                (
                    &self.structural_families,
                    &self.structural_fallbacks,
                    &self.program,
                ),
            ))?;
        for (cursor_id, cursor) in &projected_cursors {
            let cursor = cursor.as_ref();
            if cursor.is_none()
                && self.structural_recurrence.projected_has_cursor_dependency(
                    &delta.structural_recurrences,
                    *cursor_id,
                    applying,
                )?
            {
                return Err(delta_invariant(
                    "cursor removal leaves a live structural recurrence dependency",
                ));
            }
            let family_dependency = self
                .structural_families
                .validate_projected_cursor_endpoint(
                    &delta.structural_families,
                    applying,
                    *cursor_id,
                    cursor,
                    &self.program,
                )?;
            if cursor.is_none() && family_dependency {
                return Err(delta_invariant(
                    "cursor removal leaves a live structural source dependency",
                ));
            }
            let fallback_dependency = self
                .structural_fallbacks
                .validate_projected_cursor_endpoint(
                    &delta.structural_fallbacks,
                    applying,
                    *cursor_id,
                    cursor,
                    &self.program,
                )?;
            if cursor.is_none() && fallback_dependency {
                return Err(delta_invariant(
                    "cursor removal leaves a live structural fallback dependency",
                ));
            }
        }
        self.structural_sticky_bindings.preflight_edits(
            &delta.structural_sticky_bindings,
            &delta.structural_recurrences,
            applying,
            &self.program,
            &self.resources,
        )?;

        for instance in delta
            .instances
            .iter()
            .map(|edit| edit.instance)
            .chain(delta.ready.iter().map(|edit| edit.instance))
            .chain(delta.running.iter().map(|edit| edit.instance))
            .chain(
                delta
                    .structural_lifecycles
                    .iter()
                    .map(|edit| edit.instance()),
            )
            .collect::<BTreeSet<_>>()
        {
            let projected_runtime = projected_edit_value(
                &self.instances.0,
                &delta.instances,
                instance,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let projected_lifecycle = self.structural_recurrence.projected_lifecycle(
                &delta.structural_lifecycles,
                instance,
                applying,
            )?;
            match (projected_runtime.as_ref(), projected_lifecycle.as_ref()) {
                (None, None) => continue,
                (None, Some(_)) => {
                    return Err(delta_invariant(
                        "structural lifecycle witness has no scalar instance endpoint",
                    ));
                }
                (Some(runtime), None) => {
                    let retires_running_lifecycle = self
                        .structural_recurrence
                        .projected_running_lifecycle_retirement(
                            &delta.structural_lifecycles,
                            runtime.id,
                            applying,
                        )?
                        .is_some();
                    if self.structural_owner_of_instance(runtime.id).is_some()
                        && !(runtime.status.is_terminal() && retires_running_lifecycle)
                    {
                        return Err(delta_invariant(
                            "scalar instance aliases a structural family without exact lifecycle witness",
                        ));
                    }
                    continue;
                }
                (Some(runtime), Some(lifecycle)) => {
                    let family = lifecycle.source().family();
                    let descriptor = self
                        .projected_structural_descriptor(delta, family, applying)?
                        .ok_or_else(|| {
                            delta_invariant(
                                "structural lifecycle witness has no owning family interval",
                            )
                        })?;
                    let instances = descriptor.instances();
                    if runtime.id < instances.first()
                        || runtime.id >= instances.end_exclusive()
                        || self
                            .structural_owner_of_instance(runtime.id)
                            .is_some_and(|owner| owner != *family)
                    {
                        return Err(delta_invariant(
                            "structural lifecycle witness aliases a different scalar family",
                        ));
                    }
                    self.validate_structural_scalar_lifecycle_endpoint(delta, applying, lifecycle)?;
                }
            }
        }
        let added_events = if applying {
            &delta.scheduled
        } else {
            &delta.consumed
        };
        if added_events.iter().any(|event| {
            self.structural_owner_of_scheduler_sequence(event.key.sequence)
                .is_some()
        }) {
            return Err(delta_invariant(
                "scheduler sequence aliases a structural family",
            ));
        }
        for instance in delta
            .ready
            .iter()
            .map(|edit| edit.instance)
            .collect::<BTreeSet<_>>()
        {
            let ready = projected_edit_value(
                &self.ready.0,
                &delta.ready,
                instance,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            if let Some(ready) = ready {
                let lifecycle = self.structural_recurrence.projected_lifecycle(
                    &delta.structural_lifecycles,
                    ready.instance,
                    applying,
                )?;
                if self
                    .structural_owner_of_scheduler_sequence(ready.queue_sequence)
                    .is_some()
                    && lifecycle.is_none()
                {
                    return Err(delta_invariant(
                        "scheduler sequence aliases a structural family",
                    ));
                }
                if ready.public_queue.is_some_and(|queue| {
                    self.structural_owner_of_public_sequence(queue.sequence)
                        .is_some()
                }) && lifecycle.is_none()
                {
                    return Err(delta_invariant(
                        "public sequence aliases a structural family",
                    ));
                }
            }
        }
        for instance in delta
            .running
            .iter()
            .map(|edit| edit.instance)
            .collect::<BTreeSet<_>>()
        {
            if let Some(retired) = self
                .structural_recurrence
                .running_lifecycle_retirement_in_journal(
                    &delta.structural_lifecycles,
                    instance,
                    applying,
                )?
            {
                for running in delta
                    .running
                    .iter()
                    .filter(|edit| edit.instance == instance && edit.after.is_none())
                    .filter_map(|edit| edit.before.as_ref())
                {
                    self.validate_structural_retirement_running_entry(
                        delta, applying, running, &retired,
                    )?;
                }
            }
            let running = projected_edit_value(
                &self.running.0,
                &delta.running,
                instance,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            if let Some(running) = running {
                let lifecycle = self.structural_recurrence.projected_lifecycle(
                    &delta.structural_lifecycles,
                    running.instance,
                    applying,
                )?;
                let aliases = running.public_queue.is_some_and(|queue| {
                    self.structural_owner_of_public_sequence(queue.sequence)
                        .is_some()
                }) || running.batch_trace.as_ref().is_some_and(|trace| {
                    self.structural_owner_of_public_sequence(trace.queue.sequence)
                        .is_some()
                });
                let retires_running_lifecycle = self
                    .structural_recurrence
                    .projected_running_lifecycle_retirement(
                        &delta.structural_lifecycles,
                        running.instance,
                        applying,
                    )?
                    .is_some();
                if aliases && lifecycle.is_none() && !retires_running_lifecycle {
                    return Err(delta_invariant(
                        "public sequence aliases a structural family",
                    ));
                }
            }
        }
        for edit in &delta.ownerships {
            if transition_target(&edit.before, &edit.after, applying).is_some_and(|ownership| {
                ownership.service_queues.values().any(|queue| {
                    self.structural_owner_of_public_sequence(queue.sequence)
                        .is_some()
                })
            }) {
                return Err(delta_invariant(
                    "public sequence aliases a structural family",
                ));
            }
        }
        for edit in &delta.batch_formations {
            if let Some(formation) = transition_target(&edit.before, &edit.after, applying) {
                if formation.completion_sequences.values().any(|sequence| {
                    self.structural_owner_of_scheduler_sequence(*sequence)
                        .is_some()
                }) {
                    return Err(delta_invariant(
                        "scheduler sequence aliases a structural family",
                    ));
                }
                if self
                    .structural_owner_of_public_sequence(formation.queue.sequence)
                    .is_some()
                {
                    return Err(delta_invariant(
                        "public sequence aliases a structural family",
                    ));
                }
            }
        }
        for edit in &delta.batch_completion_issuances {
            if transition_target(&edit.before, &edit.after, applying).is_some_and(|issuance| {
                issuance.members.iter().any(|member| {
                    self.structural_owner_of_scheduler_sequence(member.event.key.sequence)
                        .is_some()
                })
            }) {
                return Err(delta_invariant(
                    "scheduler sequence aliases a structural family",
                ));
            }
        }
        for edit in &delta.batch_completion_anchors {
            if transition_target(&edit.before, &edit.after, applying).is_some_and(|anchor| {
                anchor.events.iter().any(|event| {
                    self.structural_owner_of_scheduler_sequence(event.key.sequence)
                        .is_some()
                })
            }) {
                return Err(delta_invariant(
                    "scheduler sequence aliases a structural family",
                ));
            }
        }
        for edit in &delta.batch_completion_dependencies {
            if transition_target(&edit.before, &edit.after, applying).is_some_and(|dependency| {
                self.structural_owner_of_scheduler_sequence(dependency.event.key.sequence)
                    .is_some()
            }) {
                return Err(delta_invariant(
                    "scheduler sequence aliases a structural family",
                ));
            }
        }

        let projected_next_sequence =
            delta
                .sequence
                .as_ref()
                .map_or(self.next_sequence, |change| {
                    if applying {
                        change.after
                    } else {
                        change.before
                    }
                });
        let projected_next_queue_sequence =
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
        self.structural_families
            .validate_projected_reserved_frontiers(
                &delta.structural_families,
                applying,
                projected_next_sequence,
                projected_next_queue_sequence,
            )?;
        self.structural_fallbacks
            .validate_projected_reserved_frontiers(
                &delta.structural_fallbacks,
                applying,
                projected_next_sequence,
                projected_next_queue_sequence,
            )?;

        let exact_authority_transfer = delta.is_exact_fallback_demotion();
        let changed_families = delta
            .structural_families
            .iter()
            .map(|edit| edit.key)
            .chain(delta.structural_fallbacks.iter().map(|edit| *edit.key()))
            .collect::<BTreeSet<_>>();
        for family in changed_families {
            if exact_authority_transfer {
                continue;
            }
            let Some((descriptor, _)) = projected_structural_authority(
                &self.structural_families,
                &self.structural_fallbacks,
                &delta.structural_families,
                &delta.structural_fallbacks,
                &family,
                applying,
            )?
            else {
                continue;
            };
            let instances = descriptor.instances();
            let resident_instances = if self.instances.range_occupied(instances) {
                self.instances
                    .0
                    .range(instances.first()..instances.end_exclusive())
                    .map(|(instance, _)| *instance)
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let aliased_instances = resident_instances
                .into_iter()
                .chain(delta.instances.iter().map(|edit| edit.instance))
                .filter(|instance| {
                    *instance >= instances.first() && *instance < instances.end_exclusive()
                })
                .collect::<BTreeSet<_>>();
            for instance in aliased_instances {
                let runtime = projected_edit_value(
                    &self.instances.0,
                    &delta.instances,
                    instance,
                    applying,
                    |edit| edit.instance,
                    |edit| (&edit.before, &edit.after),
                );
                let Some(runtime) = runtime.as_ref() else {
                    continue;
                };
                let lifecycle = self.structural_recurrence.projected_lifecycle(
                    &delta.structural_lifecycles,
                    instance,
                    applying,
                )?;
                if lifecycle
                    .as_ref()
                    .is_none_or(|lifecycle| lifecycle.source().family() != &family)
                    && !self.projected_terminal_structural_member_is_retired(
                        delta, applying, descriptor, &family, instance, runtime,
                    )?
                {
                    return Err(delta_invariant(
                        "structural family instance interval aliases a scalar instance",
                    ));
                }
            }

            let scheduler = descriptor.scheduler_sequences();
            if scheduler.end_exclusive() > projected_next_sequence {
                return Err(delta_invariant(
                    "structural family scheduler sequence range exceeds its reserved frontier",
                ));
            }
            #[cfg(test)]
            record_scheduler_preflight_footprint(|footprint| {
                footprint.event_sequence_range_probes += 1;
            });
            let frontier_alias = self
                .events
                .sequence_range_occupied(scheduler.first(), scheduler.end_exclusive());
            let scalar_alias = self
                .scalar_sequence_occupancy
                .scheduler_range_occupied(scheduler);
            if frontier_alias || scalar_alias {
                return Err(delta_invariant(
                    "structural family scheduler sequence interval aliases a scalar sequence",
                ));
            }

            if let Some((_, public)) = descriptor.public_sequences() {
                if public.first().0 == 0 || public.end_exclusive() > projected_next_queue_sequence {
                    return Err(delta_invariant(
                        "structural family public sequence range exceeds its reserved frontier",
                    ));
                }
                if self.scalar_sequence_occupancy.public_range_occupied(public) {
                    return Err(delta_invariant(
                        "structural family public sequence interval aliases a scalar sequence",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn projected_terminal_structural_member_is_retired(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        descriptor: &StructuralFamilyDescriptor,
        family: &StructuralFamilyKey,
        instance: InstanceId,
        runtime: &RuntimeInstance,
    ) -> Result<bool, EngineV2Error> {
        if !runtime.status.is_terminal() || runtime.id != instance {
            return Ok(false);
        }
        self.validate_runtime_instance(instance, runtime)?;
        let descriptor_offset = instance
            .0
            .checked_sub(descriptor.instances().first().0)
            .filter(|offset| *offset < descriptor.instances().len())
            .ok_or_else(|| {
                delta_invariant("terminal structural member is outside its instance interval")
            })?;
        let ordinal = descriptor
            .domain()
            .start()
            .checked_add(descriptor_offset)
            .ok_or(EngineV2Error::IdentityOverflow(
                "terminal structural member ordinal",
            ))?;
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let member = descriptor
            .validated(&self.program, &context)?
            .resolve(ordinal, &context)?;
        if member.instance() != instance
            || member.logical() != &runtime.identity
            || descriptor.leaf().template() != runtime.template
        {
            return Ok(false);
        }
        self.structural_recurrence.projected_member_is_retired(
            &delta.structural_recurrences,
            family,
            ordinal,
            applying,
        )
    }

    pub(in crate::engine_v2::scheduler::state) fn validate_scalar_family_disjointness(
        &self,
    ) -> Result<(), EngineV2Error> {
        let lifecycle_family = |instance: InstanceId| {
            self.structural_recurrence
                .lifecycle(instance)
                .map(|lifecycle| *lifecycle.source().family())
        };

        for (instance, runtime) in &self.instances.0 {
            if let Some(owner) = self.structural_owner_of_instance(*instance) {
                let certified =
                    lifecycle_family(*instance) == Some(owner) || runtime.status.is_terminal();
                if !certified {
                    return Err(delta_invariant(
                        "scalar instance aliases a structural family without exact lifecycle authority",
                    ));
                }
            }
        }

        for event in self.events.iter() {
            let Some(owner) = self.structural_owner_of_scheduler_sequence(event.key.sequence)
            else {
                continue;
            };
            if !matches!(
                event.payload,
                crate::engine_v2::EventPayload::Complete(instance)
                    if lifecycle_family(instance) == Some(owner)
            ) {
                return Err(delta_invariant(
                    "scheduler sequence aliases a structural family",
                ));
            }
        }
        for ready in self.ready.0.values() {
            if self
                .structural_owner_of_scheduler_sequence(ready.queue_sequence)
                .is_some_and(|owner| lifecycle_family(ready.instance) != Some(owner))
            {
                return Err(delta_invariant(
                    "scheduler sequence aliases a structural family",
                ));
            }
            if ready.public_queue.is_some_and(|queue| {
                self.structural_owner_of_public_sequence(queue.sequence)
                    .is_some_and(|owner| lifecycle_family(ready.instance) != Some(owner))
            }) {
                return Err(delta_invariant(
                    "public sequence aliases a structural family",
                ));
            }
        }
        for running in self.running.0.values() {
            let aliases = running.public_queue.is_some_and(|queue| {
                self.structural_owner_of_public_sequence(queue.sequence)
                    .is_some_and(|owner| lifecycle_family(running.instance) != Some(owner))
            }) || running.batch_trace.as_ref().is_some_and(|trace| {
                self.structural_owner_of_public_sequence(trace.queue.sequence)
                    .is_some_and(|owner| lifecycle_family(running.instance) != Some(owner))
            });
            if aliases {
                return Err(delta_invariant(
                    "public sequence aliases a structural family",
                ));
            }
        }
        for ownership in self.ownerships.0.values() {
            for queue in ownership.service_queues.values() {
                let Some(owner) = self.structural_owner_of_public_sequence(queue.sequence) else {
                    continue;
                };
                let certified = self.structural_recurrence.lifecycles().any(|lifecycle| {
                    *lifecycle.source().family() == owner
                        && lifecycle.binding_provenance().is_some_and(|binding| {
                            binding
                                .ownership()
                                .is_some_and(|(key, _, _)| *key == ownership.key)
                        })
                });
                if !certified {
                    return Err(delta_invariant(
                        "ownership queue aliases a structural family without exact lifecycle authority",
                    ));
                }
            }
        }
        if self.batch_formations.0.values().any(|formation| {
            self.structural_owner_of_public_sequence(formation.queue.sequence)
                .is_some()
                || formation.completion_sequences.values().any(|sequence| {
                    self.structural_owner_of_scheduler_sequence(*sequence)
                        .is_some()
                })
        }) || self.batch_completion_issuances.0.values().any(|issuance| {
            issuance.members.iter().any(|member| {
                self.structural_owner_of_scheduler_sequence(member.event.key.sequence)
                    .is_some()
            })
        }) || self
            .batch_completion_dependencies
            .0
            .values()
            .any(|dependency| {
                self.structural_owner_of_scheduler_sequence(dependency.event.key.sequence)
                    .is_some()
            })
        {
            return Err(delta_invariant(
                "batch authority aliases a structural sequence family",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn projected_structural_descriptor<'a>(
        &'a self,
        delta: &'a TransitionDelta,
        family: &StructuralFamilyKey,
        applying: bool,
    ) -> Result<Option<&'a StructuralFamilyDescriptor>, EngineV2Error> {
        Ok(projected_structural_authority(
            &self.structural_families,
            &self.structural_fallbacks,
            &delta.structural_families,
            &delta.structural_fallbacks,
            family,
            applying,
        )?
        .map(|(descriptor, _)| descriptor))
    }

    pub(in crate::engine_v2::scheduler::state) fn transient_structural_descriptor<'a>(
        &'a self,
        delta: &'a TransitionDelta,
        family: &StructuralFamilyKey,
        applying: bool,
    ) -> Result<Option<&'a StructuralFamilyDescriptor>, EngineV2Error> {
        let projected = self.projected_structural_descriptor(delta, family, applying)?;
        let transient = journal_structural_descriptor(
            &self.structural_families,
            &self.structural_fallbacks,
            &delta.structural_families,
            &delta.structural_fallbacks,
            family,
        )?;
        Ok(projected.or(transient))
    }

    pub(in crate::engine_v2::scheduler::state) fn structural_owner_of_instance(
        &self,
        instance: InstanceId,
    ) -> Option<StructuralFamilyKey> {
        self.structural_families
            .owner_of_instance(instance)
            .or_else(|| self.structural_fallbacks.owner_of_instance(instance))
    }

    pub(in crate::engine_v2::scheduler::state) fn structural_owner_of_scheduler_sequence(
        &self,
        sequence: SequenceId,
    ) -> Option<StructuralFamilyKey> {
        self.structural_families
            .owner_of_scheduler_sequence(sequence)
            .or_else(|| {
                self.structural_fallbacks
                    .owner_of_scheduler_sequence(sequence)
            })
    }

    pub(in crate::engine_v2::scheduler::state) fn structural_owner_of_public_sequence(
        &self,
        sequence: SequenceId,
    ) -> Option<StructuralFamilyKey> {
        self.structural_families
            .owner_of_public_sequence(sequence)
            .or_else(|| self.structural_fallbacks.owner_of_public_sequence(sequence))
    }

    pub(in crate::engine_v2::scheduler::state) fn projected_structural_binding_ownership(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        binding: &StructuralBindingProvenance,
        expected_runtime: &RuntimeInstance,
        template: TemplateId,
    ) -> Result<Option<OwnershipRecord>, EngineV2Error> {
        let Some((key, owner_instance, allocations)) = binding.ownership() else {
            return Ok(None);
        };
        let projected = projected_edit_value(
            &self.ownerships.0,
            &delta.ownerships,
            key.clone(),
            applying,
            |edit| edit.key.clone(),
            |edit| (&edit.before, &edit.after),
        )
        .ok_or_else(|| {
            delta_invariant("structural lifecycle ownership provenance has no ownership endpoint")
        })?;
        let belongs_to_lifecycle = template == projected.acquire_template
            || projected.service_templates.contains(&template)
            || template == projected.release_template;
        let identity_matches = if projected.service_templates.contains(&template) {
            key.authorizes_service_identity(&expected_runtime.identity)
        } else {
            key.matches_identity(&expected_runtime.identity)
        };
        if projected.key != *key
            || projected.owner_instance != owner_instance
            || projected.allocations.as_slice() != allocations
            || !identity_matches
            || !belongs_to_lifecycle
        {
            return Err(delta_invariant(
                "structural lifecycle ownership provenance diverges from exact retained ownership",
            ));
        }
        Ok(Some(projected))
    }

    pub(in crate::engine_v2::scheduler::state) fn validate_structural_scalar_lifecycle_endpoint(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        lifecycle: &StructuralLifecycleWitness,
    ) -> Result<(), EngineV2Error> {
        let descriptor = self
            .projected_structural_descriptor(delta, lifecycle.source().family(), applying)?
            .ok_or_else(|| {
                delta_invariant("structural lifecycle witness has no structural family endpoint")
            })?;
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let member = descriptor
            .validated(&self.program, &context)?
            .resolve(lifecycle.source().structural_ordinal(), &context)?;
        if member.instance() != lifecycle.instance()
            || descriptor
                .instances()
                .at(lifecycle.source().descriptor_offset())?
                != lifecycle.instance()
        {
            return Err(delta_invariant(
                "structural lifecycle source diverges from its certified member identity",
            ));
        }

        let template = descriptor.leaf().template();
        let work = self.program.executable_work_for_job_at(
            member.logical().job,
            template,
            member.logical().iteration,
        )?;
        let expected_runtime = RuntimeInstance {
            id: member.instance(),
            identity: member.logical().clone(),
            template,
            status: if lifecycle.is_queued() {
                InstanceStatus::Queued
            } else {
                InstanceStatus::Running
            },
            remaining_work: work,
        };
        let projected_runtime = projected_edit_value(
            &self.instances.0,
            &delta.instances,
            lifecycle.instance(),
            applying,
            |edit| edit.instance,
            |edit| (&edit.before, &edit.after),
        );
        if projected_runtime.as_ref() != Some(&expected_runtime) {
            return Err(delta_invariant(
                "structural lifecycle runtime diverges from certified member authority",
            ));
        }

        let mut certified_ready = ReadyEntry::new(
            member.instance(),
            lifecycle.enqueued_at(),
            member.scheduler_sequence(),
        );
        if let Some((source_template, sequence)) = member.public_sequence() {
            certified_ready = certified_ready.with_public_queue(QueueIdentity::source(
                &expected_runtime,
                source_template,
                lifecycle.enqueued_at(),
                sequence,
            ));
        }
        let certified_public_queue = certified_ready.public_queue;
        let expected_ready = lifecycle.is_queued().then_some(certified_ready);
        let projected_ready = projected_edit_value(
            &self.ready.0,
            &delta.ready,
            lifecycle.instance(),
            applying,
            |edit| edit.instance,
            |edit| (&edit.before, &edit.after),
        );
        if projected_ready != expected_ready {
            return Err(delta_invariant(
                "structural lifecycle ready entry diverges from certified member authority",
            ));
        }

        let projected_running = projected_edit_value(
            &self.running.0,
            &delta.running,
            lifecycle.instance(),
            applying,
            |edit| edit.instance,
            |edit| (&edit.before, &edit.after),
        );
        let Some(binding) = lifecycle.binding_provenance() else {
            return if projected_running.is_none() {
                Ok(())
            } else {
                Err(delta_invariant(
                    "queued structural lifecycle has a running entry",
                ))
            };
        };
        let projected_ownership = self.projected_structural_binding_ownership(
            delta,
            applying,
            binding,
            &expected_runtime,
            template,
        )?;
        let expected_running_queue = match projected_ownership.as_ref() {
            Some(ownership) if ownership.service_templates.contains(&template) => ownership
                .service_queues
                .get(&template)
                .copied()
                .ok_or_else(|| {
                    delta_invariant(
                        "structural lifecycle protected service has no retained queue alias",
                    )
                })?
                .into(),
            _ => certified_public_queue,
        };
        if !projected_running.as_ref().is_some_and(|running| {
            running.instance == lifecycle.instance()
                && running.allocations.as_slice() == binding.direct_allocations()
                && running.public_queue == expected_running_queue
        }) {
            return Err(delta_invariant(
                "structural lifecycle running entry diverges from certified binding authority",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn validate_structural_retirement_running_entry(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        running: &RunningEntry,
        lifecycle: &StructuralLifecycleWitness,
    ) -> Result<(), EngineV2Error> {
        let descriptor = self
            .transient_structural_descriptor(delta, lifecycle.source().family(), applying)?
            .ok_or_else(|| {
                delta_invariant(
                    "structural retirement running entry has no transient family authority",
                )
            })?;
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let member = descriptor
            .validated(&self.program, &context)?
            .resolve(lifecycle.source().structural_ordinal(), &context)?;
        let template = descriptor.leaf().template();
        let work = self.program.executable_work_for_job_at(
            member.logical().job,
            template,
            member.logical().iteration,
        )?;
        let expected_runtime = RuntimeInstance {
            id: member.instance(),
            identity: member.logical().clone(),
            template,
            status: InstanceStatus::Running,
            remaining_work: work,
        };
        let expected_public_queue = member.public_sequence().map(|(source_template, sequence)| {
            QueueIdentity::source(
                &expected_runtime,
                source_template,
                lifecycle.enqueued_at(),
                sequence,
            )
        });
        let binding = lifecycle.binding_provenance().ok_or_else(|| {
            delta_invariant("structural retirement has no running binding provenance")
        })?;
        let projected_ownership = self.projected_structural_binding_ownership(
            delta,
            applying,
            binding,
            &expected_runtime,
            template,
        )?;
        let expected_running_queue = match projected_ownership.as_ref() {
            Some(ownership) if ownership.service_templates.contains(&template) => ownership
                .service_queues
                .get(&template)
                .copied()
                .ok_or_else(|| {
                    delta_invariant(
                        "structural retirement protected service has no retained queue alias",
                    )
                })?
                .into(),
            _ => expected_public_queue,
        };
        if running.instance != lifecycle.instance()
            || running.instance != member.instance()
            || running.allocations.as_slice() != binding.direct_allocations()
            || running.public_queue != expected_running_queue
        {
            return Err(delta_invariant(
                "structural retirement running entry diverges from certified binding authority",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn validate_current_ownership_bundles(
        &self,
    ) -> Result<(), EngineV2Error> {
        for (key, ownership) in &self.ownerships.0 {
            let owner = self
                .instances
                .0
                .get(&ownership.owner_instance)
                .ok_or_else(|| delta_invariant("persistent ownership has no acquire runtime"))?;
            if &ownership.key != key
                || ownership.template.device() != key.device
                || !key.matches_identity(&owner.identity)
            {
                return Err(delta_invariant(
                    "persistent ownership key or owner is noncanonical",
                ));
            }
            self.resources.validate_ownership_bundle(
                &ownership.template,
                ownership.owner_instance,
                owner.identity.clone(),
                owner.status,
                &ownership.allocations,
            )?;
        }
        Ok(())
    }
}
