#[cfg(test)]
use super::super::record_scheduler_preflight_footprint;
use super::super::{
    delta_invariant, preflight_change, preflight_map_edits, projected_edit_value,
    source_origin_matches_runtime_coordinate, source_queue_matches_ownership_claim,
    source_queue_matches_runtime, validate_batch_receipt_closure, BTreeMap, BTreeSet,
    BatchFormationKey, BatchTraceDescriptor, DurationTick, EngineV2Error, NodeTemplate,
    PublicQueueOrigin, ScheduledEvent, SchedulerState, SequenceDomainValidator, SequenceId,
    TransitionDelta, ValueChange,
};

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_resources(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let operations = delta.resource_operations.iter().collect::<Vec<_>>();
        if applying {
            self.resources
                .preflight_bundle_operation_chain(&operations, false, true)
        } else {
            let reversed = operations.into_iter().rev().collect::<Vec<_>>();
            self.resources
                .preflight_bundle_operation_chain(&reversed, true, true)
        }
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_instances(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        preflight_map_edits(
            &self.instances.0,
            &delta.instances,
            applying,
            "instance",
            |edit| edit.instance,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_events(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        validate_projected_batch_timeouts: bool,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.event_preflight_entries += 1;
            if validate_projected_batch_timeouts {
                footprint.event_store_visits += self.events.len();
            }
        });
        let now = delta.time.as_ref().map_or(self.now, |change| {
            if applying {
                change.after
            } else {
                change.before
            }
        });
        let mut projected = BTreeMap::new();
        let mut transition = |event: &ScheduledEvent,
                              expected: bool,
                              replacement: bool,
                              validate_schedule: bool|
         -> Result<(), EngineV2Error> {
            let current = projected
                .get(event)
                .copied()
                .unwrap_or_else(|| self.events.contains(event));
            if current != expected {
                return Err(delta_invariant(if expected {
                    "consumed event is absent"
                } else {
                    "event endpoint is already present"
                }));
            }
            let payload_tick_is_valid = !matches!(
                event.payload,
                crate::engine_v2::EventPayload::BatchTimeout(timeout) if timeout.at != event.key.at
            );
            if validate_schedule
                && (event.key.phase != event.payload.phase()
                    || event.key.at < now
                    || !payload_tick_is_valid)
            {
                return Err(delta_invariant("scheduled event endpoint is invalid"));
            }
            projected.insert(event.clone(), replacement);
            Ok(())
        };
        if applying {
            for event in &delta.scheduled {
                transition(event, false, true, true)?;
            }
            for event in &delta.consumed {
                transition(event, true, false, false)?;
            }
        } else {
            for event in delta.consumed.iter().rev() {
                transition(event, false, true, false)?;
            }
            for event in delta.scheduled.iter().rev() {
                transition(event, true, false, false)?;
            }
        }
        self.events
            .preflight_transition(&delta.scheduled, &delta.consumed, applying)?;
        if !validate_projected_batch_timeouts {
            return Ok(());
        }
        let mut projected_timeouts = BTreeSet::new();
        for event in self
            .events
            .iter()
            .chain(&delta.scheduled)
            .chain(&delta.consumed)
            .cloned()
            .collect::<BTreeSet<_>>()
        {
            let present = projected
                .get(&event)
                .copied()
                .unwrap_or_else(|| self.events.contains(&event));
            if !present {
                continue;
            }
            if event.key.phase != event.payload.phase() || event.key.at < now {
                return Err(delta_invariant("projected event endpoint is invalid"));
            }
            if let crate::engine_v2::EventPayload::BatchTimeout(timeout) = event.payload {
                if timeout.at != event.key.at {
                    return Err(delta_invariant(
                        "projected timeout event key and payload diverge",
                    ));
                }
                if validate_projected_batch_timeouts {
                    self.resources.validate_projected_batch_timeout_identity(
                        &delta.resource_operations,
                        applying,
                        timeout,
                    )?;
                    projected_timeouts.insert(timeout);
                }
            }
            if let crate::engine_v2::EventPayload::Complete(instance) = event.payload {
                let runtime = projected_edit_value(
                    &self.instances.0,
                    &delta.instances,
                    instance,
                    applying,
                    |edit| edit.instance,
                    |edit| (&edit.before, &edit.after),
                );
                if runtime.is_none_or(|runtime| runtime.status.is_terminal()) {
                    return Err(delta_invariant(
                        "projected completion event targets a terminal or missing instance",
                    ));
                }
            }
        }
        if validate_projected_batch_timeouts {
            self.resources.validate_projected_batch_timeout_tokens(
                &delta.resource_operations,
                applying,
                &projected_timeouts,
            )?;
        }
        Ok(())
    }

    pub(crate) fn reconcile_batch_timeout_tokens(
        &self,
        delta: &mut TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        let affected = delta
            .resource_operations
            .iter()
            .flat_map(|operation| operation.batch_resource_ids())
            .chain(
                delta
                    .scheduled
                    .iter()
                    .chain(&delta.consumed)
                    .filter_map(|event| match event.payload {
                        crate::engine_v2::EventPayload::BatchTimeout(timeout) => {
                            Some(timeout.resource)
                        }
                        _ => None,
                    }),
            )
            .collect::<BTreeSet<_>>();
        if affected.is_empty() {
            return Ok(());
        }

        let mut additions = BTreeSet::new();
        let mut frontiers = BTreeMap::new();
        for resource in &affected {
            let current_frontier = self
                .events
                .batch_timeouts(*resource)
                .cloned()
                .unwrap_or_default();
            self.resources
                .validate_batch_timeout_frontier(*resource, &current_frontier)?;
            let frontier = self.events.projected_batch_timeout_frontier(
                *resource,
                &delta.scheduled,
                &delta.consumed,
                true,
            )?;
            for timeout in self.resources.reconcile_local_batch_timeout_authority(
                &mut delta.resource_operations,
                *resource,
                &frontier,
            )? {
                additions.insert(timeout);
            }
            frontiers.insert(*resource, frontier);
        }

        let projected_now = delta.time.as_ref().map_or(self.now, |change| change.after);
        let mut sequence = match &delta.sequence {
            Some(change) if change.before == self.next_sequence => change.after,
            Some(_) => {
                return Err(delta_invariant(
                    "batch timeout reconciliation has a stale sequence endpoint",
                ));
            }
            None => self.next_sequence,
        };
        for timeout in additions {
            let frontier = frontiers.get_mut(&timeout.resource).ok_or_else(|| {
                delta_invariant("batch timeout addition has no local frontier authority")
            })?;
            if frontier.contains(&timeout) {
                continue;
            }
            if timeout.at < projected_now {
                return Err(delta_invariant(
                    "batch timeout reconciliation schedules an event in the past",
                ));
            }
            delta.scheduled.push(ScheduledEvent::new(
                timeout.at,
                sequence,
                crate::engine_v2::EventPayload::BatchTimeout(timeout),
            ));
            frontier.insert(timeout);
            sequence = SequenceId(
                sequence
                    .0
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
            );
        }
        if sequence != self.next_sequence {
            delta.sequence = Some(ValueChange::new(self.next_sequence, sequence));
        }

        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_sequence(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        if let Some(change) = &delta.sequence {
            preflight_change(&self.next_sequence, change, applying, "sequence")?;
        }
        if let Some(change) = &delta.queue_sequence {
            preflight_change(
                &self.next_queue_sequence,
                change,
                applying,
                "queue sequence",
            )?;
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn validate_projected_sequence_domains(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.sequence_domain_entries += 1;
            footprint.event_store_visits += self.events.len();
            footprint.instance_store_visits += self.instances.0.len();
            footprint.ready_store_visits += self.ready.0.len();
            footprint.running_store_visits += self.running.0.len();
            footprint.ownership_store_visits += self.ownerships.0.len();
        });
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
        let mut domains =
            SequenceDomainValidator::new(projected_next_sequence, projected_next_queue)?;

        let mut projected_events = BTreeMap::new();
        let mut transition_event = |event: &ScheduledEvent, present: bool| {
            projected_events.insert(event.clone(), present);
        };
        if applying {
            for event in &delta.scheduled {
                transition_event(event, true);
            }
            for event in &delta.consumed {
                transition_event(event, false);
            }
        } else {
            for event in delta.consumed.iter().rev() {
                transition_event(event, true);
            }
            for event in delta.scheduled.iter().rev() {
                transition_event(event, false);
            }
        }
        for event in self
            .events
            .iter()
            .chain(&delta.scheduled)
            .chain(&delta.consumed)
            .collect::<BTreeSet<_>>()
        {
            let present = projected_events
                .get(event)
                .copied()
                .unwrap_or_else(|| self.events.contains(event));
            if present {
                domains.frontier_event(event)?;
            }
        }

        let projected_instance = |id| {
            projected_edit_value(
                &self.instances.0,
                &delta.instances,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            )
        };
        let ownership_keys = self
            .ownerships
            .0
            .keys()
            .cloned()
            .chain(delta.ownerships.iter().map(|edit| edit.key.clone()))
            .collect::<BTreeSet<_>>();
        for id in self
            .ready
            .0
            .keys()
            .copied()
            .chain(delta.ready.iter().map(|edit| edit.instance))
            .collect::<BTreeSet<_>>()
        {
            let Some(ready) = projected_edit_value(
                &self.ready.0,
                &delta.ready,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            domains.policy(ready.queue_sequence, ready.instance, ready.enqueued_at)?;
            let runtime = projected_instance(id)
                .ok_or_else(|| delta_invariant("projected ready origin is missing"))?;
            if let Some(queue) = ready.public_queue {
                if queue.enqueued_at != ready.enqueued_at
                    || !source_queue_matches_runtime(
                        queue,
                        &runtime,
                        self.public_source_template(&runtime)?,
                    )
                {
                    return Err(delta_invariant(
                        "projected public ready origin is noncanonical",
                    ));
                }
                domains.source_claimant(queue, ready.instance)?;
            } else if matches!(
                self.program.template(runtime.template)?,
                NodeTemplate::Operation(operation)
                    if operation.scheduling.resource == crate::engine_v2::ResourceClass::Dqc
                        && operation.scheduling.demands.is_empty()
            ) {
                let lifecycle = self.program.dqc_lifecycle(runtime.template)?;
                let aliases = ownership_keys
                    .iter()
                    .filter_map(|key| {
                        projected_edit_value(
                            &self.ownerships.0,
                            &delta.ownerships,
                            key.clone(),
                            applying,
                            |edit| edit.key.clone(),
                            |edit| (&edit.before, &edit.after),
                        )
                    })
                    .filter(|record| {
                        record.key.authorizes_service_identity(&runtime.identity)
                            && record.acquire_template == lifecycle.acquire
                            && record.service_templates == lifecycle.services
                            && record.release_template == lifecycle.release
                    })
                    .filter_map(|record| {
                        let queue = record.service_queues.get(&runtime.template).copied()?;
                        Some((record, queue))
                    })
                    .collect::<Vec<_>>();
                let [(record, queue)] = aliases.as_slice() else {
                    return Err(delta_invariant(
                        "projected protected ready endpoint lacks one source queue alias",
                    ));
                };
                let PublicQueueOrigin::Source(origin) = queue.origin else {
                    return Err(delta_invariant(
                        "projected protected ready queue has no source origin",
                    ));
                };
                let enqueue_runtime =
                    projected_instance(origin.enqueue_instance).ok_or_else(|| {
                        delta_invariant("projected protected ready queue origin runtime is missing")
                    })?;
                let structural_lifecycle = self.structural_recurrence.projected_lifecycle(
                    &delta.structural_lifecycles,
                    runtime.id,
                    applying,
                )?;
                if !source_queue_matches_ownership_claim(
                    *queue,
                    &runtime,
                    record,
                    &enqueue_runtime,
                    structural_lifecycle.is_some(),
                ) {
                    return Err(delta_invariant(
                        "projected protected ready endpoint has a noncanonical ownership queue claim",
                    ));
                }
                if structural_lifecycle.is_some_and(|lifecycle| lifecycle.is_queued()) {
                    domains.source_deferred_claimant(*queue, ready.instance)?;
                } else {
                    domains.source_claimant(*queue, ready.instance)?;
                }
            }
        }

        for key in &ownership_keys {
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
            for (service, queue) in &record.service_queues {
                let PublicQueueOrigin::Source(origin) = queue.origin else {
                    return Err(delta_invariant(
                        "projected ownership queue does not have a source origin",
                    ));
                };
                let enqueue_runtime =
                    projected_instance(origin.enqueue_instance).ok_or_else(|| {
                        delta_invariant("projected ownership queue origin runtime is missing")
                    })?;
                let owner_runtime = projected_instance(record.owner_instance)
                    .ok_or_else(|| delta_invariant("projected ownership owner is missing"))?;
                if record.key.job != origin.job
                    || !record.key.matches_identity(&enqueue_runtime.identity)
                    || !record.key.matches_identity(&owner_runtime.identity)
                    || !source_queue_matches_runtime(*queue, &enqueue_runtime, *service)
                    || !source_origin_matches_runtime_coordinate(*queue, &owner_runtime)
                    || queue.enqueued_at > projected_now
                {
                    return Err(delta_invariant(
                        "projected ownership queue origin is noncanonical",
                    ));
                }
                domains.source_ownership(*queue, record.key.clone(), *service)?;
            }
        }

        for id in self
            .running
            .0
            .keys()
            .copied()
            .chain(delta.running.iter().map(|edit| edit.instance))
            .collect::<BTreeSet<_>>()
        {
            let Some(running) = projected_edit_value(
                &self.running.0,
                &delta.running,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            if let Some(queue) = running.public_queue {
                let runtime = projected_instance(id)
                    .ok_or_else(|| delta_invariant("projected public running origin is missing"))?;
                let direct = source_queue_matches_runtime(queue, &runtime, runtime.template);
                let structural_coordinate_authority = self
                    .structural_recurrence
                    .projected_lifecycle(&delta.structural_lifecycles, runtime.id, applying)?
                    .is_some();
                let ownership_alias = ownership_keys.iter().any(|key| {
                    projected_edit_value(
                        &self.ownerships.0,
                        &delta.ownerships,
                        key.clone(),
                        applying,
                        |edit| edit.key.clone(),
                        |edit| (&edit.before, &edit.after),
                    )
                    .is_some_and(|record| {
                        let PublicQueueOrigin::Source(origin) = queue.origin else {
                            return false;
                        };
                        projected_instance(origin.enqueue_instance).is_some_and(|enqueue_runtime| {
                            source_queue_matches_ownership_claim(
                                queue,
                                &runtime,
                                &record,
                                &enqueue_runtime,
                                structural_coordinate_authority,
                            )
                        })
                    })
                });
                if !direct && !ownership_alias {
                    return Err(delta_invariant(
                        "projected public running origin is noncanonical",
                    ));
                }
                domains.source_claimant(queue, running.instance)?;
            }
            if let Some(trace) = &running.batch_trace {
                let PublicQueueOrigin::Batch(origin) = trace.queue.origin else {
                    return Err(delta_invariant(
                        "projected public batch does not have a batch origin",
                    ));
                };
                if running.batch_resource != Some(origin.resource) || origin.leader != id {
                    return Err(delta_invariant(
                        "projected public batch origin diverges from its leader",
                    ));
                }
                domains.public(trace.queue)?;
            }
        }
        for key in self
            .batch_formations
            .0
            .keys()
            .copied()
            .chain(delta.batch_formations.iter().map(|edit| edit.key))
            .chain(self.batch_completion_anchors.0.keys().copied())
            .chain(delta.batch_completion_anchors.iter().map(|edit| edit.key))
            .chain(self.batch_completion_issuances.0.keys().copied())
            .chain(delta.batch_completion_issuances.iter().map(|edit| edit.key))
            .collect::<BTreeSet<_>>()
        {
            if let Some(provenance) = projected_edit_value(
                &self.batch_formations.0,
                &delta.batch_formations,
                key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            ) {
                domains.public(provenance.queue)?;
            }
        }
        let issuance_candidates = self
            .batch_completion_issuances
            .0
            .keys()
            .copied()
            .chain(delta.batch_completion_issuances.iter().map(|edit| edit.key))
            .collect::<BTreeSet<_>>();
        for key in &issuance_candidates {
            let Some(issuance) = projected_edit_value(
                &self.batch_completion_issuances.0,
                &delta.batch_completion_issuances,
                *key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            for issued in &issuance.members {
                let runtime = projected_instance(issued.member.instance).ok_or_else(|| {
                    delta_invariant("projected batch sequence authority member is missing")
                })?;
                domains.batch_authority(&issued.event, !runtime.status.is_terminal())?;
            }
        }
        let mut dependency_events = BTreeMap::new();
        for key in self
            .batch_completion_dependencies
            .0
            .keys()
            .copied()
            .chain(
                delta
                    .batch_completion_dependencies
                    .iter()
                    .map(|edit| edit.key),
            )
            .collect::<BTreeSet<_>>()
        {
            let Some(dependency) = projected_edit_value(
                &self.batch_completion_dependencies.0,
                &delta.batch_completion_dependencies,
                key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            if dependency_events
                .insert(dependency.event.key.sequence, dependency.event.clone())
                .is_some_and(|existing| existing != dependency.event)
            {
                return Err(delta_invariant(
                    "projected completion dependencies alias divergent event authority",
                ));
            }
        }
        for event in dependency_events.values() {
            let retained_by_active_issuance = issuance_candidates.iter().any(|key| {
                projected_edit_value(
                    &self.batch_completion_issuances.0,
                    &delta.batch_completion_issuances,
                    *key,
                    applying,
                    |edit| edit.key,
                    |edit| (&edit.before, &edit.after),
                )
                .is_some_and(|issuance| {
                    issuance.members.iter().any(|issued| issued.event == *event)
                })
            });
            if !retained_by_active_issuance {
                domains.batch_authority(event, false)?;
            }
        }
        domains.finish()
    }

    pub(in crate::engine_v2::scheduler::state) fn validate_projected_batch_formations(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let projected_now = delta.time.as_ref().map_or(self.now, |change| {
            if applying {
                change.after
            } else {
                change.before
            }
        });
        let projected_running = |id| {
            projected_edit_value(
                &self.running.0,
                &delta.running,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            )
        };
        let projected_instance = |id| {
            projected_edit_value(
                &self.instances.0,
                &delta.instances,
                id,
                applying,
                |edit| edit.instance,
                |edit| (&edit.before, &edit.after),
            )
        };
        let mut event_edits = BTreeMap::new();
        if applying {
            for event in &delta.scheduled {
                event_edits.insert(event.clone(), true);
            }
            for event in &delta.consumed {
                event_edits.insert(event.clone(), false);
            }
        } else {
            for event in delta.consumed.iter().rev() {
                event_edits.insert(event.clone(), true);
            }
            for event in delta.scheduled.iter().rev() {
                event_edits.insert(event.clone(), false);
            }
        }
        let projected_event_present = |event: &ScheduledEvent| {
            event_edits
                .get(event)
                .copied()
                .unwrap_or_else(|| self.events.contains(event))
        };

        let keys = self
            .batch_formations
            .0
            .keys()
            .copied()
            .chain(delta.batch_formations.iter().map(|edit| edit.key))
            .chain(
                self.resources
                    .active_batch_receipt_keys()
                    .into_iter()
                    .map(|(resource, batch)| BatchFormationKey::new(resource, batch)),
            )
            .chain(
                delta
                    .resource_operations
                    .iter()
                    .flat_map(|operation| operation.active_batch_receipt_edit_keys())
                    .map(|(resource, batch)| BatchFormationKey::new(resource, batch)),
            )
            .collect::<BTreeSet<_>>();
        let mut projected_provenance_keys = BTreeSet::new();
        let mut projected_receipt_keys = BTreeSet::new();
        let mut projected_anchor_keys = BTreeSet::new();
        for key in keys.iter().copied() {
            let projected_provenance = projected_edit_value(
                &self.batch_formations.0,
                &delta.batch_formations,
                key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            );
            let projected_receipt = self.resources.projected_active_batch_receipt(
                &delta.resource_operations,
                applying,
                key.resource,
                key.batch,
            )?;
            let projected_anchor = projected_edit_value(
                &self.batch_completion_anchors.0,
                &delta.batch_completion_anchors,
                key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            );
            let projected_issuance = projected_edit_value(
                &self.batch_completion_issuances.0,
                &delta.batch_completion_issuances,
                key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            );
            let projected_resource_anchor =
                self.resources.projected_active_batch_completion_anchor(
                    &delta.resource_operations,
                    applying,
                    key.resource,
                    key.batch,
                )?;
            let (provenance, receipt, anchor, issuance) = match (
                projected_provenance,
                projected_receipt,
                projected_anchor,
                projected_issuance,
                projected_resource_anchor,
            ) {
                (None, None, None, None, None) => continue,
                (None, None, None, Some(_), None) => continue,
                (
                    Some(provenance),
                    Some(receipt),
                    Some(anchor),
                    Some(issuance),
                    Some(resource_anchor),
                ) if anchor == resource_anchor => (provenance, receipt, anchor, issuance),
                _ => {
                    return Err(delta_invariant(
                        "projected batch provenance, receipt, and completion anchors diverge",
                    ));
                }
            };
            projected_provenance_keys.insert(key);
            projected_receipt_keys.insert(key);
            projected_anchor_keys.insert(key);
            validate_batch_receipt_closure(&provenance, &receipt)?;
            if anchor.members != provenance.members || anchor.events != receipt.completion_events {
                return Err(delta_invariant(
                    "projected scheduler completion anchor diverges from batch authority",
                ));
            }
            if issuance.key != key
                || issuance.members.len() != receipt.members.len()
                || issuance
                    .members
                    .iter()
                    .zip(&receipt.members)
                    .zip(&receipt.completion_events)
                    .any(|((issued, member), event)| {
                        issued.member != *member
                            || issued.event != *event
                            || projected_instance(member.instance)
                                .is_none_or(|runtime| runtime.identity != issued.logical)
                    })
            {
                return Err(delta_invariant(
                    "projected completion issuance diverges from batch authority",
                ));
            }
            let PublicQueueOrigin::Batch(origin) = provenance.queue.origin else {
                return Err(delta_invariant(
                    "projected batch provenance has no batch origin",
                ));
            };
            if provenance.key != key
                || provenance.members.is_empty()
                || provenance.members[0] != provenance.leader
                || provenance
                    .members
                    .iter()
                    .copied()
                    .collect::<BTreeSet<_>>()
                    .len()
                    != provenance.members.len()
                || provenance.member_allocations.len() != provenance.members.len()
                || provenance.completion_sequences.len() != provenance.members.len()
                || provenance.physical_allocation.instance != provenance.leader
                || provenance.physical_allocation.resource != provenance.controller
                || provenance.physical_allocation.started_at != provenance.formed_at
                || provenance.formed_at > projected_now
                || projected_now > provenance.completion_at
                || provenance.formed_at.checked_add(provenance.duration)?
                    != provenance.completion_at
                || i128::try_from(provenance.formed_work.raw())
                    .ok()
                    .and_then(|work| DurationTick::new(work).ok())
                    != Some(provenance.duration)
                || origin.resource != key.resource
                || origin.batch != key.batch
                || origin.leader != provenance.leader
                || origin.compatibility != provenance.compatibility
                || u64::from(provenance.controller.0) != provenance.compatibility.0
            {
                return Err(delta_invariant(
                    "projected batch formation facts are noncanonical",
                ));
            }
            let leader_runtime = projected_instance(provenance.leader)
                .ok_or_else(|| delta_invariant("projected batch leader runtime is missing"))?;
            let NodeTemplate::Operation(operation) =
                self.program.template(leader_runtime.template)?
            else {
                return Err(delta_invariant(
                    "projected batch leader is not an operation",
                ));
            };
            let expected_label = operation
                .scheduling
                .public_trace
                .as_ref()
                .map(|trace| {
                    trace
                        .resource_labels
                        .get(&provenance.controller)
                        .cloned()
                        .unwrap_or_else(|| trace.resource_label.clone())
                })
                .unwrap_or_else(|| format!("resource_{}", provenance.controller.0));
            let expected_capacity = u128::from(
                provenance
                    .physical_allocation
                    .capacity
                    .qubits
                    .max(provenance.physical_allocation.capacity.lanes)
                    .max(1),
            );
            if provenance.resource_label != expected_label
                || provenance.capacity_units != expected_capacity
            {
                return Err(delta_invariant(
                    "projected batch descriptor diverges from selected controller",
                ));
            }

            let mut active = 0_usize;
            let mut active_enqueues = Vec::new();
            for (index, member) in provenance.members.iter().copied().enumerate() {
                let runtime = projected_instance(member)
                    .ok_or_else(|| delta_invariant("projected batch member is missing"))?;
                let receipt_event = &receipt.completion_events[index];
                let receipt_member = &receipt.members[index];
                let resource_member = self.resources.projected_active_batch_member(
                    &delta.resource_operations,
                    applying,
                    key.resource,
                    receipt_member.allocation,
                )?;
                let member_events = self
                    .events
                    .iter()
                    .chain(&delta.scheduled)
                    .chain(&delta.consumed)
                    .filter(|event| {
                        event.payload == crate::engine_v2::EventPayload::Complete(member)
                    })
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .filter(|event| projected_event_present(event))
                    .collect::<Vec<_>>();
                if runtime.status.is_terminal() {
                    if !member_events.is_empty() || resource_member.is_some() {
                        return Err(delta_invariant(
                            "projected terminal batch member retains a record or event",
                        ));
                    }
                    continue;
                }
                if resource_member
                    != Some((
                        receipt_member.clone(),
                        crate::engine_v2::BatchMemberStatus::Ready,
                    ))
                {
                    return Err(delta_invariant(
                        "projected running batch member lacks its exact resource record",
                    ));
                }
                let running = projected_running(member)
                    .ok_or_else(|| delta_invariant("projected batch member is not running"))?;
                active = active
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("projected batch members"))?;
                active_enqueues.extend(
                    running
                        .public_queue
                        .map(|queue| queue.enqueued_at)
                        .or_else(|| {
                            running
                                .allocations
                                .iter()
                                .find(|allocation| {
                                    allocation.id == provenance.member_allocations[index]
                                })
                                .map(|allocation| allocation.started_at)
                        }),
                );
                let expected_trace = (index == 0).then(|| BatchTraceDescriptor {
                    source: "batch".to_string(),
                    stage_signature: "batch:DQC_BATCH".to_string(),
                    resource_label: provenance.resource_label.clone(),
                    queue: provenance.queue,
                    started_at: provenance.formed_at,
                    duration: provenance.duration,
                    capacity_units: provenance.capacity_units,
                    queue_area_ticks: 0,
                });
                if running.batch_formation != Some(key)
                    || running.batch_resource != Some(key.resource)
                    || running.batch.as_deref() != Some("DQC_BATCH")
                    || running.batch_leader != (index == 0)
                    || running.service_started_at != Some(provenance.formed_at)
                    || running.batch_trace != expected_trace
                    || !running
                        .allocations
                        .iter()
                        .any(|allocation| allocation.id == provenance.member_allocations[index])
                    || (index == 0
                        && running.allocations.first() != Some(&provenance.physical_allocation))
                {
                    return Err(delta_invariant(
                        "projected batch running member diverges from provenance",
                    ));
                }
                if member_events.as_slice() != [receipt_event] {
                    return Err(delta_invariant(
                        "projected batch completion event diverges from provenance",
                    ));
                }
            }
            if active == 0 {
                return Err(delta_invariant(
                    "projected terminal batch retains provenance",
                ));
            }
            if active == provenance.members.len() {
                let oldest = active_enqueues
                    .into_iter()
                    .min()
                    .ok_or_else(|| delta_invariant("projected batch has no source enqueue"))?;
                let expected_enqueue = match provenance.reason {
                    crate::engine_v2::BatchFormationReason::Capacity => oldest,
                    crate::engine_v2::BatchFormationReason::Timeout => provenance.formed_at,
                };
                if provenance.queue.enqueued_at != expected_enqueue {
                    return Err(delta_invariant(
                        "projected batch enqueue diverges from formation reason",
                    ));
                }
            }
        }
        if projected_receipt_keys != projected_provenance_keys
            || projected_anchor_keys != projected_provenance_keys
        {
            return Err(delta_invariant(
                "projected BatchServer receipts and scheduler provenance diverge",
            ));
        }
        let issuance_candidates = self
            .batch_completion_issuances
            .0
            .keys()
            .copied()
            .chain(delta.batch_completion_issuances.iter().map(|edit| edit.key))
            .collect::<BTreeSet<_>>();
        let mut dependency_members = BTreeMap::<(BatchFormationKey, u64), usize>::new();
        let mut dependency_content = BTreeMap::new();
        for dependency_key in self
            .batch_completion_dependencies
            .0
            .keys()
            .copied()
            .chain(
                delta
                    .batch_completion_dependencies
                    .iter()
                    .map(|edit| edit.key),
            )
            .collect::<BTreeSet<_>>()
        {
            let Some(dependency) = projected_edit_value(
                &self.batch_completion_dependencies.0,
                &delta.batch_completion_dependencies,
                dependency_key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            if dependency.key != dependency_key
                || !projected_provenance_keys.contains(&dependency_key.witness)
                || dependency.member.allocation != dependency_key.allocation
            {
                return Err(delta_invariant(
                    "projected completion dependency has invalid live witness identity",
                ));
            }
            let witness = self
                .resources
                .projected_active_batch_witness(
                    &delta.resource_operations,
                    applying,
                    dependency_key.witness.resource,
                    dependency_key.witness.batch,
                )?
                .ok_or_else(|| {
                    delta_invariant("projected completion dependency owner has no witness")
                })?;
            let selected_count = usize::try_from(witness.selected_count)
                .map_err(|_| EngineV2Error::IdentityOverflow("projected batch selected count"))?;
            let index = usize::try_from(dependency_key.witness_index).map_err(|_| {
                EngineV2Error::IdentityOverflow("projected dependency witness index")
            })?;
            if index < selected_count
                || witness.eligible_members.get(index) != Some(&dependency.member)
                || dependency.event.key.phase != crate::engine_v2::EventPhase::Completion
                || dependency.event.payload
                    != crate::engine_v2::EventPayload::Complete(dependency.member.instance)
            {
                return Err(delta_invariant(
                    "projected dependency content diverges from its witness member",
                ));
            }
            let runtime = projected_instance(dependency.member.instance).ok_or_else(|| {
                delta_invariant("projected completion dependency runtime is missing")
            })?;
            if runtime.identity != dependency.logical {
                return Err(delta_invariant(
                    "projected completion dependency logical identity diverges",
                ));
            }
            match self.resources.projected_active_batch_member(
                &delta.resource_operations,
                applying,
                dependency_key.witness.resource,
                dependency.member.allocation,
            )? {
                Some((member, crate::engine_v2::BatchMemberStatus::Ready))
                    if member == dependency.member =>
                {
                    let active_sources = issuance_candidates
                        .iter()
                        .filter_map(|key| {
                            projected_edit_value(
                                &self.batch_completion_issuances.0,
                                &delta.batch_completion_issuances,
                                *key,
                                applying,
                                |edit| edit.key,
                                |edit| (&edit.before, &edit.after),
                            )
                        })
                        .filter(|issuance| {
                            issuance.key.resource == dependency_key.witness.resource
                                && issuance.key.batch > dependency_key.witness.batch
                                && issuance.members.iter().any(|issued| {
                                    issued.member == dependency.member
                                        && issued.logical == dependency.logical
                                        && issued.event == dependency.event
                                })
                        })
                        .count();
                    if active_sources != 1 {
                        return Err(delta_invariant(
                            "projected ready dependency has no unique active issuance source",
                        ));
                    }
                }
                None if runtime.status.is_terminal() => {}
                _ => {
                    return Err(delta_invariant(
                        "projected dependency member has noncanonical lifecycle role",
                    ));
                }
            }
            let content = (
                dependency.member.clone(),
                dependency.logical,
                dependency.event.clone(),
            );
            if dependency_content
                .insert(dependency.member.allocation, content.clone())
                .is_some_and(|existing| existing != content)
            {
                return Err(delta_invariant(
                    "projected live witnesses retain divergent dependency content",
                ));
            }
            let cardinality = dependency_members
                .entry((dependency_key.witness, dependency_key.witness_index))
                .or_default();
            *cardinality = cardinality
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "projected dependency cardinality",
                ))?;
        }
        for key in &projected_provenance_keys {
            let witness = self
                .resources
                .projected_active_batch_witness(
                    &delta.resource_operations,
                    applying,
                    key.resource,
                    key.batch,
                )?
                .ok_or_else(|| {
                    delta_invariant("projected batch provenance has no formation witness")
                })?;
            let selected_count = usize::try_from(witness.selected_count)
                .map_err(|_| EngineV2Error::IdentityOverflow("projected batch selected count"))?;
            for (index, member) in witness
                .eligible_members
                .iter()
                .enumerate()
                .skip(selected_count)
            {
                let queued = self
                    .resources
                    .projected_active_batch_member(
                        &delta.resource_operations,
                        applying,
                        key.resource,
                        member.allocation,
                    )?
                    .is_some_and(|(current, status)| {
                        current == *member && status == crate::engine_v2::BatchMemberStatus::Queued
                    });
                let count = dependency_members
                    .get(&(
                        *key,
                        u64::try_from(index).map_err(|_| {
                            EngineV2Error::IdentityOverflow("projected batch witness member index")
                        })?,
                    ))
                    .copied()
                    .unwrap_or(0);
                if (queued && count != 0) || (!queued && count != 1) {
                    return Err(delta_invariant(
                        "projected witness dependency cardinality is noncanonical",
                    ));
                }
            }
        }
        let projected_issuance_keys = issuance_candidates
            .iter()
            .copied()
            .filter(|key| {
                projected_edit_value(
                    &self.batch_completion_issuances.0,
                    &delta.batch_completion_issuances,
                    *key,
                    applying,
                    |edit| edit.key,
                    |edit| (&edit.before, &edit.after),
                )
                .is_some()
            })
            .collect::<BTreeSet<_>>();
        if projected_issuance_keys != projected_provenance_keys {
            return Err(delta_invariant(
                "projected issuance keys diverge from active formations",
            ));
        }
        for key in issuance_candidates {
            let Some(issuance) = projected_edit_value(
                &self.batch_completion_issuances.0,
                &delta.batch_completion_issuances,
                key,
                applying,
                |edit| edit.key,
                |edit| (&edit.before, &edit.after),
            ) else {
                continue;
            };
            if issuance.key != key
                || issuance.members.is_empty()
                || key.batch
                    >= self.resources.projected_batch_issuance_bound(
                        &delta.resource_operations,
                        applying,
                        key.resource,
                    )?
            {
                return Err(delta_invariant(
                    "projected batch completion issuance has invalid stable identity",
                ));
            }
            let first_sequence = issuance.members[0].event.key.sequence.0;
            for (index, issued) in issuance.members.iter().enumerate() {
                let expected_sequence = first_sequence
                    .checked_add(u64::try_from(index).map_err(|_| {
                        EngineV2Error::IdentityOverflow("projected batch issuance member index")
                    })?)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "projected batch issuance sequence range",
                    ))?;
                let runtime = projected_instance(issued.member.instance).ok_or_else(|| {
                    delta_invariant("projected batch completion issuance member is missing")
                })?;
                if issued.event.key.sequence.0 != expected_sequence
                    || issued.event.key.phase != crate::engine_v2::EventPhase::Completion
                    || issued.event.payload
                        != crate::engine_v2::EventPayload::Complete(issued.member.instance)
                    || runtime.identity != issued.logical
                {
                    return Err(delta_invariant(
                        "projected batch completion issuance has noncanonical retained authority",
                    ));
                }
            }
        }
        for id in self
            .running
            .0
            .keys()
            .copied()
            .chain(delta.running.iter().map(|edit| edit.instance))
            .collect::<BTreeSet<_>>()
        {
            let Some(running) = projected_running(id) else {
                continue;
            };
            if let Some(key) = running.batch_formation {
                if !keys.contains(&key)
                    || projected_edit_value(
                        &self.batch_formations.0,
                        &delta.batch_formations,
                        key,
                        applying,
                        |edit| edit.key,
                        |edit| (&edit.before, &edit.after),
                    )
                    .is_none()
                {
                    return Err(delta_invariant(
                        "projected running batch has no formation provenance",
                    ));
                }
            } else if running.batch.as_deref() == Some("DQC_BATCH") || running.batch_trace.is_some()
            {
                let mut independent_members = 0usize;
                if let Some(resource) = running.batch_resource {
                    for allocation in &running.allocations {
                        if allocation.resource == resource
                            && self.resources.projected_is_independent_ready_batch_member(
                                &delta.resource_operations,
                                applying,
                                resource,
                                allocation.id,
                                running.instance,
                            )?
                        {
                            independent_members += 1;
                        }
                    }
                }
                let independent = running.batch_resource.is_some()
                    && running.batch_trace.is_some() == running.batch_leader
                    && independent_members == 1;
                if !independent {
                    return Err(delta_invariant(
                        "projected running controller batch lacks provenance",
                    ));
                }
            }
        }
        Ok(())
    }
}
