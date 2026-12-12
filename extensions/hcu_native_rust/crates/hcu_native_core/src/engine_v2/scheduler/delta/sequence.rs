use super::{
    delta_invariant, journaled_compact_ranges, validate_issued_sequence_intervals,
    validate_lifecycle_span_partition, BTreeSet, BatchFormationEvidence, BatchFormationReason,
    DurationTick, EventPayload, PublicQueueOrigin, ScheduledEvent, TransitionDelta,
};

impl TransitionDelta {
    pub(super) fn validate_structural_continuation_closure(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        for edit in &self.structural_continuations {
            let (before, after) = edit.endpoints();
            match (before.as_ref(), after.as_ref()) {
                (None, Some(continuation)) => {
                    let matching_retirements = self
                        .structural_lifecycles
                        .iter()
                        .filter(|lifecycle| {
                            let (before, after) = lifecycle.endpoints();
                            before.as_ref().is_some_and(|witness| {
                                witness.instance() == continuation.instance()
                                    && witness.source() == continuation.source()
                                    && witness.running_allocations().is_some()
                            }) && after.is_none()
                        })
                        .count();
                    let matching_events = self
                        .scheduled
                        .iter()
                        .filter(|event| {
                            event.payload == EventPayload::Materialize(continuation.instance())
                        })
                        .count();
                    if matching_retirements != 1 || matching_events != 1 {
                        return Err(delta_invariant(
                            "structural continuation creation requires one exact lifecycle retirement and handoff event",
                        ));
                    }
                }
                (Some(continuation), None) => {
                    let matching_events = self
                        .consumed
                        .iter()
                        .filter(|event| {
                            event.payload == EventPayload::Materialize(continuation.instance())
                        })
                        .count();
                    if matching_events != 1 {
                        return Err(delta_invariant(
                            "structural continuation retirement requires its exact consumed handoff event",
                        ));
                    }
                }
                _ => {
                    return Err(delta_invariant(
                        "structural continuation edit is not an immutable handoff transition",
                    ))
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_batch_formation_closure(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        for edit in &self.batch_formations {
            let (provenance, anchor, issuance) = match (&edit.before, &edit.after) {
                (None, Some(provenance)) => {
                    let anchor = self
                        .batch_completion_anchors
                        .iter()
                        .find(|anchor| {
                            anchor.key == edit.key
                                && anchor.before.is_none()
                                && anchor.after.is_some()
                        })
                        .and_then(|anchor| anchor.after.as_ref())
                        .ok_or_else(|| {
                            delta_invariant("batch formation lacks its completion anchor creation")
                        })?;
                    let issuance = self
                        .batch_completion_issuances
                        .iter()
                        .find(|issuance| {
                            issuance.key == edit.key
                                && issuance.before.is_none()
                                && issuance.after.is_some()
                        })
                        .and_then(|issuance| issuance.after.as_ref())
                        .ok_or_else(|| {
                            delta_invariant(
                                "batch formation lacks its completion issuance creation",
                            )
                        })?;
                    (provenance, anchor, Some(issuance))
                }
                (Some(provenance), None) => {
                    let anchor = self
                        .batch_completion_anchors
                        .iter()
                        .find(|anchor| {
                            anchor.key == edit.key
                                && anchor.before.is_some()
                                && anchor.after.is_none()
                        })
                        .and_then(|anchor| anchor.before.as_ref())
                        .ok_or_else(|| {
                            delta_invariant("batch completion lacks its completion anchor removal")
                        })?;
                    let issuance = self
                        .batch_completion_issuances
                        .iter()
                        .find(|issuance| {
                            issuance.key == edit.key
                                && issuance.before.is_some()
                                && issuance.after.is_none()
                        })
                        .and_then(|issuance| issuance.before.as_ref());
                    (provenance, anchor, issuance)
                }
                _ => continue,
            };
            let expected_events = provenance
                .members
                .iter()
                .map(|member| {
                    let sequence = provenance
                        .completion_sequences
                        .get(member)
                        .copied()
                        .ok_or_else(|| {
                            delta_invariant("batch provenance omits an anchored member sequence")
                        })?;
                    Ok(ScheduledEvent::new(
                        provenance.completion_at,
                        sequence,
                        EventPayload::Complete(*member),
                    ))
                })
                .collect::<Result<Vec<_>, crate::engine_v2::EngineV2Error>>()?;
            let expected_eligible_count = match provenance.evidence {
                BatchFormationEvidence::Capacity { eligible_count, .. } => eligible_count,
                BatchFormationEvidence::Timeout(_) => u64::try_from(provenance.members.len())
                    .map_err(|_| delta_invariant("batch provenance member count overflows"))?,
            };
            if anchor.resource != edit.key.resource
                || anchor.batch != edit.key.batch
                || anchor.eligible_count != expected_eligible_count
                || anchor.members != provenance.members
                || anchor.events != expected_events
            {
                return Err(delta_invariant(
                    "batch completion anchor diverges from formation provenance",
                ));
            }
            if let Some(issuance) = issuance {
                if issuance.key != edit.key
                    || issuance.members.len() != provenance.members.len()
                    || issuance
                        .members
                        .iter()
                        .zip(&provenance.members)
                        .zip(&provenance.member_allocations)
                        .zip(&expected_events)
                        .any(|(((issued, member), allocation), event)| {
                            issued.member.instance != *member
                                || issued.member.allocation != *allocation
                                || issued.member.compatibility != provenance.compatibility
                                || issued.event != *event
                        })
                {
                    return Err(delta_invariant(
                        "batch completion issuance diverges from canonical formation",
                    ));
                }
            }

            let (None, Some(provenance)) = (&edit.before, &edit.after) else {
                continue;
            };
            let formation = self
                .resource_operations
                .iter()
                .flat_map(|operation| &operation.outcome().formed_batches)
                .find(|formation| {
                    formation.resource == provenance.key.resource
                        && formation.id == provenance.key.batch
                })
                .ok_or_else(|| {
                    delta_invariant("batch provenance has no canonical formation outcome")
                })?;
            let physical = [provenance.physical_allocation.clone()];
            if formation.compatibility != provenance.compatibility
                || formation.reason != provenance.reason
                || formation.members != provenance.members
                || formation.allocations != provenance.member_allocations
                || formation.formed_at != provenance.formed_at
                || formation.cost != provenance.formed_work
                || formation.members.first().copied() != Some(provenance.leader)
                || u64::from(provenance.controller.0) != formation.compatibility.0
                || !self.resource_operations.iter().any(|operation| {
                    operation.matches_batch_service_start(provenance.leader, &physical)
                })
                || i128::try_from(provenance.formed_work.raw())
                    .ok()
                    .and_then(|work| DurationTick::new(work).ok())
                    != Some(provenance.duration)
                || provenance.formed_at.checked_add(provenance.duration)?
                    != provenance.completion_at
            {
                return Err(delta_invariant(
                    "batch provenance diverges from its canonical resource formation",
                ));
            }
            let PublicQueueOrigin::Batch(origin) = provenance.queue.origin else {
                return Err(delta_invariant(
                    "batch provenance has a non-batch public origin",
                ));
            };
            if origin.resource != provenance.key.resource
                || origin.batch != provenance.key.batch
                || origin.leader != provenance.leader
                || origin.compatibility != provenance.compatibility
            {
                return Err(delta_invariant(
                    "batch public origin diverges from formation provenance",
                ));
            }
            let oldest_member_enqueue = provenance
                .members
                .iter()
                .filter_map(|member| {
                    self.running
                        .iter()
                        .find(|running| {
                            running.instance == *member
                                && running.after.as_ref().is_some_and(|after| {
                                    after.batch_formation == Some(provenance.key)
                                })
                        })
                        .and_then(|running| running.before.as_ref())
                        .and_then(|running| running.public_queue)
                        .map(|queue| queue.enqueued_at)
                })
                .min()
                .or_else(|| {
                    provenance
                        .member_allocations
                        .iter()
                        .filter_map(|allocation| {
                            self.running
                                .iter()
                                .filter(|running| {
                                    running.after.as_ref().is_some_and(|after| {
                                        after.batch_formation == Some(provenance.key)
                                    })
                                })
                                .filter_map(|running| running.before.as_ref())
                                .flat_map(|running| &running.allocations)
                                .find(|candidate| candidate.id == *allocation)
                                .map(|candidate| candidate.started_at)
                        })
                        .min()
                })
                .ok_or_else(|| {
                    delta_invariant("batch provenance has no canonical member enqueue")
                })?;
            let expected_enqueue = match provenance.reason {
                BatchFormationReason::Capacity => oldest_member_enqueue,
                BatchFormationReason::Timeout => provenance.formed_at,
            };
            if provenance.queue.enqueued_at != expected_enqueue {
                return Err(delta_invariant(
                    "batch provenance has noncanonical formation enqueue semantics",
                ));
            }
            let expected_capacity = u128::from(
                provenance
                    .physical_allocation
                    .capacity
                    .qubits
                    .max(provenance.physical_allocation.capacity.lanes)
                    .max(1),
            );
            if provenance.capacity_units != expected_capacity
                || provenance.physical_allocation.started_at != provenance.formed_at
            {
                return Err(delta_invariant(
                    "batch provenance diverges from physical controller allocation",
                ));
            }
            for (index, member) in provenance.members.iter().copied().enumerate() {
                let running =
                    self.running
                        .iter()
                        .find(|running| {
                            running.instance == member
                                && running.after.as_ref().is_some_and(|after| {
                                    after.batch_formation == Some(provenance.key)
                                })
                        })
                        .and_then(|running| running.after.as_ref())
                        .ok_or_else(|| {
                            delta_invariant("batch provenance member has no running formation edit")
                        })?;
                let expected_trace = (index == 0).then_some(provenance).map(|provenance| {
                    crate::engine_v2::BatchTraceDescriptor {
                        source: "batch".to_string(),
                        stage_signature: "batch:DQC_BATCH".to_string(),
                        resource_label: provenance.resource_label.clone(),
                        queue: provenance.queue,
                        started_at: provenance.formed_at,
                        duration: provenance.duration,
                        capacity_units: provenance.capacity_units,
                        queue_area_ticks: 0,
                    }
                });
                if running.batch_formation != Some(provenance.key)
                    || running.batch_resource != Some(provenance.key.resource)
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
                        "batch running member diverges from formation provenance",
                    ));
                }
                let sequence = provenance.completion_sequences.get(&member).copied();
                if self
                    .scheduled
                    .iter()
                    .filter(|event| {
                        event.key.at == provenance.completion_at
                            && Some(event.key.sequence) == sequence
                            && event.payload == EventPayload::Complete(member)
                    })
                    .count()
                    != 1
                {
                    return Err(delta_invariant(
                        "batch completion event diverges from formation provenance",
                    ));
                }
            }
        }
        if self.batch_completion_anchors.iter().any(|anchor| {
            !self
                .batch_formations
                .iter()
                .any(|formation| formation.key == anchor.key)
        }) {
            return Err(delta_invariant(
                "batch completion anchor edit has no formation lifecycle edit",
            ));
        }
        if self.batch_completion_issuances.iter().any(|issuance| {
            let creation = issuance.before.is_none()
                && issuance.after.is_some()
                && self.batch_formations.iter().any(|formation| {
                    formation.key == issuance.key
                        && formation.before.is_none()
                        && formation.after.is_some()
                });
            let gc_removal = issuance.before.is_some()
                && issuance.after.is_none()
                && self
                    .batch_formations
                    .iter()
                    .any(|formation| formation.before.is_some() && formation.after.is_none());
            !creation && !gc_removal
        }) {
            return Err(delta_invariant(
                "batch completion issuance edit has no formation lifecycle edit",
            ));
        }
        for dependency in &self.batch_completion_dependencies {
            match (&dependency.before, &dependency.after) {
                (None, Some(record)) => {
                    let matching_issuances = self
                        .batch_completion_issuances
                        .iter()
                        .filter_map(|issuance| {
                            (issuance.before.is_none())
                                .then_some(issuance.after.as_ref())
                                .flatten()
                        })
                        .filter(|issuance| {
                            issuance.members.iter().any(|issued| {
                                issued.member == record.member
                                    && issued.logical == record.logical
                                    && issued.event == record.event
                            })
                        })
                        .count();
                    if matching_issuances != 1 {
                        return Err(delta_invariant(
                            "batch completion dependency creation diverges from issuance",
                        ));
                    }
                }
                (Some(_), None)
                    if self.batch_formations.iter().any(|formation| {
                        formation.key == dependency.key.witness
                            && formation.before.is_some()
                            && formation.after.is_none()
                    }) => {}
                _ => {
                    return Err(delta_invariant(
                        "batch completion dependency edit has no owning formation lifecycle",
                    ))
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_sequence_conservation(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        if self.canonical_lifecycle_spans.is_empty() {
            return self.validate_sequence_conservation_unsegmented();
        }
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.scheduled,
            self.scheduled.len(),
            "scheduled events",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.compact_event_sequences,
            self.compact_event_sequences.len(),
            "compact event sequence ranges",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.ready,
            self.ready.len(),
            "ready edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.running,
            self.running.len(),
            "running edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.structural_families,
            self.structural_families.len(),
            "structural family edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.structural_fallbacks,
            self.structural_fallbacks.len(),
            "structural fallback edits",
        )?;
        for span in &self.canonical_lifecycle_spans {
            self.lifecycle_segment(span)?
                .validate_sequence_conservation_unsegmented()?;
        }
        Ok(())
    }

    pub(super) fn validate_sequence_conservation_unsegmented(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        let structural_aliases = self
            .structural_lifecycles
            .iter()
            .filter_map(|edit| {
                let (before, after) = edit.endpoints();
                (before.is_none() && after.is_some()).then_some(edit.instance())
            })
            .collect::<BTreeSet<_>>();
        let mut event_issued = BTreeSet::new();
        for event in &self.scheduled {
            if !event_issued.insert(event.key.sequence) {
                return Err(delta_invariant("sequence journal issues an identity twice"));
            }
        }
        for edit in &self.ready {
            if let Some(after) = &edit.after {
                let issued_here = !structural_aliases.contains(&edit.instance)
                    && edit
                        .before
                        .as_ref()
                        .is_none_or(|before| before.queue_sequence != after.queue_sequence);
                if issued_here && !event_issued.insert(after.queue_sequence) {
                    return Err(delta_invariant("sequence journal issues an identity twice"));
                }
            }
        }
        let mut compact_event_ranges = journaled_compact_ranges(
            self.structural_families
                .iter()
                .filter_map(|edit| match (&edit.before, &edit.after) {
                    (None, Some(after)) => Some(after),
                    _ => None,
                })
                .chain(self.structural_fallbacks.iter().filter_map(|edit| {
                    match (&edit.before, &edit.after) {
                        (None, Some(after)) => Some(after),
                        _ => None,
                    }
                }))
                .map(|source| source.descriptor().scheduler_sequences()),
            &self.sequence,
        );
        compact_event_ranges.extend(self.compact_event_sequences.iter().copied());
        if !self.compact_event_sequences.is_empty() {
            return Err(delta_invariant(
                "unexpected event range in a single-step operation",
            ));
        }
        validate_issued_sequence_intervals(
            &event_issued,
            &compact_event_ranges,
            &self.sequence,
            "event sequence",
        )?;

        let mut queue_issued = BTreeSet::new();
        for edit in &self.ready {
            if let Some(after) = &edit.after {
                let before = edit
                    .before
                    .as_ref()
                    .and_then(|before| before.public_queue)
                    .map(|queue| queue.sequence);
                let after = after.public_queue.map(|queue| queue.sequence);
                if let Some(after) = after {
                    if Some(after) == before || structural_aliases.contains(&edit.instance) {
                        continue;
                    }
                    if !queue_issued.insert(after) {
                        return Err(delta_invariant(
                            "queue sequence journal issues an identity twice",
                        ));
                    }
                }
            }
        }
        for edit in &self.running {
            let before = edit
                .before
                .as_ref()
                .and_then(|running| running.batch_trace.as_ref())
                .map(|trace| trace.queue.sequence);
            let after = edit
                .after
                .as_ref()
                .and_then(|running| running.batch_trace.as_ref())
                .map(|trace| trace.queue.sequence);
            if let Some(after) = after {
                if Some(after) != before && !queue_issued.insert(after) {
                    return Err(delta_invariant(
                        "queue sequence journal issues an identity twice",
                    ));
                }
            }
        }
        let compact_queue_ranges = journaled_compact_ranges(
            self.structural_families
                .iter()
                .filter_map(|edit| match (&edit.before, &edit.after) {
                    (None, Some(after)) => Some(after),
                    _ => None,
                })
                .chain(self.structural_fallbacks.iter().filter_map(|edit| {
                    match (&edit.before, &edit.after) {
                        (None, Some(after)) => Some(after),
                        _ => None,
                    }
                }))
                .filter_map(|source| {
                    source
                        .descriptor()
                        .public_sequences()
                        .map(|(_, range)| range)
                }),
            &self.queue_sequence,
        );
        validate_issued_sequence_intervals(
            &queue_issued,
            &compact_queue_ranges,
            &self.queue_sequence,
            "queue sequence",
        )
    }

    pub(super) fn ensure_explicit_diagnostics(&mut self) {
        if self.diagnostic_boundaries.is_empty() {
            self.diagnostic_boundaries.push(self.boundary.clone());
        }
    }
}
