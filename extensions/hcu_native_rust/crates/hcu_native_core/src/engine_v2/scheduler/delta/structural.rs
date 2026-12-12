use super::{
    delta_invariant, validate_edit_chain, AccountingDelta, BTreeMap, BTreeSet, InstanceStatus,
    PublicQueueOrigin, StructuralFamilyKey, StructuralRecurrenceEdit, TransitionDelta,
};

impl TransitionDelta {
    pub(super) fn validate_structural_authority_administration(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        if !self.has_structural_authority_edits() {
            return Ok(());
        }
        let has_administrative_edits = !self.structural_families.is_empty()
            || !self.structural_fallbacks.is_empty()
            || !self.structural_completion_tables.is_empty()
            || self
                .structural_recurrences
                .iter()
                .any(StructuralRecurrenceEdit::is_administrative);
        if has_administrative_edits
            && (self.has_non_family_state_edits() || !self.structural_lifecycles.is_empty())
            && !self.is_terminal_structural_retirement()
            && !self.is_exact_structural_registration()
        {
            return Err(delta_invariant(
                "structural authority edits are administrative-only",
            ));
        }
        for edit in &self.structural_families {
            if !matches!(
                (&edit.before, &edit.after),
                (None, Some(_)) | (Some(_), None)
            ) {
                return Err(delta_invariant(
                    "structural family edit must be an administrative insert or remove",
                ));
            }
            for source in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if edit.key != StructuralFamilyKey::from_descriptor(source.descriptor()) {
                    return Err(delta_invariant(
                        "structural family key disagrees with its immutable source envelope",
                    ));
                }
            }
        }
        validate_edit_chain(
            "structural family",
            self.structural_families
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        for edit in &self.structural_fallbacks {
            if !matches!(
                (&edit.before, &edit.after),
                (None, Some(_)) | (Some(_), None)
            ) {
                return Err(delta_invariant(
                    "structural fallback edit must be an administrative insert or remove",
                ));
            }
            for source in [edit.before.as_ref(), edit.after.as_ref()]
                .into_iter()
                .flatten()
            {
                if edit.key != StructuralFamilyKey::from_descriptor(source.descriptor()) {
                    return Err(delta_invariant(
                        "structural fallback key disagrees with its immutable descriptor",
                    ));
                }
            }
        }
        validate_edit_chain(
            "structural fallback",
            self.structural_fallbacks
                .iter()
                .map(|edit| (edit.key, &edit.before, &edit.after)),
        )?;
        for edit in &self.structural_completion_tables {
            edit.validate()?;
        }
        validate_edit_chain(
            "structural completion table",
            self.structural_completion_tables.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (*edit.key(), before, after)
            }),
        )?;
        for edit in &self.structural_recurrences {
            edit.validate()?;
        }
        for edit in &self.structural_lifecycles {
            edit.validate()?;
        }
        for edit in &self.structural_continuations {
            edit.validate()?;
        }
        let exact_demotion = self.is_exact_fallback_demotion();
        let terminal_retirement = self.is_terminal_structural_retirement();
        if self
            .structural_fallbacks
            .iter()
            .any(|edit| edit.before.is_none() && (!exact_demotion || edit.after.is_none()))
        {
            return Err(delta_invariant(
                "fallback insertion requires exact certified-family demotion",
            ));
        }
        if self
            .structural_fallbacks
            .iter()
            .any(|edit| edit.before.is_some() && (!terminal_retirement || edit.after.is_some()))
        {
            return Err(delta_invariant(
                "fallback removal requires final witnessed retirement",
            ));
        }
        if self
            .structural_families
            .iter()
            .any(|edit| edit.before.is_some() && edit.after.is_none())
            && !exact_demotion
            && !terminal_retirement
            && !self.is_exact_structural_registration()
        {
            return Err(delta_invariant(
                "family removal requires exact fallback demotion or final witnessed retirement",
            ));
        }
        Ok(())
    }

    pub(crate) fn is_exact_fallback_demotion(&self) -> bool {
        let [family] = self.structural_families.as_slice() else {
            return false;
        };
        let [fallback] = self.structural_fallbacks.as_slice() else {
            return false;
        };
        family.after.is_none()
            && fallback.before.is_none()
            && family.before.as_ref() == fallback.after.as_ref()
            && family.key == fallback.key
            && self.structural_completion_tables.is_empty()
            && self.structural_recurrences.is_empty()
            && self.structural_lifecycles.is_empty()
            && self.structural_continuations.is_empty()
            && !self.has_non_family_state_edits()
    }

    pub(super) fn is_exact_structural_registration(&self) -> bool {
        if self.topology_epoch.is_some() || !self.structural_fallbacks.is_empty() {
            return false;
        }

        let mut registered_keys = BTreeSet::new();
        let mut registrations = Vec::new();
        for edit in &self.structural_families {
            if let (None, Some(source)) = (&edit.before, &edit.after) {
                if edit.key != StructuralFamilyKey::from_descriptor(source.descriptor())
                    || !registered_keys.insert(edit.key)
                {
                    return false;
                }
                registrations.push((&edit.key, source));
            }
        }
        if registrations.is_empty()
            || self
                .structural_families
                .iter()
                .any(|edit| !registered_keys.contains(&edit.key))
            || self
                .structural_completion_tables
                .iter()
                .any(|edit| !registered_keys.contains(edit.key()))
            || self.structural_recurrences.iter().any(|edit| {
                edit.is_administrative() && !registered_keys.contains(edit.key().family())
            })
        {
            return false;
        }

        for (family_key, source) in registrations {
            let descriptor = source.descriptor();
            let mut table_insertions = self.structural_completion_tables.iter().filter(|edit| {
                edit.key() == family_key && matches!(edit.endpoints(), (None, Some(_)))
            });
            let Some(table_registration) = table_insertions.next() else {
                return false;
            };
            if table_insertions.next().is_some() {
                return false;
            }
            let (None, Some(table)) = table_registration.endpoints() else {
                return false;
            };

            let recurrence_insertions = self
                .structural_recurrences
                .iter()
                .filter(|edit| {
                    edit.key().family() == family_key && matches!(edit.endpoints(), (None, Some(_)))
                })
                .collect::<Vec<_>>();
            if recurrence_insertions.len() != table.bands().len() {
                return false;
            }
            let mut registrations_by_band = BTreeMap::new();
            for registration in recurrence_insertions {
                let (None, Some(initial)) = registration.endpoints() else {
                    return false;
                };
                if initial.issued_len() != 0
                    || initial.retired_len() != 0
                    || registrations_by_band
                        .insert(registration.key().band_index(), (registration, initial))
                        .is_some()
                {
                    return false;
                }
            }

            let mut registered_recurrences = BTreeSet::new();
            let mut exposed_head_count = 0_usize;
            let mut registration_cursor = None;
            for (band_index, band) in table.bands().iter().enumerate() {
                let Ok(band_index) = u32::try_from(band_index) else {
                    return false;
                };
                let Some(&(registration, initial)) = registrations_by_band.get(&band_index) else {
                    return false;
                };
                if initial.band_start() != band.domain().start()
                    || !registered_recurrences.insert(registration.key())
                    || registration_cursor
                        .replace(registration.key().cursor())
                        .is_some_and(|cursor| cursor != registration.key().cursor())
                {
                    return false;
                }

                let first_issues = self
                    .structural_recurrences
                    .iter()
                    .filter(|edit| {
                        if edit.key() != registration.key() {
                            return false;
                        }
                        let (Some(before), Some(after)) = edit.endpoints() else {
                            return false;
                        };
                        before == initial
                            && after.exposed_len() == initial.exposed_len()
                            && after.issued_len() == 1
                            && after.retired_len() == 0
                    })
                    .collect::<Vec<_>>();
                if initial.exposed_len() == 0 {
                    if !first_issues.is_empty() {
                        return false;
                    }
                    continue;
                }
                if first_issues.len() != 1 {
                    return false;
                }
                exposed_head_count += 1;

                let Some(descriptor_offset) = band
                    .domain()
                    .start()
                    .checked_sub(descriptor.domain().start())
                else {
                    return false;
                };
                let Ok(instance) = descriptor.instances().at(descriptor_offset) else {
                    return false;
                };
                let lifecycle_anchors = self
                    .structural_lifecycles
                    .iter()
                    .filter(|edit| {
                        let (None, Some(lifecycle)) = edit.endpoints() else {
                            return false;
                        };
                        edit.instance() == instance
                            && lifecycle.source().recurrence() == registration.key()
                            && lifecycle.source().structural_ordinal() == band.domain().start()
                            && lifecycle.source().descriptor_offset() == descriptor_offset
                    })
                    .count();
                if lifecycle_anchors != 1 {
                    return false;
                }

                let creates_ready = self.instances.iter().any(|edit| {
                    edit.instance == instance
                        && edit.before.is_none()
                        && edit.after.as_ref().is_some_and(|runtime| {
                            runtime.id == instance && runtime.status == InstanceStatus::Ready
                        })
                });
                let queues_instance = self.instances.iter().any(|edit| {
                    edit.instance == instance
                        && edit.before.as_ref().is_some_and(|runtime| {
                            runtime.id == instance && runtime.status == InstanceStatus::Ready
                        })
                        && edit.after.as_ref().is_some_and(|runtime| {
                            runtime.id == instance && runtime.status == InstanceStatus::Queued
                        })
                });
                if !creates_ready || !queues_instance {
                    return false;
                }

                let Ok(scheduler_sequence) = descriptor.scheduler_sequences().at(descriptor_offset)
                else {
                    return false;
                };
                let ready = self.ready.iter().find_map(|edit| {
                    let (None, Some(ready)) = (&edit.before, &edit.after) else {
                        return None;
                    };
                    (edit.instance == instance
                        && ready.instance == instance
                        && ready.queue_sequence == scheduler_sequence)
                        .then_some(ready)
                });
                let Some(ready) = ready else {
                    return false;
                };

                match (descriptor.public_sequences(), ready.public_queue.as_ref()) {
                    (None, None) => {}
                    (Some((source, sequences)), Some(queue))
                        if sequences.at(descriptor_offset).ok() == Some(queue.sequence)
                            && matches!(
                                &queue.origin,
                                PublicQueueOrigin::Source(origin)
                                    if origin.template == source
                                        && origin.enqueue_instance == instance
                            ) => {}
                    _ => return false,
                }
            }

            if exposed_head_count == 0
                || self.structural_recurrences.iter().any(|edit| {
                    edit.key().family() == family_key
                        && !registered_recurrences.contains(edit.key())
                })
            {
                return false;
            }

            let Some(cursor) = registration_cursor else {
                return false;
            };
            let instance = descriptor.instances().first();
            let cursor_anchor = self.cursors.iter().any(|edit| {
                edit.cursor == cursor
                    && edit.after.as_ref().is_some_and(|cursor| {
                        cursor.structural_family_for_instance(instance) == Some(family_key)
                    })
            });
            if !cursor_anchor {
                return false;
            }

            let scheduler_sequences = descriptor.scheduler_sequences();
            if !self.sequence.as_ref().is_some_and(|change| {
                change.before <= scheduler_sequences.first()
                    && change.after >= scheduler_sequences.end_exclusive()
            }) {
                return false;
            }
            if let Some((_, sequences)) = descriptor.public_sequences() {
                if !self.queue_sequence.as_ref().is_some_and(|change| {
                    change.before <= sequences.first() && change.after >= sequences.end_exclusive()
                }) {
                    return false;
                }
            }
        }
        true
    }

    pub(super) fn is_terminal_structural_retirement(&self) -> bool {
        let mut sources = BTreeSet::new();
        for (key, before, after) in self
            .structural_families
            .iter()
            .map(|edit| (&edit.key, &edit.before, &edit.after))
            .chain(
                self.structural_fallbacks
                    .iter()
                    .map(|edit| (&edit.key, &edit.before, &edit.after)),
            )
        {
            if before.is_none() || after.is_some() || !sources.insert(*key) {
                return false;
            }
        }
        if sources.is_empty() {
            return false;
        }

        let mut table_sources = BTreeSet::new();
        for table in &self.structural_completion_tables {
            let (before, after) = table.endpoints();
            if before.is_none()
                || after.is_some()
                || !sources.contains(table.key())
                || !table_sources.insert(*table.key())
            {
                return false;
            }
        }
        if table_sources != sources {
            return false;
        }

        if validate_edit_chain(
            "structural lifecycle",
            self.structural_lifecycles.iter().map(|edit| {
                let (before, after) = edit.endpoints();
                (edit.instance(), before, after)
            }),
        )
        .is_err()
            || validate_edit_chain(
                "structural continuation",
                self.structural_continuations.iter().map(|edit| {
                    let (before, after) = edit.endpoints();
                    (edit.instance(), before, after)
                }),
            )
            .is_err()
            || validate_edit_chain(
                "structural recurrence",
                self.structural_recurrences.iter().map(|edit| {
                    let (before, after) = edit.endpoints();
                    (edit.key().clone(), before, after)
                }),
            )
            .is_err()
        {
            return false;
        }

        let mut witness_closures = BTreeSet::new();
        let mut lifecycle_finally_absent = BTreeMap::new();
        for edit in &self.structural_lifecycles {
            if edit.validate().is_err() {
                return false;
            }
            let (before, after) = edit.endpoints();
            let touches_retired_source = before
                .iter()
                .chain(after.iter())
                .any(|witness| sources.contains(witness.source().family()));
            if !touches_retired_source {
                continue;
            }
            if before
                .iter()
                .chain(after.iter())
                .any(|witness| !sources.contains(witness.source().family()))
            {
                return false;
            }
            if let (Some(before), None) = (before.as_ref(), after.as_ref()) {
                if before.running_allocations().is_none() {
                    return false;
                }
                witness_closures.insert(*before.source().family());
            }
            lifecycle_finally_absent.insert(edit.instance(), after.is_none());
        }
        if lifecycle_finally_absent.values().any(|absent| !absent) {
            return false;
        }

        let mut continuation_finally_absent = BTreeMap::new();
        for edit in &self.structural_continuations {
            if edit.validate().is_err() {
                return false;
            }
            let (before, after) = edit.endpoints();
            let touches_retired_source = before
                .iter()
                .chain(after.iter())
                .any(|witness| sources.contains(witness.source().family()));
            if !touches_retired_source {
                continue;
            }
            if before
                .iter()
                .chain(after.iter())
                .any(|witness| !sources.contains(witness.source().family()))
            {
                return false;
            }
            if let (Some(before), None) = (before.as_ref(), after.as_ref()) {
                witness_closures.insert(*before.source().family());
            }
            continuation_finally_absent.insert(edit.instance(), after.is_none());
        }
        if continuation_finally_absent.values().any(|absent| !absent) || witness_closures != sources
        {
            return false;
        }

        let mut recurrence_sources = BTreeSet::new();
        let mut recurrence_finally_absent = BTreeMap::new();
        for recurrence in &self.structural_recurrences {
            if recurrence.validate().is_err() {
                return false;
            }
            if !sources.contains(recurrence.key().family()) {
                continue;
            }
            let (_, after) = recurrence.endpoints();
            recurrence_sources.insert(*recurrence.key().family());
            recurrence_finally_absent.insert(recurrence.key().clone(), after.is_none());
        }
        recurrence_sources == sources && recurrence_finally_absent.values().all(|absent| *absent)
    }

    pub(super) fn has_structural_authority_edits(&self) -> bool {
        !self.structural_families.is_empty()
            || !self.structural_fallbacks.is_empty()
            || !self.structural_completion_tables.is_empty()
            || !self.structural_recurrences.is_empty()
            || !self.structural_lifecycles.is_empty()
            || !self.structural_continuations.is_empty()
            || !self.structural_sticky_bindings.is_empty()
    }

    pub(super) fn has_non_family_state_edits(&self) -> bool {
        self.time.is_some()
            || self.instance_frontier.is_some()
            || self.sequence.is_some()
            || self.queue_sequence.is_some()
            || self.topology_epoch.is_some()
            || !self.scheduled.is_empty()
            || !self.consumed.is_empty()
            || !self.compact_event_sequences.is_empty()
            || !self.resource_operations.is_empty()
            || !self.started.is_empty()
            || !self.completed.is_empty()
            || !self.instances.is_empty()
            || !self.ready.is_empty()
            || !self.running.is_empty()
            || !self.cursors.is_empty()
            || !self.structural_recurrences.is_empty()
            || !self.ownerships.is_empty()
            || !self.batch_formations.is_empty()
            || !self.batch_completion_anchors.is_empty()
            || !self.batch_completion_issuances.is_empty()
            || !self.batch_completion_dependencies.is_empty()
            || !self.structural_sticky_bindings.is_empty()
            || !self.resource_bindings.is_empty()
            || !self.instance_bindings.is_empty()
            || self.accounting != AccountingDelta::default()
    }
}
