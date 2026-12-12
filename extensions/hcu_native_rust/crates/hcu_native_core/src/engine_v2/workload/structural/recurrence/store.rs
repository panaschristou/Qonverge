use super::{
    completion_table_in_journal, directed_endpoints, directional, project_count_delta,
    projected_continuation, projected_count, projected_lifecycle, projected_state,
    projected_structural_authority, projected_table, recurrence_invariant,
    recurrence_state_in_journal, resident_structural_authority, structural_descriptor_in_journal,
    BTreeMap, BTreeSet, CompletionLocusTable, ConstructionContext, CursorId, EngineV2Error,
    InstanceId, MaterializationLimits, Program, StructuralCompletionTableEdit,
    StructuralContinuationEdit, StructuralContinuationWitness, StructuralFallbackEdit,
    StructuralFallbackStore, StructuralFamilyDescriptor, StructuralFamilyEdit, StructuralFamilyKey,
    StructuralFamilyStore, StructuralLifecycleEdit, StructuralLifecycleWitness,
    StructuralRecurrenceEdit, StructuralRecurrenceKey, StructuralRecurrenceState,
    StructuralRecurrenceStore,
};
#[cfg(test)]
use super::{record_structural_recurrence_footprint, StructuralRecurrenceResidentFootprint};

pub(crate) struct StructuralRecurrencePreflight<'a> {
    table_edits: &'a [StructuralCompletionTableEdit],
    recurrence_edits: &'a [StructuralRecurrenceEdit],
    lifecycle_edits: &'a [StructuralLifecycleEdit],
    continuation_edits: &'a [StructuralContinuationEdit],
    family_edits: &'a [StructuralFamilyEdit],
    fallback_edits: &'a [StructuralFallbackEdit],
    applying: bool,
    families: &'a StructuralFamilyStore,
    fallbacks: &'a StructuralFallbackStore,
    program: &'a Program,
}

impl<'a> StructuralRecurrencePreflight<'a> {
    pub(crate) fn new(
        recurrence_edits: (
            &'a [StructuralCompletionTableEdit],
            &'a [StructuralRecurrenceEdit],
            &'a [StructuralLifecycleEdit],
            &'a [StructuralContinuationEdit],
        ),
        authority_edits: (&'a [StructuralFamilyEdit], &'a [StructuralFallbackEdit]),
        applying: bool,
        authority: (
            &'a StructuralFamilyStore,
            &'a StructuralFallbackStore,
            &'a Program,
        ),
    ) -> Self {
        Self {
            table_edits: recurrence_edits.0,
            recurrence_edits: recurrence_edits.1,
            lifecycle_edits: recurrence_edits.2,
            continuation_edits: recurrence_edits.3,
            family_edits: authority_edits.0,
            fallback_edits: authority_edits.1,
            applying,
            families: authority.0,
            fallbacks: authority.1,
            program: authority.2,
        }
    }
}

impl StructuralRecurrenceStore {
    pub(crate) fn is_empty(&self) -> bool {
        self.completion_tables.is_empty()
            && self.states.is_empty()
            && self.state_counts.is_empty()
            && self.keys_by_source.is_empty()
            && self.keys_by_cursor.is_empty()
            && self.lifecycles.is_empty()
            && self.continuations.is_empty()
            && self.witness_counts.is_empty()
            && self.continuation_witness_counts.is_empty()
            && self.lifecycle_counts.is_empty()
            && self.continuation_counts.is_empty()
            && self.source_dependency_entries == 0
            && self.cursor_dependency_entries == 0
            && self.ready_slice_entries == 0
            && self.sparse_retirement_nodes == 0
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.states.len()
    }

    pub(crate) fn get(&self, key: &StructuralRecurrenceKey) -> Option<&StructuralRecurrenceState> {
        self.states.get(key)
    }

    #[cfg(test)]
    pub(crate) fn has_source_dependency(&self, source: &StructuralFamilyKey) -> bool {
        self.keys_by_source.contains_key(source)
    }

    #[cfg(test)]
    pub(crate) fn has_cursor_dependency(&self, cursor: CursorId) -> bool {
        self.keys_by_cursor.contains_key(&cursor)
    }

    pub(crate) fn projected_has_cursor_dependency(
        &self,
        edits: &[StructuralRecurrenceEdit],
        cursor: CursorId,
        applying: bool,
    ) -> Result<bool, EngineV2Error> {
        let mut count = self
            .keys_by_cursor
            .get(&cursor)
            .map_or(0_usize, BTreeSet::len);
        for edit in directional(edits, applying).filter(|edit| edit.key().cursor() == cursor) {
            let (forward_before, forward_after) = edit.endpoints();
            let (before, after) = directed_endpoints(forward_before, forward_after, applying);
            count = match (before.is_some(), after.is_some()) {
                (false, true) => count.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
                    "structural cursor dependency count",
                ))?,
                (true, false) => count.checked_sub(1).ok_or_else(|| {
                    recurrence_invariant("structural cursor dependency count is stale")
                })?,
                _ => count,
            };
        }
        Ok(count != 0)
    }

    pub(crate) fn validated_queued_cell_state<'a>(
        &'a self,
        instance: InstanceId,
        descriptor: &StructuralFamilyDescriptor,
        program: &Program,
        context: &ConstructionContext<'_>,
    ) -> Result<Option<&'a StructuralRecurrenceState>, EngineV2Error> {
        let Some(lifecycle) = self.lifecycles.get(&instance) else {
            return Ok(None);
        };
        if !lifecycle.is_queued() {
            return Ok(None);
        }
        let state = self
            .states
            .get(lifecycle.source().recurrence())
            .ok_or_else(|| {
                recurrence_invariant("queued structural cell has no recurrence state")
            })?;
        let table = self
            .completion_tables
            .get(lifecycle.source().family())
            .ok_or_else(|| {
                recurrence_invariant("queued structural cell has no completion authority")
            })?;
        state.validate_against_authority(descriptor, table, program, context)?;
        lifecycle.validate_against(descriptor, table, state)?;
        Ok(Some(state))
    }

    pub(crate) fn preflight_edits(
        &self,
        request: StructuralRecurrencePreflight<'_>,
    ) -> Result<(), EngineV2Error> {
        let StructuralRecurrencePreflight {
            table_edits,
            recurrence_edits,
            lifecycle_edits,
            continuation_edits,
            family_edits,
            fallback_edits,
            applying,
            families,
            fallbacks,
            program,
        } = request;
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let mut projected_tables =
            BTreeMap::<StructuralFamilyKey, Option<CompletionLocusTable>>::new();

        for edit in directional(table_edits, applying) {
            edit.validate()?;
            let (forward_before, forward_after) = edit.endpoints();
            let (before, after) = directed_endpoints(forward_before, forward_after, applying);
            let current = projected_table(&self.completion_tables, &projected_tables, edit.key());
            if current != before {
                return Err(recurrence_invariant(
                    "completion-table edit endpoint is stale or missing",
                ));
            }
            if let Some(before) = before {
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    edit.key(),
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant("resident completion authority has no structural family")
                })?;
                before.validate_against(program, descriptor, &context)?;
            }
            if let Some(after) = after {
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    edit.key(),
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant("completion authority has no structural family")
                })?;
                after.validate_against(program, descriptor, &context)?;
            }
            projected_tables.insert(*edit.key(), after.cloned());
        }

        let mut projected_states =
            BTreeMap::<StructuralRecurrenceKey, Option<StructuralRecurrenceState>>::new();
        let mut projected_counts = BTreeMap::<StructuralFamilyKey, u64>::new();
        for edit in directional(recurrence_edits, applying) {
            edit.validate()?;
            let (forward_before, forward_after) = edit.endpoints();
            let (before, after) = directed_endpoints(forward_before, forward_after, applying);
            let current = projected_state(&self.states, &projected_states, edit.key());
            if current != before {
                return Err(recurrence_invariant(
                    "recurrence edit endpoint is stale or missing",
                ));
            }
            #[cfg(test)]
            if before
                .zip(after)
                .is_some_and(|(before, after)| before.retirements != after.retirements)
            {
                record_structural_recurrence_footprint(|footprint| {
                    footprint.projected_interval_mutations += 1;
                });
            }
            if let Some(before) = before {
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    before.key().family(),
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant("resident recurrence state has no structural family")
                })?;
                let table = completion_table_in_journal(
                    &self.completion_tables,
                    table_edits,
                    before.key().family(),
                )?
                .ok_or_else(|| {
                    recurrence_invariant("resident recurrence state has no completion authority")
                })?;
                before.validate_against_authority(descriptor, table, program, &context)?;
            }
            if let Some(after) = after {
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    after.key().family(),
                    applying,
                )?
                .ok_or_else(|| recurrence_invariant("recurrence state has no structural family"))?;
                let table = completion_table_in_journal(
                    &self.completion_tables,
                    table_edits,
                    after.key().family(),
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "recurrence state belongs to a different completion authority",
                    )
                })?;
                after.validate_against_authority(descriptor, table, program, &context)?;
            }

            let family = edit.key().family;
            let count = projected_counts
                .get(&family)
                .copied()
                .unwrap_or_else(|| self.state_counts.get(&family).copied().unwrap_or(0));
            let next_count = match (before.is_some(), after.is_some()) {
                (false, true) => count
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("recurrence state count"))?,
                (true, false) => count
                    .checked_sub(1)
                    .ok_or_else(|| recurrence_invariant("recurrence state count is stale"))?,
                _ => count,
            };
            projected_counts.insert(family, next_count);
            projected_states.insert(edit.key().clone(), after.cloned());
        }

        let mut projected_lifecycles =
            BTreeMap::<InstanceId, Option<StructuralLifecycleWitness>>::new();
        let mut projected_witness_counts = BTreeMap::<StructuralRecurrenceKey, u64>::new();
        let mut projected_lifecycle_counts = BTreeMap::<StructuralFamilyKey, u64>::new();
        let mut touched_recurrences = recurrence_edits
            .iter()
            .map(|edit| edit.key().clone())
            .collect::<std::collections::BTreeSet<_>>();
        for edit in directional(lifecycle_edits, applying) {
            edit.validate()?;
            let (forward_before, forward_after) = edit.endpoints();
            let (before, after) = directed_endpoints(forward_before, forward_after, applying);
            if applying
                && forward_before
                    .as_ref()
                    .is_some_and(StructuralLifecycleWitness::is_queued)
                && forward_after.is_none()
            {
                return Err(recurrence_invariant(
                    "a queued operation must be admitted before completion",
                ));
            }
            let current =
                projected_lifecycle(&self.lifecycles, &projected_lifecycles, edit.instance());
            if current != before {
                return Err(recurrence_invariant(
                    "structural lifecycle edit endpoint is stale or missing",
                ));
            }
            if let Some(witness) = before {
                let recurrence = recurrence_state_in_journal(
                    &self.states,
                    recurrence_edits,
                    &witness.source.recurrence,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural lifecycle witness has no transient recurrence authority",
                    )
                })?;
                let table = completion_table_in_journal(
                    &self.completion_tables,
                    table_edits,
                    &witness.source.recurrence.family,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural lifecycle witness has no transient completion authority",
                    )
                })?;
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    &witness.source.recurrence.family,
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural lifecycle witness has no transient family authority",
                    )
                })?;
                witness.validate_against(descriptor, table, recurrence)?;
                touched_recurrences.insert(witness.source.recurrence.clone());
            }
            if let Some(witness) = after {
                let recurrence = recurrence_state_in_journal(
                    &self.states,
                    recurrence_edits,
                    &witness.source.recurrence,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural lifecycle witness has no transient recurrence authority",
                    )
                })?;
                let table = completion_table_in_journal(
                    &self.completion_tables,
                    table_edits,
                    &witness.source.recurrence.family,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural lifecycle witness has no transient completion authority",
                    )
                })?;
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    &witness.source.recurrence.family,
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural lifecycle witness has no transient family authority",
                    )
                })?;
                witness.validate_against(descriptor, table, recurrence)?;
                touched_recurrences.insert(witness.source.recurrence.clone());
            }

            let before_key = before.map(|witness| witness.source.recurrence.clone());
            let after_key = after.map(|witness| witness.source.recurrence.clone());
            if before_key != after_key {
                if let Some(key) = before_key {
                    project_count_delta(
                        &self.witness_counts,
                        &mut projected_witness_counts,
                        key.clone(),
                        -1,
                        "structural witness count",
                    )?;
                    project_count_delta(
                        &self.lifecycle_counts,
                        &mut projected_lifecycle_counts,
                        key.family,
                        -1,
                        "structural family lifecycle count",
                    )?;
                }
                if let Some(key) = after_key {
                    project_count_delta(
                        &self.witness_counts,
                        &mut projected_witness_counts,
                        key.clone(),
                        1,
                        "structural witness count",
                    )?;
                    project_count_delta(
                        &self.lifecycle_counts,
                        &mut projected_lifecycle_counts,
                        key.family,
                        1,
                        "structural family lifecycle count",
                    )?;
                }
            }
            projected_lifecycles.insert(edit.instance(), after.cloned());
        }

        for recurrence in touched_recurrences {
            let expected = projected_state(&self.states, &projected_states, &recurrence)
                .map_or(0, StructuralRecurrenceState::live_witness_len);
            let actual = projected_witness_counts
                .get(&recurrence)
                .copied()
                .unwrap_or_else(|| self.witness_counts.get(&recurrence).copied().unwrap_or(0));
            if expected != actual {
                return Err(recurrence_invariant(
                    "recurrence progress and structural lifecycle promotions are not bijective",
                ));
            }
        }

        let mut projected_continuations =
            BTreeMap::<InstanceId, Option<StructuralContinuationWitness>>::new();
        let mut projected_continuation_witness_counts =
            BTreeMap::<StructuralRecurrenceKey, u64>::new();
        let mut projected_continuation_counts = BTreeMap::<StructuralFamilyKey, u64>::new();
        for edit in directional(continuation_edits, applying) {
            edit.validate()?;
            let (forward_before, forward_after) = edit.endpoints();
            let (before, after) = directed_endpoints(forward_before, forward_after, applying);
            let current = projected_continuation(
                &self.continuations,
                &projected_continuations,
                edit.instance(),
            );
            if current != before {
                return Err(recurrence_invariant(
                    "structural continuation edit endpoint is stale or missing",
                ));
            }

            if let Some(witness) = before {
                let recurrence = recurrence_state_in_journal(
                    &self.states,
                    recurrence_edits,
                    witness.source().recurrence(),
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "resident structural continuation has no recurrence authority",
                    )
                })?;
                let table = completion_table_in_journal(
                    &self.completion_tables,
                    table_edits,
                    witness.source().family(),
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "resident structural continuation has no completion authority",
                    )
                })?;
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    witness.source().family(),
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant("resident structural continuation has no family authority")
                })?;
                witness.validate_against(descriptor, table, recurrence, program, &context)?;
            }
            if let Some(witness) = after {
                let recurrence = recurrence_state_in_journal(
                    &self.states,
                    recurrence_edits,
                    witness.source().recurrence(),
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural continuation has no projected recurrence authority",
                    )
                })?;
                let table = completion_table_in_journal(
                    &self.completion_tables,
                    table_edits,
                    witness.source().family(),
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural continuation has no projected completion authority",
                    )
                })?;
                let descriptor = structural_descriptor_in_journal(
                    families,
                    fallbacks,
                    family_edits,
                    fallback_edits,
                    witness.source().family(),
                    applying,
                )?
                .ok_or_else(|| {
                    recurrence_invariant(
                        "structural continuation has no projected family authority",
                    )
                })?;
                witness.validate_against(descriptor, table, recurrence, program, &context)?;
            }

            let before_key = before.map(|witness| witness.source().recurrence().clone());
            let after_key = after.map(|witness| witness.source().recurrence().clone());
            if before_key != after_key {
                if let Some(key) = before_key {
                    project_count_delta(
                        &self.continuation_witness_counts,
                        &mut projected_continuation_witness_counts,
                        key.clone(),
                        -1,
                        "structural continuation witness count",
                    )?;
                    project_count_delta(
                        &self.continuation_counts,
                        &mut projected_continuation_counts,
                        key.family,
                        -1,
                        "structural family continuation count",
                    )?;
                }
                if let Some(key) = after_key {
                    project_count_delta(
                        &self.continuation_witness_counts,
                        &mut projected_continuation_witness_counts,
                        key.clone(),
                        1,
                        "structural continuation witness count",
                    )?;
                    project_count_delta(
                        &self.continuation_counts,
                        &mut projected_continuation_counts,
                        key.family,
                        1,
                        "structural family continuation count",
                    )?;
                }
            }
            projected_continuations.insert(edit.instance(), after.cloned());
        }

        for edit in recurrence_edits {
            if edit.target(applying).is_none() {
                let count = projected_continuation_witness_counts
                    .get(edit.key())
                    .copied()
                    .unwrap_or_else(|| {
                        self.continuation_witness_counts
                            .get(edit.key())
                            .copied()
                            .unwrap_or(0)
                    });
                if count != 0 {
                    return Err(recurrence_invariant(
                        "recurrence removal leaves continuation authority resident",
                    ));
                }
            }
        }

        for (family, table) in &projected_tables {
            let lifecycle_count = projected_lifecycle_counts
                .get(family)
                .copied()
                .unwrap_or_else(|| self.lifecycle_counts.get(family).copied().unwrap_or(0));
            let continuation_count = projected_continuation_counts
                .get(family)
                .copied()
                .unwrap_or_else(|| self.continuation_counts.get(family).copied().unwrap_or(0));
            if table.is_none()
                && (projected_count(self, &projected_counts, family) != 0
                    || lifecycle_count != 0
                    || continuation_count != 0)
            {
                return Err(recurrence_invariant(
                    "completion-table removal leaves recurrence or lifecycle authority resident",
                ));
            }
        }
        let changed_authorities = family_edits
            .iter()
            .map(|edit| edit.key)
            .chain(fallback_edits.iter().map(|edit| *edit.key()))
            .collect::<std::collections::BTreeSet<_>>();
        for family in changed_authorities {
            if projected_structural_authority(
                families,
                fallbacks,
                family_edits,
                fallback_edits,
                &family,
                applying,
            )?
            .is_none()
            {
                let table = projected_table(&self.completion_tables, &projected_tables, &family);
                let lifecycle_count = projected_lifecycle_counts
                    .get(&family)
                    .copied()
                    .unwrap_or_else(|| self.lifecycle_counts.get(&family).copied().unwrap_or(0));
                let continuation_count = projected_continuation_counts
                    .get(&family)
                    .copied()
                    .unwrap_or_else(|| self.continuation_counts.get(&family).copied().unwrap_or(0));
                if table.is_some()
                    || projected_count(self, &projected_counts, &family) != 0
                    || lifecycle_count != 0
                    || continuation_count != 0
                {
                    return Err(recurrence_invariant(
                        "structural family removal leaves completion authority resident",
                    ));
                }
            }
        }
        let mut table_families = self
            .completion_tables
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        table_families.extend(projected_tables.keys().cloned());
        for family in table_families {
            if projected_table(&self.completion_tables, &projected_tables, &family).is_none() {
                continue;
            }
            let expected_state_count = projected_count(self, &projected_counts, &family);
            if expected_state_count == 0 {
                return Err(recurrence_invariant(
                    "completion authority has no recurrence state",
                ));
            }
            let mut recurrence_keys = self
                .states
                .keys()
                .filter(|key| key.family() == &family)
                .cloned()
                .collect::<BTreeSet<_>>();
            recurrence_keys.extend(
                projected_states
                    .keys()
                    .filter(|key| key.family() == &family)
                    .cloned(),
            );
            let mut actual_state_count = 0_u64;
            let mut exhausted = true;
            for key in recurrence_keys {
                if let Some(state) = projected_state(&self.states, &projected_states, &key) {
                    actual_state_count = actual_state_count.checked_add(1).ok_or(
                        EngineV2Error::IdentityOverflow("projected structural recurrence count"),
                    )?;
                    exhausted &= state.is_exhausted();
                }
            }
            if actual_state_count != expected_state_count {
                return Err(recurrence_invariant(
                    "recurrence family-count index is stale",
                ));
            }
            let lifecycle_count = projected_lifecycle_counts
                .get(&family)
                .copied()
                .unwrap_or_else(|| self.lifecycle_counts.get(&family).copied().unwrap_or(0));
            let continuation_count = projected_continuation_counts
                .get(&family)
                .copied()
                .unwrap_or_else(|| self.continuation_counts.get(&family).copied().unwrap_or(0));
            if exhausted && lifecycle_count == 0 && continuation_count == 0 {
                return Err(recurrence_invariant(
                    "exhausted structural source has no retention witness",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn commit_preflighted(
        &mut self,
        table_edits: &[StructuralCompletionTableEdit],
        recurrence_edits: &[StructuralRecurrenceEdit],
        lifecycle_edits: &[StructuralLifecycleEdit],
        continuation_edits: &[StructuralContinuationEdit],
        applying: bool,
    ) {
        if applying {
            for edit in table_edits {
                self.commit_table_edit(edit, true);
            }
            for edit in recurrence_edits {
                self.commit_recurrence_edit(edit, true);
            }
            for edit in lifecycle_edits {
                self.commit_lifecycle_edit(edit, true);
            }
            for edit in continuation_edits {
                self.commit_continuation_edit(edit, true);
            }
        } else {
            for edit in continuation_edits.iter().rev() {
                self.commit_continuation_edit(edit, false);
            }
            for edit in lifecycle_edits.iter().rev() {
                self.commit_lifecycle_edit(edit, false);
            }
            for edit in recurrence_edits.iter().rev() {
                self.commit_recurrence_edit(edit, false);
            }
            for edit in table_edits.iter().rev() {
                self.commit_table_edit(edit, false);
            }
        }
    }

    pub(crate) fn validate(
        &self,
        families: &StructuralFamilyStore,
        fallbacks: &StructuralFallbackStore,
        program: &Program,
    ) -> Result<(), EngineV2Error> {
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        for (key, table) in &self.completion_tables {
            let descriptor = resident_structural_authority(families, fallbacks, key)?
                .map(|(descriptor, _)| descriptor)
                .ok_or_else(|| {
                    recurrence_invariant("completion authority has no structural family")
                })?;
            table.validate_against(program, descriptor, &context)?;
        }
        let mut expected_counts = BTreeMap::<StructuralFamilyKey, u64>::new();
        let mut expected_by_source =
            BTreeMap::<StructuralFamilyKey, BTreeSet<StructuralRecurrenceKey>>::new();
        let mut expected_by_cursor = BTreeMap::<CursorId, BTreeSet<StructuralRecurrenceKey>>::new();
        for (key, state) in &self.states {
            if key != state.key() {
                return Err(recurrence_invariant(
                    "structural recurrence store key diverges from its signed locus",
                ));
            }
            let table = self
                .completion_tables
                .get(state.key().family())
                .ok_or_else(|| {
                    recurrence_invariant(
                        "recurrence state belongs to a different completion authority",
                    )
                })?;
            let descriptor =
                resident_structural_authority(families, fallbacks, state.key().family())?
                    .map(|(descriptor, _)| descriptor)
                    .ok_or_else(|| {
                        recurrence_invariant("recurrence state has no structural family authority")
                    })?;
            state.validate_against_authority(descriptor, table, program, &context)?;
            state.retirements.validate_full()?;
            *expected_counts.entry(*state.key().family()).or_default() += 1;
            expected_by_source
                .entry(*state.key().family())
                .or_default()
                .insert(state.key().clone());
            expected_by_cursor
                .entry(state.key().cursor())
                .or_default()
                .insert(state.key().clone());
        }
        if expected_counts != self.state_counts {
            return Err(recurrence_invariant(
                "recurrence family-count index diverges from canonical state",
            ));
        }
        if expected_by_source != self.keys_by_source || expected_by_cursor != self.keys_by_cursor {
            return Err(recurrence_invariant(
                "structural recurrence dependency indexes diverge from canonical state",
            ));
        }
        let expected_source_dependency_entries = expected_by_source
            .values()
            .try_fold(0_usize, |total, entries| total.checked_add(entries.len()))
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural source dependency entries",
            ))?;
        let expected_cursor_dependency_entries = expected_by_cursor
            .values()
            .try_fold(0_usize, |total, entries| total.checked_add(entries.len()))
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural cursor dependency entries",
            ))?;
        let expected_ready_slice_entries = self
            .states
            .values()
            .try_fold(0_usize, |total, state| {
                total.checked_add(state.ready_slice_count())
            })
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural ready-slice entries",
            ))?;
        let expected_sparse_retirement_nodes = self
            .states
            .values()
            .try_fold(0_usize, |total, state| {
                total.checked_add(state.retirements.resident_node_count())
            })
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural sparse-retirement nodes",
            ))?;
        if self.source_dependency_entries != expected_source_dependency_entries
            || self.cursor_dependency_entries != expected_cursor_dependency_entries
            || self.ready_slice_entries != expected_ready_slice_entries
            || self.sparse_retirement_nodes != expected_sparse_retirement_nodes
        {
            return Err(recurrence_invariant(
                "structural recurrence resident counters diverge from canonical state",
            ));
        }
        let mut expected_witness_counts = BTreeMap::<StructuralRecurrenceKey, u64>::new();
        let mut expected_lifecycle_counts = BTreeMap::<StructuralFamilyKey, u64>::new();
        for witness in self.lifecycles.values() {
            let recurrence = self.states.get(&witness.source.recurrence).ok_or_else(|| {
                recurrence_invariant("structural lifecycle witness has no recurrence authority")
            })?;
            let table = self
                .completion_tables
                .get(&witness.source.recurrence.family)
                .ok_or_else(|| {
                    recurrence_invariant("structural lifecycle witness has no completion authority")
                })?;
            let descriptor = resident_structural_authority(
                families,
                fallbacks,
                &witness.source.recurrence.family,
            )?
            .map(|(descriptor, _)| descriptor)
            .ok_or_else(|| {
                recurrence_invariant("structural lifecycle witness has no structural family")
            })?;
            witness.validate_against(descriptor, table, recurrence)?;
            *expected_witness_counts
                .entry(witness.source.recurrence.clone())
                .or_default() += 1;
            *expected_lifecycle_counts
                .entry(witness.source.recurrence.family)
                .or_default() += 1;
        }
        for (key, state) in &self.states {
            if state.live_witness_len() != expected_witness_counts.get(key).copied().unwrap_or(0) {
                return Err(recurrence_invariant(
                    "recurrence progress and structural lifecycle promotions are not bijective",
                ));
            }
        }
        if expected_witness_counts != self.witness_counts
            || expected_lifecycle_counts != self.lifecycle_counts
        {
            return Err(recurrence_invariant(
                "structural lifecycle count index diverges from canonical state",
            ));
        }
        let mut expected_continuation_witness_counts =
            BTreeMap::<StructuralRecurrenceKey, u64>::new();
        let mut expected_continuation_counts = BTreeMap::<StructuralFamilyKey, u64>::new();
        for witness in self.continuations.values() {
            let recurrence = self
                .states
                .get(witness.source().recurrence())
                .ok_or_else(|| {
                    recurrence_invariant("structural continuation has no recurrence authority")
                })?;
            let table = self
                .completion_tables
                .get(witness.source().family())
                .ok_or_else(|| {
                    recurrence_invariant("structural continuation has no completion authority")
                })?;
            let descriptor =
                resident_structural_authority(families, fallbacks, witness.source().family())?
                    .map(|(descriptor, _)| descriptor)
                    .ok_or_else(|| {
                        recurrence_invariant("structural continuation has no family authority")
                    })?;
            witness.validate_against(descriptor, table, recurrence, program, &context)?;
            *expected_continuation_witness_counts
                .entry(witness.source().recurrence().clone())
                .or_default() += 1;
            *expected_continuation_counts
                .entry(*witness.source().family())
                .or_default() += 1;
        }
        if expected_continuation_witness_counts != self.continuation_witness_counts
            || expected_continuation_counts != self.continuation_counts
        {
            return Err(recurrence_invariant(
                "structural continuation count index diverges from canonical state",
            ));
        }
        for family in self.completion_tables.keys() {
            let mut family_states = self
                .states
                .values()
                .filter(|state| state.key().family() == family)
                .peekable();
            if family_states.peek().is_none() {
                return Err(recurrence_invariant(
                    "completion authority has no recurrence state",
                ));
            }
            if family_states.all(StructuralRecurrenceState::is_exhausted)
                && self.lifecycle_counts.get(family).copied().unwrap_or(0) == 0
                && self.continuation_counts.get(family).copied().unwrap_or(0) == 0
            {
                return Err(recurrence_invariant(
                    "exhausted structural source has no retention witness",
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn apply(&mut self, edit: &StructuralRecurrenceEdit) -> Result<(), EngineV2Error> {
        self.commit_checked(edit, true)
    }

    #[cfg(test)]
    pub(crate) fn revert(&mut self, edit: &StructuralRecurrenceEdit) -> Result<(), EngineV2Error> {
        self.commit_checked(edit, false)
    }

    pub(crate) fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"SRX6");
        bytes.extend_from_slice(&(self.completion_tables.len() as u64).to_le_bytes());
        for (key, table) in &self.completion_tables {
            key.append_signature(&mut bytes);
            bytes.extend_from_slice(&(table.signature().len() as u64).to_le_bytes());
            bytes.extend_from_slice(table.signature());
        }
        bytes.extend_from_slice(&(self.states.len() as u64).to_le_bytes());
        for state in self.states.values() {
            state.append_signature(&mut bytes);
        }
        bytes.extend_from_slice(&(self.lifecycles.len() as u64).to_le_bytes());
        for witness in self.lifecycles.values() {
            witness.append_signature(&mut bytes);
        }
        bytes.extend_from_slice(&(self.continuations.len() as u64).to_le_bytes());
        for witness in self.continuations.values() {
            witness.append_signature(&mut bytes);
        }
        bytes
    }

    pub(crate) fn sparse_interval_count(&self) -> usize {
        self.sparse_retirement_nodes
    }

    pub(crate) fn resident_cardinality(&self) -> usize {
        self.states.len()
            + self.sparse_interval_count()
            + self.source_dependency_entries
            + self.cursor_dependency_entries
    }

    #[cfg(test)]
    pub(crate) fn resident_footprint(&self) -> StructuralRecurrenceResidentFootprint {
        StructuralRecurrenceResidentFootprint {
            completion_tables: self.completion_tables.len(),
            recurrence_states: self.states.len(),
            source_dependency_entries: self.source_dependency_entries,
            cursor_dependency_entries: self.cursor_dependency_entries,
            ready_slices: self.ready_slice_entries,
            sparse_retirement_nodes: self.sparse_retirement_nodes,
            lifecycle_witnesses: self.lifecycles.len(),
            continuation_witnesses: self.continuations.len(),
        }
    }

    #[cfg(test)]
    pub(crate) fn corrupt_locus_signature_for_test(&mut self, key: &StructuralRecurrenceKey) {
        self.states
            .get_mut(key)
            .expect("test recurrence exists")
            .locus
            .corrupt_signature_for_test();
    }

    #[cfg(test)]
    pub(crate) fn ready_slice_count_for_test(&self) -> usize {
        self.ready_slice_entries
    }
}
