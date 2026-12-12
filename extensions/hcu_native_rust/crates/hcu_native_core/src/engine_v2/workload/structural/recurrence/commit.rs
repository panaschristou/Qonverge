#[cfg(test)]
use super::record_structural_recurrence_footprint;
use super::{
    commit_count_delta, directed_endpoints, remove_recurrence_dependency, replace_resident_count,
    StructuralCompletionTableEdit, StructuralContinuationEdit, StructuralLifecycleEdit,
    StructuralRecurrenceEdit, StructuralRecurrenceKey, StructuralRecurrenceState,
    StructuralRecurrenceStore,
};
#[cfg(test)]
use super::{recurrence_invariant, EngineV2Error};

impl StructuralRecurrenceStore {
    #[cfg(test)]
    pub(super) fn commit_checked(
        &mut self,
        edit: &StructuralRecurrenceEdit,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        edit.validate()?;
        let (before, _after) = if applying {
            (&edit.before, &edit.after)
        } else {
            (&edit.after, &edit.before)
        };
        if self.states.get(&edit.key) != before.as_ref() {
            return Err(recurrence_invariant(
                "recurrence edit endpoint is stale or missing",
            ));
        }
        self.commit_recurrence_edit(edit, applying);
        Ok(())
    }

    pub(super) fn commit_table_edit(
        &mut self,
        edit: &StructuralCompletionTableEdit,
        applying: bool,
    ) {
        let (forward_before, forward_after) = edit.endpoints();
        let (before, after) = directed_endpoints(forward_before, forward_after, applying);
        debug_assert_eq!(self.completion_tables.get(edit.key()), before);
        match after {
            Some(after) => {
                self.completion_tables.insert(*edit.key(), after.clone());
            }
            None => {
                self.completion_tables.remove(edit.key());
            }
        }
    }

    pub(super) fn commit_recurrence_edit(
        &mut self,
        edit: &StructuralRecurrenceEdit,
        applying: bool,
    ) {
        let (forward_before, forward_after) = edit.endpoints();
        let (before, after) = directed_endpoints(forward_before, forward_after, applying);
        debug_assert_eq!(self.states.get(edit.key()), before);
        replace_resident_count(
            &mut self.ready_slice_entries,
            before.map_or(0, StructuralRecurrenceState::ready_slice_count),
            after.map_or(0, StructuralRecurrenceState::ready_slice_count),
            "structural ready-slice entries",
        );
        replace_resident_count(
            &mut self.sparse_retirement_nodes,
            before.map_or(0, |state| state.retirements.resident_node_count()),
            after.map_or(0, |state| state.retirements.resident_node_count()),
            "structural sparse-retirement nodes",
        );
        #[cfg(test)]
        if before
            .zip(after)
            .is_some_and(|(before, after)| before.retirements != after.retirements)
        {
            record_structural_recurrence_footprint(|footprint| {
                footprint.resident_interval_mutations += 1;
            });
        }
        match after {
            Some(after) => {
                self.states.insert(edit.key().clone(), after.clone());
            }
            None => {
                self.states.remove(edit.key());
            }
        }
        let family = edit.key().family;
        match (before.is_some(), after.is_some()) {
            (false, true) => {
                *self.state_counts.entry(family).or_default() += 1;
                self.insert_dependency(edit.key());
            }
            (true, false) => {
                let count = self
                    .state_counts
                    .get_mut(&family)
                    .expect("recurrence state count was preflighted");
                *count -= 1;
                if *count == 0 {
                    self.state_counts.remove(&family);
                }
                self.remove_dependency(edit.key());
            }
            _ => {}
        }
    }

    pub(super) fn insert_dependency(&mut self, key: &StructuralRecurrenceKey) {
        assert!(self
            .keys_by_source
            .entry(*key.family())
            .or_default()
            .insert(key.clone()));
        assert!(self
            .keys_by_cursor
            .entry(key.cursor())
            .or_default()
            .insert(key.clone()));
        self.source_dependency_entries = self
            .source_dependency_entries
            .checked_add(1)
            .expect("structural source dependency count was preflighted");
        self.cursor_dependency_entries = self
            .cursor_dependency_entries
            .checked_add(1)
            .expect("structural cursor dependency count was preflighted");
    }

    pub(super) fn remove_dependency(&mut self, key: &StructuralRecurrenceKey) {
        remove_recurrence_dependency(&mut self.keys_by_source, key.family(), key);
        remove_recurrence_dependency(&mut self.keys_by_cursor, &key.cursor(), key);
        self.source_dependency_entries = self
            .source_dependency_entries
            .checked_sub(1)
            .expect("structural source dependency count was preflighted");
        self.cursor_dependency_entries = self
            .cursor_dependency_entries
            .checked_sub(1)
            .expect("structural cursor dependency count was preflighted");
    }

    pub(super) fn commit_lifecycle_edit(&mut self, edit: &StructuralLifecycleEdit, applying: bool) {
        let (forward_before, forward_after) = edit.endpoints();
        let (before, after) = directed_endpoints(forward_before, forward_after, applying);
        debug_assert_eq!(self.lifecycles.get(&edit.instance), before);
        let before_key = before.map(|witness| witness.source.recurrence.clone());
        let after_key = after.map(|witness| witness.source.recurrence.clone());
        match after {
            Some(after) => {
                self.lifecycles.insert(edit.instance, after.clone());
            }
            None => {
                self.lifecycles.remove(&edit.instance);
            }
        }
        if before_key != after_key {
            if let Some(key) = before_key {
                commit_count_delta(&mut self.witness_counts, key.clone(), -1);
                commit_count_delta(&mut self.lifecycle_counts, key.family, -1);
            }
            if let Some(key) = after_key {
                commit_count_delta(&mut self.witness_counts, key.clone(), 1);
                commit_count_delta(&mut self.lifecycle_counts, key.family, 1);
            }
        }
    }

    pub(super) fn commit_continuation_edit(
        &mut self,
        edit: &StructuralContinuationEdit,
        applying: bool,
    ) {
        let (forward_before, forward_after) = edit.endpoints();
        let (before, after) = directed_endpoints(forward_before, forward_after, applying);
        debug_assert_eq!(self.continuations.get(&edit.instance), before);
        let before_key = before.map(|witness| witness.source.recurrence.clone());
        let after_key = after.map(|witness| witness.source.recurrence.clone());
        match after {
            Some(after) => {
                self.continuations.insert(edit.instance, after.clone());
            }
            None => {
                self.continuations.remove(&edit.instance);
            }
        }
        if before_key != after_key {
            if let Some(key) = before_key {
                commit_count_delta(&mut self.continuation_witness_counts, key.clone(), -1);
                commit_count_delta(&mut self.continuation_counts, key.family, -1);
            }
            if let Some(key) = after_key {
                commit_count_delta(&mut self.continuation_witness_counts, key.clone(), 1);
                commit_count_delta(&mut self.continuation_counts, key.family, 1);
            }
        }
    }
}
