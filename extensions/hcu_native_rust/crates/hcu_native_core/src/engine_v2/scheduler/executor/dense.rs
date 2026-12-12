use super::super::{
    BatchCompletionAnchor, BatchCompletionDependency, BatchCompletionDependencyKey,
    BatchCompletionIssuance, BatchFormationKey, BatchFormationProvenance, CursorId, CursorState,
    DenseCanonicalIdentityView, EngineV2Error, InstanceId, OwnershipKey, OwnershipRecord,
    ReadyEntry, RunningEntry, RuntimeInstance, SchedulerState, TransitionDelta,
};
use super::SlotId;
use std::collections::BTreeMap;

mod index;
mod plan;

pub(in crate::engine_v2::scheduler) use index::DenseIndex;
pub(in crate::engine_v2::scheduler::executor) use index::DenseIndexUndo;
pub(in crate::engine_v2::scheduler) use plan::{
    DenseBindingList, DenseDeltaPlan, DenseEditBinding, DenseStore,
};

/// Values addressed by a generational identity sidecar.
///
/// The identity index validates every handle before a value can be read or
/// mutated. Canonical maps remain semantic authority while this column runs in
/// shadow; the column is reconstructible and never enters signatures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DenseColumn<V> {
    values: Vec<Option<V>>,
    #[cfg(test)]
    mutation_authority: super::MutationAuthority,
}

impl<V> Default for DenseColumn<V> {
    fn default() -> Self {
        Self {
            values: Vec::new(),
            #[cfg(test)]
            mutation_authority: super::MutationAuthority::default(),
        }
    }
}

impl<V: Clone + Eq> DenseColumn<V> {
    pub(in crate::engine_v2::scheduler) fn synchronize_from_map<K: Ord + Clone>(
        &mut self,
        index: &DenseIndex<K>,
        map: &BTreeMap<K, V>,
    ) -> Result<(), EngineV2Error> {
        let mut values = vec![None; index.allocated_slots()];
        for (key, value) in map {
            let handle = index.handle(key).ok_or_else(|| {
                dense_error("dense value materialization is missing an identity handle")
            })?;
            values[handle.index as usize] = Some(value.clone());
        }
        self.values = values;
        #[cfg(test)]
        self.mutation_authority.mark_mutated();
        record_dense_value_materializations(map.len());
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn exactly_matches_map<K: Ord + Clone>(
        &self,
        index: &DenseIndex<K>,
        map: &BTreeMap<K, V>,
    ) -> bool {
        self.values.len() == index.allocated_slots()
            && self
                .values
                .iter()
                .enumerate()
                .all(|(position, value)| index.slot_is_occupied(position) == Some(value.is_some()))
            && index.ordered_keys().len() == map.len()
            && map.iter().all(|(key, value)| {
                index.handle(key).and_then(|handle| self.get(index, handle)) == Some(value)
            })
    }

    #[cfg(test)]
    fn audit_exactly_matches_map<K: Ord + Clone>(
        &self,
        index: &DenseIndex<K>,
        map: &BTreeMap<K, V>,
    ) -> (bool, usize) {
        let mut matches =
            self.values.len() == index.allocated_slots() && index.ordered_keys().len() == map.len();
        let mut visited = 0_usize;
        for (position, value) in self.values.iter().enumerate() {
            visited = visited
                .checked_add(1)
                .expect("dense value audit footprint overflowed");
            matches &= index.slot_is_occupied(position) == Some(value.is_some());
        }
        for (key, value) in map {
            visited = visited
                .checked_add(1)
                .expect("dense value audit footprint overflowed");
            matches &= index.handle(key).and_then(|handle| self.get(index, handle)) == Some(value);
        }
        (matches, visited)
    }

    pub(in crate::engine_v2::scheduler) fn get<'a, K: Ord + Clone>(
        &'a self,
        index: &DenseIndex<K>,
        handle: SlotId,
    ) -> Option<&'a V> {
        index.resolve(handle)?;
        self.values.get(handle.index as usize)?.as_ref()
    }

    pub(in crate::engine_v2::scheduler) fn get_mut<'a, K: Ord + Clone>(
        &'a mut self,
        index: &DenseIndex<K>,
        handle: SlotId,
    ) -> Option<&'a mut V> {
        index.resolve(handle)?;
        let position = handle.index as usize;
        self.values.get(position)?.as_ref()?;
        #[cfg(test)]
        self.mutation_authority.mark_mutated();
        self.values.get_mut(position)?.as_mut()
    }

    fn assign(&mut self, handle: SlotId, value: Option<V>) {
        #[cfg(test)]
        self.mutation_authority.mark_mutated();
        let index = handle.index as usize;
        if self.values.len() <= index {
            self.values.resize_with(index + 1, || None);
        }
        self.values[index] = value;
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::executor) fn mutation_authority(
        &self,
    ) -> &super::MutationAuthority {
        &self.mutation_authority
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn materialize_ordered<K: Ord + Clone>(
        &self,
        index: &DenseIndex<K>,
    ) -> Vec<(K, V)> {
        index
            .ordered_keys()
            .iter()
            .enumerate()
            .map(|(position, key)| {
                let handle = index.handle_at(position);
                (
                    key.clone(),
                    self.get(index, handle)
                        .expect("live dense identity must have a mirrored value")
                        .clone(),
                )
            })
            .collect()
    }
}

/// Shadow indexes for every canonical scheduler store whose hot operations are
/// selected for B2 migration. Each index can be discarded and reconstructed;
/// no index participates in semantic signatures.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct DenseSchedulerIndexes {
    initialized: bool,
    pub(in crate::engine_v2::scheduler) cursors: DenseIndex<CursorId>,
    pub(in crate::engine_v2::scheduler) instances: DenseIndex<InstanceId>,
    pub(in crate::engine_v2::scheduler) ready: DenseIndex<InstanceId>,
    pub(in crate::engine_v2::scheduler) running: DenseIndex<InstanceId>,
    pub(in crate::engine_v2::scheduler) ownerships: DenseIndex<OwnershipKey>,
    pub(in crate::engine_v2::scheduler) batch_formations: DenseIndex<BatchFormationKey>,
    pub(in crate::engine_v2::scheduler) batch_completion_anchors: DenseIndex<BatchFormationKey>,
    pub(in crate::engine_v2::scheduler) batch_completion_issuances: DenseIndex<BatchFormationKey>,
    pub(in crate::engine_v2::scheduler) batch_completion_dependencies:
        DenseIndex<BatchCompletionDependencyKey>,
}

/// Reconstructible hot values mirrored by the B2 identity sidecar.
///
/// Keeping columns separate from `DenseSchedulerIndexes` is intentional: a
/// compact identity plan may clone addresses while never cloning rich values.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct DenseSchedulerColumns {
    pub(crate) cursors: DenseColumn<CursorState>,
    pub(crate) instances: DenseColumn<RuntimeInstance>,
    pub(crate) ready: DenseColumn<ReadyEntry>,
    pub(crate) running: DenseColumn<RunningEntry>,
    pub(crate) ownerships: DenseColumn<OwnershipRecord>,
    pub(crate) batch_formations: DenseColumn<BatchFormationProvenance>,
    pub(crate) batch_completion_anchors: DenseColumn<BatchCompletionAnchor>,
    pub(crate) batch_completion_issuances: DenseColumn<BatchCompletionIssuance>,
    pub(crate) batch_completion_dependencies: DenseColumn<BatchCompletionDependency>,
}

impl DenseSchedulerColumns {
    pub(crate) fn synchronize_from_state(
        &mut self,
        indexes: &DenseSchedulerIndexes,
        state: &SchedulerState,
    ) -> Result<(), EngineV2Error> {
        let mut candidate = Self::default();
        candidate
            .cursors
            .synchronize_from_map(&indexes.cursors, &state.cursors.0)?;
        candidate
            .instances
            .synchronize_from_map(&indexes.instances, &state.instances.0)?;
        candidate
            .ready
            .synchronize_from_map(&indexes.ready, &state.ready.0)?;
        candidate
            .running
            .synchronize_from_map(&indexes.running, &state.running.0)?;
        candidate
            .ownerships
            .synchronize_from_map(&indexes.ownerships, &state.ownerships.0)?;
        candidate
            .batch_formations
            .synchronize_from_map(&indexes.batch_formations, &state.batch_formations.0)?;
        candidate.batch_completion_anchors.synchronize_from_map(
            &indexes.batch_completion_anchors,
            &state.batch_completion_anchors.0,
        )?;
        candidate.batch_completion_issuances.synchronize_from_map(
            &indexes.batch_completion_issuances,
            &state.batch_completion_issuances.0,
        )?;
        candidate
            .batch_completion_dependencies
            .synchronize_from_map(
                &indexes.batch_completion_dependencies,
                &state.batch_completion_dependencies.0,
            )?;
        *self = candidate;
        Ok(())
    }

    pub(crate) fn exactly_matches_state(
        &self,
        indexes: &DenseSchedulerIndexes,
        state: &SchedulerState,
    ) -> bool {
        self.cursors
            .exactly_matches_map(&indexes.cursors, &state.cursors.0)
            && self
                .instances
                .exactly_matches_map(&indexes.instances, &state.instances.0)
            && self
                .ready
                .exactly_matches_map(&indexes.ready, &state.ready.0)
            && self
                .running
                .exactly_matches_map(&indexes.running, &state.running.0)
            && self
                .ownerships
                .exactly_matches_map(&indexes.ownerships, &state.ownerships.0)
            && self
                .batch_formations
                .exactly_matches_map(&indexes.batch_formations, &state.batch_formations.0)
            && self.batch_completion_anchors.exactly_matches_map(
                &indexes.batch_completion_anchors,
                &state.batch_completion_anchors.0,
            )
            && self.batch_completion_issuances.exactly_matches_map(
                &indexes.batch_completion_issuances,
                &state.batch_completion_issuances.0,
            )
            && self.batch_completion_dependencies.exactly_matches_map(
                &indexes.batch_completion_dependencies,
                &state.batch_completion_dependencies.0,
            )
    }

    #[cfg(test)]
    pub(crate) fn audit_exactly_matches_state(
        &self,
        indexes: &DenseSchedulerIndexes,
        state: &SchedulerState,
    ) -> (bool, usize) {
        let audits = [
            self.cursors
                .audit_exactly_matches_map(&indexes.cursors, &state.cursors.0),
            self.instances
                .audit_exactly_matches_map(&indexes.instances, &state.instances.0),
            self.ready
                .audit_exactly_matches_map(&indexes.ready, &state.ready.0),
            self.running
                .audit_exactly_matches_map(&indexes.running, &state.running.0),
            self.ownerships
                .audit_exactly_matches_map(&indexes.ownerships, &state.ownerships.0),
            self.batch_formations
                .audit_exactly_matches_map(&indexes.batch_formations, &state.batch_formations.0),
            self.batch_completion_anchors.audit_exactly_matches_map(
                &indexes.batch_completion_anchors,
                &state.batch_completion_anchors.0,
            ),
            self.batch_completion_issuances.audit_exactly_matches_map(
                &indexes.batch_completion_issuances,
                &state.batch_completion_issuances.0,
            ),
            self.batch_completion_dependencies
                .audit_exactly_matches_map(
                    &indexes.batch_completion_dependencies,
                    &state.batch_completion_dependencies.0,
                ),
        ];
        combine_dense_audits(audits)
    }

    pub(in crate::engine_v2::scheduler) fn commit_delta(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        bindings: &[DenseEditBinding],
    ) {
        let mut bindings = bindings.iter();
        commit_column_edits(
            &mut self.instances,
            &delta.instances,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.ready,
            &delta.ready,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.running,
            &delta.running,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.cursors,
            &delta.cursors,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.ownerships,
            &delta.ownerships,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.batch_formations,
            &delta.batch_formations,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.batch_completion_anchors,
            &delta.batch_completion_anchors,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.batch_completion_issuances,
            &delta.batch_completion_issuances,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        commit_column_edits(
            &mut self.batch_completion_dependencies,
            &delta.batch_completion_dependencies,
            applying,
            |edit| (&edit.before, &edit.after),
            &mut bindings,
        );
        debug_assert!(bindings.next().is_none());
    }
}

impl DenseSchedulerIndexes {
    pub(crate) fn initialized(&self) -> bool {
        self.initialized
    }

    pub(crate) fn synchronize_from_state(
        &mut self,
        state: &SchedulerState,
    ) -> Result<(), EngineV2Error> {
        self.synchronize_from_view(state.dense_canonical_identity_view())
    }

    pub(super) fn synchronize_from_view(
        &mut self,
        view: DenseCanonicalIdentityView<'_>,
    ) -> Result<(), EngineV2Error> {
        let mut candidate = self.clone();
        candidate
            .cursors
            .synchronize_from_ordered(view.cursors.0.keys().copied())?;
        candidate
            .instances
            .synchronize_from_ordered(view.instances.0.keys().copied())?;
        candidate
            .ready
            .synchronize_from_ordered(view.ready.0.keys().copied())?;
        candidate
            .running
            .synchronize_from_ordered(view.running.0.keys().copied())?;
        candidate
            .ownerships
            .synchronize_from_ordered(view.ownerships.0.keys().cloned())?;
        candidate
            .batch_formations
            .synchronize_from_ordered(view.batch_formations.0.keys().copied())?;
        candidate
            .batch_completion_anchors
            .synchronize_from_ordered(view.batch_completion_anchors.0.keys().copied())?;
        candidate
            .batch_completion_issuances
            .synchronize_from_ordered(view.batch_completion_issuances.0.keys().copied())?;
        candidate
            .batch_completion_dependencies
            .synchronize_from_ordered(view.batch_completion_dependencies.0.keys().copied())?;
        candidate.initialized = true;
        *self = candidate;
        Ok(())
    }

    pub(crate) fn exactly_matches_state(&self, state: &SchedulerState) -> bool {
        self.exactly_matches_view(state.dense_canonical_identity_view())
    }

    #[cfg(test)]
    pub(crate) fn audit_exactly_matches_state(&self, state: &SchedulerState) -> (bool, usize) {
        if !self.initialized {
            return (false, 0);
        }
        let view = state.dense_canonical_identity_view();
        let audits = [
            self.cursors.audit_matches_ordered(view.cursors.0.keys()),
            self.instances
                .audit_matches_ordered(view.instances.0.keys()),
            self.ready.audit_matches_ordered(view.ready.0.keys()),
            self.running.audit_matches_ordered(view.running.0.keys()),
            self.ownerships
                .audit_matches_ordered(view.ownerships.0.keys()),
            self.batch_formations
                .audit_matches_ordered(view.batch_formations.0.keys()),
            self.batch_completion_anchors
                .audit_matches_ordered(view.batch_completion_anchors.0.keys()),
            self.batch_completion_issuances
                .audit_matches_ordered(view.batch_completion_issuances.0.keys()),
            self.batch_completion_dependencies
                .audit_matches_ordered(view.batch_completion_dependencies.0.keys()),
        ];
        combine_dense_audits(audits)
    }

    fn exactly_matches_view(&self, view: DenseCanonicalIdentityView<'_>) -> bool {
        self.initialized
            && self.cursors.matches_ordered(view.cursors.0.keys())
            && self.instances.matches_ordered(view.instances.0.keys())
            && self.ready.matches_ordered(view.ready.0.keys())
            && self.running.matches_ordered(view.running.0.keys())
            && self.ownerships.matches_ordered(view.ownerships.0.keys())
            && self
                .batch_formations
                .matches_ordered(view.batch_formations.0.keys())
            && self
                .batch_completion_anchors
                .matches_ordered(view.batch_completion_anchors.0.keys())
            && self
                .batch_completion_issuances
                .matches_ordered(view.batch_completion_issuances.0.keys())
            && self
                .batch_completion_dependencies
                .matches_ordered(view.batch_completion_dependencies.0.keys())
    }
}

#[cfg(test)]
fn combine_dense_audits<const N: usize>(audits: [(bool, usize); N]) -> (bool, usize) {
    audits
        .into_iter()
        .fold((true, 0_usize), |(all_match, total), (matches, visited)| {
            (
                all_match && matches,
                total
                    .checked_add(visited)
                    .expect("dense audit footprint overflowed"),
            )
        })
}

fn commit_column_edits<'a, V, E>(
    column: &mut DenseColumn<V>,
    edits: &[E],
    applying: bool,
    endpoints: impl Fn(&E) -> (&Option<V>, &Option<V>),
    bindings: &mut std::slice::Iter<'a, DenseEditBinding>,
) where
    V: Clone + Eq,
{
    let mut commit_one = |edit: &E| {
        let binding = bindings
            .next()
            .expect("dense value commit was preflighted with one binding per edit");
        let (before, after) = endpoints(edit);
        let target = if applying { after } else { before };
        let address = binding
            .after
            .or(binding.before)
            .expect("a map edit must have a source or target dense address");
        column.assign(address, target.clone());
        record_dense_value_update();
    };
    if applying {
        for edit in edits {
            commit_one(edit);
        }
    } else {
        for edit in edits.iter().rev() {
            commit_one(edit);
        }
    }
}

#[cfg(test)]
fn record_dense_value_materializations(count: usize) {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.dense_value_materializations = telemetry
            .dense_value_materializations
            .checked_add(u64::try_from(count).expect("dense materialization count fits u64"))
            .expect("dense value materialization telemetry overflowed");
    });
}

#[cfg(not(test))]
fn record_dense_value_materializations(_: usize) {}

#[cfg(test)]
fn record_dense_value_update() {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.dense_value_updates = telemetry
            .dense_value_updates
            .checked_add(1)
            .expect("dense value update telemetry overflowed");
    });
}

#[cfg(not(test))]
fn record_dense_value_update() {}

fn dense_error(message: &str) -> EngineV2Error {
    EngineV2Error::ModelValidation(message.to_string())
}

#[cfg(test)]
impl SchedulerState {
    pub(crate) fn synchronize_dense_indexes_for_test(&mut self) -> Result<(), EngineV2Error> {
        let mut indexes = std::mem::take(&mut self.dense_indexes);
        let mut columns = std::mem::take(&mut self.dense_columns);
        let mut proofs = std::mem::take(&mut self.dense_invariant_proofs);
        let result = indexes
            .synchronize_from_state(self)
            .and_then(|()| columns.synchronize_from_state(&indexes, self));
        if result.is_ok() {
            proofs.certify_dense_mirror(self, &indexes, &columns);
        }
        self.dense_indexes = indexes;
        self.dense_columns = columns;
        self.dense_invariant_proofs = proofs;
        result
    }
}
