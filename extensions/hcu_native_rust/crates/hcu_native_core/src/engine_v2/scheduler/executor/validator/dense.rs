use super::super::super::{EngineV2Error, SchedulerState, TransitionDelta};
use super::super::dense::DenseIndexUndo;
use super::super::{
    DenseColumn, DenseDeltaPlan, DenseEditBinding, DenseIndex, DenseSchedulerColumns,
    DenseSchedulerIndexes, DenseStore, EffectInstruction, EffectProgram, SlotId,
};
use super::validation_error;

pub(super) fn validate_dense_bindings(
    state: &SchedulerState,
    delta: &TransitionDelta,
    program: &EffectProgram,
    indexes: &mut DenseSchedulerIndexes,
    columns: &DenseSchedulerColumns,
    dense_plan: &DenseDeltaPlan,
) -> Result<(), EngineV2Error> {
    if !program.dense_bindings_complete {
        return Err(validation_error("dense binding coverage is incomplete"));
    }
    let mut program_bindings = program.dense_bindings.iter();
    for effect in &program.effects {
        let Some(store) = dense_store(effect) else {
            continue;
        };
        next_binding(&mut program_bindings, store)?;
    }
    if program_bindings.next().is_some() {
        return Err(validation_error("dense binding count mismatch"));
    }
    validate_dense_binding_slice(
        state,
        delta,
        indexes,
        columns,
        program.dense_bindings.as_slice(),
        dense_plan,
        true,
    )
}

pub(super) fn validate_dense_tape_bindings(
    state: &SchedulerState,
    delta: &TransitionDelta,
    indexes: &mut DenseSchedulerIndexes,
    columns: &DenseSchedulerColumns,
    dense_plan: &DenseDeltaPlan,
    applying: bool,
) -> Result<(), EngineV2Error> {
    validate_dense_binding_slice(
        state,
        delta,
        indexes,
        columns,
        dense_plan.bindings(),
        dense_plan,
        applying,
    )
}

fn validate_dense_binding_slice<'a>(
    state: &SchedulerState,
    delta: &'a TransitionDelta,
    indexes: &mut DenseSchedulerIndexes,
    columns: &'a DenseSchedulerColumns,
    binding_slice: &[DenseEditBinding],
    _dense_plan: &DenseDeltaPlan,
    applying: bool,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    let source_proven = state
        .dense_invariant_proofs
        .proves_dense_mirror(state, indexes, columns);
    #[cfg(not(test))]
    let source_proven = false;
    if !source_proven {
        if !indexes.exactly_matches_state(state) {
            return Err(validation_error(
                "dense source indexes disagree with canonical state",
            ));
        }
        if !columns.exactly_matches_state(indexes, state) {
            return Err(validation_error(
                "dense source columns disagree with canonical state",
            ));
        }
    }

    let expected_count = delta
        .instances
        .len()
        .saturating_add(delta.ready.len())
        .saturating_add(delta.running.len())
        .saturating_add(delta.cursors.len())
        .saturating_add(delta.ownerships.len())
        .saturating_add(delta.batch_formations.len())
        .saturating_add(delta.batch_completion_anchors.len())
        .saturating_add(delta.batch_completion_issuances.len())
        .saturating_add(delta.batch_completion_dependencies.len());
    if binding_slice.len() != expected_count {
        return Err(validation_error("dense binding count mismatch"));
    }

    let mut bindings = binding_slice.iter();
    validate_dense_edits(
        &mut indexes.instances,
        &columns.instances,
        &delta.instances,
        DenseStore::Instances,
        |edit| (&edit.instance, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.ready,
        &columns.ready,
        &delta.ready,
        DenseStore::Ready,
        |edit| (&edit.instance, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.running,
        &columns.running,
        &delta.running,
        DenseStore::Running,
        |edit| (&edit.instance, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.cursors,
        &columns.cursors,
        &delta.cursors,
        DenseStore::Cursors,
        |edit| (&edit.cursor, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.ownerships,
        &columns.ownerships,
        &delta.ownerships,
        DenseStore::Ownerships,
        |edit| (&edit.key, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.batch_formations,
        &columns.batch_formations,
        &delta.batch_formations,
        DenseStore::BatchFormations,
        |edit| (&edit.key, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.batch_completion_anchors,
        &columns.batch_completion_anchors,
        &delta.batch_completion_anchors,
        DenseStore::BatchCompletionAnchors,
        |edit| (&edit.key, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.batch_completion_issuances,
        &columns.batch_completion_issuances,
        &delta.batch_completion_issuances,
        DenseStore::BatchCompletionIssuances,
        |edit| (&edit.key, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    validate_dense_edits(
        &mut indexes.batch_completion_dependencies,
        &columns.batch_completion_dependencies,
        &delta.batch_completion_dependencies,
        DenseStore::BatchCompletionDependencies,
        |edit| (&edit.key, &edit.before, &edit.after),
        &mut bindings,
        applying,
    )?;
    if bindings.next().is_some() {
        return Err(validation_error("dense binding count mismatch"));
    }
    Ok(())
}

fn validate_dense_edits<'a, K, V, E>(
    index: &mut DenseIndex<K>,
    column: &'a DenseColumn<V>,
    edits: &'a [E],
    store: DenseStore,
    endpoints: impl Fn(&'a E) -> (&'a K, &'a Option<V>, &'a Option<V>),
    bindings: &mut std::slice::Iter<'_, DenseEditBinding>,
    applying: bool,
) -> Result<(), EngineV2Error>
where
    K: Ord + Clone + 'a,
    V: Clone + Eq + 'a,
{
    let mut values = DenseColumnProjection::new(column);
    let mut undos = smallvec::SmallVec::<[DenseIndexUndo<K>; 16]>::new();
    let mut validate_one = |edit: &'a E| {
        let (key, before, after) = endpoints(edit);
        let (source, target) = if applying {
            (before, after)
        } else {
            (after, before)
        };
        validate_dense_edit(
            index,
            &mut values,
            next_binding(bindings, store)?,
            key,
            source,
            target,
            &mut undos,
        )
    };
    let result = if applying {
        edits.iter().try_for_each(&mut validate_one)
    } else {
        edits.iter().rev().try_for_each(&mut validate_one)
    };
    for undo in undos.into_iter().rev() {
        index.rollback(undo);
    }
    result
}

fn next_binding<'a>(
    bindings: &mut std::slice::Iter<'a, DenseEditBinding>,
    store: DenseStore,
) -> Result<&'a DenseEditBinding, EngineV2Error> {
    let binding = bindings
        .next()
        .ok_or_else(|| validation_error("dense binding count mismatch"))?;
    if binding.store != store {
        return Err(validation_error("dense binding store mismatch"));
    }
    Ok(binding)
}

fn dense_store(effect: &EffectInstruction) -> Option<DenseStore> {
    match effect {
        EffectInstruction::EditInstance(_) => Some(DenseStore::Instances),
        EffectInstruction::EditReady(_) => Some(DenseStore::Ready),
        EffectInstruction::EditRunning(_) => Some(DenseStore::Running),
        EffectInstruction::EditCursor(_) => Some(DenseStore::Cursors),
        EffectInstruction::EditOwnership(_) => Some(DenseStore::Ownerships),
        EffectInstruction::EditBatchFormation(_) => Some(DenseStore::BatchFormations),
        EffectInstruction::EditBatchCompletionAnchor(_) => Some(DenseStore::BatchCompletionAnchors),
        EffectInstruction::EditBatchCompletionIssuance(_) => {
            Some(DenseStore::BatchCompletionIssuances)
        }
        EffectInstruction::EditBatchCompletionDependency(_) => {
            Some(DenseStore::BatchCompletionDependencies)
        }
        _ => None,
    }
}

struct DenseColumnProjection<'a, V> {
    base: &'a DenseColumn<V>,
    overlay: smallvec::SmallVec<[(u32, Option<&'a V>); 4]>,
}

impl<'a, V: Clone + Eq> DenseColumnProjection<'a, V> {
    fn new(base: &'a DenseColumn<V>) -> Self {
        Self {
            base,
            overlay: smallvec::SmallVec::new(),
        }
    }

    fn get<K: Ord + Clone>(&self, index: &DenseIndex<K>, handle: SlotId) -> Option<&V> {
        index.resolve(handle)?;
        if let Some((_, value)) = self
            .overlay
            .iter()
            .rev()
            .find(|(address, _)| *address == handle.index)
        {
            return *value;
        }
        self.base.get(index, handle)
    }

    fn assign(&mut self, address: u32, value: Option<&'a V>) {
        self.overlay.push((address, value));
    }
}

fn validate_dense_edit<'a, K: Ord + Clone, V: Clone + Eq>(
    index: &mut DenseIndex<K>,
    values: &mut DenseColumnProjection<'a, V>,
    binding: &DenseEditBinding,
    key: &K,
    before: &'a Option<V>,
    after: &'a Option<V>,
    undos: &mut smallvec::SmallVec<[DenseIndexUndo<K>; 16]>,
) -> Result<(), EngineV2Error> {
    if binding.before.is_some() != before.is_some() || binding.after.is_some() != after.is_some() {
        return Err(validation_error("dense binding endpoint mismatch"));
    }
    let resident = index.handle(key);
    if resident != binding.before {
        record_stale_dense_binding();
        return Err(validation_error("stale dense binding before endpoint"));
    }
    if let Some(handle) = binding.before {
        if index.resolve(handle) != Some(key) {
            record_stale_dense_binding();
            return Err(validation_error("stale dense binding before endpoint"));
        }
        record_dense_slot_hit();
        if values.get(index, handle) != before.as_ref() {
            return Err(validation_error("dense binding before value mismatch"));
        }
        record_dense_value_hit();
    }
    let projected = if after.is_some() {
        let (handle, undo) = index.insert_reversible(key.clone())?;
        undos.extend(undo);
        Some(handle)
    } else {
        let removed = index.remove_reversible(key);
        let removed_handle = removed.as_ref().map(|(handle, _)| *handle);
        if let Some((_, undo)) = removed {
            undos.push(undo);
        }
        if removed_handle != binding.before {
            record_stale_dense_binding();
            return Err(validation_error("stale dense binding removal endpoint"));
        }
        None
    };
    let value_address = binding.after.or(binding.before).ok_or_else(|| {
        validation_error("dense binding has neither a source nor a target address")
    })?;
    values.assign(value_address.index, after.as_ref());
    if projected != binding.after {
        record_stale_dense_binding();
        return Err(validation_error("stale dense binding after endpoint"));
    }
    if let Some(handle) = binding.after {
        if index.resolve(handle) != Some(key) {
            record_stale_dense_binding();
            return Err(validation_error("stale dense binding after endpoint"));
        }
        record_dense_slot_hit();
        if values.get(index, handle) != after.as_ref() {
            return Err(validation_error("dense binding after value mismatch"));
        }
        record_dense_value_hit();
    }
    Ok(())
}

#[cfg(test)]
fn record_dense_slot_hit() {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.dense_slot_hits = telemetry
            .dense_slot_hits
            .checked_add(1)
            .expect("dense-slot hit telemetry overflowed");
    });
}

#[cfg(not(test))]
fn record_dense_slot_hit() {}

#[cfg(test)]
fn record_dense_value_hit() {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.dense_value_hits = telemetry
            .dense_value_hits
            .checked_add(1)
            .expect("dense value-hit telemetry overflowed");
    });
}

#[cfg(not(test))]
fn record_dense_value_hit() {}

#[cfg(test)]
fn record_stale_dense_binding() {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.dense_slot_stale_generations = telemetry
            .dense_slot_stale_generations
            .checked_add(1)
            .expect("dense stale-generation telemetry overflowed");
    });
}

#[cfg(not(test))]
fn record_stale_dense_binding() {}
