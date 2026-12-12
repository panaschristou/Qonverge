use smallvec::SmallVec;

use crate::engine_v2::foundation::EngineV2Error;
use crate::engine_v2::scheduler::TransitionDelta;

use super::index::{DenseIndex, DenseIndexUndo};
use super::{dense_error, DenseSchedulerIndexes};

const INLINE_DENSE_BINDINGS: usize = 32;
const INLINE_DENSE_UNDOS: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::scheduler) enum DenseStore {
    Cursors,
    Instances,
    Ready,
    Running,
    Ownerships,
    BatchFormations,
    BatchCompletionAnchors,
    BatchCompletionIssuances,
    BatchCompletionDependencies,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::scheduler) struct DenseEditBinding {
    pub(in crate::engine_v2::scheduler) store: DenseStore,
    pub(in crate::engine_v2::scheduler) before: Option<super::super::slot::SlotId>,
    pub(in crate::engine_v2::scheduler) after: Option<super::super::slot::SlotId>,
}

pub(in crate::engine_v2::scheduler) type DenseBindingList =
    SmallVec<[DenseEditBinding; INLINE_DENSE_BINDINGS]>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::scheduler) struct DenseDeltaPlan {
    bindings: DenseBindingList,
    recurrence_target: Option<DenseSchedulerIndexes>,
}

impl DenseDeltaPlan {
    pub(in crate::engine_v2::scheduler) fn bindings(&self) -> &[DenseEditBinding] {
        self.bindings.as_slice()
    }

    pub(in crate::engine_v2::scheduler) fn bindings_spilled(&self) -> bool {
        self.bindings.spilled()
    }

    pub(in crate::engine_v2::scheduler) fn recurrence_target(
        &self,
    ) -> Option<&DenseSchedulerIndexes> {
        self.recurrence_target.as_ref()
    }

    pub(in crate::engine_v2::scheduler) fn into_parts(
        self,
    ) -> (DenseBindingList, Option<DenseSchedulerIndexes>) {
        (self.bindings, self.recurrence_target)
    }
}

impl DenseSchedulerIndexes {
    pub(in crate::engine_v2::scheduler) fn plan_delta(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<DenseDeltaPlan, EngineV2Error> {
        if !self.initialized() {
            return Err(dense_error("dense scheduler indexes are not initialized"));
        }
        let mut bindings = DenseBindingList::new();

        plan_map_edits(
            &mut self.instances,
            &delta.instances,
            applying,
            DenseStore::Instances,
            |edit| (&edit.instance, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.ready,
            &delta.ready,
            applying,
            DenseStore::Ready,
            |edit| (&edit.instance, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.running,
            &delta.running,
            applying,
            DenseStore::Running,
            |edit| (&edit.instance, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.cursors,
            &delta.cursors,
            applying,
            DenseStore::Cursors,
            |edit| (&edit.cursor, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.ownerships,
            &delta.ownerships,
            applying,
            DenseStore::Ownerships,
            |edit| (&edit.key, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.batch_formations,
            &delta.batch_formations,
            applying,
            DenseStore::BatchFormations,
            |edit| (&edit.key, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.batch_completion_anchors,
            &delta.batch_completion_anchors,
            applying,
            DenseStore::BatchCompletionAnchors,
            |edit| (&edit.key, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.batch_completion_issuances,
            &delta.batch_completion_issuances,
            applying,
            DenseStore::BatchCompletionIssuances,
            |edit| (&edit.key, &edit.before, &edit.after),
            &mut bindings,
        )?;
        plan_map_edits(
            &mut self.batch_completion_dependencies,
            &delta.batch_completion_dependencies,
            applying,
            DenseStore::BatchCompletionDependencies,
            |edit| (&edit.key, &edit.before, &edit.after),
            &mut bindings,
        )?;
        Ok(DenseDeltaPlan {
            bindings,
            recurrence_target: None,
        })
    }

    pub(in crate::engine_v2::scheduler) fn commit_planned_delta(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        bindings: &[DenseEditBinding],
    ) {
        let mut bindings = bindings.iter();
        commit_index_edits(
            &mut self.instances,
            &delta.instances,
            applying,
            DenseStore::Instances,
            |edit| &edit.instance,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.ready,
            &delta.ready,
            applying,
            DenseStore::Ready,
            |edit| &edit.instance,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.running,
            &delta.running,
            applying,
            DenseStore::Running,
            |edit| &edit.instance,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.cursors,
            &delta.cursors,
            applying,
            DenseStore::Cursors,
            |edit| &edit.cursor,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.ownerships,
            &delta.ownerships,
            applying,
            DenseStore::Ownerships,
            |edit| &edit.key,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.batch_formations,
            &delta.batch_formations,
            applying,
            DenseStore::BatchFormations,
            |edit| &edit.key,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.batch_completion_anchors,
            &delta.batch_completion_anchors,
            applying,
            DenseStore::BatchCompletionAnchors,
            |edit| &edit.key,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.batch_completion_issuances,
            &delta.batch_completion_issuances,
            applying,
            DenseStore::BatchCompletionIssuances,
            |edit| &edit.key,
            &mut bindings,
        );
        commit_index_edits(
            &mut self.batch_completion_dependencies,
            &delta.batch_completion_dependencies,
            applying,
            DenseStore::BatchCompletionDependencies,
            |edit| &edit.key,
            &mut bindings,
        );
        debug_assert!(bindings.next().is_none());
    }
}

fn plan_map_edits<K, V, E>(
    index: &mut DenseIndex<K>,
    edits: &[E],
    applying: bool,
    store: DenseStore,
    endpoints: impl Fn(&E) -> (&K, &Option<V>, &Option<V>),
    bindings: &mut DenseBindingList,
) -> Result<(), EngineV2Error>
where
    K: Ord + Clone,
{
    let binding_start = bindings.len();
    let mut undos = SmallVec::<[DenseIndexUndo<K>; INLINE_DENSE_UNDOS]>::new();
    let mut plan_one = |edit: &E| {
        let (key, before, after) = endpoints(edit);
        let (source, target) = if applying {
            (before, after)
        } else {
            (after, before)
        };
        let current = index.handle(key);
        if current.is_some() != source.is_some() {
            return Err(dense_error("dense edit source membership mismatch"));
        }
        let target_handle = if target.is_some() {
            Some(match current {
                Some(handle) => handle,
                None => {
                    let (handle, undo) = index.insert_reversible(key.clone())?;
                    undos.extend(undo);
                    handle
                }
            })
        } else {
            let removed = index.remove_reversible(key);
            if removed.as_ref().map(|(handle, _)| *handle) != current {
                return Err(dense_error("dense edit removal mismatch"));
            }
            if let Some((_, undo)) = removed {
                undos.push(undo);
            }
            None
        };
        bindings.push(DenseEditBinding {
            store,
            before: current,
            after: target_handle,
        });
        Ok(())
    };
    let result = if applying {
        edits.iter().try_for_each(&mut plan_one)
    } else {
        edits.iter().rev().try_for_each(&mut plan_one)
    };
    for undo in undos.into_iter().rev() {
        index.rollback(undo);
    }
    if result.is_err() {
        bindings.truncate(binding_start);
    }
    result
}

fn commit_index_edits<'a, K, E>(
    index: &mut DenseIndex<K>,
    edits: &[E],
    applying: bool,
    store: DenseStore,
    key: impl Fn(&E) -> &K,
    bindings: &mut std::slice::Iter<'a, DenseEditBinding>,
) where
    K: Ord + Clone,
{
    let mut commit_one = |edit: &E| {
        let binding = bindings
            .next()
            .expect("dense identity commit was preflighted with one binding per edit");
        debug_assert_eq!(binding.store, store);
        debug_assert_eq!(index.handle(key(edit)), binding.before);
        match (binding.before, binding.after) {
            (None, Some(expected)) => {
                let actual = index
                    .insert(key(edit).clone())
                    .expect("reversible dense preflight guaranteed insertion");
                debug_assert_eq!(actual, expected);
            }
            (Some(expected), None) => {
                let actual = index.remove(key(edit));
                debug_assert_eq!(actual, Some(expected));
            }
            (Some(before), Some(after)) => debug_assert_eq!(before, after),
            (None, None) => unreachable!("map edit has neither source nor target"),
        }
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
