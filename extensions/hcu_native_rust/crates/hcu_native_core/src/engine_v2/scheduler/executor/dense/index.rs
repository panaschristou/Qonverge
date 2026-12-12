use crate::engine_v2::foundation::EngineV2Error;

use super::super::slot::SlotId;

#[derive(Clone, Debug, Eq, PartialEq)]
struct DenseSlot<K> {
    key: Option<K>,
}

#[derive(Debug)]
pub(in crate::engine_v2::scheduler::executor) enum DenseIndexUndo<K> {
    Inserted {
        ordered_position: usize,
        index: u32,
        previous_generation: Option<u32>,
    },
    Removed {
        ordered_position: usize,
        index: u32,
        key: K,
    },
}

/// Exact dense identity index with an independently materializable canonical order.
///
/// External identities remain the authority. `ordered_keys` is the exact ordered
/// public view; `ordered_slots` maps that view to compact addresses; and a reused
/// address changes generation before it can resolve again.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::scheduler) struct DenseIndex<K> {
    ordered_keys: Vec<K>,
    ordered_slots: Vec<u32>,
    slots: Vec<DenseSlot<K>>,
    generations: Vec<u32>,
    /// Vacant indexes in descending order, so `pop` deterministically reuses the
    /// smallest address.
    free: Vec<u32>,
    #[cfg(test)]
    mutation_authority: super::super::MutationAuthority,
}

impl<K> Default for DenseIndex<K> {
    fn default() -> Self {
        Self {
            ordered_keys: Vec::new(),
            ordered_slots: Vec::new(),
            slots: Vec::new(),
            generations: Vec::new(),
            free: Vec::new(),
            #[cfg(test)]
            mutation_authority: super::super::MutationAuthority::default(),
        }
    }
}

impl<K: Ord + Clone> DenseIndex<K> {
    pub(in crate::engine_v2::scheduler) fn insert(
        &mut self,
        key: K,
    ) -> Result<SlotId, EngineV2Error> {
        #[cfg(test)]
        self.mutation_authority.mark_mutated();
        self.insert_untracked(key)
    }

    fn insert_untracked(&mut self, key: K) -> Result<SlotId, EngineV2Error> {
        let ordered_position = match self.ordered_keys.binary_search(&key) {
            Ok(position) => return Ok(self.handle_at(position)),
            Err(position) => position,
        };

        let (index, generation, reused) = match self.free.last().copied() {
            Some(index) => {
                let generation = self.generations[index as usize]
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("dense slot generation"))?;
                (index, generation, true)
            }
            None => (
                u32::try_from(self.slots.len())
                    .map_err(|_| EngineV2Error::IdentityOverflow("dense slot"))?,
                0,
                false,
            ),
        };

        if reused {
            let popped = self.free.pop();
            debug_assert_eq!(popped, Some(index));
            self.generations[index as usize] = generation;
            self.slots[index as usize].key = Some(key.clone());
        } else {
            self.generations.push(generation);
            self.slots.push(DenseSlot {
                key: Some(key.clone()),
            });
        }
        self.ordered_keys.insert(ordered_position, key);
        self.ordered_slots.insert(ordered_position, index);
        Ok(SlotId::new(index, generation))
    }

    pub(in crate::engine_v2::scheduler) fn remove(&mut self, key: &K) -> Option<SlotId> {
        #[cfg(test)]
        self.mutation_authority.mark_mutated();
        self.remove_untracked(key)
    }

    fn remove_untracked(&mut self, key: &K) -> Option<SlotId> {
        let ordered_position = self.ordered_keys.binary_search(key).ok()?;
        self.ordered_keys.remove(ordered_position);
        let index = self.ordered_slots.remove(ordered_position);
        let generation = self.generations[index as usize];
        let removed = self.slots[index as usize].key.take();
        debug_assert!(removed.is_some());
        self.free.push(index);
        self.free.sort_unstable_by(|left, right| right.cmp(left));
        Some(SlotId::new(index, generation))
    }

    pub(in crate::engine_v2::scheduler::executor) fn insert_reversible(
        &mut self,
        key: K,
    ) -> Result<(SlotId, Option<DenseIndexUndo<K>>), EngineV2Error> {
        let ordered_position = match self.ordered_keys.binary_search(&key) {
            Ok(position) => return Ok((self.handle_at(position), None)),
            Err(position) => position,
        };
        let previous_generation = self
            .free
            .last()
            .copied()
            .map(|index| self.generations[index as usize]);
        let handle = self.insert_untracked(key)?;
        Ok((
            handle,
            Some(DenseIndexUndo::Inserted {
                ordered_position,
                index: handle.index,
                previous_generation,
            }),
        ))
    }

    pub(in crate::engine_v2::scheduler::executor) fn remove_reversible(
        &mut self,
        key: &K,
    ) -> Option<(SlotId, DenseIndexUndo<K>)> {
        let ordered_position = self.ordered_keys.binary_search(key).ok()?;
        let index = self.ordered_slots[ordered_position];
        let removed_key = self.ordered_keys[ordered_position].clone();
        let handle = self.remove_untracked(key)?;
        Some((
            handle,
            DenseIndexUndo::Removed {
                ordered_position,
                index,
                key: removed_key,
            },
        ))
    }

    pub(in crate::engine_v2::scheduler::executor) fn rollback(&mut self, undo: DenseIndexUndo<K>) {
        match undo {
            DenseIndexUndo::Inserted {
                ordered_position,
                index,
                previous_generation,
            } => {
                let removed_index = self.ordered_slots.remove(ordered_position);
                debug_assert_eq!(removed_index, index);
                self.ordered_keys.remove(ordered_position);
                let removed = self.slots[index as usize].key.take();
                debug_assert!(removed.is_some());
                match previous_generation {
                    Some(generation) => {
                        self.generations[index as usize] = generation;
                        self.free.push(index);
                        self.free.sort_unstable_by(|left, right| right.cmp(left));
                    }
                    None => {
                        debug_assert_eq!(
                            usize::try_from(index).ok(),
                            self.slots.len().checked_sub(1)
                        );
                        self.slots.pop();
                        self.generations.pop();
                    }
                }
            }
            DenseIndexUndo::Removed {
                ordered_position,
                index,
                key,
            } => {
                let free_position = self
                    .free
                    .iter()
                    .position(|candidate| *candidate == index)
                    .expect("removed dense slot must be free before rollback");
                self.free.remove(free_position);
                debug_assert!(self.slots[index as usize].key.is_none());
                self.slots[index as usize].key = Some(key.clone());
                self.ordered_keys.insert(ordered_position, key);
                self.ordered_slots.insert(ordered_position, index);
            }
        }
    }

    pub(in crate::engine_v2::scheduler) fn handle(&self, key: &K) -> Option<SlotId> {
        self.ordered_keys
            .binary_search(key)
            .ok()
            .map(|position| self.handle_at(position))
    }

    pub(in crate::engine_v2::scheduler) fn resolve(&self, handle: SlotId) -> Option<&K> {
        let index = usize::try_from(handle.index).ok()?;
        if self.generations.get(index).copied()? != handle.generation {
            return None;
        }
        self.slots.get(index)?.key.as_ref()
    }

    pub(in crate::engine_v2::scheduler) fn ordered_keys(&self) -> &[K] {
        &self.ordered_keys
    }

    pub(in crate::engine_v2::scheduler) fn live_slots(&self) -> usize {
        self.ordered_keys.len()
    }

    pub(in crate::engine_v2::scheduler) fn allocated_slots(&self) -> usize {
        self.slots.len()
    }

    pub(in crate::engine_v2::scheduler) fn synchronize_from_ordered(
        &mut self,
        keys: impl IntoIterator<Item = K>,
    ) -> Result<(), EngineV2Error> {
        let target = keys.into_iter().collect::<Vec<_>>();
        if target.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(EngineV2Error::ModelValidation(
                "dense canonical keys are not strictly ordered".to_string(),
            ));
        }
        if self.ordered_keys == target {
            return Ok(());
        }

        // Synchronization is a cold catch-up path for fixtures, administrative
        // mutations, and dynamic topology. Stage it so identity overflow cannot
        // partially alter even derived executor state.
        let mut candidate = self.clone();
        let removals = candidate
            .ordered_keys
            .iter()
            .filter(|key| target.binary_search(key).is_err())
            .cloned()
            .collect::<Vec<_>>();
        for key in removals {
            let removed = candidate.remove(&key);
            debug_assert!(removed.is_some());
        }
        for key in &target {
            if candidate.handle(key).is_none() {
                candidate.insert(key.clone())?;
            }
        }
        debug_assert!(candidate.ordered_keys == target);
        *self = candidate;
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn matches_ordered<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a K>,
    ) -> bool
    where
        K: 'a,
    {
        self.ordered_keys.iter().eq(keys)
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn audit_matches_ordered<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a K>,
    ) -> (bool, usize)
    where
        K: 'a,
    {
        let mut expected = keys.into_iter();
        let mut visited = 0_usize;
        for actual in &self.ordered_keys {
            visited = visited
                .checked_add(1)
                .expect("dense identity audit footprint overflowed");
            let Some(expected) = expected.next() else {
                return (false, visited);
            };
            if actual != expected {
                return (false, visited);
            }
        }
        if expected.next().is_some() {
            visited = visited
                .checked_add(1)
                .expect("dense identity audit footprint overflowed");
            (false, visited)
        } else {
            (true, visited)
        }
    }

    pub(super) fn slot_is_occupied(&self, position: usize) -> Option<bool> {
        self.slots.get(position).map(|slot| slot.key.is_some())
    }

    pub(super) fn handle_at(&self, ordered_position: usize) -> SlotId {
        let index = self.ordered_slots[ordered_position];
        SlotId::new(index, self.generations[index as usize])
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::executor) fn mutation_authority(
        &self,
    ) -> &super::super::MutationAuthority {
        &self.mutation_authority
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn force_generation_for_test(
        &mut self,
        index: u32,
        generation: u32,
    ) {
        assert!(self.slots[index as usize].key.is_none());
        self.mutation_authority.mark_mutated();
        self.generations[index as usize] = generation;
    }
}
