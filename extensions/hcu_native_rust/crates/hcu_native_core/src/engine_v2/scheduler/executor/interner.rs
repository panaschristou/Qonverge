use std::collections::BTreeMap;

use super::{ShapeHandle, StructuralShape};
use crate::engine_v2::foundation::EngineV2Error;

pub(super) const EFFECT_SCHEMA_REVISION: u64 = 1;
const DEFAULT_SHADOW_INTERNER_BUDGET_BYTES: usize = 64 * 1024;

thread_local! {
    static SHADOW_EFFECT_INTERNER: std::cell::RefCell<StructuralInterner> =
        std::cell::RefCell::new(StructuralInterner::new(DEFAULT_SHADOW_INTERNER_BUDGET_BYTES));
}

pub(super) fn with_shadow_effect_interner<R>(
    operation: impl FnOnce(&mut StructuralInterner) -> R,
) -> R {
    SHADOW_EFFECT_INTERNER.with(|interner| operation(&mut interner.borrow_mut()))
}

#[cfg(test)]
pub(crate) fn reset_shadow_effect_interner() {
    SHADOW_EFFECT_INTERNER.with(|interner| {
        *interner.borrow_mut() = StructuralInterner::new(DEFAULT_SHADOW_INTERNER_BUDGET_BYTES);
    });
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct InternerStats {
    pub(crate) lookups: u64,
    pub(crate) hits: u64,
    pub(crate) misses: u64,
    pub(crate) exact_comparisons: u64,
    pub(crate) evictions: u64,
    pub(crate) invalidations: u64,
    pub(crate) peak_retained_bytes: usize,
}

#[derive(Clone, Debug)]
struct ShapeEntry {
    generation: u32,
    occupied_once: bool,
    revision: u64,
    fingerprint: u64,
    last_used: u64,
    shape: Option<StructuralShape>,
}

/// Collision-safe, revision-guarded, deterministic bounded shape storage.
pub(crate) struct StructuralInterner {
    entries: Vec<ShapeEntry>,
    free: Vec<u32>,
    buckets: BTreeMap<u64, Vec<u32>>,
    budget_bytes: usize,
    retained_bytes: usize,
    current_revision: Option<u64>,
    access_clock: u64,
    stats: InternerStats,
}

impl StructuralInterner {
    const ACCOUNTED_INDEX_BYTES: usize =
        std::mem::size_of::<u64>() + std::mem::size_of::<u32>() + 3 * std::mem::size_of::<usize>();

    pub(crate) fn new(budget_bytes: usize) -> Self {
        Self {
            entries: Vec::new(),
            free: Vec::new(),
            buckets: BTreeMap::new(),
            budget_bytes,
            retained_bytes: 0,
            current_revision: None,
            access_clock: 0,
            stats: InternerStats::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_entry_budget(entries: usize) -> Self {
        Self::new(entries.saturating_mul(Self::accounted_slot_bytes()))
    }

    pub(crate) fn intern(
        &mut self,
        revision: u64,
        shape: StructuralShape,
    ) -> Result<ShapeHandle, EngineV2Error> {
        let fingerprint = shape.fingerprint();
        self.intern_with_fingerprint(revision, shape, fingerprint)
    }

    #[cfg(test)]
    pub(crate) fn intern_with_fingerprint_for_test(
        &mut self,
        revision: u64,
        shape: StructuralShape,
        fingerprint: u64,
    ) -> Result<ShapeHandle, EngineV2Error> {
        self.intern_with_fingerprint(revision, shape, fingerprint)
    }

    fn intern_with_fingerprint(
        &mut self,
        revision: u64,
        shape: StructuralShape,
        fingerprint: u64,
    ) -> Result<ShapeHandle, EngineV2Error> {
        self.ensure_revision(revision)?;
        let now = self.next_access_clock()?;
        self.stats.lookups =
            self.stats
                .lookups
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural interner lookup",
                ))?;

        let mut hit = None;
        if let Some(candidates) = self.buckets.get(&fingerprint) {
            for slot in candidates.iter().copied() {
                self.stats.exact_comparisons = self.stats.exact_comparisons.checked_add(1).ok_or(
                    EngineV2Error::IdentityOverflow("structural interner exact comparison"),
                )?;
                let entry = &self.entries[slot as usize];
                if entry.revision == revision && entry.shape.as_ref() == Some(&shape) {
                    hit = Some(slot);
                    break;
                }
            }
        }
        if let Some(slot) = hit {
            let entry = &mut self.entries[slot as usize];
            entry.last_used = now;
            self.stats.hits = self
                .stats
                .hits
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("structural interner hit"))?;
            return Ok(ShapeHandle {
                slot,
                generation: entry.generation,
                revision,
            });
        }

        self.stats.misses = self
            .stats
            .misses
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("structural interner miss"))?;
        let slot = self.available_slot()?;
        let entry = &mut self.entries[slot as usize];
        if entry.shape.is_some() {
            return Err(EngineV2Error::ModelValidation(
                "structural interner selected a live slot".to_string(),
            ));
        }
        if entry.occupied_once {
            entry.generation =
                entry
                    .generation
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "structural interner generation",
                    ))?;
        } else {
            entry.occupied_once = true;
        }
        entry.revision = revision;
        entry.fingerprint = fingerprint;
        entry.last_used = now;
        entry.shape = Some(shape);
        self.buckets.entry(fingerprint).or_default().push(slot);
        Ok(ShapeHandle {
            slot,
            generation: entry.generation,
            revision,
        })
    }

    pub(crate) fn resolve(&self, handle: ShapeHandle) -> Option<&StructuralShape> {
        if self.current_revision != Some(handle.revision) {
            return None;
        }
        let entry = self.entries.get(handle.slot as usize)?;
        (entry.generation == handle.generation && entry.revision == handle.revision)
            .then_some(entry.shape.as_ref())
            .flatten()
    }

    pub(crate) const fn stats(&self) -> InternerStats {
        self.stats
    }

    pub(crate) const fn budget_bytes(&self) -> usize {
        self.budget_bytes
    }

    pub(crate) const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub(crate) fn live_entries(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| entry.shape.is_some())
            .count()
    }

    pub(crate) fn allocated_slots(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(crate) fn resident_shapes_for_test(&self) -> Vec<(ShapeHandle, StructuralShape)> {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(slot, entry)| {
                entry.shape.clone().map(|shape| {
                    (
                        ShapeHandle {
                            slot: u32::try_from(slot).expect("test interner slot fits u32"),
                            generation: entry.generation,
                            revision: entry.revision,
                        },
                        shape,
                    )
                })
            })
            .collect()
    }

    fn accounted_slot_bytes() -> usize {
        std::mem::size_of::<ShapeEntry>().saturating_add(Self::ACCOUNTED_INDEX_BYTES)
    }

    fn ensure_revision(&mut self, revision: u64) -> Result<(), EngineV2Error> {
        if self.current_revision == Some(revision) {
            return Ok(());
        }
        if self.current_revision.is_some() {
            let invalidated = self.live_entries();
            self.stats.invalidations = self
                .stats
                .invalidations
                .checked_add(u64::try_from(invalidated).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural interner invalidation")
                })?)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural interner invalidation",
                ))?;
            self.buckets.clear();
            self.free.clear();
            for (slot, entry) in self.entries.iter_mut().enumerate() {
                if entry.shape.take().is_some() {
                    self.free.push(u32::try_from(slot).map_err(|_| {
                        EngineV2Error::IdentityOverflow("structural interner slot")
                    })?);
                }
            }
            self.sort_free();
        }
        self.current_revision = Some(revision);
        Ok(())
    }

    fn next_access_clock(&mut self) -> Result<u64, EngineV2Error> {
        self.access_clock =
            self.access_clock
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural interner access clock",
                ))?;
        Ok(self.access_clock)
    }

    fn available_slot(&mut self) -> Result<u32, EngineV2Error> {
        if let Some(slot) = self.free.pop() {
            return Ok(slot);
        }
        let next_retained = self
            .retained_bytes
            .checked_add(Self::accounted_slot_bytes())
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural interner retained bytes",
            ))?;
        if next_retained <= self.budget_bytes {
            let slot = u32::try_from(self.entries.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("structural interner slot"))?;
            self.entries.push(ShapeEntry {
                generation: 0,
                occupied_once: false,
                revision: self.current_revision.unwrap_or(0),
                fingerprint: 0,
                last_used: 0,
                shape: None,
            });
            self.retained_bytes = next_retained;
            self.stats.peak_retained_bytes =
                self.stats.peak_retained_bytes.max(self.retained_bytes);
            return Ok(slot);
        }
        self.evict_lru()?;
        self.free.pop().ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "structural interner budget cannot retain one shape".to_string(),
            )
        })
    }

    fn evict_lru(&mut self) -> Result<(), EngineV2Error> {
        let slot = self
            .entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.shape.is_some())
            .min_by_key(|(slot, entry)| (entry.last_used, *slot))
            .map(|(slot, _)| slot)
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "structural interner budget cannot retain one shape".to_string(),
                )
            })?;
        let slot_u32 = u32::try_from(slot)
            .map_err(|_| EngineV2Error::IdentityOverflow("structural interner slot"))?;
        let fingerprint = self.entries[slot].fingerprint;
        if let Some(candidates) = self.buckets.get_mut(&fingerprint) {
            candidates.retain(|candidate| *candidate != slot_u32);
            if candidates.is_empty() {
                self.buckets.remove(&fingerprint);
            }
        }
        self.entries[slot].shape = None;
        self.free.push(slot_u32);
        self.sort_free();
        self.stats.evictions =
            self.stats
                .evictions
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural interner eviction",
                ))?;
        Ok(())
    }

    fn sort_free(&mut self) {
        self.free.sort_unstable_by(|left, right| right.cmp(left));
        self.free.dedup();
    }
}
