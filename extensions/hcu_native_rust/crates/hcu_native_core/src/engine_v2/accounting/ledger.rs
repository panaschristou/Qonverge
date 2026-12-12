use std::{
    borrow::Borrow,
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

use crate::engine_v2::foundation::{DurationTick, EngineV2Error, ResourceId};

use super::{AccountingDelta, CompletedRecordAccounting};

const ACCOUNTING_COLUMN_FAMILY_BUDGET: usize = 64;

#[derive(Clone, Debug)]
struct ColumnKeyRegistry<K> {
    data: Arc<ColumnKeyRegistryData<K>>,
}

#[derive(Clone, Debug)]
struct ColumnKeyRegistryData<K> {
    keys: Vec<K>,
    slots: BTreeMap<K, u32>,
}

impl<K> Default for ColumnKeyRegistry<K> {
    fn default() -> Self {
        Self {
            data: Arc::new(ColumnKeyRegistryData {
                keys: Vec::new(),
                slots: BTreeMap::new(),
            }),
        }
    }
}

impl<K: Ord> ColumnKeyRegistry<K> {
    fn slot<Q>(&self, key: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.data
            .slots
            .get(key)
            .and_then(|slot| usize::try_from(*slot).ok())
    }

    fn key(&self, slot: usize) -> Option<&K> {
        self.data.keys.get(slot)
    }
}

impl<K: Clone + Ord> ColumnKeyRegistry<K> {
    fn resolve_or_insert(&mut self, key: &K) -> Option<usize> {
        if let Some(slot) = self.slot(key) {
            return Some(slot);
        }
        if self.data.keys.len() >= ACCOUNTING_COLUMN_FAMILY_BUDGET {
            return None;
        }
        let slot = u32::try_from(self.data.keys.len()).ok()?;
        let data = Arc::make_mut(&mut self.data);
        data.keys.push(key.clone());
        data.slots.insert(key.clone(), slot);
        usize::try_from(slot).ok()
    }
}

#[derive(Debug)]
struct MetricColumns<K, V> {
    dense: Vec<V>,
    spill: BTreeMap<K, V>,
    canonical_view: OnceLock<BTreeMap<K, V>>,
}

impl<K, V> Default for MetricColumns<K, V> {
    fn default() -> Self {
        Self {
            dense: Vec::new(),
            spill: BTreeMap::new(),
            canonical_view: OnceLock::new(),
        }
    }
}

impl<K: Clone, V: Clone> Clone for MetricColumns<K, V> {
    fn clone(&self) -> Self {
        Self {
            dense: self.dense.clone(),
            spill: self.spill.clone(),
            canonical_view: OnceLock::new(),
        }
    }
}

impl<K: Clone + Ord, V: ColumnValue> MetricColumns<K, V> {
    fn get<Q>(&self, registry: &ColumnKeyRegistry<K>, key: &Q) -> V
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        registry.slot(key).map_or_else(
            || self.spill.get(key).copied().unwrap_or_default(),
            |slot| self.dense.get(slot).copied().unwrap_or_default(),
        )
    }

    fn preflight(
        &self,
        registry: &ColumnKeyRegistry<K>,
        delta: &BTreeMap<K, V>,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        for (key, amount) in delta {
            self.get(registry, key).checked_update(*amount, applying)?;
        }
        Ok(())
    }

    fn preflight_one(
        &self,
        registry: &ColumnKeyRegistry<K>,
        key: &K,
        amount: V,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        self.get(registry, key)
            .checked_update(amount, applying)
            .map(|_| ())
    }

    fn commit(
        &mut self,
        registry: &mut ColumnKeyRegistry<K>,
        delta: &BTreeMap<K, V>,
        applying: bool,
    ) {
        if !delta.values().any(|value| *value != V::default()) {
            return;
        }
        self.canonical_view.take();
        for (key, amount) in delta.iter().filter(|(_, value)| **value != V::default()) {
            if let Some(slot) = registry.resolve_or_insert(key) {
                if self.dense.len() <= slot {
                    self.dense.resize(slot + 1, V::default());
                }
                self.dense[slot] = self.dense[slot]
                    .checked_update(*amount, applying)
                    .expect("dense accounting column update was preflighted");
            } else if applying {
                let updated = self
                    .spill
                    .get(key)
                    .copied()
                    .unwrap_or_default()
                    .checked_update(*amount, true)
                    .expect("spilled accounting column update was preflighted");
                self.spill.insert(key.clone(), updated);
            } else {
                let updated = self
                    .spill
                    .get(key)
                    .copied()
                    .expect("spilled accounting column revert was preflighted")
                    .checked_update(*amount, false)
                    .expect("spilled accounting column revert was preflighted");
                if updated == V::default() {
                    self.spill.remove(key);
                } else {
                    self.spill.insert(key.clone(), updated);
                }
            }
        }
    }

    fn commit_one(
        &mut self,
        registry: &mut ColumnKeyRegistry<K>,
        key: &K,
        amount: V,
        applying: bool,
    ) {
        if amount == V::default() {
            return;
        }
        self.canonical_view.take();
        if let Some(slot) = registry.resolve_or_insert(key) {
            if self.dense.len() <= slot {
                self.dense.resize(slot + 1, V::default());
            }
            self.dense[slot] = self.dense[slot]
                .checked_update(amount, applying)
                .expect("direct accounting column update was preflighted");
        } else if applying {
            let updated = self
                .spill
                .get(key)
                .copied()
                .unwrap_or_default()
                .checked_update(amount, true)
                .expect("direct spilled accounting update was preflighted");
            self.spill.insert(key.clone(), updated);
        } else {
            let updated = self
                .spill
                .get(key)
                .copied()
                .expect("direct spilled accounting revert was preflighted")
                .checked_update(amount, false)
                .expect("direct spilled accounting revert was preflighted");
            if updated == V::default() {
                self.spill.remove(key);
            } else {
                self.spill.insert(key.clone(), updated);
            }
        }
    }

    fn materialized(&self, registry: &ColumnKeyRegistry<K>) -> &BTreeMap<K, V> {
        self.canonical_view.get_or_init(|| {
            let mut canonical = BTreeMap::new();
            for (slot, value) in self.dense.iter().enumerate() {
                if *value != V::default() {
                    canonical.insert(
                        registry
                            .key(slot)
                            .expect("dense accounting value must have a registered key")
                            .clone(),
                        *value,
                    );
                }
            }
            canonical.extend(self.spill.iter().map(|(key, value)| (key.clone(), *value)));
            canonical
        })
    }

    fn nonzero_len(&self) -> usize {
        self.dense
            .iter()
            .filter(|value| **value != V::default())
            .count()
            + self.spill.len()
    }

    fn semantically_equals(
        &self,
        registry: &ColumnKeyRegistry<K>,
        other: &Self,
        other_registry: &ColumnKeyRegistry<K>,
    ) -> bool {
        if self.nonzero_len() != other.nonzero_len() {
            return false;
        }
        self.dense.iter().enumerate().all(|(slot, value)| {
            *value == V::default()
                || registry
                    .key(slot)
                    .is_some_and(|key| other.get(other_registry, key) == *value)
        }) && self
            .spill
            .iter()
            .all(|(key, value)| other.get(other_registry, key) == *value)
    }
}

trait ColumnValue: Copy + Default + Eq {
    fn checked_update(self, amount: Self, applying: bool) -> Result<Self, EngineV2Error>;
}

impl ColumnValue for i128 {
    fn checked_update(self, amount: Self, applying: bool) -> Result<Self, EngineV2Error> {
        if amount < 0 {
            return Err(EngineV2Error::NegativeTick(amount));
        }
        if applying {
            self.checked_add(amount).ok_or(EngineV2Error::TickOverflow)
        } else {
            self.checked_sub(amount)
                .filter(|value| *value >= 0)
                .ok_or(EngineV2Error::NegativeTick(-1))
        }
    }
}

impl ColumnValue for u128 {
    fn checked_update(self, amount: Self, applying: bool) -> Result<Self, EngineV2Error> {
        if applying {
            self.checked_add(amount)
                .ok_or(EngineV2Error::CapacityOverflow)
        } else {
            self.checked_sub(amount)
                .ok_or(EngineV2Error::CapacityUnderflow)
        }
    }
}

impl ColumnValue for u64 {
    fn checked_update(self, amount: Self, applying: bool) -> Result<Self, EngineV2Error> {
        if applying {
            self.checked_add(amount)
                .ok_or(EngineV2Error::IdentityOverflow("accounting count"))
        } else {
            self.checked_sub(amount)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "accounting",
                    message: "accounting count underflow".to_string(),
                })
        }
    }
}

#[derive(Debug, Default)]
pub struct AccountingLedger {
    elapsed: i128,
    stage_keys: ColumnKeyRegistry<String>,
    resource_keys: ColumnKeyRegistry<ResourceId>,
    base_keys: ColumnKeyRegistry<String>,
    batch_keys: ColumnKeyRegistry<String>,
    stage_service: MetricColumns<String, i128>,
    stage_wait: MetricColumns<String, i128>,
    resource_busy: MetricColumns<ResourceId, u128>,
    queue_area: MetricColumns<ResourceId, i128>,
    base_busy_wall: MetricColumns<String, i128>,
    stage_count: MetricColumns<String, u64>,
    batch_count: MetricColumns<String, u64>,
}

impl Clone for AccountingLedger {
    fn clone(&self) -> Self {
        Self {
            elapsed: self.elapsed,
            stage_keys: self.stage_keys.clone(),
            resource_keys: self.resource_keys.clone(),
            base_keys: self.base_keys.clone(),
            batch_keys: self.batch_keys.clone(),
            stage_service: self.stage_service.clone(),
            stage_wait: self.stage_wait.clone(),
            resource_busy: self.resource_busy.clone(),
            queue_area: self.queue_area.clone(),
            base_busy_wall: self.base_busy_wall.clone(),
            stage_count: self.stage_count.clone(),
            batch_count: self.batch_count.clone(),
        }
    }
}

impl PartialEq for AccountingLedger {
    fn eq(&self, other: &Self) -> bool {
        self.elapsed == other.elapsed
            && self.stage_service.semantically_equals(
                &self.stage_keys,
                &other.stage_service,
                &other.stage_keys,
            )
            && self.stage_wait.semantically_equals(
                &self.stage_keys,
                &other.stage_wait,
                &other.stage_keys,
            )
            && self.resource_busy.semantically_equals(
                &self.resource_keys,
                &other.resource_busy,
                &other.resource_keys,
            )
            && self.queue_area.semantically_equals(
                &self.resource_keys,
                &other.queue_area,
                &other.resource_keys,
            )
            && self.base_busy_wall.semantically_equals(
                &self.base_keys,
                &other.base_busy_wall,
                &other.base_keys,
            )
            && self.stage_count.semantically_equals(
                &self.stage_keys,
                &other.stage_count,
                &other.stage_keys,
            )
            && self.batch_count.semantically_equals(
                &self.batch_keys,
                &other.batch_count,
                &other.batch_keys,
            )
    }
}

impl Eq for AccountingLedger {}

impl AccountingLedger {
    pub fn apply(&mut self, delta: &AccountingDelta) -> Result<(), EngineV2Error> {
        self.preflight_apply(delta)?;
        self.commit_apply(delta);
        Ok(())
    }

    pub fn revert(&mut self, delta: &AccountingDelta) -> Result<(), EngineV2Error> {
        self.preflight_revert(delta)?;
        self.commit_revert(delta);
        Ok(())
    }

    pub fn elapsed_ticks(&self) -> i128 {
        self.elapsed
    }

    pub fn stage_service_ticks(&self, stage: &str) -> i128 {
        self.stage_service.get(&self.stage_keys, stage)
    }

    pub fn stage_wait_ticks(&self, stage: &str) -> i128 {
        self.stage_wait.get(&self.stage_keys, stage)
    }

    pub fn resource_busy_capacity_ticks(&self, resource: ResourceId) -> u128 {
        self.resource_busy.get(&self.resource_keys, &resource)
    }

    pub fn queue_area_ticks(&self, resource: ResourceId) -> i128 {
        self.queue_area.get(&self.resource_keys, &resource)
    }

    pub fn stage_service(&self) -> &BTreeMap<String, i128> {
        self.stage_service.materialized(&self.stage_keys)
    }

    pub fn stage_wait(&self) -> &BTreeMap<String, i128> {
        self.stage_wait.materialized(&self.stage_keys)
    }

    pub fn resource_busy(&self) -> &BTreeMap<ResourceId, u128> {
        self.resource_busy.materialized(&self.resource_keys)
    }

    pub fn queue_area(&self) -> &BTreeMap<ResourceId, i128> {
        self.queue_area.materialized(&self.resource_keys)
    }

    pub fn base_busy_wall(&self) -> &BTreeMap<String, i128> {
        self.base_busy_wall.materialized(&self.base_keys)
    }

    pub fn stage_count(&self) -> &BTreeMap<String, u64> {
        self.stage_count.materialized(&self.stage_keys)
    }

    pub fn batch_count(&self) -> &BTreeMap<String, u64> {
        self.batch_count.materialized(&self.batch_keys)
    }

    pub(crate) fn preflight_apply(&self, delta: &AccountingDelta) -> Result<(), EngineV2Error> {
        delta.validate()?;
        self.preflight_apply_known_valid(delta)
    }

    pub(crate) fn preflight_apply_known_valid(
        &self,
        delta: &AccountingDelta,
    ) -> Result<(), EngineV2Error> {
        self.elapsed
            .checked_add(delta.elapsed.raw())
            .ok_or(EngineV2Error::TickOverflow)?;
        self.stage_service
            .preflight(&self.stage_keys, &delta.stage_service, true)?;
        self.stage_wait
            .preflight(&self.stage_keys, &delta.stage_wait, true)?;
        self.resource_busy
            .preflight(&self.resource_keys, &delta.resource_busy, true)?;
        self.queue_area
            .preflight(&self.resource_keys, &delta.queue_area, true)?;
        self.base_busy_wall
            .preflight(&self.base_keys, &delta.base_busy_wall, true)?;
        self.stage_count
            .preflight(&self.stage_keys, &delta.stage_count, true)?;
        self.batch_count
            .preflight(&self.batch_keys, &delta.batch_count, true)
    }

    /// Preflights the scalar B14 accounting opcode carried by a resource
    /// advance without constructing an otherwise empty `AccountingDelta`.
    pub(in crate::engine_v2) fn preflight_resource_advance(
        &self,
        elapsed: DurationTick,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let projected = if applying {
            self.elapsed.checked_add(elapsed.raw())
        } else {
            self.elapsed.checked_sub(elapsed.raw())
        }
        .ok_or(EngineV2Error::TickOverflow)?;
        if projected < 0 {
            return Err(EngineV2Error::NegativeTick(-1));
        }
        Ok(())
    }

    pub(in crate::engine_v2) fn preflight_completed_record(
        &self,
        completed: &CompletedRecordAccounting,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let record = completed.record();
        self.stage_service.preflight_one(
            &self.stage_keys,
            &record.stage,
            completed.service_ticks(),
            applying,
        )?;
        self.stage_wait.preflight_one(
            &self.stage_keys,
            &record.stage,
            completed.wait_ticks(),
            applying,
        )?;
        self.resource_busy.preflight_one(
            &self.resource_keys,
            &record.resource,
            completed.busy_capacity_ticks(),
            applying,
        )?;
        self.queue_area.preflight_one(
            &self.resource_keys,
            &record.resource,
            record.queue_area_ticks,
            applying,
        )?;
        self.stage_count
            .preflight_one(&self.stage_keys, &record.stage, 1, applying)?;
        if let Some(batch) = record.batch.as_ref() {
            self.batch_count
                .preflight_one(&self.batch_keys, batch, 1, applying)?;
        }
        Ok(())
    }

    pub(crate) fn preflight_revert(&self, delta: &AccountingDelta) -> Result<(), EngineV2Error> {
        delta.validate()?;
        self.preflight_revert_known_valid(delta)
    }

    pub(crate) fn preflight_revert_known_valid(
        &self,
        delta: &AccountingDelta,
    ) -> Result<(), EngineV2Error> {
        self.elapsed
            .checked_sub(delta.elapsed.raw())
            .filter(|value| *value >= 0)
            .ok_or(EngineV2Error::NegativeTick(-1))?;
        self.stage_service
            .preflight(&self.stage_keys, &delta.stage_service, false)?;
        self.stage_wait
            .preflight(&self.stage_keys, &delta.stage_wait, false)?;
        self.resource_busy
            .preflight(&self.resource_keys, &delta.resource_busy, false)?;
        self.queue_area
            .preflight(&self.resource_keys, &delta.queue_area, false)?;
        self.base_busy_wall
            .preflight(&self.base_keys, &delta.base_busy_wall, false)?;
        self.stage_count
            .preflight(&self.stage_keys, &delta.stage_count, false)?;
        self.batch_count
            .preflight(&self.batch_keys, &delta.batch_count, false)
    }

    pub(crate) fn commit_apply(&mut self, delta: &AccountingDelta) {
        self.elapsed = self
            .elapsed
            .checked_add(delta.elapsed.raw())
            .expect("accounting apply was preflighted");
        self.stage_service
            .commit(&mut self.stage_keys, &delta.stage_service, true);
        self.stage_wait
            .commit(&mut self.stage_keys, &delta.stage_wait, true);
        self.resource_busy
            .commit(&mut self.resource_keys, &delta.resource_busy, true);
        self.queue_area
            .commit(&mut self.resource_keys, &delta.queue_area, true);
        self.base_busy_wall
            .commit(&mut self.base_keys, &delta.base_busy_wall, true);
        self.stage_count
            .commit(&mut self.stage_keys, &delta.stage_count, true);
        self.batch_count
            .commit(&mut self.batch_keys, &delta.batch_count, true);
    }

    pub(in crate::engine_v2) fn commit_completed_record(
        &mut self,
        completed: &CompletedRecordAccounting,
        applying: bool,
    ) {
        let record = completed.record();
        self.stage_service.commit_one(
            &mut self.stage_keys,
            &record.stage,
            completed.service_ticks(),
            applying,
        );
        self.stage_wait.commit_one(
            &mut self.stage_keys,
            &record.stage,
            completed.wait_ticks(),
            applying,
        );
        self.resource_busy.commit_one(
            &mut self.resource_keys,
            &record.resource,
            completed.busy_capacity_ticks(),
            applying,
        );
        self.queue_area.commit_one(
            &mut self.resource_keys,
            &record.resource,
            record.queue_area_ticks,
            applying,
        );
        self.stage_count
            .commit_one(&mut self.stage_keys, &record.stage, 1, applying);
        if let Some(batch) = record.batch.as_ref() {
            self.batch_count
                .commit_one(&mut self.batch_keys, batch, 1, applying);
        }
    }

    /// Commits the preflighted scalar B14 accounting opcode for a resource
    /// advance.
    pub(in crate::engine_v2) fn commit_resource_advance(
        &mut self,
        elapsed: DurationTick,
        applying: bool,
    ) {
        self.elapsed = if applying {
            self.elapsed.checked_add(elapsed.raw())
        } else {
            self.elapsed.checked_sub(elapsed.raw())
        }
        .expect("resource-advance accounting was preflighted");
    }

    pub(crate) fn commit_revert(&mut self, delta: &AccountingDelta) {
        self.elapsed = self
            .elapsed
            .checked_sub(delta.elapsed.raw())
            .expect("accounting revert was preflighted");
        self.stage_service
            .commit(&mut self.stage_keys, &delta.stage_service, false);
        self.stage_wait
            .commit(&mut self.stage_keys, &delta.stage_wait, false);
        self.resource_busy
            .commit(&mut self.resource_keys, &delta.resource_busy, false);
        self.queue_area
            .commit(&mut self.resource_keys, &delta.queue_area, false);
        self.base_busy_wall
            .commit(&mut self.base_keys, &delta.base_busy_wall, false);
        self.stage_count
            .commit(&mut self.stage_keys, &delta.stage_count, false);
        self.batch_count
            .commit(&mut self.batch_keys, &delta.batch_count, false);
    }

    #[cfg(test)]
    pub(super) fn columnar_state_for_test(&self) -> ([usize; 4], [usize; 7]) {
        (
            [
                self.stage_keys.data.keys.len(),
                self.resource_keys.data.keys.len(),
                self.base_keys.data.keys.len(),
                self.batch_keys.data.keys.len(),
            ],
            [
                self.stage_service.spill.len(),
                self.stage_wait.spill.len(),
                self.resource_busy.spill.len(),
                self.queue_area.spill.len(),
                self.base_busy_wall.spill.len(),
                self.stage_count.spill.len(),
                self.batch_count.spill.len(),
            ],
        )
    }
}
