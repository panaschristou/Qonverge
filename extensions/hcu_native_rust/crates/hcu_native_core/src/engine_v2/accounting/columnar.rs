use std::collections::BTreeMap;

use smallvec::{Array, SmallVec};

use crate::engine_v2::foundation::EngineV2Error;

use super::columns::{
    AccountingColumnAuthority, AccountingColumnReference, AccountingColumnRegistry,
    AccountingKeyFamily,
};
use super::{AccountingDelta, AccountingLedger, TraceCoverage, TraceSpan};

const INLINE_ACCOUNTING_UPDATES: usize = 2;
const INLINE_TRACE_SPANS: usize = 2;

#[derive(Clone, Copy, Debug)]
pub(super) struct ValidatedAccountingDelta<'a> {
    canonical: &'a AccountingDelta,
}

impl<'a> ValidatedAccountingDelta<'a> {
    pub(super) fn try_new(canonical: &'a AccountingDelta) -> Result<Self, EngineV2Error> {
        canonical.validate()?;
        Ok(Self { canonical })
    }

    fn canonical(self) -> &'a AccountingDelta {
        self.canonical
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ColumnUpdate<T> {
    column: AccountingColumnReference,
    value: T,
}

type SignedUpdates = SmallVec<[ColumnUpdate<i128>; INLINE_ACCOUNTING_UPDATES]>;
type UnsignedUpdates = SmallVec<[ColumnUpdate<u128>; INLINE_ACCOUNTING_UPDATES]>;
type CountUpdates = SmallVec<[ColumnUpdate<u64>; INLINE_ACCOUNTING_UPDATES]>;
type TraceOrdinals = SmallVec<[u32; INLINE_TRACE_SPANS]>;

#[derive(Debug)]
pub(super) struct ColumnarAccountingDelta<'a> {
    source: Option<&'a AccountingDelta>,
    authority: Option<AccountingColumnAuthority>,
    elapsed: i128,
    stage_service: SignedUpdates,
    stage_wait: SignedUpdates,
    resource_busy: UnsignedUpdates,
    queue_area: SignedUpdates,
    active_resource_wall: SignedUpdates,
    base_busy_wall: SignedUpdates,
    stage_count: CountUpdates,
    batch_count: CountUpdates,
    trace_coverage: TraceCoverage,
    trace_spans: TraceOrdinals,
}

impl Default for ColumnarAccountingDelta<'_> {
    fn default() -> Self {
        Self {
            source: None,
            authority: None,
            elapsed: 0,
            stage_service: SmallVec::new(),
            stage_wait: SmallVec::new(),
            resource_busy: SmallVec::new(),
            queue_area: SmallVec::new(),
            active_resource_wall: SmallVec::new(),
            base_busy_wall: SmallVec::new(),
            stage_count: SmallVec::new(),
            batch_count: SmallVec::new(),
            trace_coverage: TraceCoverage::default(),
            trace_spans: SmallVec::new(),
        }
    }
}

impl ColumnarAccountingDelta<'_> {
    fn reset(&mut self) {
        self.source = None;
        self.authority = None;
        self.elapsed = 0;
        reset_block(&mut self.stage_service);
        reset_block(&mut self.stage_wait);
        reset_block(&mut self.resource_busy);
        reset_block(&mut self.queue_area);
        reset_block(&mut self.active_resource_wall);
        reset_block(&mut self.base_busy_wall);
        reset_block(&mut self.stage_count);
        reset_block(&mut self.batch_count);
        reset_block(&mut self.trace_spans);
        self.trace_coverage = TraceCoverage::default();
    }

    pub(super) fn spill_count(&self) -> usize {
        self.stage_service
            .iter()
            .map(|update| usize::from(update.column.is_spill()))
            .chain(
                self.stage_wait
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .chain(
                self.resource_busy
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .chain(
                self.queue_area
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .chain(
                self.active_resource_wall
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .chain(
                self.base_busy_wall
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .chain(
                self.stage_count
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .chain(
                self.batch_count
                    .iter()
                    .map(|update| usize::from(update.column.is_spill())),
            )
            .sum()
    }

    pub(super) fn operation_count(&self) -> usize {
        usize::from(self.elapsed != 0)
            + self.stage_service.len()
            + self.stage_wait.len()
            + self.resource_busy.len()
            + self.queue_area.len()
            + self.active_resource_wall.len()
            + self.base_busy_wall.len()
            + self.stage_count.len()
            + self.batch_count.len()
            + self.trace_spans.len()
    }
}

#[derive(Debug, Default)]
pub(super) struct ColumnarAccountingLedger {
    authority: Option<AccountingColumnAuthority>,
    elapsed: i128,
    stage_service: Vec<i128>,
    stage_service_spill: BTreeMap<String, i128>,
    stage_wait: Vec<i128>,
    stage_wait_spill: BTreeMap<String, i128>,
    resource_busy: Vec<u128>,
    resource_busy_spill: BTreeMap<crate::engine_v2::foundation::ResourceId, u128>,
    queue_area: Vec<i128>,
    queue_area_spill: BTreeMap<crate::engine_v2::foundation::ResourceId, i128>,
    base_busy_wall: Vec<i128>,
    base_busy_wall_spill: BTreeMap<String, i128>,
    stage_count: Vec<u64>,
    stage_count_spill: BTreeMap<String, u64>,
    batch_count: Vec<u64>,
    batch_count_spill: BTreeMap<String, u64>,
}

impl ColumnarAccountingLedger {
    pub(super) fn preflight_apply(
        &self,
        registry: &AccountingColumnRegistry,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
    ) -> Result<(), EngineV2Error> {
        self.preflight(registry, compiled, validated, true)
    }

    pub(super) fn preflight_revert(
        &self,
        registry: &AccountingColumnRegistry,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
    ) -> Result<(), EngineV2Error> {
        self.preflight(registry, compiled, validated, false)
    }

    fn preflight(
        &self,
        registry: &AccountingColumnRegistry,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        registry.validate_compiled(compiled, validated)?;
        if self
            .authority
            .as_ref()
            .is_some_and(|authority| !registry.authority_matches(authority))
        {
            return Err(columnar_invariant(
                "columnar accounting ledger authority is stale",
            ));
        }
        let delta = validated.canonical();
        self.elapsed.checked_update(delta.elapsed.raw(), applying)?;
        preflight_updates(
            &self.stage_service,
            &self.stage_service_spill,
            &compiled.stage_service,
            &delta.stage_service,
            AccountingKeyFamily::Stage,
            applying,
        )?;
        preflight_updates(
            &self.stage_wait,
            &self.stage_wait_spill,
            &compiled.stage_wait,
            &delta.stage_wait,
            AccountingKeyFamily::Stage,
            applying,
        )?;
        preflight_updates(
            &self.resource_busy,
            &self.resource_busy_spill,
            &compiled.resource_busy,
            &delta.resource_busy,
            AccountingKeyFamily::Resource,
            applying,
        )?;
        preflight_updates(
            &self.queue_area,
            &self.queue_area_spill,
            &compiled.queue_area,
            &delta.queue_area,
            AccountingKeyFamily::Resource,
            applying,
        )?;
        preflight_updates(
            &self.base_busy_wall,
            &self.base_busy_wall_spill,
            &compiled.base_busy_wall,
            &delta.base_busy_wall,
            AccountingKeyFamily::Base,
            applying,
        )?;
        preflight_updates(
            &self.stage_count,
            &self.stage_count_spill,
            &compiled.stage_count,
            &delta.stage_count,
            AccountingKeyFamily::Stage,
            applying,
        )?;
        preflight_updates(
            &self.batch_count,
            &self.batch_count_spill,
            &compiled.batch_count,
            &delta.batch_count,
            AccountingKeyFamily::Batch,
            applying,
        )
    }

    pub(super) fn commit_apply(
        &mut self,
        registry: &AccountingColumnRegistry,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
    ) {
        self.commit(registry, compiled, validated, true);
    }

    pub(super) fn commit_revert(
        &mut self,
        registry: &AccountingColumnRegistry,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
    ) {
        self.commit(registry, compiled, validated, false);
    }

    fn commit(
        &mut self,
        registry: &AccountingColumnRegistry,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
        applying: bool,
    ) {
        debug_assert!(registry.validate_compiled(compiled, validated).is_ok());
        debug_assert!(self
            .authority
            .as_ref()
            .is_none_or(|authority| registry.authority_matches(authority)));
        if self.authority.is_none() {
            self.authority = compiled.authority.clone();
        }
        let delta = validated.canonical();
        self.elapsed = self
            .elapsed
            .checked_update(delta.elapsed.raw(), applying)
            .expect("columnar accounting elapsed update was preflighted");
        commit_updates(
            &mut self.stage_service,
            &mut self.stage_service_spill,
            &compiled.stage_service,
            &delta.stage_service,
            AccountingKeyFamily::Stage,
            applying,
        );
        commit_updates(
            &mut self.stage_wait,
            &mut self.stage_wait_spill,
            &compiled.stage_wait,
            &delta.stage_wait,
            AccountingKeyFamily::Stage,
            applying,
        );
        commit_updates(
            &mut self.resource_busy,
            &mut self.resource_busy_spill,
            &compiled.resource_busy,
            &delta.resource_busy,
            AccountingKeyFamily::Resource,
            applying,
        );
        commit_updates(
            &mut self.queue_area,
            &mut self.queue_area_spill,
            &compiled.queue_area,
            &delta.queue_area,
            AccountingKeyFamily::Resource,
            applying,
        );
        commit_updates(
            &mut self.base_busy_wall,
            &mut self.base_busy_wall_spill,
            &compiled.base_busy_wall,
            &delta.base_busy_wall,
            AccountingKeyFamily::Base,
            applying,
        );
        commit_updates(
            &mut self.stage_count,
            &mut self.stage_count_spill,
            &compiled.stage_count,
            &delta.stage_count,
            AccountingKeyFamily::Stage,
            applying,
        );
        commit_updates(
            &mut self.batch_count,
            &mut self.batch_count_spill,
            &compiled.batch_count,
            &delta.batch_count,
            AccountingKeyFamily::Batch,
            applying,
        );
    }

    pub(super) fn exactly_matches(
        &self,
        registry: &AccountingColumnRegistry,
        canonical: &AccountingLedger,
    ) -> bool {
        self.authority
            .as_ref()
            .is_none_or(|authority| registry.authority_matches(authority))
            && self.elapsed == canonical.elapsed_ticks()
            && exact_map(
                &self.stage_service,
                &self.stage_service_spill,
                registry.stage_keys(),
                canonical.stage_service(),
            )
            && exact_map(
                &self.stage_wait,
                &self.stage_wait_spill,
                registry.stage_keys(),
                canonical.stage_wait(),
            )
            && exact_map(
                &self.resource_busy,
                &self.resource_busy_spill,
                registry.resource_keys(),
                canonical.resource_busy(),
            )
            && exact_map(
                &self.queue_area,
                &self.queue_area_spill,
                registry.resource_keys(),
                canonical.queue_area(),
            )
            && exact_map(
                &self.base_busy_wall,
                &self.base_busy_wall_spill,
                registry.base_keys(),
                canonical.base_busy_wall(),
            )
            && exact_map(
                &self.stage_count,
                &self.stage_count_spill,
                registry.stage_keys(),
                canonical.stage_count(),
            )
            && exact_map(
                &self.batch_count,
                &self.batch_count_spill,
                registry.batch_keys(),
                canonical.batch_count(),
            )
    }
}

trait ColumnValue: Copy + Default + Eq {
    fn checked_update(self, amount: Self, applying: bool) -> Result<Self, EngineV2Error>;
}

impl ColumnValue for i128 {
    fn checked_update(self, amount: Self, applying: bool) -> Result<Self, EngineV2Error> {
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
                .ok_or_else(|| columnar_invariant("columnar accounting count underflow"))
        }
    }
}

fn preflight_updates<K, V, A>(
    dense: &[V],
    spill: &BTreeMap<K, V>,
    updates: &SmallVec<A>,
    canonical: &BTreeMap<K, V>,
    family: AccountingKeyFamily,
    applying: bool,
) -> Result<(), EngineV2Error>
where
    K: Ord,
    V: ColumnValue,
    A: Array<Item = ColumnUpdate<V>>,
{
    for (update, (key, amount)) in updates.iter().zip(canonical) {
        let current = update.column.interned_slot(family).map_or_else(
            || spill.get(key).copied().unwrap_or_default(),
            |slot| dense.get(slot).copied().unwrap_or_default(),
        );
        current.checked_update(*amount, applying)?;
    }
    Ok(())
}

fn commit_updates<K, V, A>(
    dense: &mut Vec<V>,
    spill: &mut BTreeMap<K, V>,
    updates: &SmallVec<A>,
    canonical: &BTreeMap<K, V>,
    family: AccountingKeyFamily,
    applying: bool,
) where
    K: Clone + Ord,
    V: ColumnValue,
    A: Array<Item = ColumnUpdate<V>>,
{
    for (update, (key, amount)) in updates.iter().zip(canonical) {
        if *amount == V::default() {
            continue;
        }
        if let Some(slot) = update.column.interned_slot(family) {
            if dense.len() <= slot {
                dense.resize(slot + 1, V::default());
            }
            dense[slot] = dense[slot]
                .checked_update(*amount, applying)
                .expect("columnar accounting dense update was preflighted");
        } else if applying {
            let current = spill.get(key).copied().unwrap_or_default();
            let updated = current
                .checked_update(*amount, true)
                .expect("columnar accounting spill update was preflighted");
            spill.insert(key.clone(), updated);
        } else {
            let current = spill
                .get(key)
                .copied()
                .expect("columnar accounting spill revert was preflighted");
            let updated = current
                .checked_update(*amount, false)
                .expect("columnar accounting spill revert was preflighted");
            if updated == V::default() {
                spill.remove(key);
            } else {
                spill.insert(key.clone(), updated);
            }
        }
    }
}

fn exact_map<K, V>(
    dense: &[V],
    spill: &BTreeMap<K, V>,
    keys: &[K],
    canonical: &BTreeMap<K, V>,
) -> bool
where
    K: Ord,
    V: ColumnValue,
{
    if dense.len() > keys.len() {
        return false;
    }
    let dense_population = dense.iter().filter(|value| **value != V::default()).count();
    if dense_population + spill.len() != canonical.len() {
        return false;
    }
    dense.iter().enumerate().all(|(slot, value)| {
        *value == V::default() || canonical.get(&keys[slot]).is_some_and(|item| item == value)
    }) && spill
        .iter()
        .all(|(key, value)| canonical.get(key).is_some_and(|item| item == value))
}

fn reset_block<A: Array>(block: &mut SmallVec<A>) {
    if block.spilled() {
        *block = SmallVec::new();
    } else {
        block.clear();
    }
}

impl AccountingColumnRegistry {
    pub(super) fn compile_into<'a>(
        &mut self,
        delta: &'a AccountingDelta,
        semantic_revision: u64,
        compiled: &mut ColumnarAccountingDelta<'a>,
    ) -> Result<(), EngineV2Error> {
        let validated = ValidatedAccountingDelta::try_new(delta)?;
        self.compile_validated_into(&validated, semantic_revision, compiled)
    }

    pub(super) fn compile_validated_into<'a>(
        &mut self,
        validated: &ValidatedAccountingDelta<'a>,
        semantic_revision: u64,
        compiled: &mut ColumnarAccountingDelta<'a>,
    ) -> Result<(), EngineV2Error> {
        let delta = validated.canonical();
        self.prepare_revision(semantic_revision);
        compiled.reset();
        compiled.source = Some(delta);
        compiled.authority = Some(self.authority());
        compiled.elapsed = delta.elapsed.raw();
        compiled.trace_coverage = delta.trace_coverage;

        compile_map(
            &delta.stage_service,
            &mut compiled.stage_service,
            |registry, key, ordinal| registry.stage(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.stage_wait,
            &mut compiled.stage_wait,
            |registry, key, ordinal| registry.stage(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.resource_busy,
            &mut compiled.resource_busy,
            |registry, key, ordinal| registry.resource(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.queue_area,
            &mut compiled.queue_area,
            |registry, key, ordinal| registry.resource(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.active_resource_wall,
            &mut compiled.active_resource_wall,
            |registry, key, ordinal| registry.active_resources(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.base_busy_wall,
            &mut compiled.base_busy_wall,
            |registry, key, ordinal| registry.base(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.stage_count,
            &mut compiled.stage_count,
            |registry, key, ordinal| registry.stage(key, ordinal),
            self,
        )?;
        compile_map(
            &delta.batch_count,
            &mut compiled.batch_count,
            |registry, key, ordinal| registry.batch(key, ordinal),
            self,
        )?;
        for ordinal in 0..delta.trace_spans.len() {
            compiled
                .trace_spans
                .push(u32::try_from(ordinal).map_err(|_| {
                    EngineV2Error::IdentityOverflow("columnar accounting trace ordinal")
                })?);
        }
        Ok(())
    }

    pub(super) fn validate(
        &self,
        compiled: &ColumnarAccountingDelta<'_>,
        delta: &AccountingDelta,
    ) -> Result<(), EngineV2Error> {
        let validated = ValidatedAccountingDelta::try_new(delta)?;
        self.validate_compiled(compiled, &validated)
    }

    pub(super) fn validate_compiled(
        &self,
        compiled: &ColumnarAccountingDelta<'_>,
        validated: &ValidatedAccountingDelta<'_>,
    ) -> Result<(), EngineV2Error> {
        let delta = validated.canonical();
        if !compiled
            .source
            .is_some_and(|source| std::ptr::eq(source, delta))
        {
            return Err(columnar_invariant(
                "columnar accounting source disagrees with validated canonical delta",
            ));
        }
        let authority = compiled
            .authority
            .as_ref()
            .ok_or_else(|| columnar_invariant("columnar accounting has no authority"))?;
        if !self.authority_matches(authority) {
            return Err(columnar_invariant("columnar accounting authority is stale"));
        }
        if compiled.elapsed != delta.elapsed.raw()
            || compiled.trace_coverage != delta.trace_coverage
        {
            return Err(columnar_invariant(
                "columnar accounting scalar fields disagree with canonical delta",
            ));
        }
        validate_map(
            &compiled.stage_service,
            &delta.stage_service,
            |registry, reference, key, ordinal| registry.stage_matches(reference, key, ordinal),
            self,
        )?;
        validate_map(
            &compiled.stage_wait,
            &delta.stage_wait,
            |registry, reference, key, ordinal| registry.stage_matches(reference, key, ordinal),
            self,
        )?;
        validate_map(
            &compiled.resource_busy,
            &delta.resource_busy,
            |registry, reference, key, ordinal| registry.resource_matches(reference, key, ordinal),
            self,
        )?;
        validate_map(
            &compiled.queue_area,
            &delta.queue_area,
            |registry, reference, key, ordinal| registry.resource_matches(reference, key, ordinal),
            self,
        )?;
        validate_map(
            &compiled.active_resource_wall,
            &delta.active_resource_wall,
            |registry, reference, key, ordinal| {
                registry.active_resources_match(reference, key, ordinal)
            },
            self,
        )?;
        validate_map(
            &compiled.base_busy_wall,
            &delta.base_busy_wall,
            |registry, reference, key, ordinal| registry.base_matches(reference, key, ordinal),
            self,
        )?;
        validate_map(
            &compiled.stage_count,
            &delta.stage_count,
            |registry, reference, key, ordinal| registry.stage_matches(reference, key, ordinal),
            self,
        )?;
        validate_map(
            &compiled.batch_count,
            &delta.batch_count,
            |registry, reference, key, ordinal| registry.batch_matches(reference, key, ordinal),
            self,
        )?;
        if compiled.trace_spans.len() != delta.trace_spans.len()
            || compiled
                .trace_spans
                .iter()
                .enumerate()
                .any(|(ordinal, actual)| usize::try_from(*actual).ok() != Some(ordinal))
        {
            return Err(columnar_invariant(
                "columnar trace ordinals disagree with canonical spans",
            ));
        }
        Ok(())
    }

    pub(super) fn expand(
        &self,
        compiled: &ColumnarAccountingDelta<'_>,
        delta: &AccountingDelta,
    ) -> Result<AccountingDelta, EngineV2Error> {
        self.validate(compiled, delta)?;
        let expanded = AccountingDelta {
            elapsed: crate::engine_v2::foundation::DurationTick::new(compiled.elapsed)?,
            stage_service: expand_map(&compiled.stage_service, &delta.stage_service),
            stage_wait: expand_map(&compiled.stage_wait, &delta.stage_wait),
            resource_busy: expand_map(&compiled.resource_busy, &delta.resource_busy),
            queue_area: expand_map(&compiled.queue_area, &delta.queue_area),
            active_resource_wall: expand_map(
                &compiled.active_resource_wall,
                &delta.active_resource_wall,
            ),
            base_busy_wall: expand_map(&compiled.base_busy_wall, &delta.base_busy_wall),
            stage_count: expand_map(&compiled.stage_count, &delta.stage_count),
            batch_count: expand_map(&compiled.batch_count, &delta.batch_count),
            trace_coverage: compiled.trace_coverage,
            trace_spans: compiled
                .trace_spans
                .iter()
                .map(|ordinal| {
                    delta
                        .trace_spans
                        .get(*ordinal as usize)
                        .cloned()
                        .ok_or_else(|| {
                            columnar_invariant("columnar trace ordinal is outside canonical spans")
                        })
                })
                .collect::<Result<Vec<TraceSpan>, EngineV2Error>>()?,
        };
        expanded.validate()?;
        Ok(expanded)
    }
}

fn compile_map<K, V, A, F>(
    source: &BTreeMap<K, V>,
    target: &mut SmallVec<A>,
    mut reference: F,
    registry: &mut AccountingColumnRegistry,
) -> Result<(), EngineV2Error>
where
    V: Copy,
    A: Array<Item = ColumnUpdate<V>>,
    F: FnMut(&mut AccountingColumnRegistry, &K, usize) -> AccountingColumnReference,
{
    for (ordinal, (key, value)) in source.iter().enumerate() {
        if ordinal > u32::MAX as usize {
            return Err(EngineV2Error::IdentityOverflow(
                "columnar accounting map ordinal",
            ));
        }
        target.push(ColumnUpdate {
            column: reference(registry, key, ordinal),
            value: *value,
        });
    }
    Ok(())
}

fn validate_map<K, V, A, F>(
    compiled: &SmallVec<A>,
    canonical: &BTreeMap<K, V>,
    mut matches: F,
    registry: &AccountingColumnRegistry,
) -> Result<(), EngineV2Error>
where
    V: Copy + Eq,
    A: Array<Item = ColumnUpdate<V>>,
    F: FnMut(&AccountingColumnRegistry, AccountingColumnReference, &K, usize) -> bool,
{
    if compiled.len() != canonical.len() {
        return Err(columnar_invariant(
            "columnar accounting map length disagrees with canonical delta",
        ));
    }
    for (ordinal, (update, (key, value))) in compiled.iter().zip(canonical).enumerate() {
        if update.value != *value || !matches(registry, update.column, key, ordinal) {
            return Err(columnar_invariant(
                "columnar accounting update disagrees with canonical delta",
            ));
        }
    }
    Ok(())
}

fn expand_map<K, V, A>(compiled: &SmallVec<A>, canonical: &BTreeMap<K, V>) -> BTreeMap<K, V>
where
    K: Clone + Ord,
    V: Copy,
    A: Array<Item = ColumnUpdate<V>>,
{
    compiled
        .iter()
        .zip(canonical.keys())
        .map(|(update, key)| (key.clone(), update.value))
        .collect()
}

fn columnar_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::ModelValidation(message.into())
}
