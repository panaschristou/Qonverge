use std::collections::BTreeMap;
use std::sync::Arc;

use crate::engine_v2::foundation::ResourceId;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AccountingKeyFamily {
    Stage,
    Resource,
    ActiveResources,
    Base,
    Batch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct AccountingColumnHandle {
    family: AccountingKeyFamily,
    slot: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AccountingColumnReference {
    Interned(AccountingColumnHandle),
    Spill {
        family: AccountingKeyFamily,
        ordinal: u32,
    },
}

impl AccountingColumnReference {
    pub(super) fn is_spill(self) -> bool {
        matches!(self, Self::Spill { .. })
    }

    pub(super) fn interned_slot(self, family: AccountingKeyFamily) -> Option<usize> {
        match self {
            Self::Interned(handle) if handle.family == family => Some(handle.slot as usize),
            Self::Interned(_) | Self::Spill { .. } => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct AccountingColumnAuthority {
    origin: Arc<()>,
    generation: u64,
    revision: u64,
}

impl AccountingColumnAuthority {
    fn matches(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.origin, &other.origin)
            && self.generation == other.generation
            && self.revision == other.revision
    }
}

#[derive(Debug)]
struct KeyRegistry<K> {
    keys: Vec<K>,
    slots: BTreeMap<K, u32>,
}

impl<K> Default for KeyRegistry<K> {
    fn default() -> Self {
        Self {
            keys: Vec::new(),
            slots: BTreeMap::new(),
        }
    }
}

impl<K: Clone + Ord> KeyRegistry<K> {
    fn clear(&mut self) {
        self.keys.clear();
        self.slots.clear();
    }

    fn reference(
        &mut self,
        key: &K,
        family: AccountingKeyFamily,
        ordinal: usize,
        budget: usize,
    ) -> AccountingColumnReference {
        if let Some(slot) = self.slots.get(key).copied() {
            return AccountingColumnReference::Interned(AccountingColumnHandle { family, slot });
        }
        if self.keys.len() >= budget {
            return spill(family, ordinal);
        }
        let Ok(slot) = u32::try_from(self.keys.len()) else {
            return spill(family, ordinal);
        };
        self.keys.push(key.clone());
        self.slots.insert(key.clone(), slot);
        AccountingColumnReference::Interned(AccountingColumnHandle { family, slot })
    }

    fn matches(
        &self,
        reference: AccountingColumnReference,
        family: AccountingKeyFamily,
        key: &K,
        ordinal: usize,
    ) -> bool {
        match reference {
            AccountingColumnReference::Interned(handle) => {
                handle.family == family
                    && self
                        .keys
                        .get(handle.slot as usize)
                        .is_some_and(|stored| stored == key)
            }
            AccountingColumnReference::Spill {
                family: actual,
                ordinal: actual_ordinal,
            } => {
                actual == family
                    && usize::try_from(actual_ordinal)
                        .ok()
                        .is_some_and(|actual| actual == ordinal)
            }
        }
    }
}

fn spill(family: AccountingKeyFamily, ordinal: usize) -> AccountingColumnReference {
    AccountingColumnReference::Spill {
        family,
        ordinal: u32::try_from(ordinal).unwrap_or(u32::MAX),
    }
}

#[derive(Debug)]
pub(super) struct AccountingColumnRegistry {
    origin: Arc<()>,
    generation: u64,
    revision: Option<u64>,
    family_budget: usize,
    stages: KeyRegistry<String>,
    resources: KeyRegistry<ResourceId>,
    active_resources: KeyRegistry<Vec<ResourceId>>,
    bases: KeyRegistry<String>,
    batches: KeyRegistry<String>,
}

impl AccountingColumnRegistry {
    pub(super) fn with_family_budget(family_budget: usize) -> Self {
        Self {
            origin: Arc::new(()),
            generation: 0,
            revision: None,
            family_budget,
            stages: KeyRegistry::default(),
            resources: KeyRegistry::default(),
            active_resources: KeyRegistry::default(),
            bases: KeyRegistry::default(),
            batches: KeyRegistry::default(),
        }
    }

    pub(super) fn prepare_revision(&mut self, revision: u64) {
        if self.revision == Some(revision) {
            return;
        }
        match self.generation.checked_add(1) {
            Some(generation) => self.generation = generation,
            None => {
                self.origin = Arc::new(());
                self.generation = 0;
            }
        }
        self.revision = Some(revision);
        self.stages.clear();
        self.resources.clear();
        self.active_resources.clear();
        self.bases.clear();
        self.batches.clear();
    }

    pub(super) fn authority(&self) -> AccountingColumnAuthority {
        AccountingColumnAuthority {
            origin: Arc::clone(&self.origin),
            generation: self.generation,
            revision: self
                .revision
                .expect("accounting column revision must be prepared before compilation"),
        }
    }

    pub(super) fn authority_matches(&self, authority: &AccountingColumnAuthority) -> bool {
        self.revision.is_some() && self.authority().matches(authority)
    }

    pub(super) fn stage(&mut self, key: &String, ordinal: usize) -> AccountingColumnReference {
        self.stages
            .reference(key, AccountingKeyFamily::Stage, ordinal, self.family_budget)
    }

    pub(super) fn resource(
        &mut self,
        key: &ResourceId,
        ordinal: usize,
    ) -> AccountingColumnReference {
        self.resources.reference(
            key,
            AccountingKeyFamily::Resource,
            ordinal,
            self.family_budget,
        )
    }

    pub(super) fn active_resources(
        &mut self,
        key: &Vec<ResourceId>,
        ordinal: usize,
    ) -> AccountingColumnReference {
        self.active_resources.reference(
            key,
            AccountingKeyFamily::ActiveResources,
            ordinal,
            self.family_budget,
        )
    }

    pub(super) fn base(&mut self, key: &String, ordinal: usize) -> AccountingColumnReference {
        self.bases
            .reference(key, AccountingKeyFamily::Base, ordinal, self.family_budget)
    }

    pub(super) fn batch(&mut self, key: &String, ordinal: usize) -> AccountingColumnReference {
        self.batches
            .reference(key, AccountingKeyFamily::Batch, ordinal, self.family_budget)
    }

    pub(super) fn stage_matches(
        &self,
        reference: AccountingColumnReference,
        key: &String,
        ordinal: usize,
    ) -> bool {
        self.stages
            .matches(reference, AccountingKeyFamily::Stage, key, ordinal)
    }

    pub(super) fn resource_matches(
        &self,
        reference: AccountingColumnReference,
        key: &ResourceId,
        ordinal: usize,
    ) -> bool {
        self.resources
            .matches(reference, AccountingKeyFamily::Resource, key, ordinal)
    }

    pub(super) fn active_resources_match(
        &self,
        reference: AccountingColumnReference,
        key: &Vec<ResourceId>,
        ordinal: usize,
    ) -> bool {
        self.active_resources.matches(
            reference,
            AccountingKeyFamily::ActiveResources,
            key,
            ordinal,
        )
    }

    pub(super) fn base_matches(
        &self,
        reference: AccountingColumnReference,
        key: &String,
        ordinal: usize,
    ) -> bool {
        self.bases
            .matches(reference, AccountingKeyFamily::Base, key, ordinal)
    }

    pub(super) fn batch_matches(
        &self,
        reference: AccountingColumnReference,
        key: &String,
        ordinal: usize,
    ) -> bool {
        self.batches
            .matches(reference, AccountingKeyFamily::Batch, key, ordinal)
    }

    pub(super) fn stage_keys(&self) -> &[String] {
        &self.stages.keys
    }

    pub(super) fn resource_keys(&self) -> &[ResourceId] {
        &self.resources.keys
    }

    pub(super) fn base_keys(&self) -> &[String] {
        &self.bases.keys
    }

    pub(super) fn batch_keys(&self) -> &[String] {
        &self.batches.keys
    }
}
