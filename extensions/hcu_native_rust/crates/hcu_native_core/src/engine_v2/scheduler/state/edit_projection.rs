use std::collections::BTreeMap;

use smallvec::SmallVec;

#[cfg(test)]
use super::stores::CanonicalMap;
use super::{delta_invariant, EngineV2Error, ValueChange};

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::engine_v2) struct MapCommitAllocationProfile {
    pub(in crate::engine_v2) edits: u64,
    pub(in crate::engine_v2) allocated_bytes: u64,
    pub(in crate::engine_v2) allocation_calls: u64,
}

#[cfg(test)]
thread_local! {
    static MAP_COMMIT_ALLOCATION_PROFILE:
        std::cell::RefCell<BTreeMap<&'static str, MapCommitAllocationProfile>> =
            const { std::cell::RefCell::new(BTreeMap::new()) };
}

#[cfg(test)]
fn map_commit_allocation_profile_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_MAP_COMMIT_PROFILE").is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
pub(in crate::engine_v2) fn reset_map_commit_allocation_profile() {
    MAP_COMMIT_ALLOCATION_PROFILE.with(|profile| profile.borrow_mut().clear());
}

#[cfg(test)]
pub(in crate::engine_v2) fn map_commit_allocation_profile(
) -> Vec<(&'static str, MapCommitAllocationProfile)> {
    MAP_COMMIT_ALLOCATION_PROFILE.with(|profile| {
        profile
            .borrow()
            .iter()
            .map(|(name, entry)| (*name, *entry))
            .collect()
    })
}

pub(super) trait MapEditTarget<K, V> {
    fn mutation_target(&mut self) -> &mut BTreeMap<K, V>;
}

impl<K, V> MapEditTarget<K, V> for BTreeMap<K, V> {
    fn mutation_target(&mut self) -> &mut BTreeMap<K, V> {
        self
    }
}

#[cfg(test)]
impl<K, V> MapEditTarget<K, V> for CanonicalMap<K, V> {
    fn mutation_target(&mut self) -> &mut BTreeMap<K, V> {
        self.as_mut()
    }
}

pub(super) fn commit_change<T: Clone>(
    target: &mut T,
    change: Option<&ValueChange<T>>,
    applying: bool,
) {
    if let Some(change) = change {
        *target = if applying {
            change.after.clone()
        } else {
            change.before.clone()
        };
    }
}

pub(super) fn commit_map_edits<K, V, E, Endpoints, Store>(
    store: &mut Store,
    edits: &[E],
    applying: bool,
    endpoints: Endpoints,
) where
    K: Ord + Clone,
    V: Clone,
    Endpoints: Fn(&E) -> (K, &Option<V>, &Option<V>),
    Store: MapEditTarget<K, V>,
{
    if edits.is_empty() {
        return;
    }
    let store = store.mutation_target();
    if applying {
        for edit in edits {
            let (key, _, replacement) = endpoints(edit);
            commit_map_endpoint(store, key, replacement);
        }
    } else {
        for edit in edits.iter().rev() {
            let (key, replacement, _) = endpoints(edit);
            commit_map_endpoint(store, key, replacement);
        }
    }
}

/// Commits certified map-edit chains while transferring rich storage from
/// removals to insertions in the same transaction.
///
/// Exact scalar preflight proves sequential endpoints for every repeated key.
/// No state inside a scheduler boundary is observable, so a chain may publish
/// its first source and final target directly while the original rich edits
/// remain available for inverse materialization and differential checking.
/// The inline chain and recycle pools spill exactly for arbitrary cardinality.
pub(super) fn commit_certified_map_edit_chains_reusing_removed<'a, K, V, E, Endpoints, Store>(
    store: &mut Store,
    edits: &'a [E],
    endpoints: Endpoints,
    recycled: &mut SmallVec<[V; 8]>,
) where
    K: Ord + Clone,
    V: Clone + Eq + 'a,
    Endpoints: Fn(&'a E) -> (K, &'a Option<V>, &'a Option<V>),
    Store: MapEditTarget<K, V>,
{
    const INLINE_EDIT_CHAINS: usize = 8;

    if edits.is_empty() {
        return;
    }
    let store = store.mutation_target();

    let mut chains = SmallVec::<[(K, &'a Option<V>, &'a Option<V>); INLINE_EDIT_CHAINS]>::new();
    for edit in edits {
        let (key, before, after) = endpoints(edit);
        if let Some((_, _, chain_after)) = chains
            .iter_mut()
            .find(|(candidate, _, _)| candidate == &key)
        {
            debug_assert!(
                *chain_after == before,
                "certified map edit chain lost sequential endpoint authority"
            );
            *chain_after = after;
        } else {
            chains.push((key, before, after));
        }
    }

    for (key, before, after) in &chains {
        if before.is_some() {
            if let Some(after) = after {
                store
                    .get_mut(key)
                    .expect("certified unique update has a resident source")
                    .clone_from(after);
            }
        }
    }

    for (key, before, after) in &chains {
        if before.is_some() && after.is_none() {
            let removed = store
                .remove(key)
                .expect("certified unique removal has a resident source");
            if recycled.len() < INLINE_EDIT_CHAINS {
                recycled.push(removed);
            }
        }
    }

    for (key, before, after) in chains {
        if before.is_none() {
            if let Some(after) = after {
                let value = match recycled.pop() {
                    Some(mut value) => {
                        value.clone_from(after);
                        value
                    }
                    None => after.clone(),
                };
                let replaced = store.insert(key, value);
                debug_assert!(replaced.is_none());
            }
        }
    }
}

fn commit_map_endpoint<K: Ord, V: Clone>(
    store: &mut BTreeMap<K, V>,
    key: K,
    replacement: &Option<V>,
) {
    match replacement {
        Some(value) => {
            #[cfg(test)]
            let allocation_before =
                map_commit_allocation_profile_enabled().then(crate::test_allocator::snapshot);
            match store.get_mut(&key) {
                Some(resident) => resident.clone_from(value),
                None => {
                    store.insert(key, value.clone());
                }
            }
            #[cfg(test)]
            if let Some(allocation_before) = allocation_before {
                let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);
                MAP_COMMIT_ALLOCATION_PROFILE.with(|profile| {
                    let mut profile = profile.borrow_mut();
                    let entry = profile.entry(std::any::type_name::<V>()).or_default();
                    entry.edits += 1;
                    entry.allocated_bytes += allocation.allocated_bytes;
                    entry.allocation_calls += allocation.allocation_calls;
                });
            }
        }
        None => {
            store.remove(&key);
        }
    }
}

pub(super) fn preflight_change<T: Eq>(
    target: &T,
    change: &ValueChange<T>,
    applying: bool,
    name: &str,
) -> Result<(), EngineV2Error> {
    let expected = if applying {
        &change.before
    } else {
        &change.after
    };
    if target != expected {
        return Err(delta_invariant(&format!("{name} change endpoint diverged")));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn projected_value<K: Ord + Clone, V: Clone>(
    store: &BTreeMap<K, V>,
    projected: &BTreeMap<K, Option<V>>,
    key: K,
) -> Option<V> {
    projected
        .get(&key)
        .cloned()
        .unwrap_or_else(|| store.get(&key).cloned())
}

pub(super) fn projected_edit_value<K, V, E, Key, Endpoints>(
    store: &BTreeMap<K, V>,
    edits: &[E],
    key: K,
    applying: bool,
    edit_key: Key,
    endpoints: Endpoints,
) -> Option<V>
where
    K: Ord + Clone,
    V: Clone,
    Key: Fn(&E) -> K,
    Endpoints: Fn(&E) -> (&Option<V>, &Option<V>),
{
    let mut projected = store.get(&key).cloned();
    if applying {
        for edit in edits.iter().filter(|edit| edit_key(edit) == key) {
            projected = endpoints(edit).1.clone();
        }
    } else {
        for edit in edits.iter().rev().filter(|edit| edit_key(edit) == key) {
            projected = endpoints(edit).0.clone();
        }
    }
    projected
}

#[cfg(test)]
pub(super) fn projected_edit_ref<'a, K, V, E, Key, Endpoints>(
    store: &'a BTreeMap<K, V>,
    edits: &'a [E],
    key: &K,
    applying: bool,
    edit_key: Key,
    endpoints: Endpoints,
) -> Option<&'a V>
where
    K: Ord,
    Key: for<'b> Fn(&'b E) -> &'b K,
    Endpoints: for<'b> Fn(&'b E) -> (&'b Option<V>, &'b Option<V>),
{
    let mut projected = store.get(key);
    if applying {
        for edit in edits.iter().filter(|edit| edit_key(edit) == key) {
            projected = endpoints(edit).1.as_ref();
        }
    } else {
        for edit in edits.iter().rev().filter(|edit| edit_key(edit) == key) {
            projected = endpoints(edit).0.as_ref();
        }
    }
    projected
}

const INLINE_PROJECTED_ENDPOINTS: usize = 8;

struct ProjectedEndpointMap<'a, K, V> {
    inline: SmallVec<[(K, Option<&'a V>); INLINE_PROJECTED_ENDPOINTS]>,
    spilled: Option<BTreeMap<K, Option<&'a V>>>,
}

impl<'a, K: Ord, V> ProjectedEndpointMap<'a, K, V> {
    fn new() -> Self {
        Self {
            inline: SmallVec::new(),
            spilled: None,
        }
    }

    fn get(&self, key: &K) -> Option<&Option<&'a V>> {
        if let Some(spilled) = &self.spilled {
            return spilled.get(key);
        }
        self.inline
            .binary_search_by(|(existing, _)| existing.cmp(key))
            .ok()
            .map(|index| &self.inline[index].1)
    }

    fn insert(&mut self, key: K, value: Option<&'a V>) {
        if let Some(spilled) = &mut self.spilled {
            spilled.insert(key, value);
            return;
        }
        match self
            .inline
            .binary_search_by(|(existing, _)| existing.cmp(&key))
        {
            Ok(index) => self.inline[index].1 = value,
            Err(index) if self.inline.len() < INLINE_PROJECTED_ENDPOINTS => {
                self.inline.insert(index, (key, value));
            }
            Err(_) => {
                let mut spilled = BTreeMap::new();
                spilled.extend(self.inline.drain(..));
                spilled.insert(key, value);
                self.spilled = Some(spilled);
            }
        }
    }
}

fn project_endpoint<'a, K: Ord, V: Eq>(
    store: &BTreeMap<K, V>,
    projected: &mut ProjectedEndpointMap<'a, K, V>,
    key: K,
    expected: &Option<V>,
    replacement: &'a Option<V>,
    name: &str,
) -> Result<(), EngineV2Error> {
    let projected_endpoint = projected
        .get(&key)
        .copied()
        .unwrap_or_else(|| store.get(&key));
    if projected_endpoint != expected.as_ref() {
        return Err(delta_invariant(&format!("{name} endpoint diverged")));
    }
    projected.insert(key, replacement.as_ref());
    Ok(())
}

pub(super) fn preflight_map_edits<'a, K, V, E, Key, Endpoints>(
    store: &'a BTreeMap<K, V>,
    edits: &'a [E],
    applying: bool,
    name: &str,
    key: Key,
    endpoints: Endpoints,
) -> Result<(), EngineV2Error>
where
    K: Ord + Clone,
    V: Clone + Eq,
    Key: Fn(&E) -> K,
    Endpoints: for<'b> Fn(&'b E, bool) -> (&'b Option<V>, &'b Option<V>),
{
    #[cfg(test)]
    if legacy_map_edit_projection_for_test() {
        return preflight_map_edits_legacy_for_test(store, edits, applying, name, key, endpoints);
    }

    let mut projected = ProjectedEndpointMap::new();
    if applying {
        for edit in edits {
            let (expected, replacement) = endpoints(edit, true);
            project_endpoint(
                store,
                &mut projected,
                key(edit),
                expected,
                replacement,
                name,
            )?;
        }
    } else {
        for edit in edits.iter().rev() {
            let (expected, replacement) = endpoints(edit, false);
            project_endpoint(
                store,
                &mut projected,
                key(edit),
                expected,
                replacement,
                name,
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
fn preflight_map_edits_legacy_for_test<K, V, E, Key, Endpoints>(
    store: &BTreeMap<K, V>,
    edits: &[E],
    applying: bool,
    name: &str,
    key: Key,
    endpoints: Endpoints,
) -> Result<(), EngineV2Error>
where
    K: Ord + Clone,
    V: Clone + Eq,
    Key: Fn(&E) -> K,
    Endpoints: for<'a> Fn(&'a E, bool) -> (&'a Option<V>, &'a Option<V>),
{
    let mut projected = BTreeMap::new();
    let mut validate = |edit: &E, forward| {
        let key = key(edit);
        let (expected, replacement) = endpoints(edit, forward);
        if projected_value(store, &projected, key.clone()) != *expected {
            return Err(delta_invariant(&format!("{name} endpoint diverged")));
        }
        projected.insert(key, replacement.clone());
        Ok(())
    };
    if applying {
        for edit in edits {
            validate(edit, true)?;
        }
    } else {
        for edit in edits.iter().rev() {
            validate(edit, false)?;
        }
    }
    Ok(())
}

#[cfg(test)]
fn legacy_map_edit_projection_for_test() -> bool {
    use std::sync::OnceLock;

    static LEGACY: OnceLock<bool> = OnceLock::new();
    *LEGACY.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_LEGACY_MAP_EDIT_PROJECTION")
            .is_some_and(|value| value == "1")
    })
}

pub(super) fn transition_target<'a, T>(
    before: &'a Option<T>,
    after: &'a Option<T>,
    applying: bool,
) -> Option<&'a T> {
    if applying {
        after.as_ref()
    } else {
        before.as_ref()
    }
}
