use std::collections::BTreeMap;
#[cfg(test)]
use std::ops::{Deref, DerefMut};

#[cfg(test)]
use super::super::executor::MutationAuthority;

use super::super::{BatchCompletionAnchor, InstanceRange};
#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    signature_len, BatchCompletionDependency, BatchCompletionDependencyKey,
    BatchCompletionIssuance, BatchFormationKey, BatchFormationProvenance, CursorId, CursorState,
    InstanceId, OwnershipKey, OwnershipRecord, ReadyEntry, RunningEntry, RuntimeInstance,
};

#[cfg(not(test))]
pub type CanonicalMap<K, V> = BTreeMap<K, V>;

/// Test-shadow map that invalidates proof authority on every mutable access.
/// The release library keeps the original `BTreeMap` field type until the
/// compiled executor passes its production migration gate.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalMap<K, V> {
    map: BTreeMap<K, V>,
    authority: MutationAuthority,
}

#[cfg(test)]
impl<K, V> CanonicalMap<K, V> {
    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Ord,
    {
        self.authority.mark_mutated();
        self.map.insert(key, value)
    }

    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: std::borrow::Borrow<Q> + Ord,
        Q: Ord + ?Sized,
    {
        self.authority.mark_mutated();
        self.map.remove(key)
    }

    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: std::borrow::Borrow<Q> + Ord,
        Q: Ord + ?Sized,
    {
        self.authority.mark_mutated();
        self.map.get_mut(key)
    }

    pub fn values_mut(&mut self) -> std::collections::btree_map::ValuesMut<'_, K, V> {
        self.authority.mark_mutated();
        self.map.values_mut()
    }

    pub fn retain(&mut self, predicate: impl FnMut(&K, &mut V) -> bool)
    where
        K: Ord,
    {
        self.authority.mark_mutated();
        self.map.retain(predicate);
    }

    pub fn clear(&mut self) {
        self.authority.mark_mutated();
        self.map.clear();
    }

    pub(in crate::engine_v2::scheduler) fn mutation_authority(&self) -> &MutationAuthority {
        &self.authority
    }
}

#[cfg(test)]
impl<K, V> Default for CanonicalMap<K, V> {
    fn default() -> Self {
        Self {
            map: BTreeMap::new(),
            authority: MutationAuthority::default(),
        }
    }
}

#[cfg(test)]
impl<K: Ord, V> From<BTreeMap<K, V>> for CanonicalMap<K, V> {
    fn from(map: BTreeMap<K, V>) -> Self {
        Self {
            map,
            authority: MutationAuthority::default(),
        }
    }
}

#[cfg(test)]
impl<K: Ord, V> FromIterator<(K, V)> for CanonicalMap<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(entries: T) -> Self {
        Self::from(entries.into_iter().collect::<BTreeMap<_, _>>())
    }
}

#[cfg(test)]
impl<K, V> Deref for CanonicalMap<K, V> {
    type Target = BTreeMap<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.map
    }
}

#[cfg(test)]
impl<K, V> DerefMut for CanonicalMap<K, V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.authority.mark_mutated();
        &mut self.map
    }
}

#[cfg(test)]
impl<K, V> AsRef<BTreeMap<K, V>> for CanonicalMap<K, V> {
    fn as_ref(&self) -> &BTreeMap<K, V> {
        &self.map
    }
}

#[cfg(test)]
impl<K, V> AsMut<BTreeMap<K, V>> for CanonicalMap<K, V> {
    fn as_mut(&mut self) -> &mut BTreeMap<K, V> {
        self.deref_mut()
    }
}

#[cfg(test)]
impl<'a, K, V> IntoIterator for &'a CanonicalMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = std::collections::btree_map::Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.map.iter()
    }
}

#[cfg(test)]
impl<'a, K, V> IntoIterator for &'a mut CanonicalMap<K, V> {
    type Item = (&'a K, &'a mut V);
    type IntoIter = std::collections::btree_map::IterMut<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.authority.mark_mutated();
        self.map.iter_mut()
    }
}

#[cfg(test)]
impl<K, V> IntoIterator for CanonicalMap<K, V> {
    type Item = (K, V);
    type IntoIter = std::collections::btree_map::IntoIter<K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.map.into_iter()
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CursorStore(pub CanonicalMap<CursorId, CursorState>);

impl CursorStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"CURS");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (id, cursor) in &self.0 {
            bytes.extend_from_slice(&id.0.to_le_bytes());
            cursor.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InstanceStore(pub CanonicalMap<InstanceId, RuntimeInstance>);

impl InstanceStore {
    pub(super) fn range_occupied(&self, range: InstanceRange) -> bool {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.instance_range_probes += 1;
        });
        self.0
            .range(range.first()..range.end_exclusive())
            .next()
            .is_some()
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"INST");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (id, instance) in &self.0 {
            bytes.extend_from_slice(&id.0.to_le_bytes());
            instance.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReadyStore(pub CanonicalMap<InstanceId, ReadyEntry>);

impl ReadyStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"RDY1");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (id, entry) in &self.0 {
            bytes.extend_from_slice(&id.0.to_le_bytes());
            entry.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RunningStore(pub CanonicalMap<InstanceId, RunningEntry>);

impl RunningStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"RUN1");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (id, entry) in &self.0 {
            bytes.extend_from_slice(&id.0.to_le_bytes());
            entry.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OwnershipStore(pub CanonicalMap<OwnershipKey, OwnershipRecord>);

impl OwnershipStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"OWN2");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for record in self.0.values() {
            record.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchFormationStore(pub CanonicalMap<BatchFormationKey, BatchFormationProvenance>);

impl BatchFormationStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"BFP1");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (key, provenance) in &self.0 {
            bytes.extend_from_slice(&key.resource.0.to_le_bytes());
            bytes.extend_from_slice(&key.batch.0.to_le_bytes());
            provenance.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchCompletionAnchorStore(pub CanonicalMap<BatchFormationKey, BatchCompletionAnchor>);

impl BatchCompletionAnchorStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"BCA1");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (key, anchor) in &self.0 {
            bytes.extend_from_slice(&key.resource.0.to_le_bytes());
            bytes.extend_from_slice(&key.batch.0.to_le_bytes());
            bytes.extend_from_slice(&anchor.resource.0.to_le_bytes());
            bytes.extend_from_slice(&anchor.batch.0.to_le_bytes());
            bytes.extend_from_slice(&anchor.eligible_count.to_le_bytes());
            bytes.extend_from_slice(&signature_len(anchor.members.len()).to_le_bytes());
            for member in &anchor.members {
                bytes.extend_from_slice(&member.0.to_le_bytes());
            }
            bytes.extend_from_slice(&signature_len(anchor.events.len()).to_le_bytes());
            for event in &anchor.events {
                event.append_signature(bytes);
            }
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchCompletionIssuanceStore(
    pub CanonicalMap<BatchFormationKey, BatchCompletionIssuance>,
);

impl BatchCompletionIssuanceStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"BCI1");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (key, issuance) in &self.0 {
            bytes.extend_from_slice(&key.resource.0.to_le_bytes());
            bytes.extend_from_slice(&key.batch.0.to_le_bytes());
            issuance.append_signature(bytes);
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchCompletionDependencyStore(
    pub CanonicalMap<BatchCompletionDependencyKey, BatchCompletionDependency>,
);

impl BatchCompletionDependencyStore {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"BCD1");
        bytes.extend_from_slice(&signature_len(self.0.len()).to_le_bytes());
        for (key, dependency) in &self.0 {
            bytes.extend_from_slice(&key.witness.resource.0.to_le_bytes());
            bytes.extend_from_slice(&key.witness.batch.0.to_le_bytes());
            bytes.extend_from_slice(&key.witness_index.to_le_bytes());
            bytes.extend_from_slice(&key.allocation.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.key.witness.resource.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.key.witness.batch.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.key.witness_index.to_le_bytes());
            bytes.extend_from_slice(&dependency.key.allocation.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.member.allocation.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.member.instance.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.member.compatibility.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.member.enqueued_at.raw().to_le_bytes());
            bytes.extend_from_slice(&dependency.member.work.raw().to_le_bytes());
            bytes.extend_from_slice(&dependency.logical.job.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.logical.template.0.to_le_bytes());
            bytes.extend_from_slice(&dependency.logical.iteration.to_le_bytes());
            bytes.extend_from_slice(&dependency.logical.branch.to_le_bytes());
            bytes.extend_from_slice(&dependency.logical.attempt.to_le_bytes());
            bytes.extend_from_slice(&dependency.logical.instance.to_le_bytes());
            dependency.event.append_signature(bytes);
        }
    }
}
