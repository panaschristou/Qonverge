//! Exact ordered storage for bounded hot sets with an arbitrary-cardinality spill path.
//!
//! Recurrent scheduler frontiers commonly contain only a handful of identities while those
//! identities change at every exact boundary. This representation keeps that bounded regime in
//! sorted inline storage and promotes once to a standard ordered set at arbitrary cardinality.

use std::collections::{BTreeMap, BTreeSet};

use smallvec::SmallVec;

pub(in crate::engine_v2) struct InlineOrderedSet<T, const INLINE: usize> {
    inline: SmallVec<[T; INLINE]>,
    spilled: Option<BTreeSet<T>>,
}

impl<T, const INLINE: usize> Default for InlineOrderedSet<T, INLINE> {
    fn default() -> Self {
        Self {
            inline: SmallVec::new(),
            spilled: None,
        }
    }
}

impl<T: Clone, const INLINE: usize> Clone for InlineOrderedSet<T, INLINE> {
    fn clone(&self) -> Self {
        Self {
            inline: self.inline.clone(),
            spilled: self.spilled.clone(),
        }
    }
}

impl<T: std::fmt::Debug, const INLINE: usize> std::fmt::Debug for InlineOrderedSet<T, INLINE> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_set().entries(self.iter()).finish()
    }
}

impl<T: Ord, const INLINE: usize> InlineOrderedSet<T, INLINE> {
    pub(in crate::engine_v2) fn insert(&mut self, value: T) -> bool {
        if let Some(spilled) = &mut self.spilled {
            return spilled.insert(value);
        }
        match self.inline.binary_search(&value) {
            Ok(_) => false,
            Err(index) if self.inline.len() < INLINE => {
                self.inline.insert(index, value);
                true
            }
            Err(_) => {
                let mut spilled = std::mem::take(&mut self.inline)
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                let inserted = spilled.insert(value);
                self.spilled = Some(spilled);
                inserted
            }
        }
    }

    pub(in crate::engine_v2) fn remove(&mut self, value: &T) -> bool {
        if let Some(spilled) = &mut self.spilled {
            return spilled.remove(value);
        }
        let Ok(index) = self.inline.binary_search(value) else {
            return false;
        };
        self.inline.remove(index);
        true
    }

    pub(in crate::engine_v2) fn contains(&self, value: &T) -> bool {
        self.spilled.as_ref().map_or_else(
            || self.inline.binary_search(value).is_ok(),
            |spilled| spilled.contains(value),
        )
    }

    pub(in crate::engine_v2) fn first(&self) -> Option<&T> {
        self.spilled
            .as_ref()
            .map_or_else(|| self.inline.first(), BTreeSet::first)
    }

    pub(in crate::engine_v2) fn pop_first(&mut self) -> Option<T> {
        if let Some(spilled) = &mut self.spilled {
            return spilled.pop_first();
        }
        (!self.inline.is_empty()).then(|| self.inline.remove(0))
    }
}

impl<T, const INLINE: usize> InlineOrderedSet<T, INLINE> {
    pub(in crate::engine_v2) fn len(&self) -> usize {
        self.spilled
            .as_ref()
            .map_or_else(|| self.inline.len(), BTreeSet::len)
    }

    pub(in crate::engine_v2) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(in crate::engine_v2) fn iter(&self) -> InlineOrderedSetIter<'_, T> {
        match &self.spilled {
            Some(spilled) => InlineOrderedSetIter::Spilled(spilled.iter()),
            None => InlineOrderedSetIter::Inline(self.inline.iter()),
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn is_spilled(&self) -> bool {
        self.spilled.is_some()
    }
}

pub(in crate::engine_v2) enum InlineOrderedSetIter<'a, T> {
    Inline(std::slice::Iter<'a, T>),
    Spilled(std::collections::btree_set::Iter<'a, T>),
}

impl<'a, T> Iterator for InlineOrderedSetIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline(iter) => iter.next(),
            Self::Spilled(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Inline(iter) => iter.size_hint(),
            Self::Spilled(iter) => iter.size_hint(),
        }
    }
}

impl<T> ExactSizeIterator for InlineOrderedSetIter<'_, T> {}

impl<'a, T, const INLINE: usize> IntoIterator for &'a InlineOrderedSet<T, INLINE> {
    type Item = &'a T;
    type IntoIter = InlineOrderedSetIter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Ord, const INLINE: usize> FromIterator<T> for InlineOrderedSet<T, INLINE> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        let mut set = Self::default();
        for value in values {
            set.insert(value);
        }
        set
    }
}

impl<T: Ord, const INLINE: usize> PartialEq for InlineOrderedSet<T, INLINE> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl<T: Ord, const INLINE: usize> Eq for InlineOrderedSet<T, INLINE> {}

impl<T: Ord, const INLINE: usize> PartialEq<BTreeSet<T>> for InlineOrderedSet<T, INLINE> {
    fn eq(&self, other: &BTreeSet<T>) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

pub(in crate::engine_v2) struct InlineOrderedMap<K, V, const INLINE: usize> {
    inline: SmallVec<[(K, V); INLINE]>,
    spilled: Option<BTreeMap<K, V>>,
}

impl<K, V, const INLINE: usize> Default for InlineOrderedMap<K, V, INLINE> {
    fn default() -> Self {
        Self {
            inline: SmallVec::new(),
            spilled: None,
        }
    }
}

impl<K: Clone, V: Clone, const INLINE: usize> Clone for InlineOrderedMap<K, V, INLINE> {
    fn clone(&self) -> Self {
        Self {
            inline: self.inline.clone(),
            spilled: self.spilled.clone(),
        }
    }
}

impl<K: std::fmt::Debug, V: std::fmt::Debug, const INLINE: usize> std::fmt::Debug
    for InlineOrderedMap<K, V, INLINE>
{
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_map().entries(self.iter()).finish()
    }
}

impl<K: Ord, V, const INLINE: usize> InlineOrderedMap<K, V, INLINE> {
    pub(in crate::engine_v2) fn get(&self, key: &K) -> Option<&V> {
        if let Some(spilled) = &self.spilled {
            return spilled.get(key);
        }
        self.inline
            .binary_search_by(|(candidate, _)| candidate.cmp(key))
            .ok()
            .map(|index| &self.inline[index].1)
    }

    pub(in crate::engine_v2) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if let Some(spilled) = &mut self.spilled {
            return spilled.get_mut(key);
        }
        self.inline
            .binary_search_by(|(candidate, _)| candidate.cmp(key))
            .ok()
            .map(|index| &mut self.inline[index].1)
    }

    pub(in crate::engine_v2) fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    pub(in crate::engine_v2) fn insert(&mut self, key: K, value: V) -> Option<V> {
        if let Some(spilled) = &mut self.spilled {
            return spilled.insert(key, value);
        }
        match self
            .inline
            .binary_search_by(|(candidate, _)| candidate.cmp(&key))
        {
            Ok(index) => Some(std::mem::replace(&mut self.inline[index].1, value)),
            Err(index) if self.inline.len() < INLINE => {
                self.inline.insert(index, (key, value));
                None
            }
            Err(_) => {
                let mut spilled = std::mem::take(&mut self.inline)
                    .into_iter()
                    .collect::<BTreeMap<_, _>>();
                let previous = spilled.insert(key, value);
                self.spilled = Some(spilled);
                previous
            }
        }
    }

    pub(in crate::engine_v2) fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        K: Clone,
        V: Default,
    {
        if self.spilled.is_some() {
            return self
                .spilled
                .as_mut()
                .expect("ordered map spill presence was checked")
                .entry(key)
                .or_default();
        }
        match self
            .inline
            .binary_search_by(|(candidate, _)| candidate.cmp(&key))
        {
            Ok(index) => &mut self.inline[index].1,
            Err(index) if self.inline.len() < INLINE => {
                self.inline.insert(index, (key, V::default()));
                &mut self.inline[index].1
            }
            Err(_) => {
                let lookup = key.clone();
                let mut spilled = std::mem::take(&mut self.inline)
                    .into_iter()
                    .collect::<BTreeMap<_, _>>();
                spilled.entry(key).or_default();
                self.spilled = Some(spilled);
                self.spilled
                    .as_mut()
                    .expect("ordered map was promoted above")
                    .get_mut(&lookup)
                    .expect("the promoted default entry is resident")
            }
        }
    }

    pub(in crate::engine_v2) fn remove(&mut self, key: &K) -> Option<V> {
        if let Some(spilled) = &mut self.spilled {
            return spilled.remove(key);
        }
        let index = self
            .inline
            .binary_search_by(|(candidate, _)| candidate.cmp(key))
            .ok()?;
        Some(self.inline.remove(index).1)
    }

    pub(in crate::engine_v2) fn first_key_value(&self) -> Option<(&K, &V)> {
        self.spilled
            .as_ref()
            .and_then(BTreeMap::first_key_value)
            .or_else(|| self.inline.first().map(|(key, value)| (key, value)))
    }

    pub(in crate::engine_v2) fn range_occupied(&self, first: &K, end_exclusive: &K) -> bool {
        self.iter()
            .any(|(key, _)| key >= first && key < end_exclusive)
    }
}

impl<K, V, const INLINE: usize> InlineOrderedMap<K, V, INLINE> {
    pub(in crate::engine_v2) fn len(&self) -> usize {
        self.spilled
            .as_ref()
            .map_or_else(|| self.inline.len(), BTreeMap::len)
    }

    pub(in crate::engine_v2) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(in crate::engine_v2) fn clear(&mut self) {
        self.inline.clear();
        self.spilled = None;
    }

    pub(in crate::engine_v2) fn iter(&self) -> InlineOrderedMapIter<'_, K, V> {
        match &self.spilled {
            Some(spilled) => InlineOrderedMapIter::Spilled(spilled.iter()),
            None => InlineOrderedMapIter::Inline(self.inline.iter()),
        }
    }

    pub(in crate::engine_v2) fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, value)| value)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn is_spilled(&self) -> bool {
        self.spilled.is_some()
    }
}

pub(in crate::engine_v2) enum InlineOrderedMapIter<'a, K, V> {
    Inline(std::slice::Iter<'a, (K, V)>),
    Spilled(std::collections::btree_map::Iter<'a, K, V>),
}

impl<'a, K, V> Iterator for InlineOrderedMapIter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline(iter) => iter.next().map(|(key, value)| (key, value)),
            Self::Spilled(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Inline(iter) => iter.size_hint(),
            Self::Spilled(iter) => iter.size_hint(),
        }
    }
}

impl<K, V> ExactSizeIterator for InlineOrderedMapIter<'_, K, V> {}

impl<'a, K, V, const INLINE: usize> IntoIterator for &'a InlineOrderedMap<K, V, INLINE> {
    type Item = (&'a K, &'a V);
    type IntoIter = InlineOrderedMapIter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<K: Ord, V, const INLINE: usize> FromIterator<(K, V)> for InlineOrderedMap<K, V, INLINE> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut map = Self::default();
        for (key, value) in entries {
            map.insert(key, value);
        }
        map
    }
}

impl<K: Ord, V: PartialEq, const INLINE: usize> PartialEq for InlineOrderedMap<K, V, INLINE> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl<K: Ord, V: Eq, const INLINE: usize> Eq for InlineOrderedMap<K, V, INLINE> {}

impl<K: Ord, V, W, const INLINE: usize> PartialEq<BTreeMap<K, W>> for InlineOrderedMap<K, V, INLINE>
where
    V: PartialEq<W>,
{
    fn eq(&self, other: &BTreeMap<K, W>) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .zip(other)
                .all(|((left_key, left_value), (right_key, right_value))| {
                    left_key == right_key && left_value == right_value
                })
    }
}
