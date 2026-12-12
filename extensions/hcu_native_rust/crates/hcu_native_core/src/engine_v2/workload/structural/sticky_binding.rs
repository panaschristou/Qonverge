use std::{collections::BTreeMap, sync::Arc};

use super::structural_formula::{
    BindingEligibilityFormula, StructuralFamilyDescriptor, StructuralPathFormula,
};
use super::structural_recurrence::{StructuralReadyResourceProjection, StructuralRecurrenceEdit};
use super::{
    ConstructionContext, EngineV2Error, ExecutionScope, JobId, MaterializationLimits, Program,
    ResourceCatalog, ResourceId, StructuralFamilyKey,
};

pub use super::contracts::StructuralStickyBindingEdit;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StructuralStickyBindingKey {
    family: StructuralFamilyKey,
    base: Arc<str>,
}

impl StructuralStickyBindingKey {
    fn from_descriptor(
        descriptor: &StructuralFamilyDescriptor,
        base: &str,
    ) -> Result<Self, EngineV2Error> {
        if base.is_empty() {
            return Err(binding_invariant(
                "compact sticky binding base must be nonempty",
            ));
        }
        Ok(Self {
            family: StructuralFamilyKey::from_descriptor(descriptor),
            base: Arc::from(base),
        })
    }

    pub(crate) const fn family(&self) -> &StructuralFamilyKey {
        &self.family
    }

    pub(crate) fn base(&self) -> &str {
        self.base.as_ref()
    }

    fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.family.append_signature(bytes);
        bytes.extend_from_slice(&(self.base.len() as u64).to_le_bytes());
        bytes.extend_from_slice(self.base.as_bytes());
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralStickyBindingRange {
    start: u64,
    len: u64,
    projection: StructuralReadyResourceProjection,
}

impl StructuralStickyBindingRange {
    fn validate_shape(&self) -> Result<(), EngineV2Error> {
        self.projection.validate()?;
        if self.len == 0
            || self.start.checked_add(self.len).is_none()
            || !self.projection.binds_instance()
            || self.projection.binding_hint().is_none()
        {
            return Err(binding_invariant(
                "compact sticky binding range is empty, overflowing, or unbound",
            ));
        }
        Ok(())
    }

    fn end_exclusive(&self) -> u64 {
        self.start + self.len
    }

    fn binding_at(&self, ordinal: u64) -> Option<ResourceId> {
        let offset = ordinal.checked_sub(self.start)?;
        (offset < self.len)
            .then(|| self.projection.binding_hint_at(offset))
            .flatten()
    }

    fn can_merge_after(&self, previous: &Self) -> bool {
        previous.end_exclusive() == self.start
            && self
                .projection
                .can_follow(&previous.projection, previous.len)
    }

    fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.start.to_le_bytes());
        bytes.extend_from_slice(&self.len.to_le_bytes());
        self.projection.append_signature(bytes);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralStickyBindingAuthority {
    key: StructuralStickyBindingKey,
    descriptor: StructuralFamilyDescriptor,
    job: JobId,
    path: StructuralPathFormula,
    candidates: Arc<[ResourceId]>,
    ranges: Arc<[StructuralStickyBindingRange]>,
}

impl StructuralStickyBindingAuthority {
    fn new(
        descriptor: &StructuralFamilyDescriptor,
        base: &str,
        range: StructuralStickyBindingRange,
    ) -> Result<Self, EngineV2Error> {
        let key = StructuralStickyBindingKey::from_descriptor(descriptor, base)?;
        let candidates = match descriptor.binding().eligibility() {
            BindingEligibilityFormula::SameBase {
                base: expected,
                candidates,
                sticky: true,
            } if expected.as_ref() == base => Arc::clone(candidates),
            _ => {
                return Err(binding_invariant(
                    "compact sticky binding authority is not a sticky same-base family",
                ))
            }
        };
        let authority = Self {
            key,
            descriptor: descriptor.clone(),
            job: descriptor.authority().job(),
            path: descriptor.leaf().path().clone(),
            candidates,
            ranges: vec![range].into(),
        };
        authority.validate_shape()?;
        Ok(authority)
    }

    fn extended(&self, range: StructuralStickyBindingRange) -> Result<Self, EngineV2Error> {
        range.validate_shape()?;
        let mut ranges = self.ranges.to_vec();
        match ranges.last_mut() {
            Some(previous) if range.can_merge_after(previous) => {
                previous.len =
                    previous
                        .len
                        .checked_add(range.len)
                        .ok_or(EngineV2Error::IdentityOverflow(
                            "compact sticky binding range",
                        ))?;
            }
            Some(previous) if previous.end_exclusive() > range.start => {
                return Err(binding_invariant(
                    "compact sticky binding ranges overlap or move backward",
                ));
            }
            _ => ranges.push(range),
        }
        let after = Self {
            ranges: ranges.into(),
            ..self.clone()
        };
        after.validate_shape()?;
        Ok(after)
    }

    fn validate_shape(&self) -> Result<(), EngineV2Error> {
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        self.descriptor.validate(&context)?;
        if self.key
            != StructuralStickyBindingKey::from_descriptor(&self.descriptor, self.key.base())?
            || self.job != self.descriptor.authority().job()
            || self.path != *self.descriptor.leaf().path()
            || !self.descriptor.proves_member_distinct_scopes()?
            || self.ranges.is_empty()
        {
            return Err(binding_invariant(
                "compact sticky binding authority has stale family or scope identity",
            ));
        }
        match self.descriptor.binding().eligibility() {
            BindingEligibilityFormula::SameBase {
                base,
                candidates,
                sticky: true,
            } if base.as_ref() == self.key.base()
                && candidates.as_ref() == self.candidates.as_ref() => {}
            _ => {
                return Err(binding_invariant(
                    "compact sticky binding authority disagrees with its family contract",
                ))
            }
        }
        let domain = self.descriptor.domain();
        let mut previous = None;
        for range in self.ranges.iter() {
            range.validate_shape()?;
            if range.start < domain.start()
                || range.end_exclusive() > domain.end_exclusive()
                || range
                    .projection
                    .resources()
                    .iter()
                    .any(|resource| !self.candidates.contains(resource))
                || previous.is_some_and(|prior: &StructuralStickyBindingRange| {
                    prior.end_exclusive() > range.start || range.can_merge_after(prior)
                })
            {
                return Err(binding_invariant(
                    "compact sticky binding ranges are outside, overlapping, or noncanonical",
                ));
            }
            previous = Some(range);
        }
        Ok(())
    }

    fn validate_against(
        &self,
        program: &Program,
        resources: &ResourceCatalog,
    ) -> Result<(), EngineV2Error> {
        self.validate_shape()?;
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        self.descriptor.validate_against(program, &context)?;
        if self
            .candidates
            .iter()
            .any(|resource| !resources.contains(*resource))
        {
            return Err(binding_invariant(
                "compact sticky binding authority references an unknown resource",
            ));
        }
        Ok(())
    }

    fn binding_in_scope(
        &self,
        job: JobId,
        scope: &ExecutionScope,
        base: &str,
    ) -> Result<Option<ResourceId>, EngineV2Error> {
        if self.job != job || self.key.base() != base {
            return Ok(None);
        }
        let Some(ordinal) = self.path.ordinal_for_scope(scope)? else {
            return Ok(None);
        };
        let insertion = self.ranges.partition_point(|range| range.start <= ordinal);
        Ok(insertion
            .checked_sub(1)
            .and_then(|index| self.ranges[index].binding_at(ordinal)))
    }

    fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.key.append_signature(bytes);
        bytes.extend_from_slice(&(self.descriptor.signature().len() as u64).to_le_bytes());
        bytes.extend_from_slice(self.descriptor.signature());
        bytes.extend_from_slice(&(self.ranges.len() as u64).to_le_bytes());
        for range in self.ranges.iter() {
            range.append_signature(bytes);
        }
    }
}

impl StructuralStickyBindingEdit {
    pub(crate) const fn key(&self) -> &StructuralStickyBindingKey {
        &self.key
    }

    pub(crate) const fn endpoints(
        &self,
    ) -> (
        &Option<StructuralStickyBindingAuthority>,
        &Option<StructuralStickyBindingAuthority>,
    ) {
        (&self.before, &self.after)
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        self.added.validate_shape()?;
        let Some(after) = self.after.as_ref() else {
            return Err(binding_invariant(
                "compact sticky binding edits are append-only",
            ));
        };
        if after.key != self.key
            || self
                .before
                .as_ref()
                .is_some_and(|before| before.key != self.key)
        {
            return Err(binding_invariant(
                "compact sticky binding edit key disagrees with its endpoints",
            ));
        }
        let expected = match self.before.as_ref() {
            Some(before) => before.extended(self.added.clone())?,
            None => StructuralStickyBindingAuthority::new(
                &after.descriptor,
                self.key.base(),
                self.added.clone(),
            )?,
        };
        if &expected != after {
            return Err(binding_invariant(
                "compact sticky binding edit is not an exact range extension",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn corrupt_added_len_for_test(&mut self) {
        self.added.len = self.added.len.checked_add(1).unwrap();
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralStickyBindingStore {
    authorities: BTreeMap<StructuralStickyBindingKey, StructuralStickyBindingAuthority>,
}

impl StructuralStickyBindingStore {
    pub(crate) fn is_empty(&self) -> bool {
        self.authorities.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.authorities.len()
    }

    #[cfg(test)]
    pub(crate) fn range_count_for_test(&self) -> usize {
        self.authorities
            .values()
            .map(|authority| authority.ranges.len())
            .sum()
    }

    pub(crate) fn domains(&self) -> Vec<(JobId, String)> {
        self.authorities
            .values()
            .map(|authority| (authority.job, authority.key.base().to_string()))
            .collect()
    }

    pub(crate) fn binding_in_scope(
        &self,
        job: JobId,
        scope: &ExecutionScope,
        base: &str,
    ) -> Result<Option<ResourceId>, EngineV2Error> {
        let mut found = None;
        for authority in self.authorities.values() {
            let Some(resource) = authority.binding_in_scope(job, scope, base)? else {
                continue;
            };
            if found.replace(resource).is_some() {
                return Err(binding_invariant(
                    "multiple compact sticky binding authorities own one scope",
                ));
            }
        }
        Ok(found)
    }

    pub(crate) fn projected(
        &self,
        edits: &[StructuralStickyBindingEdit],
        applying: bool,
    ) -> Result<Self, EngineV2Error> {
        let mut projected = self.clone();
        if applying {
            for edit in edits {
                projected.apply_checked(edit, true)?;
            }
        } else {
            for edit in edits.iter().rev() {
                projected.apply_checked(edit, false)?;
            }
        }
        Ok(projected)
    }

    pub(crate) fn preflight_edits(
        &self,
        edits: &[StructuralStickyBindingEdit],
        _recurrence_edits: &[StructuralRecurrenceEdit],
        _applying: bool,
        _program: &Program,
        _resources: &ResourceCatalog,
    ) -> Result<(), EngineV2Error> {
        if edits.is_empty() {
            return Ok(());
        }
        Err(binding_invariant(
            "explicit admission requires individual bindings",
        ))
    }

    pub(crate) fn commit_preflighted(
        &mut self,
        edits: &[StructuralStickyBindingEdit],
        applying: bool,
    ) {
        if applying {
            for edit in edits {
                self.commit(edit, true);
            }
        } else {
            for edit in edits.iter().rev() {
                self.commit(edit, false);
            }
        }
    }

    pub(crate) fn validate(
        &self,
        program: &Program,
        resources: &ResourceCatalog,
    ) -> Result<(), EngineV2Error> {
        let mut domains = BTreeMap::<(JobId, Arc<str>), StructuralFamilyKey>::new();
        for (key, authority) in &self.authorities {
            if key != &authority.key {
                return Err(binding_invariant(
                    "compact sticky binding store key disagrees with its authority",
                ));
            }
            authority.validate_against(program, resources)?;
            let domain = (authority.job, Arc::clone(&key.base));
            if domains.insert(domain, key.family).is_some() {
                return Err(binding_invariant(
                    "compact sticky binding families overlap one job/base scope domain",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = b"SSB1".to_vec();
        bytes.extend_from_slice(&(self.authorities.len() as u64).to_le_bytes());
        for authority in self.authorities.values() {
            authority.append_signature(&mut bytes);
        }
        bytes
    }

    fn apply_checked(
        &mut self,
        edit: &StructuralStickyBindingEdit,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        edit.validate()?;
        let (expected, target) = if applying {
            (&edit.before, &edit.after)
        } else {
            (&edit.after, &edit.before)
        };
        if self.authorities.get(&edit.key) != expected.as_ref() {
            return Err(binding_invariant(
                "compact sticky binding edit endpoint is stale or missing",
            ));
        }
        match target {
            Some(authority) => {
                self.authorities.insert(edit.key.clone(), authority.clone());
            }
            None => {
                self.authorities.remove(&edit.key);
            }
        }
        Ok(())
    }

    fn commit(&mut self, edit: &StructuralStickyBindingEdit, applying: bool) {
        let target = if applying {
            edit.after.as_ref()
        } else {
            edit.before.as_ref()
        };
        match target {
            Some(authority) => {
                self.authorities.insert(edit.key.clone(), authority.clone());
            }
            None => {
                self.authorities.remove(&edit.key);
            }
        }
    }
}

fn binding_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "structural-sticky-binding",
        message: message.into(),
    }
}
