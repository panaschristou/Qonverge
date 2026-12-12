#[cfg(test)]
use super::super::completion_locus::CompletionLocusBand;
use super::{
    append_bytes, recurrence_invariant, recurrence_validation, Arc, CompletionLocusTable,
    ConstructionContext, EngineV2Error, Program, ResourceId, SparseRetirementSet,
    StructuralCompletionLocus, StructuralFamilyDescriptor, StructuralReadyExposure,
    StructuralReadyProjectionRun, StructuralReadySlice, StructuralRecurrenceEdit,
    StructuralRecurrenceKey, StructuralRecurrenceState, StructuralSourceRangeSlice,
    StructuralSourceRangeWitness, StructuralSourceTimeProjection, StructuralSourceWitness, Tick,
};
#[cfg(test)]
use super::{CursorId, StructuralFamilyKey};

impl StructuralRecurrenceState {
    pub(crate) fn new(locus: StructuralCompletionLocus) -> Result<Self, EngineV2Error> {
        let band_len = locus.domain().len();
        if locus.domain().start() < locus.source().domain_start()
            || locus.signature().is_empty()
            || locus.source_signature().is_empty()
            || locus.cursor_signature().is_empty()
            || locus.band_signature().is_empty()
        {
            return Err(recurrence_validation(
                "recurrence locus has invalid signed source authority",
            ));
        }
        locus
            .domain()
            .start()
            .checked_sub(locus.source().domain_start())
            .ok_or(EngineV2Error::IdentityOverflow(
                "recurrence descriptor offset",
            ))?;
        Ok(Self {
            locus,
            exposed: 0,
            issued: 0,
            ready_slices: Arc::new([]),
            last_issued_enqueued_at: None,
            retirements: SparseRetirementSet::new(band_len)?,
        })
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(
        family: StructuralFamilyKey,
        cursor: CursorId,
        band_index: u32,
        band: &CompletionLocusBand,
    ) -> Result<Self, EngineV2Error> {
        Self::new(StructuralCompletionLocus::synthetic(
            family, cursor, band_index, band,
        )?)
    }

    #[cfg(test)]
    pub(crate) fn new_for_descriptor_test(
        descriptor: &StructuralFamilyDescriptor,
        cursor: CursorId,
        band_index: u32,
        band: &CompletionLocusBand,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        Self::new(StructuralCompletionLocus::from_descriptor_for_test(
            descriptor, cursor, band_index, band, context,
        )?)
    }

    pub(crate) const fn locus(&self) -> &StructuralCompletionLocus {
        &self.locus
    }

    pub(crate) const fn key(&self) -> &StructuralRecurrenceKey {
        self.locus.key()
    }

    pub(crate) const fn issued_len(&self) -> u64 {
        self.issued
    }

    pub(crate) const fn exposed_len(&self) -> u64 {
        self.exposed
    }

    pub(crate) const fn retired_len(&self) -> u64 {
        self.retirements.retired_len()
    }

    pub(crate) const fn live_witness_len(&self) -> u64 {
        self.issued - self.retirements.retired_len()
    }

    pub(crate) const fn virtual_ready_len(&self) -> u64 {
        self.exposed - self.issued
    }

    pub(super) fn virtual_ready_resource_len(
        &self,
        resource: ResourceId,
    ) -> Result<u64, EngineV2Error> {
        self.ready_slices.iter().try_fold(0_u64, |total, slice| {
            slice
                .projection
                .queue_count(resource, slice.end_exclusive - slice.start)
                .checked_add(total)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "recurrence virtual resource queue length",
                ))
        })
    }

    pub(super) fn ready_len_in_range(&self, offset: u64, len: u64) -> Result<u64, EngineV2Error> {
        let end = offset
            .checked_add(len)
            .filter(|end| *end <= self.locus.domain().len())
            .ok_or(EngineV2Error::IdentityOverflow(
                "recurrence ready-range endpoint",
            ))?;
        self.ready_slices.iter().try_fold(0_u64, |total, slice| {
            let overlap_start = slice.start.max(offset);
            let overlap_end = slice.end_exclusive.min(end);
            let overlap = overlap_end.saturating_sub(overlap_start);
            total
                .checked_add(overlap)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "recurrence ready-range cardinality",
                ))
        })
    }

    pub(super) fn is_issued_local(&self, local: u64) -> Result<bool, EngineV2Error> {
        if local >= self.locus.domain().len() {
            return Err(recurrence_invariant(
                "recurrence issued coordinate is outside its band",
            ));
        }
        Ok(local < self.exposed && self.ready_len_in_range(local, 1)? == 0)
    }

    pub(super) fn range_is_issued(&self, offset: u64, len: u64) -> Result<bool, EngineV2Error> {
        let end = offset
            .checked_add(len)
            .filter(|end| *end <= self.exposed)
            .ok_or_else(|| {
                recurrence_invariant("recurrence issued range exceeds exposed authority")
            })?;
        Ok(end <= self.exposed && self.ready_len_in_range(offset, len)? == 0)
    }

    pub(super) fn first_ready_not_in(&self, other: &Self) -> Option<u64> {
        let mut other_index = 0_usize;
        for slice in self.ready_slices.iter() {
            let mut cursor = slice.start;
            while other_index < other.ready_slices.len()
                && other.ready_slices[other_index].end_exclusive <= cursor
            {
                other_index += 1;
            }
            let mut index = other_index;
            while index < other.ready_slices.len()
                && other.ready_slices[index].start < slice.end_exclusive
            {
                let retained = &other.ready_slices[index];
                if retained.start > cursor {
                    return Some(cursor);
                }
                cursor = cursor.max(retained.end_exclusive);
                if cursor >= slice.end_exclusive {
                    break;
                }
                index += 1;
            }
            if cursor < slice.end_exclusive {
                return Some(cursor);
            }
        }
        None
    }

    pub(crate) const fn unexposed_len(&self) -> u64 {
        self.locus.domain().len() - self.exposed
    }

    pub(crate) const fn logical_active_len(&self) -> u64 {
        self.exposed - self.retirements.retired_len()
    }

    pub(crate) const fn band_start(&self) -> u64 {
        self.locus.domain().start()
    }

    pub(crate) fn issued_end_exclusive(&self) -> u64 {
        self.band_start()
            .checked_add(self.issued)
            .expect("validated recurrence progress has a bounded issued endpoint")
    }

    pub(crate) fn exposed_end_exclusive(&self) -> u64 {
        self.band_start()
            .checked_add(self.exposed)
            .expect("validated recurrence progress has a bounded exposed endpoint")
    }

    pub(crate) fn progress_signature(&self) -> Arc<[u8]> {
        let mut bytes = Vec::new();
        self.append_signature(&mut bytes);
        bytes.into()
    }

    pub(crate) const fn is_exhausted(&self) -> bool {
        self.exposed == self.locus.domain().len()
            && self.issued == self.locus.domain().len()
            && self.retirements.retired_len() == self.locus.domain().len()
    }

    #[cfg(test)]
    pub(crate) fn expose_at(&self, count: u64, enqueued_at: Tick) -> Result<Self, EngineV2Error> {
        self.expose_with_projection(StructuralReadyExposure::untracked(count)?, enqueued_at)
    }

    pub(crate) fn expose_with_projection(
        &self,
        exposure: StructuralReadyExposure,
        enqueued_at: Tick,
    ) -> Result<Self, EngineV2Error> {
        let mut after = self.clone();
        let exposed = after
            .exposed
            .checked_add(exposure.len())
            .filter(|exposed| *exposed <= self.locus.domain().len())
            .ok_or_else(|| recurrence_invariant("recurrence exposure exceeds its band"))?;
        let latest_enqueued_at = self
            .ready_slices
            .last()
            .map(|slice| slice.enqueued_at)
            .into_iter()
            .chain(self.last_issued_enqueued_at)
            .max();
        if latest_enqueued_at.is_some_and(|latest| enqueued_at < latest) {
            return Err(recurrence_invariant(
                "recurrence exposure moves ready time backward",
            ));
        }
        let mut ready_slices = self.ready_slices.to_vec();
        let mut start = self.exposed;
        for run in exposure.runs.iter() {
            let end_exclusive =
                start
                    .checked_add(run.len)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "structural ready-resource run endpoint",
                    ))?;
            match ready_slices.last_mut() {
                Some(last)
                    if last.end_exclusive == start
                        && last.enqueued_at == enqueued_at
                        && run
                            .projection
                            .can_follow(&last.projection, last.end_exclusive - last.start) =>
                {
                    last.end_exclusive = end_exclusive;
                }
                _ => ready_slices.push(StructuralReadySlice {
                    start,
                    end_exclusive,
                    enqueued_at,
                    projection: run.projection.clone(),
                }),
            }
            start = end_exclusive;
        }
        if start != exposed {
            return Err(recurrence_invariant(
                "structural ready exposure run coverage is inconsistent",
            ));
        }
        after.exposed = exposed;
        after.ready_slices = ready_slices.into();
        Ok(after)
    }

    pub(super) fn issue_next_with_table(
        &self,
        completion_table_signature: Arc<[u8]>,
    ) -> Result<(Self, StructuralSourceWitness), EngineV2Error> {
        let start = self
            .ready_slices
            .first()
            .map(|slice| slice.start)
            .ok_or_else(|| {
                recurrence_invariant("recurrence has no exposed virtual ready member")
            })?;
        let (after, range) =
            self.issue_range_at_with_table(start, 1, completion_table_signature)?;
        let witness = range.at(0)?;
        Ok((after, witness))
    }

    #[cfg(test)]
    pub(super) fn issue_at_with_table(
        &self,
        structural_ordinal: u64,
        completion_table_signature: Arc<[u8]>,
    ) -> Result<(Self, StructuralSourceWitness), EngineV2Error> {
        let local = structural_ordinal
            .checked_sub(self.band_start())
            .filter(|local| *local < self.exposed)
            .ok_or_else(|| {
                recurrence_invariant(
                    "structural promotion ordinal is outside the exposed recurrence domain",
                )
            })?;
        let (after, range) =
            self.issue_range_at_with_table(local, 1, completion_table_signature)?;
        Ok((after, range.at(0)?))
    }

    pub(super) fn issue_prefix_with_table(
        &self,
        count: u64,
        completion_table_signature: Arc<[u8]>,
    ) -> Result<(Self, StructuralSourceRangeWitness), EngineV2Error> {
        let start = self
            .ready_slices
            .first()
            .map(|slice| slice.start)
            .ok_or_else(|| recurrence_invariant("recurrence has no exposed virtual ready range"))?;
        self.issue_range_at_with_table(start, count, completion_table_signature)
    }

    pub(super) fn issue_range_at_with_table(
        &self,
        local_start: u64,
        count: u64,
        completion_table_signature: Arc<[u8]>,
    ) -> Result<(Self, StructuralSourceRangeWitness), EngineV2Error> {
        if completion_table_signature.is_empty() {
            return Err(recurrence_invariant(
                "recurrence issue has no signed completion-table authority",
            ));
        }
        if count == 0 {
            return Err(recurrence_invariant(
                "recurrence issue range must be nonempty",
            ));
        }
        if count > self.virtual_ready_len() {
            return Err(recurrence_invariant(
                "recurrence issue range exceeds its exposed virtual ready frontier",
            ));
        }
        let local_end = local_start
            .checked_add(count)
            .filter(|end| *end <= self.exposed)
            .ok_or_else(|| {
                recurrence_invariant("recurrence issue range exceeds its exposed coordinate domain")
            })?;
        if self.ready_len_in_range(local_start, count)? != count {
            return Err(recurrence_invariant(
                "recurrence issue range contains an unexposed or already issued member",
            ));
        }
        let structural_ordinal =
            self.band_start()
                .checked_add(local_start)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "recurrence structural ordinal",
                ))?;
        let descriptor_offset = structural_ordinal
            .checked_sub(self.key().family().domain_start())
            .ok_or(EngineV2Error::IdentityOverflow(
                "recurrence descriptor offset",
            ))?;

        let mut consumed = 0_u64;
        let mut source_slices = Vec::new();
        let mut ready_slices = Vec::new();
        let mut last_issued_enqueued_at = self.last_issued_enqueued_at;
        for ready in self.ready_slices.iter() {
            let overlap_start = ready.start.max(local_start);
            let overlap_end = ready.end_exclusive.min(local_end);
            if overlap_start >= overlap_end {
                ready_slices.push(ready.clone());
                continue;
            }
            if ready.start < overlap_start {
                ready_slices.push(StructuralReadySlice {
                    start: ready.start,
                    end_exclusive: overlap_start,
                    enqueued_at: ready.enqueued_at,
                    projection: ready.projection.clone(),
                });
            }
            let take = overlap_end - overlap_start;
            let end_exclusive =
                consumed
                    .checked_add(take)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "structural source-range slice endpoint",
                    ))?;
            source_slices.push(StructuralSourceRangeSlice {
                start: consumed,
                end_exclusive,
                timing: StructuralSourceTimeProjection::Constant(ready.enqueued_at),
                projection: ready.projection.advance(overlap_start - ready.start),
            });
            consumed = end_exclusive;
            last_issued_enqueued_at = Some(
                last_issued_enqueued_at.map_or(ready.enqueued_at, |previous| {
                    previous.max(ready.enqueued_at)
                }),
            );
            if overlap_end < ready.end_exclusive {
                ready_slices.push(StructuralReadySlice {
                    start: overlap_end,
                    end_exclusive: ready.end_exclusive,
                    enqueued_at: ready.enqueued_at,
                    projection: ready.projection.advance(overlap_end - ready.start),
                });
            }
        }
        if consumed != count {
            return Err(recurrence_invariant(
                "recurrence issue range has incomplete enqueue-time coverage",
            ));
        }

        let range = StructuralSourceRangeWitness {
            recurrence: self.key().clone(),
            structural_ordinal,
            descriptor_offset,
            len: count,
            slices: source_slices.into(),
            completion_table_signature,
            completion_locus_signature: Arc::from(self.locus.signature()),
        };
        range.validate()?;

        let mut after = self.clone();
        after.issued = after
            .issued
            .checked_add(count)
            .ok_or(EngineV2Error::IdentityOverflow(
                "recurrence issued cardinality",
            ))?;
        after.ready_slices = ready_slices.into();
        after.last_issued_enqueued_at = last_issued_enqueued_at;
        after.validate()?;
        Ok((after, range))
    }

    pub(crate) fn plan_issue_with_table(
        &self,
        table: &CompletionLocusTable,
    ) -> Result<(StructuralRecurrenceEdit, StructuralSourceWitness), EngineV2Error> {
        let (after, witness) = self.issue_next_with_table(Arc::from(table.signature()))?;
        Ok((
            StructuralRecurrenceEdit::replace(self.clone(), after)?,
            witness,
        ))
    }

    #[cfg(test)]
    pub(crate) fn issue_next(&self) -> Result<(Self, StructuralSourceWitness), EngineV2Error> {
        let projected = if self.virtual_ready_len() == 0 {
            self.expose_at(1, Tick::ZERO)?
        } else {
            self.clone()
        };
        projected.issue_next_with_table(Arc::from(&b"test-table"[..]))
    }

    pub(crate) fn ready_slice_count(&self) -> usize {
        self.ready_slices.len()
    }

    pub(crate) fn retire(&self, witness: &StructuralSourceWitness) -> Result<Self, EngineV2Error> {
        if &witness.recurrence != self.key() {
            return Err(recurrence_invariant(
                "completion witness belongs to a different recurrence band",
            ));
        }
        if witness.completion_locus_signature.as_ref() != self.locus.signature() {
            return Err(recurrence_invariant(
                "completion witness has stale or forged signed locus authority",
            ));
        }
        let local = witness
            .structural_ordinal
            .checked_sub(self.band_start())
            .filter(|local| *local < self.locus.domain().len())
            .ok_or_else(|| {
                recurrence_invariant("completion witness ordinal is outside its recurrence band")
            })?;
        let expected_descriptor_offset = witness
            .structural_ordinal
            .checked_sub(self.key().family().domain_start())
            .ok_or_else(|| {
                recurrence_invariant("completion witness precedes its structural family")
            })?;
        if witness.descriptor_offset != expected_descriptor_offset {
            return Err(recurrence_invariant(
                "completion witness descriptor offset disagrees with its recurrence coordinate",
            ));
        }
        if !self.is_issued_local(local)? {
            return Err(recurrence_invariant(
                "completion witness references an unissued structural member",
            ));
        }
        let mut after = self.clone();
        after.retirements = self.retirements.retire(local)?;
        Ok(after)
    }

    pub(crate) fn retire_range(
        &self,
        witness: &StructuralSourceRangeWitness,
    ) -> Result<Self, EngineV2Error> {
        witness.validate()?;
        if &witness.recurrence != self.key() {
            return Err(recurrence_invariant(
                "completion range belongs to a different recurrence band",
            ));
        }
        if witness.completion_locus_signature.as_ref() != self.locus.signature() {
            return Err(recurrence_invariant(
                "completion range has stale or forged signed locus authority",
            ));
        }
        let local = witness
            .structural_ordinal
            .checked_sub(self.band_start())
            .filter(|local| *local < self.locus.domain().len())
            .ok_or_else(|| {
                recurrence_invariant("completion range starts outside its recurrence band")
            })?;
        local
            .checked_add(witness.len)
            .filter(|end| *end <= self.locus.domain().len())
            .ok_or_else(|| {
                recurrence_invariant("completion range ends outside its recurrence band")
            })?;
        let expected_descriptor_offset = witness
            .structural_ordinal
            .checked_sub(self.key().family().domain_start())
            .ok_or_else(|| {
                recurrence_invariant("completion range precedes its structural family")
            })?;
        if witness.descriptor_offset != expected_descriptor_offset {
            return Err(recurrence_invariant(
                "completion range descriptor offset disagrees with its recurrence coordinate",
            ));
        }
        if !self.range_is_issued(local, witness.len)? {
            return Err(recurrence_invariant(
                "completion range references unissued structural members",
            ));
        }
        let mut after = self.clone();
        after.retirements = self.retirements.retire_range(local, witness.len)?;
        after.validate()?;
        Ok(after)
    }

    pub(super) fn is_retired_source(
        &self,
        witness: &StructuralSourceWitness,
    ) -> Result<bool, EngineV2Error> {
        if &witness.recurrence != self.key()
            || witness.completion_locus_signature.as_ref() != self.locus.signature()
        {
            return Ok(false);
        }
        let local = witness
            .structural_ordinal
            .checked_sub(self.band_start())
            .filter(|local| *local < self.locus.domain().len())
            .ok_or_else(|| {
                recurrence_invariant("continuation witness ordinal is outside its recurrence band")
            })?;
        if !self.is_issued_local(local)? {
            return Ok(false);
        }
        self.retirements.is_retired(local)
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        let domain = self.locus.domain();
        let retired_beyond_exposed = self
            .retirements
            .retired_in_range(self.exposed, domain.len().saturating_sub(self.exposed))?;
        if domain.len() == 0
            || domain.start().checked_add(domain.len()).is_none()
            || domain.start() < self.key().family().domain_start()
            || self.exposed > domain.len()
            || self.issued > domain.len()
            || self.issued > self.exposed
            || self.retirements.len() != domain.len()
            || self.retirements.retired_len() > self.issued
            || retired_beyond_exposed != 0
            || self.locus.signature().is_empty()
            || self.locus.source_signature().is_empty()
            || self.locus.cursor_signature().is_empty()
            || self.locus.band_signature().is_empty()
        {
            return Err(recurrence_invariant(
                "recurrence state has invalid immutable or progress authority",
            ));
        }
        if (self.issued == 0) != self.last_issued_enqueued_at.is_none()
            || (self.issued == self.exposed) != self.ready_slices.is_empty()
        {
            return Err(recurrence_invariant(
                "recurrence enqueue-time authority disagrees with progress",
            ));
        }
        let mut previous_end = 0_u64;
        let mut previous_time = None;
        let mut ready_len = 0_u64;
        for slice in self.ready_slices.iter() {
            if slice.start < previous_end
                || slice.start >= slice.end_exclusive
                || slice.end_exclusive > self.exposed
                || previous_time.is_some_and(|previous| slice.enqueued_at < previous)
                || self
                    .retirements
                    .retired_in_range(slice.start, slice.end_exclusive - slice.start)?
                    != 0
            {
                return Err(recurrence_invariant(
                    "recurrence enqueue-time slices are not a canonical ready partition",
                ));
            }
            slice.projection.validate()?;
            ready_len = ready_len
                .checked_add(slice.end_exclusive - slice.start)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "recurrence virtual ready cardinality",
                ))?;
            previous_end = slice.end_exclusive;
            previous_time = Some(slice.enqueued_at);
        }
        if self.ready_slices.windows(2).any(|pair| {
            pair[0].end_exclusive == pair[1].start
                && pair[0].enqueued_at == pair[1].enqueued_at
                && pair[1]
                    .projection
                    .can_follow(&pair[0].projection, pair[0].end_exclusive - pair[0].start)
        }) {
            return Err(recurrence_invariant(
                "recurrence enqueue-time slices contain an unmerged resource boundary",
            ));
        }
        if ready_len != self.virtual_ready_len() {
            return Err(recurrence_invariant(
                "recurrence enqueue-time slices do not cover every virtual ready member",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_against_table(
        &self,
        table: &CompletionLocusTable,
    ) -> Result<(), EngineV2Error> {
        self.validate()?;
        if table.domain().start() != self.key().family().domain_start() {
            return Err(recurrence_invariant(
                "recurrence state belongs to a different completion authority",
            ));
        }
        let band_index = usize::try_from(self.key().band_index())
            .map_err(|_| EngineV2Error::IdentityOverflow("completion-locus band index"))?;
        let band = table.bands().get(band_index).ok_or_else(|| {
            recurrence_invariant("recurrence state references an unknown completion band")
        })?;
        if self.locus.domain() != band.domain() || self.locus.band_signature() != band.signature() {
            return Err(recurrence_invariant(
                "recurrence state belongs to a different completion authority",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_against_authority(
        &self,
        descriptor: &StructuralFamilyDescriptor,
        table: &CompletionLocusTable,
        program: &Program,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate_against_table(table)?;
        self.locus
            .validate_against_authority(descriptor, table, program, context)
    }

    pub(super) fn validate_transition_from(&self, before: &Self) -> Result<(), EngineV2Error> {
        before.validate()?;
        self.validate()?;
        if self.locus != before.locus {
            return Err(recurrence_invariant(
                "recurrence transition changes immutable band authority",
            ));
        }
        let issued_delta = self.issued.checked_sub(before.issued).ok_or_else(|| {
            recurrence_invariant("recurrence transition moves issued progress backward")
        })?;
        let exposed_delta = self.exposed.checked_sub(before.exposed).ok_or_else(|| {
            recurrence_invariant("recurrence transition moves exposed progress backward")
        })?;
        let retired_delta = self
            .retirements
            .retired_len()
            .checked_sub(before.retirements.retired_len())
            .ok_or_else(|| {
                recurrence_invariant("recurrence transition moves retirement progress backward")
            })?;
        let action_count =
            u8::from(exposed_delta > 0) + u8::from(issued_delta > 0) + u8::from(retired_delta > 0);
        if action_count != 1 {
            return Err(recurrence_invariant(
                "recurrence transition must exclusively expose, issue, or retire one range",
            ));
        }
        let mut expected_ready = before.clone();
        if exposed_delta > 0 {
            let mut exposure_time = None;
            let mut runs = Vec::new();
            for slice in self
                .ready_slices
                .iter()
                .filter(|slice| slice.end_exclusive > before.exposed)
            {
                let start = slice.start.max(before.exposed);
                let len = slice.end_exclusive - start;
                if exposure_time
                    .replace(slice.enqueued_at)
                    .is_some_and(|time| time != slice.enqueued_at)
                {
                    return Err(recurrence_invariant(
                        "one recurrence exposure contains multiple enqueue epochs",
                    ));
                }
                runs.push(StructuralReadyProjectionRun::new(
                    len,
                    slice.projection.advance(start - slice.start),
                )?);
            }
            let exposure = StructuralReadyExposure::new(runs)?;
            if exposure.len() != exposed_delta {
                return Err(recurrence_invariant(
                    "recurrence exposure projection has incomplete resource coverage",
                ));
            }
            expected_ready = expected_ready.expose_with_projection(
                exposure,
                exposure_time.ok_or_else(|| {
                    recurrence_invariant("recurrence exposure has no retained enqueue time")
                })?,
            )?;
        } else if issued_delta > 0 {
            let local_start = before.first_ready_not_in(self).ok_or_else(|| {
                recurrence_invariant(
                    "recurrence issue transition removes no virtual ready coordinate",
                )
            })?;
            expected_ready = expected_ready
                .issue_range_at_with_table(
                    local_start,
                    issued_delta,
                    Arc::from(&b"transition-validation"[..]),
                )?
                .0;
        }
        if self.ready_slices != expected_ready.ready_slices
            || self.last_issued_enqueued_at != expected_ready.last_issued_enqueued_at
        {
            return Err(recurrence_invariant(
                "recurrence transition rewrites compact enqueue-time history",
            ));
        }
        if retired_delta == 0 && self.retirements != before.retirements {
            return Err(recurrence_invariant(
                "recurrence transition changes retirement shape without a retirement range",
            ));
        }
        if retired_delta > 0 {
            let (local, len) = before
                .retirements
                .classify_retirement_range(&self.retirements)?;
            if len != retired_delta || !before.range_is_issued(local, len)? {
                return Err(recurrence_invariant(
                    "recurrence transition retires an invalid or unissued range",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"RCS6");
        append_bytes(bytes, self.locus.signature());
        bytes.extend_from_slice(&self.exposed.to_le_bytes());
        bytes.extend_from_slice(&self.issued.to_le_bytes());
        match self.last_issued_enqueued_at {
            None => bytes.push(0),
            Some(enqueued_at) => {
                bytes.push(1);
                bytes.extend_from_slice(&enqueued_at.raw().to_le_bytes());
            }
        }
        bytes.extend_from_slice(&(self.ready_slices.len() as u64).to_le_bytes());
        for slice in self.ready_slices.iter() {
            bytes.extend_from_slice(&slice.start.to_le_bytes());
            bytes.extend_from_slice(&slice.end_exclusive.to_le_bytes());
            bytes.extend_from_slice(&slice.enqueued_at.raw().to_le_bytes());
            slice.projection.append_signature(bytes);
        }
        let retirements = self.retirements.normalized_signature();
        bytes.extend_from_slice(&(retirements.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&retirements);
    }
}
