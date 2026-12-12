#[cfg(test)]
use super::StructuralCompletionLocus;
use super::{
    append_bytes, append_resource_option, checked_tick_add_cycles, recurrence_invariant,
    Allocation, Arc, CompletionLocusTable, CursorId, DurationTick, EngineV2Error, InstanceId,
    OwnershipKey, ResourceId, StructuralBindingProvenance, StructuralFamilyDescriptor,
    StructuralFamilyKey, StructuralLifecyclePhase, StructuralLifecycleWitness,
    StructuralOwnershipProvenance, StructuralReadyResourceProjection, StructuralRecurrenceKey,
    StructuralRecurrenceState, StructuralSourceRangeSlice, StructuralSourceRangeWitness,
    StructuralSourceTimeProjection, StructuralSourceWitness, Tick,
};

impl StructuralRecurrenceKey {
    pub(crate) const fn new(
        family: StructuralFamilyKey,
        cursor: CursorId,
        band_index: u32,
    ) -> Self {
        Self {
            family,
            cursor,
            band_index,
        }
    }

    pub(crate) const fn family(&self) -> &StructuralFamilyKey {
        &self.family
    }

    pub(crate) const fn cursor(&self) -> CursorId {
        self.cursor
    }

    pub(crate) const fn band_index(&self) -> u32 {
        self.band_index
    }

    #[cfg(test)]
    pub(crate) fn from_locus(locus: &StructuralCompletionLocus) -> Self {
        Self {
            family: *locus.source(),
            cursor: locus.cursor(),
            band_index: locus.band_index(),
        }
    }
}

impl StructuralSourceWitness {
    pub(crate) const fn family(&self) -> &StructuralFamilyKey {
        &self.recurrence.family
    }

    pub(crate) const fn recurrence(&self) -> &StructuralRecurrenceKey {
        &self.recurrence
    }
    pub(crate) const fn structural_ordinal(&self) -> u64 {
        self.structural_ordinal
    }

    pub(crate) const fn descriptor_offset(&self) -> u64 {
        self.descriptor_offset
    }

    pub(crate) const fn enqueued_at(&self) -> Tick {
        self.enqueued_at
    }

    pub(crate) const fn binding_hint(&self) -> Option<ResourceId> {
        self.binding_hint
    }

    pub(crate) fn completion_locus_signature(&self) -> &[u8] {
        self.completion_locus_signature.as_ref()
    }

    pub(crate) fn completion_table_signature(&self) -> &[u8] {
        self.completion_table_signature.as_ref()
    }
}

impl StructuralSourceTimeProjection {
    pub(super) fn cycle(base: Vec<Tick>, period: DurationTick) -> Result<Self, EngineV2Error> {
        let projection = Self::Cycle {
            base: base.into(),
            period,
        };
        projection.validate()?;
        Ok(projection)
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::Constant(_) => Ok(()),
            Self::Cycle { base, period, .. } => {
                let next_cycle = base
                    .first()
                    .copied()
                    .ok_or_else(|| {
                        recurrence_invariant(
                            "structural source-time cycle must have at least one phase",
                        )
                    })?
                    .checked_add(*period)?;
                if period.raw() == 0
                    || base.windows(2).any(|pair| pair[0] > pair[1])
                    || base.last().is_some_and(|last| *last > next_cycle)
                {
                    return Err(recurrence_invariant(
                        "structural source-time cycle is nonmonotonic or degenerate",
                    ));
                }
                Ok(())
            }
        }
    }

    pub(super) fn at(&self, offset: u64) -> Result<Tick, EngineV2Error> {
        match self {
            Self::Constant(at) => Ok(*at),
            Self::Cycle { base, period } => {
                let width = u64::try_from(base.len()).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural source-time cycle width")
                })?;
                let phase = usize::try_from(offset % width).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural source-time cycle phase")
                })?;
                checked_tick_add_cycles(base[phase], *period, offset / width)
            }
        }
    }

    pub(super) fn advance(&self, count: u64) -> Result<Self, EngineV2Error> {
        match self {
            Self::Constant(_) => Ok(self.clone()),
            Self::Cycle { base, period } => {
                let width = u64::try_from(base.len()).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural source-time cycle width")
                })?;
                let mut advanced = Vec::with_capacity(base.len());
                for phase in 0..width {
                    let offset =
                        count
                            .checked_add(phase)
                            .ok_or(EngineV2Error::IdentityOverflow(
                                "structural source-time cycle offset",
                            ))?;
                    advanced.push(self.at(offset)?);
                }
                Self::cycle(advanced, *period)
            }
        }
    }

    pub(super) fn can_follow(&self, previous: &Self, previous_len: u64) -> bool {
        previous
            .advance(previous_len)
            .is_ok_and(|expected| expected == *self)
    }
}

impl StructuralSourceRangeWitness {
    pub(crate) const fn len(&self) -> u64 {
        self.len
    }

    pub(crate) const fn recurrence(&self) -> &StructuralRecurrenceKey {
        &self.recurrence
    }

    pub(crate) const fn structural_ordinal(&self) -> u64 {
        self.structural_ordinal
    }

    pub(crate) fn projects_resource(&self, resource: ResourceId) -> bool {
        !self.slices.is_empty()
            && self
                .slices
                .iter()
                .all(|slice| slice.projection.resources().contains(&resource))
    }

    pub(crate) fn has_binding_projection(
        &self,
        projection: &StructuralReadyResourceProjection,
    ) -> bool {
        self.slices.len() == 1
            && self.slices[0].start == 0
            && self.slices[0].end_exclusive == self.len
            && &self.slices[0].projection == projection
    }

    pub(crate) fn slice(&self, offset: u64, len: u64) -> Result<Self, EngineV2Error> {
        self.validate()?;
        let end = offset
            .checked_add(len)
            .filter(|end| len > 0 && *end <= self.len)
            .ok_or_else(|| {
                recurrence_invariant("structural source-range slice is empty or out of bounds")
            })?;
        let structural_ordinal =
            self.structural_ordinal
                .checked_add(offset)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural source-range slice ordinal",
                ))?;
        let descriptor_offset =
            self.descriptor_offset
                .checked_add(offset)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural source-range slice descriptor offset",
                ))?;

        let mut slices: Vec<StructuralSourceRangeSlice> = Vec::new();
        for source in self
            .slices
            .iter()
            .filter(|source| source.start < end && source.end_exclusive > offset)
        {
            let overlap_start = source.start.max(offset);
            let overlap_end = source.end_exclusive.min(end);
            let start = overlap_start - offset;
            let end_exclusive = overlap_end - offset;
            let projection = source.projection.advance(overlap_start - source.start);
            let timing = source.timing.advance(overlap_start - source.start)?;
            match slices.last_mut() {
                Some(last)
                    if last.end_exclusive == start
                        && timing.can_follow(&last.timing, last.end_exclusive - last.start)
                        && projection
                            .can_follow(&last.projection, last.end_exclusive - last.start) =>
                {
                    last.end_exclusive = end_exclusive;
                }
                _ => slices.push(StructuralSourceRangeSlice {
                    start,
                    end_exclusive,
                    timing,
                    projection,
                }),
            }
        }

        let sliced = Self {
            recurrence: self.recurrence.clone(),
            structural_ordinal,
            descriptor_offset,
            len,
            slices: slices.into(),
            completion_table_signature: Arc::clone(&self.completion_table_signature),
            completion_locus_signature: Arc::clone(&self.completion_locus_signature),
        };
        sliced.validate()?;
        Ok(sliced)
    }

    pub(crate) fn at(&self, offset: u64) -> Result<StructuralSourceWitness, EngineV2Error> {
        self.validate()?;
        if offset >= self.len {
            return Err(recurrence_invariant(
                "structural source-range offset is outside the issued range",
            ));
        }
        let slice = self
            .slices
            .iter()
            .find(|slice| slice.start <= offset && offset < slice.end_exclusive)
            .ok_or_else(|| {
                recurrence_invariant("structural source range has incomplete slice coverage")
            })?;
        Ok(StructuralSourceWitness {
            recurrence: self.recurrence.clone(),
            structural_ordinal: self.structural_ordinal.checked_add(offset).ok_or(
                EngineV2Error::IdentityOverflow("structural source-range ordinal"),
            )?,
            descriptor_offset: self.descriptor_offset.checked_add(offset).ok_or(
                EngineV2Error::IdentityOverflow("structural source-range descriptor offset"),
            )?,
            enqueued_at: slice.timing.at(offset - slice.start)?,
            binding_hint: slice
                .projection
                .advance(offset - slice.start)
                .binding_hint(),
            completion_table_signature: Arc::clone(&self.completion_table_signature),
            completion_locus_signature: Arc::clone(&self.completion_locus_signature),
        })
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        let expected_descriptor_offset = self
            .structural_ordinal
            .checked_sub(self.recurrence.family.domain_start())
            .ok_or_else(|| {
                recurrence_invariant("structural source range precedes its structural family")
            })?;
        if self.len == 0
            || self.structural_ordinal.checked_add(self.len).is_none()
            || self.descriptor_offset.checked_add(self.len).is_none()
            || self.descriptor_offset != expected_descriptor_offset
            || self.slices.is_empty()
            || self.completion_table_signature.is_empty()
            || self.completion_locus_signature.is_empty()
        {
            return Err(recurrence_invariant(
                "structural source range has invalid signed or coordinate authority",
            ));
        }

        let mut expected_start = 0_u64;
        let mut previous_time = None;
        for slice in self.slices.iter() {
            slice.timing.validate()?;
            let first = slice.timing.at(0)?;
            let last = slice.timing.at(slice.end_exclusive - slice.start - 1)?;
            if slice.start != expected_start
                || slice.start >= slice.end_exclusive
                || slice.end_exclusive > self.len
                || previous_time.is_some_and(|time| first < time)
            {
                return Err(recurrence_invariant(
                    "structural source-range slices are not a canonical partition",
                ));
            }
            slice.projection.validate()?;
            expected_start = slice.end_exclusive;
            previous_time = Some(last);
        }
        if expected_start != self.len
            || self.slices.windows(2).any(|pair| {
                pair[1]
                    .timing
                    .can_follow(&pair[0].timing, pair[0].end_exclusive - pair[0].start)
                    && pair[1]
                        .projection
                        .can_follow(&pair[0].projection, pair[0].end_exclusive - pair[0].start)
            })
        {
            return Err(recurrence_invariant(
                "structural source range has incomplete or unmerged slice coverage",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn slice_count(&self) -> usize {
        self.slices.len()
    }

    #[cfg(test)]
    pub(crate) fn resident_slice_count(&self) -> usize {
        self.slices.len()
    }
}

impl StructuralBindingProvenance {
    pub(crate) fn unbound() -> Self {
        Self {
            direct_allocations: Arc::new([]),
            ownership: None,
        }
    }

    pub(crate) fn direct(allocations: Vec<Allocation>) -> Self {
        Self {
            direct_allocations: allocations.into(),
            ownership: None,
        }
    }

    pub(crate) fn owned(
        key: OwnershipKey,
        owner_instance: InstanceId,
        allocations: Vec<Allocation>,
    ) -> Self {
        Self {
            direct_allocations: Arc::new([]),
            ownership: Some(StructuralOwnershipProvenance {
                key,
                owner_instance,
                allocations: allocations.into(),
            }),
        }
    }

    pub(crate) fn composite(
        direct_allocations: Vec<Allocation>,
        key: OwnershipKey,
        owner_instance: InstanceId,
        ownership_allocations: Vec<Allocation>,
    ) -> Self {
        Self {
            direct_allocations: direct_allocations.into(),
            ownership: Some(StructuralOwnershipProvenance {
                key,
                owner_instance,
                allocations: ownership_allocations.into(),
            }),
        }
    }

    pub(crate) fn direct_allocations(&self) -> &[Allocation] {
        self.direct_allocations.as_ref()
    }

    pub(crate) fn ownership(&self) -> Option<(&OwnershipKey, InstanceId, &[Allocation])> {
        self.ownership.as_ref().map(|ownership| {
            (
                &ownership.key,
                ownership.owner_instance,
                ownership.allocations.as_ref(),
            )
        })
    }

    pub(super) fn validate_for_instance(&self, instance: InstanceId) -> Result<(), EngineV2Error> {
        let mut ids = std::collections::BTreeSet::new();
        let direct_is_canonical = self
            .direct_allocations
            .iter()
            .all(|allocation| allocation.instance == instance && ids.insert(allocation.id));
        let ownership_is_canonical = self.ownership.as_ref().is_none_or(|ownership| {
            !ownership.allocations.is_empty()
                && ownership.allocations.iter().all(|allocation| {
                    allocation.instance == ownership.owner_instance && ids.insert(allocation.id)
                })
        });
        if !direct_is_canonical || !ownership_is_canonical {
            return Err(recurrence_invariant(
                "structural lifecycle binding provenance is noncanonical",
            ));
        }
        Ok(())
    }
}

impl StructuralLifecycleWitness {
    pub(crate) fn queued(
        source: StructuralSourceWitness,
        descriptor: &StructuralFamilyDescriptor,
        enqueued_at: Tick,
    ) -> Result<Self, EngineV2Error> {
        if source.recurrence.family != StructuralFamilyKey::from_descriptor(descriptor)
            || source.completion_table_signature.is_empty()
            || source.completion_locus_signature.is_empty()
            || source.enqueued_at != enqueued_at
        {
            return Err(recurrence_invariant(
                "structural lifecycle source belongs to a different family authority",
            ));
        }
        let instance = descriptor.instances().at(source.descriptor_offset)?;
        let binding_formula_signature: Arc<[u8]> =
            descriptor.binding().normalized_signature().into();
        if binding_formula_signature.is_empty() {
            return Err(recurrence_invariant(
                "structural lifecycle has no signed binding authority",
            ));
        }
        Ok(Self {
            instance,
            source,
            enqueued_at,
            binding_formula_signature,
            phase: StructuralLifecyclePhase::Queued,
        })
    }

    pub(crate) const fn instance(&self) -> InstanceId {
        self.instance
    }

    pub(crate) const fn source(&self) -> &StructuralSourceWitness {
        &self.source
    }

    pub(crate) const fn enqueued_at(&self) -> Tick {
        self.enqueued_at
    }

    pub(crate) const fn is_queued(&self) -> bool {
        matches!(self.phase, StructuralLifecyclePhase::Queued)
    }

    pub(crate) fn running_allocations(&self) -> Option<&[Allocation]> {
        match &self.phase {
            StructuralLifecyclePhase::Queued => None,
            StructuralLifecyclePhase::Running { binding } => Some(binding.direct_allocations()),
        }
    }

    pub(crate) fn binding_provenance(&self) -> Option<&StructuralBindingProvenance> {
        match &self.phase {
            StructuralLifecyclePhase::Queued => None,
            StructuralLifecyclePhase::Running { binding } => Some(binding),
        }
    }

    pub(crate) fn start(
        &self,
        binding: StructuralBindingProvenance,
    ) -> Result<Self, EngineV2Error> {
        if !self.is_queued() {
            return Err(recurrence_invariant(
                "structural lifecycle start requires queued source ownership",
            ));
        }
        binding.validate_for_instance(self.instance)?;
        let mut running = self.clone();
        running.phase = StructuralLifecyclePhase::Running { binding };
        Ok(running)
    }

    pub(crate) fn rebind(
        &self,
        binding: StructuralBindingProvenance,
    ) -> Result<Self, EngineV2Error> {
        if self.is_queued() {
            return Err(recurrence_invariant(
                "structural lifecycle rebind requires running source ownership",
            ));
        }
        binding.validate_for_instance(self.instance)?;
        let mut running = self.clone();
        running.phase = StructuralLifecyclePhase::Running { binding };
        Ok(running)
    }

    pub(super) fn validate_against(
        &self,
        descriptor: &StructuralFamilyDescriptor,
        table: &CompletionLocusTable,
        state: &StructuralRecurrenceState,
    ) -> Result<(), EngineV2Error> {
        if self.instance != descriptor.instances().at(self.source.descriptor_offset)?
            || self.source.recurrence.family != StructuralFamilyKey::from_descriptor(descriptor)
            || self.source.structural_ordinal
                != self
                    .source
                    .recurrence
                    .family
                    .domain_start()
                    .checked_add(self.source.descriptor_offset)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "structural lifecycle ordinal",
                    ))?
            || self.binding_formula_signature.as_ref()
                != descriptor.binding().normalized_signature()
            || self.source.completion_table_signature.as_ref() != table.signature()
            || self.source.completion_locus_signature.as_ref() != state.locus().signature()
            || self.source.recurrence != *state.key()
        {
            return Err(recurrence_invariant(
                "structural lifecycle witness diverges from retained source authority",
            ));
        }
        let local = self
            .source
            .structural_ordinal
            .checked_sub(state.band_start())
            .filter(|local| *local < state.locus().domain().len())
            .ok_or_else(|| {
                recurrence_invariant(
                    "structural lifecycle witness is outside retained recurrence authority",
                )
            })?;
        if !state.is_issued_local(local)? {
            return Err(recurrence_invariant(
                "recurrence progress and structural lifecycle promotions are not bijective: lifecycle witness does not own an issued coordinate",
            ));
        }
        if let Some(binding) = self.binding_provenance() {
            binding.validate_for_instance(self.instance)?;
        }
        Ok(())
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"SLW2");
        bytes.extend_from_slice(&self.instance.0.to_le_bytes());
        self.source.recurrence.family.append_signature(bytes);
        bytes.extend_from_slice(&self.source.recurrence.cursor.0.to_le_bytes());
        bytes.extend_from_slice(&self.source.recurrence.band_index.to_le_bytes());
        bytes.extend_from_slice(&self.source.structural_ordinal.to_le_bytes());
        bytes.extend_from_slice(&self.source.descriptor_offset.to_le_bytes());
        bytes.extend_from_slice(&self.source.enqueued_at.raw().to_le_bytes());
        append_resource_option(bytes, self.source.binding_hint);
        append_bytes(bytes, self.source.completion_table_signature.as_ref());
        append_bytes(bytes, self.source.completion_locus_signature.as_ref());
        bytes.extend_from_slice(&self.enqueued_at.raw().to_le_bytes());
        append_bytes(bytes, self.binding_formula_signature.as_ref());
        match &self.phase {
            StructuralLifecyclePhase::Queued => bytes.push(0),
            StructuralLifecyclePhase::Running { binding } => {
                bytes.push(1);
                bytes.extend_from_slice(&(binding.direct_allocations.len() as u64).to_le_bytes());
                for allocation in binding.direct_allocations.iter() {
                    allocation.append_signature(bytes);
                }
                match &binding.ownership {
                    None => bytes.push(0),
                    Some(ownership) => {
                        bytes.push(1);
                        bytes.extend_from_slice(&ownership.key.job.0.to_le_bytes());
                        ownership.key.scope.append_signature(bytes);
                        bytes.extend_from_slice(&ownership.key.device.0.to_le_bytes());
                        bytes.extend_from_slice(&ownership.owner_instance.0.to_le_bytes());
                        bytes
                            .extend_from_slice(&(ownership.allocations.len() as u64).to_le_bytes());
                        for allocation in ownership.allocations.iter() {
                            allocation.append_signature(bytes);
                        }
                    }
                }
            }
        }
    }
}
