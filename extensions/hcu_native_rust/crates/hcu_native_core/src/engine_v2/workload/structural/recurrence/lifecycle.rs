use super::{
    append_bytes, append_completion_outcome, append_resource_option, recurrence_invariant,
    CompletionLocusTable, ConstructionContext, EngineV2Error, InstanceId, Program,
    ResolvedCompletionOutcome, StructuralContinuationEdit, StructuralContinuationWitness,
    StructuralFamilyDescriptor, StructuralFamilyKey, StructuralLifecycleEdit,
    StructuralLifecycleWitness, StructuralRecurrenceState, StructuralSourceWitness,
};

impl StructuralLifecycleEdit {
    pub(crate) fn insert(after: StructuralLifecycleWitness) -> Self {
        Self {
            instance: after.instance,
            before: None,
            after: Some(after),
        }
    }

    pub(crate) fn replace(
        before: StructuralLifecycleWitness,
        after: StructuralLifecycleWitness,
    ) -> Result<Self, EngineV2Error> {
        let edit = Self {
            instance: before.instance,
            before: Some(before),
            after: Some(after),
        };
        edit.validate()?;
        Ok(edit)
    }

    pub(crate) fn remove(before: StructuralLifecycleWitness) -> Self {
        Self {
            instance: before.instance,
            before: Some(before),
            after: None,
        }
    }

    pub(crate) const fn instance(&self) -> InstanceId {
        self.instance
    }

    pub(crate) const fn endpoints(
        &self,
    ) -> (
        &Option<StructuralLifecycleWitness>,
        &Option<StructuralLifecycleWitness>,
    ) {
        (&self.before, &self.after)
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        if self
            .before
            .as_ref()
            .is_some_and(|witness| witness.instance != self.instance)
            || self
                .after
                .as_ref()
                .is_some_and(|witness| witness.instance != self.instance)
        {
            return Err(recurrence_invariant(
                "structural lifecycle edit key disagrees with its endpoint",
            ));
        }
        match (&self.before, &self.after) {
            (None, Some(after)) if after.is_queued() => Ok(()),
            (Some(before), Some(after))
                if before.is_queued()
                    && after.running_allocations().is_some()
                    && before.instance == after.instance
                    && before.source == after.source
                    && before.enqueued_at == after.enqueued_at
                    && before.binding_formula_signature == after.binding_formula_signature =>
            {
                Ok(())
            }
            (Some(before), Some(after))
                if before.running_allocations().is_some()
                    && after.running_allocations().is_some()
                    && before.instance == after.instance
                    && before.source == after.source
                    && before.enqueued_at == after.enqueued_at
                    && before.binding_formula_signature == after.binding_formula_signature =>
            {
                Ok(())
            }
            (Some(before), None)
                if before.running_allocations().is_some() || before.is_queued() =>
            {
                Ok(())
            }
            _ => Err(recurrence_invariant(
                "structural lifecycle edit violates queued-running-completion order",
            )),
        }
    }
}

impl StructuralContinuationWitness {
    pub(super) fn new(
        lifecycle: &StructuralLifecycleWitness,
        outcome: ResolvedCompletionOutcome,
        refill_bound: u32,
        retain_terminal_handoff: bool,
    ) -> Result<Option<Self>, EngineV2Error> {
        if refill_bound == 0 {
            return Err(recurrence_invariant(
                "structural continuation requires a positive refill bound",
            ));
        }
        if matches!(outcome, ResolvedCompletionOutcome::Terminal) && !retain_terminal_handoff {
            return Ok(None);
        }
        Ok(Some(Self {
            instance: lifecycle.instance,
            source: lifecycle.source.clone(),
            outcome,
            refill_bound,
        }))
    }

    pub(crate) const fn instance(&self) -> InstanceId {
        self.instance
    }

    pub(crate) const fn source(&self) -> &StructuralSourceWitness {
        &self.source
    }

    pub(crate) const fn outcome(&self) -> &ResolvedCompletionOutcome {
        &self.outcome
    }

    pub(crate) const fn refill_bound(&self) -> u32 {
        self.refill_bound
    }

    pub(super) fn occupies_live_window(&self) -> bool {
        !matches!(self.outcome, ResolvedCompletionOutcome::Terminal)
    }

    pub(super) fn validate_against(
        &self,
        descriptor: &StructuralFamilyDescriptor,
        table: &CompletionLocusTable,
        state: &StructuralRecurrenceState,
        program: &Program,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        if self.instance != descriptor.instances().at(self.source.descriptor_offset)?
            || self.source.recurrence.family != StructuralFamilyKey::from_descriptor(descriptor)
            || self.source.recurrence != *state.key()
            || self.source.completion_table_signature.as_ref() != table.signature()
            || self.source.completion_locus_signature.as_ref() != state.locus().signature()
            || !state.is_retired_source(&self.source)?
        {
            return Err(recurrence_invariant(
                "structural continuation diverges from retired source authority",
            ));
        }
        let resolved = table
            .validated(program, descriptor, context)?
            .lookup(self.source.structural_ordinal, context)?;
        if resolved != self.outcome || self.refill_bound == 0 {
            return Err(recurrence_invariant(
                "structural continuation diverges from its signed completion locus",
            ));
        }
        Ok(())
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"SCW2");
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
        append_completion_outcome(bytes, &self.outcome);
        bytes.extend_from_slice(&self.refill_bound.to_le_bytes());
    }
}

impl StructuralContinuationEdit {
    pub(crate) fn insert(after: StructuralContinuationWitness) -> Self {
        Self {
            instance: after.instance,
            before: None,
            after: Some(after),
        }
    }

    pub(crate) fn remove(before: StructuralContinuationWitness) -> Self {
        Self {
            instance: before.instance,
            before: Some(before),
            after: None,
        }
    }

    pub(crate) const fn instance(&self) -> InstanceId {
        self.instance
    }

    pub(crate) const fn endpoints(
        &self,
    ) -> (
        &Option<StructuralContinuationWitness>,
        &Option<StructuralContinuationWitness>,
    ) {
        (&self.before, &self.after)
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        if self
            .before
            .as_ref()
            .is_some_and(|witness| witness.instance != self.instance)
            || self
                .after
                .as_ref()
                .is_some_and(|witness| witness.instance != self.instance)
        {
            return Err(recurrence_invariant(
                "structural continuation edit key disagrees with its endpoint",
            ));
        }
        match (&self.before, &self.after) {
            (None, Some(_)) | (Some(_), None) => Ok(()),
            _ => Err(recurrence_invariant(
                "structural continuation edit must be an immutable insert or remove",
            )),
        }
    }
}
