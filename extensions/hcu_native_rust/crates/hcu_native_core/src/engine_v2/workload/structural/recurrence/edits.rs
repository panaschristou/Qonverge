use super::{
    recurrence_invariant, CompletionLocusTable, EngineV2Error, StructuralCompletionTableEdit,
    StructuralFamilyKey, StructuralRecurrenceEdit, StructuralRecurrenceKey,
    StructuralRecurrenceState,
};

impl StructuralCompletionTableEdit {
    pub(crate) fn insert(key: StructuralFamilyKey, after: CompletionLocusTable) -> Self {
        Self {
            key,
            before: None,
            after: Some(after),
        }
    }

    pub(crate) fn remove(key: StructuralFamilyKey, before: CompletionLocusTable) -> Self {
        Self {
            key,
            before: Some(before),
            after: None,
        }
    }

    pub(crate) const fn key(&self) -> &StructuralFamilyKey {
        &self.key
    }

    pub(crate) const fn endpoints(
        &self,
    ) -> (&Option<CompletionLocusTable>, &Option<CompletionLocusTable>) {
        (&self.before, &self.after)
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        match (&self.before, &self.after) {
            (None, Some(_)) | (Some(_), None) => Ok(()),
            _ => Err(recurrence_invariant(
                "completion-table edit must be an immutable insert or remove",
            )),
        }
    }
}

impl StructuralRecurrenceEdit {
    pub(crate) fn insert(after: StructuralRecurrenceState) -> Self {
        Self {
            key: after.key().clone(),
            before: None,
            after: Some(after),
        }
    }

    pub(crate) fn replace(
        before: StructuralRecurrenceState,
        after: StructuralRecurrenceState,
    ) -> Result<Self, EngineV2Error> {
        after.validate_transition_from(&before)?;
        Ok(Self {
            key: before.key().clone(),
            before: Some(before),
            after: Some(after),
        })
    }

    pub(crate) fn remove(before: StructuralRecurrenceState) -> Self {
        Self {
            key: before.key().clone(),
            before: Some(before),
            after: None,
        }
    }

    pub(crate) const fn key(&self) -> &StructuralRecurrenceKey {
        &self.key
    }

    pub(crate) const fn is_administrative(&self) -> bool {
        self.before.is_none() || self.after.is_none()
    }

    pub(crate) const fn endpoints(
        &self,
    ) -> (
        &Option<StructuralRecurrenceState>,
        &Option<StructuralRecurrenceState>,
    ) {
        (&self.before, &self.after)
    }

    pub(crate) fn target(&self, applying: bool) -> Option<&StructuralRecurrenceState> {
        if applying {
            self.after.as_ref()
        } else {
            self.before.as_ref()
        }
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        for endpoint in [self.before.as_ref(), self.after.as_ref()]
            .into_iter()
            .flatten()
        {
            endpoint.validate()?;
            if endpoint.key() != &self.key {
                return Err(recurrence_invariant(
                    "recurrence edit key disagrees with its endpoint",
                ));
            }
        }
        match (&self.before, &self.after) {
            (None, Some(after)) if after.issued == 0 && after.retirements.retired_len() == 0 => {
                Ok(())
            }
            (Some(before), Some(after)) => after.validate_transition_from(before),
            (Some(before), None) if before.is_exhausted() => Ok(()),
            (None, None) => Err(recurrence_invariant(
                "recurrence edit has no endpoint authority",
            )),
            (None, Some(_)) => Err(recurrence_invariant(
                "recurrence insertion must begin with no issued or retired members",
            )),
            (Some(_), None) => Err(recurrence_invariant(
                "recurrence removal requires an exhausted band",
            )),
        }
    }
}
