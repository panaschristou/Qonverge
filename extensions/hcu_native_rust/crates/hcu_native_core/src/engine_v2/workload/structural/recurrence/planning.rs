#[cfg(test)]
use super::{record_structural_recurrence_footprint, StructuralSourceRangeWitness};
use super::{
    directed_endpoints, directional, recurrence_invariant, resident_structural_authority, Arc,
    BTreeSet, ConstructionContext, CursorId, EngineV2Error, InstanceId, MaterializationLimits,
    Program, ResolvedCompletionOutcome, ResourceId, StructuralCompletionTableEdit,
    StructuralContinuationEdit, StructuralContinuationWitness, StructuralFallbackStore,
    StructuralFamilyKey, StructuralFamilyStore, StructuralFrontierPlan, StructuralLifecycleEdit,
    StructuralLifecycleJournalProjection, StructuralLifecycleWitness, StructuralReadyExposure,
    StructuralRecurrenceEdit, StructuralRecurrenceKey, StructuralRecurrenceStore,
    StructuralRetirementPlan, StructuralSourceWitness, Tick,
};

impl StructuralRecurrenceStore {
    #[cfg(test)]
    pub(crate) fn plan_issue(
        &self,
        key: &StructuralRecurrenceKey,
    ) -> Result<(StructuralRecurrenceEdit, StructuralSourceWitness), EngineV2Error> {
        let before = self.states.get(key).cloned().ok_or_else(|| {
            recurrence_invariant("structural promotion has no recurrence authority")
        })?;
        let table = self.completion_tables.get(&key.family).ok_or_else(|| {
            recurrence_invariant("structural promotion has no completion authority")
        })?;
        let (after, witness) = before.issue_next_with_table(table.signature().into())?;
        Ok((StructuralRecurrenceEdit::replace(before, after)?, witness))
    }

    #[cfg(test)]
    pub(crate) fn plan_issue_at(
        &self,
        key: &StructuralRecurrenceKey,
        structural_ordinal: u64,
    ) -> Result<(StructuralRecurrenceEdit, StructuralSourceWitness), EngineV2Error> {
        let before = self.states.get(key).cloned().ok_or_else(|| {
            recurrence_invariant("structural promotion has no recurrence authority")
        })?;
        let table = self.completion_tables.get(&key.family).ok_or_else(|| {
            recurrence_invariant("structural promotion has no completion authority")
        })?;
        let (after, witness) =
            before.issue_at_with_table(structural_ordinal, Arc::from(table.signature()))?;
        Ok((StructuralRecurrenceEdit::replace(before, after)?, witness))
    }

    #[cfg(test)]
    pub(crate) fn plan_issue_range(
        &self,
        key: &StructuralRecurrenceKey,
        count: u64,
    ) -> Result<(StructuralRecurrenceEdit, StructuralSourceRangeWitness), EngineV2Error> {
        let before = self.states.get(key).cloned().ok_or_else(|| {
            recurrence_invariant("structural range promotion has no recurrence authority")
        })?;
        let table = self.completion_tables.get(&key.family).ok_or_else(|| {
            recurrence_invariant("structural range promotion has no completion authority")
        })?;
        let (after, witness) =
            before.issue_prefix_with_table(count, Arc::from(table.signature()))?;
        Ok((StructuralRecurrenceEdit::replace(before, after)?, witness))
    }

    #[cfg(test)]
    pub(crate) fn plan_exposure(
        &self,
        key: &StructuralRecurrenceKey,
        exposure: StructuralReadyExposure,
        enqueued_at: Tick,
    ) -> Result<StructuralRecurrenceEdit, EngineV2Error> {
        let before = self.states.get(key).cloned().ok_or_else(|| {
            recurrence_invariant("structural exposure has no recurrence authority")
        })?;
        let after = before.expose_with_projection(exposure, enqueued_at)?;
        StructuralRecurrenceEdit::replace(before, after)
    }

    pub(crate) fn plan_refill<F>(
        &self,
        family: &StructuralFamilyKey,
        cursor: CursorId,
        max_in_flight: u32,
        enqueued_at: Tick,
        mut project_exposure: F,
    ) -> Result<StructuralFrontierPlan, EngineV2Error>
    where
        F: FnMut(u64) -> Result<StructuralReadyExposure, EngineV2Error>,
    {
        if max_in_flight == 0 {
            return Err(recurrence_invariant(
                "structural refill requires a positive live-window bound",
            ));
        }
        let start = StructuralRecurrenceKey::new(*family, cursor, 0);
        let end = StructuralRecurrenceKey::new(*family, cursor, u32::MAX);
        let table = self
            .completion_tables
            .get(family)
            .ok_or_else(|| recurrence_invariant("structural refill has no completion authority"))?;
        let table_signature: Arc<[u8]> = Arc::from(table.signature());
        let mut states = self
            .states
            .range(start.clone()..=end.clone())
            .map(|(_, state)| state.clone())
            .collect::<Vec<_>>();
        if states.is_empty() {
            return Err(recurrence_invariant(
                "structural refill has no recurrence authority",
            ));
        }

        let mut active = self
            .continuations
            .values()
            .filter(|witness| {
                witness.occupies_live_window()
                    && witness.source().family() == family
                    && witness.source().recurrence().cursor() == cursor
            })
            .try_fold(0_u64, |total, _| {
                total.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
                    "structural live-window count",
                ))
            })?;
        for state in &states {
            active = active.checked_add(state.logical_active_len()).ok_or(
                EngineV2Error::IdentityOverflow("structural live-window count"),
            )?;
        }
        let bound = u64::from(max_in_flight);
        if active > bound {
            return Err(recurrence_invariant(
                "structural live witnesses exceed the cursor's certified window",
            ));
        }

        let mut plan = StructuralFrontierPlan::default();
        let mut remaining = bound - active;
        for state in &mut states {
            if remaining == 0 {
                break;
            }
            let expose = remaining.min(state.unexposed_len());
            if expose == 0 {
                continue;
            }
            let before = state.clone();
            let exposure = project_exposure(expose)?;
            if exposure.len() != expose {
                return Err(recurrence_invariant(
                    "structural refill projection has the wrong cardinality",
                ));
            }
            let after = before.expose_with_projection(exposure, enqueued_at)?;
            plan.exposure_edits
                .push(StructuralRecurrenceEdit::replace(before, after.clone())?);
            *state = after;
            remaining -= expose;
        }

        let queued = self
            .lifecycles
            .values()
            .filter(|lifecycle| lifecycle.is_queued())
            .map(|lifecycle| lifecycle.source().recurrence().clone())
            .collect::<BTreeSet<_>>();
        for state in states {
            if state.virtual_ready_len() == 0 || queued.contains(state.key()) {
                continue;
            }
            let (after, witness) = state.issue_next_with_table(Arc::clone(&table_signature))?;
            plan.issues
                .push((StructuralRecurrenceEdit::replace(state, after)?, witness));
        }
        Ok(plan)
    }

    pub(crate) fn plan_promote_ready_head(
        &self,
        running_instance: InstanceId,
    ) -> Result<Option<(StructuralRecurrenceEdit, StructuralSourceWitness)>, EngineV2Error> {
        let Some(lifecycle) = self.lifecycles.get(&running_instance) else {
            return Ok(None);
        };
        if lifecycle.is_queued() {
            return Err(recurrence_invariant(
                "structural successor promotion requires a running lifecycle",
            ));
        }
        let key = lifecycle.source().recurrence();
        if self
            .lifecycles
            .values()
            .any(|candidate| candidate.is_queued() && candidate.source().recurrence() == key)
        {
            return Ok(None);
        }
        let before = self.states.get(key).cloned().ok_or_else(|| {
            recurrence_invariant("structural successor promotion has no recurrence authority")
        })?;
        if before.virtual_ready_len() == 0 {
            return Ok(None);
        }
        let table = self.completion_tables.get(&key.family).ok_or_else(|| {
            recurrence_invariant("structural successor promotion has no completion authority")
        })?;
        let (after, witness) = before.issue_next_with_table(Arc::from(table.signature()))?;
        Ok(Some((
            StructuralRecurrenceEdit::replace(before, after)?,
            witness,
        )))
    }

    pub(crate) fn ready_multiplicity(&self, instance: InstanceId) -> Result<u64, EngineV2Error> {
        let Some(lifecycle) = self.lifecycles.get(&instance) else {
            return Ok(1);
        };
        if !lifecycle.is_queued() {
            return Err(recurrence_invariant(
                "ready structural multiplicity requires a queued lifecycle",
            ));
        }
        let key = lifecycle.source().recurrence();
        let state = self.states.get(key).ok_or_else(|| {
            recurrence_invariant("ready structural multiplicity has no recurrence authority")
        })?;
        if state.virtual_ready_len() == 0 {
            return Ok(1);
        }
        let representative = self
            .lifecycles
            .values()
            .filter(|candidate| candidate.is_queued() && candidate.source().recurrence() == key)
            .min_by_key(|candidate| {
                (
                    candidate.source().structural_ordinal(),
                    candidate.instance().0,
                )
            })
            .ok_or_else(|| {
                recurrence_invariant(
                    "ready structural multiplicity has no queued recurrence representative",
                )
            })?;
        if representative.instance() != instance {
            return Ok(1);
        }
        state
            .virtual_ready_len()
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural ready multiplicity",
            ))
    }

    pub(crate) fn virtual_ready_resource_len(
        &self,
        resource: ResourceId,
    ) -> Result<u64, EngineV2Error> {
        self.states.values().try_fold(0_u64, |total, state| {
            state
                .virtual_ready_resource_len(resource)?
                .checked_add(total)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural virtual resource queue length",
                ))
        })
    }

    pub(crate) fn plan_retire_lifecycle(
        &self,
        instance: InstanceId,
        families: &StructuralFamilyStore,
        fallbacks: &StructuralFallbackStore,
        program: &Program,
    ) -> Result<Option<StructuralRetirementPlan>, EngineV2Error> {
        let Some(lifecycle) = self.lifecycles.get(&instance).cloned() else {
            return Ok(None);
        };
        if lifecycle.running_allocations().is_none() {
            return Err(recurrence_invariant(
                "structural completion requires running lifecycle authority",
            ));
        }
        let before = self
            .states
            .get(lifecycle.source().recurrence())
            .cloned()
            .ok_or_else(|| {
                recurrence_invariant("structural completion has no recurrence authority")
            })?;
        let after = before.retire(lifecycle.source())?;
        let family = *lifecycle.source().family();
        let (descriptor, authority_source) =
            resident_structural_authority(families, fallbacks, &family)?.ok_or_else(|| {
                recurrence_invariant("structural completion has no family authority")
            })?;
        let table = self.completion_tables.get(&family).ok_or_else(|| {
            recurrence_invariant("structural completion has no completion authority")
        })?;
        if lifecycle.source().completion_table_signature() != table.signature() {
            return Err(recurrence_invariant(
                "structural completion has stale or forged signed table authority",
            ));
        }
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let outcome = table
            .validated(program, descriptor, &context)?
            .lookup(lifecycle.source().structural_ordinal(), &context)?;
        let refill_bound = self.live_window_bound(lifecycle.source())?;
        let retain_terminal_handoff = matches!(outcome, ResolvedCompletionOutcome::Terminal)
            && self.lifecycle_has_pending_materialization(instance);
        let continuation = StructuralContinuationWitness::new(
            &lifecycle,
            outcome.clone(),
            refill_bound,
            retain_terminal_handoff,
        )?;
        #[cfg(test)]
        if continuation
            .as_ref()
            .is_some_and(|witness| matches!(witness.outcome(), ResolvedCompletionOutcome::Terminal))
        {
            record_structural_recurrence_footprint(|footprint| {
                footprint.terminal_handoffs_planned += 1;
                if footprint.terminal_handoffs_planned == 1 {
                    footprint.terminal_handoff_min_refill_bound = refill_bound;
                    footprint.terminal_handoff_max_refill_bound = refill_bound;
                } else {
                    footprint.terminal_handoff_min_refill_bound = footprint
                        .terminal_handoff_min_refill_bound
                        .min(refill_bound);
                    footprint.terminal_handoff_max_refill_bound = footprint
                        .terminal_handoff_max_refill_bound
                        .max(refill_bound);
                }
            });
        }
        let terminal_family = self
            .lifecycle_counts
            .get(&family)
            .copied()
            .is_some_and(|count| count == 1)
            && continuation.is_none()
            && self.continuation_counts.get(&family).copied().unwrap_or(0) == 0
            && self
                .states
                .iter()
                .filter(|(key, _)| key.family == family)
                .all(|(key, state)| {
                    if key == lifecycle.source().recurrence() {
                        after.is_exhausted()
                    } else {
                        state.is_exhausted()
                    }
                });

        let mut recurrence_edits = vec![StructuralRecurrenceEdit::replace(before, after.clone())?];
        let (completion_table_edit, terminal_source) = if terminal_family {
            recurrence_edits.push(StructuralRecurrenceEdit::remove(after));
            for (key, state) in &self.states {
                if key.family == family && key != lifecycle.source().recurrence() {
                    recurrence_edits.push(StructuralRecurrenceEdit::remove(state.clone()));
                }
            }
            let table = self
                .completion_tables
                .get(&family)
                .cloned()
                .ok_or_else(|| {
                    recurrence_invariant(
                        "terminal structural retirement has no completion authority",
                    )
                })?;
            (
                Some(StructuralCompletionTableEdit::remove(family, table)),
                Some((family, authority_source)),
            )
        } else {
            (None, None)
        };

        Ok(Some(StructuralRetirementPlan {
            recurrence_edits,
            lifecycle_edit: StructuralLifecycleEdit::remove(lifecycle),
            continuation_edit: continuation.map(StructuralContinuationEdit::insert),
            completion_table_edit,
            terminal_source,
            outcome,
        }))
    }

    #[cfg(test)]
    pub(crate) fn lifecycle_count(&self) -> usize {
        self.lifecycles.len()
    }

    pub(crate) fn lifecycle_has_pending_materialization(&self, instance: InstanceId) -> bool {
        let Some(lifecycle) = self.lifecycles.get(&instance) else {
            return false;
        };
        let family = lifecycle.source().family();
        let cursor = lifecycle.source().recurrence().cursor();
        self.states.values().any(|state| {
            state.key().family() == family
                && state.key().cursor() == cursor
                && state.issued < state.locus().domain().len()
        })
    }

    pub(super) fn live_window_bound(
        &self,
        source: &StructuralSourceWitness,
    ) -> Result<u32, EngineV2Error> {
        let family = source.family();
        let cursor = source.recurrence().cursor();
        let active_states = self
            .states
            .values()
            .filter(|state| state.key().family() == family && state.key().cursor() == cursor)
            .try_fold(0_u64, |total, state| {
                total.checked_add(state.logical_active_len()).ok_or(
                    EngineV2Error::IdentityOverflow("structural live-window bound"),
                )
            })?;
        let (active_continuations, retained_refill_bound) = self
            .continuations
            .values()
            .filter(|witness| {
                witness.source().family() == family
                    && witness.source().recurrence().cursor() == cursor
            })
            .try_fold((0_u64, 0_u64), |(active, bound), witness| {
                let active = if witness.occupies_live_window() {
                    active
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow(
                            "structural live-window bound",
                        ))?
                } else {
                    active
                };
                Ok::<_, EngineV2Error>((active, bound.max(u64::from(witness.refill_bound()))))
            })?;
        let live = active_states.checked_add(active_continuations).ok_or(
            EngineV2Error::IdentityOverflow("structural live-window bound"),
        )?;
        let bound = live.max(retained_refill_bound);
        u32::try_from(bound)
            .map_err(|_| EngineV2Error::IdentityOverflow("structural live-window bound"))
    }

    #[cfg(test)]
    pub(crate) fn continuation_count(&self) -> usize {
        self.continuations.len()
    }

    pub(crate) fn continuation(
        &self,
        instance: InstanceId,
    ) -> Option<&StructuralContinuationWitness> {
        self.continuations.get(&instance)
    }

    pub(crate) fn lifecycle(&self, instance: InstanceId) -> Option<&StructuralLifecycleWitness> {
        self.lifecycles.get(&instance)
    }

    pub(crate) fn lifecycles(&self) -> impl Iterator<Item = &StructuralLifecycleWitness> {
        self.lifecycles.values()
    }

    pub(crate) fn projected_lifecycle(
        &self,
        edits: &[StructuralLifecycleEdit],
        instance: InstanceId,
        applying: bool,
    ) -> Result<Option<StructuralLifecycleWitness>, EngineV2Error> {
        Ok(self
            .project_lifecycle_journal(edits, instance, applying)?
            .endpoint)
    }

    pub(crate) fn projected_member_is_retired(
        &self,
        edits: &[StructuralRecurrenceEdit],
        family: &StructuralFamilyKey,
        ordinal: u64,
        applying: bool,
    ) -> Result<bool, EngineV2Error> {
        let mut keys = self
            .states
            .keys()
            .filter(|key| key.family() == family)
            .cloned()
            .collect::<BTreeSet<_>>();
        keys.extend(
            edits
                .iter()
                .filter(|edit| edit.key().family() == family)
                .map(|edit| edit.key().clone()),
        );

        let mut retired = None;
        for key in keys {
            let mut current = self.states.get(&key).cloned();
            for edit in directional(edits, applying).filter(|edit| edit.key() == &key) {
                edit.validate()?;
                let (forward_before, forward_after) = edit.endpoints();
                let (before, after) = directed_endpoints(forward_before, forward_after, applying);
                if current.as_ref() != before {
                    return Err(recurrence_invariant(
                        "structural recurrence edit endpoint is stale or missing",
                    ));
                }
                current = after.cloned();
            }
            let Some(state) = current else {
                continue;
            };
            if !state.locus().domain().contains(ordinal) {
                continue;
            }
            if retired.is_some() {
                return Err(recurrence_invariant(
                    "projected structural recurrence bands overlap",
                ));
            }
            let local = ordinal.checked_sub(state.band_start()).ok_or_else(|| {
                recurrence_invariant("projected structural ordinal precedes its recurrence band")
            })?;
            retired = Some(state.retirements.is_retired(local)?);
        }
        Ok(retired.unwrap_or(false))
    }

    pub(crate) fn projected_running_lifecycle_retirement(
        &self,
        edits: &[StructuralLifecycleEdit],
        instance: InstanceId,
        applying: bool,
    ) -> Result<Option<StructuralLifecycleWitness>, EngineV2Error> {
        let projection = self.project_lifecycle_journal(edits, instance, applying)?;
        Ok(projection
            .endpoint
            .is_none()
            .then_some(projection.terminal_running)
            .flatten())
    }

    pub(crate) fn running_lifecycle_retirement_in_journal(
        &self,
        edits: &[StructuralLifecycleEdit],
        instance: InstanceId,
        applying: bool,
    ) -> Result<Option<StructuralLifecycleWitness>, EngineV2Error> {
        Ok(self
            .project_lifecycle_journal(edits, instance, applying)?
            .terminal_running)
    }

    pub(super) fn project_lifecycle_journal(
        &self,
        edits: &[StructuralLifecycleEdit],
        instance: InstanceId,
        applying: bool,
    ) -> Result<StructuralLifecycleJournalProjection, EngineV2Error> {
        let mut current = self.lifecycles.get(&instance).cloned();
        let mut terminal_running = None;
        for edit in directional(edits, applying).filter(|edit| edit.instance == instance) {
            edit.validate()?;
            let (forward_before, forward_after) = edit.endpoints();
            if let (Some(witness), None) = (forward_before.as_ref(), forward_after.as_ref()) {
                if witness.running_allocations().is_some()
                    && terminal_running.replace(witness.clone()).is_some()
                {
                    return Err(recurrence_invariant(
                        "structural lifecycle journal retires one instance more than once",
                    ));
                }
            }
            let (before, after) = directed_endpoints(forward_before, forward_after, applying);
            if current.as_ref() != before {
                return Err(recurrence_invariant(
                    "structural lifecycle edit endpoint is stale or missing",
                ));
            }
            current = after.cloned();
        }
        Ok(StructuralLifecycleJournalProjection {
            endpoint: current,
            terminal_running,
        })
    }
}
