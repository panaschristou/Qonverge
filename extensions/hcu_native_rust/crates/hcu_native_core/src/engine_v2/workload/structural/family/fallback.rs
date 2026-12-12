#[cfg(test)]
use super::record_structural_family_preflight;
use super::{
    fallback_edit_endpoints, family_invariant, insert_interval, locate_at,
    preflight_interval_insertion, remove_interval_exact, validate_descriptor_key,
    validate_interval_endpoint, validate_projected_frontiers,
    validate_source_against_cursor_journal, BTreeMap, BTreeSet, ConstructionContext, CursorId,
    CursorState, EngineV2Error, InstanceId, MaterializationLimits, Program, SequenceId,
    StructuralFallbackEdit, StructuralFallbackStore, StructuralFamilyKey, StructuralMemberLocator,
    StructuralSourceEnvelope,
};

impl StructuralFallbackStore {
    pub(crate) fn is_empty(&self) -> bool {
        self.sources.is_empty()
            && self.instance_intervals.is_empty()
            && self.scheduler_sequence_intervals.is_empty()
            && self.public_sequence_intervals.is_empty()
            && self.sources_by_cursor.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.sources.len()
    }

    pub(crate) fn get(&self, key: &StructuralFamilyKey) -> Option<&StructuralSourceEnvelope> {
        self.sources.get(key)
    }

    pub(crate) fn projected_get<'a>(
        &'a self,
        edits: &'a [StructuralFallbackEdit],
        key: &StructuralFamilyKey,
        applying: bool,
    ) -> Result<Option<&'a StructuralSourceEnvelope>, EngineV2Error> {
        let mut current = self.get(key);
        if applying {
            for edit in edits.iter().filter(|edit| &edit.key == key) {
                if current != edit.before.as_ref() {
                    return Err(family_invariant(
                        "structural fallback edit endpoint is stale or missing",
                    ));
                }
                current = edit.after.as_ref();
            }
        } else {
            for edit in edits.iter().rev().filter(|edit| &edit.key == key) {
                if current != edit.after.as_ref() {
                    return Err(family_invariant(
                        "structural fallback edit endpoint is stale or missing",
                    ));
                }
                current = edit.before.as_ref();
            }
        }
        Ok(current)
    }

    pub(crate) fn validate_projected_cursor_endpoint(
        &self,
        edits: &[StructuralFallbackEdit],
        applying: bool,
        cursor_id: CursorId,
        cursor: Option<&CursorState>,
        program: &Program,
    ) -> Result<bool, EngineV2Error> {
        let mut keys = self
            .sources_by_cursor
            .get(&cursor_id)
            .cloned()
            .unwrap_or_default();
        keys.extend(edits.iter().map(|edit| edit.key));
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let mut has_dependency = false;
        for key in keys {
            let Some(source) = self.projected_get(edits, &key, applying)? else {
                continue;
            };
            if source.cursor().id() != cursor_id {
                continue;
            }
            has_dependency = true;
            if cursor.is_some() {
                source.validate_persisted_against(program, cursor, &context)?;
            }
        }
        Ok(has_dependency)
    }

    pub(crate) fn validate_projected_reserved_frontiers(
        &self,
        edits: &[StructuralFallbackEdit],
        applying: bool,
        next_scheduler_sequence: SequenceId,
        next_public_sequence: SequenceId,
    ) -> Result<(), EngineV2Error> {
        let touched = edits.iter().map(|edit| edit.key).collect::<BTreeSet<_>>();
        let mut scheduler_end = self
            .scheduler_sequence_intervals
            .values()
            .rev()
            .find(|owner| !touched.contains(&owner.family))
            .map(|owner| owner.end_exclusive);
        let mut public_end = self
            .public_sequence_intervals
            .values()
            .rev()
            .find(|owner| !touched.contains(&owner.family))
            .map(|owner| owner.end_exclusive);
        for key in touched {
            let Some(source) = self.projected_get(edits, &key, applying)? else {
                continue;
            };
            scheduler_end = scheduler_end.max(Some(
                source.descriptor().scheduler_sequences().end_exclusive(),
            ));
            if let Some((_, public)) = source.descriptor().public_sequences() {
                public_end = public_end.max(Some(public.end_exclusive()));
            }
        }
        validate_projected_frontiers(
            scheduler_end,
            public_end,
            next_scheduler_sequence,
            next_public_sequence,
            "structural fallback scheduler sequence range exceeds its reserved frontier",
            "structural fallback public sequence range exceeds its reserved frontier",
        )
    }

    pub(crate) fn resident_cardinality(&self) -> usize {
        self.sources
            .len()
            .saturating_add(self.instance_intervals.len())
            .saturating_add(self.scheduler_sequence_intervals.len())
            .saturating_add(self.public_sequence_intervals.len())
            .saturating_add(self.sources_by_cursor.len())
            .saturating_add(
                self.sources_by_cursor
                    .values()
                    .map(BTreeSet::len)
                    .sum::<usize>(),
            )
    }

    pub(crate) fn locate_instance(&self, instance: InstanceId) -> Option<StructuralMemberLocator> {
        locate_at(&self.instance_intervals, instance, |value, start| {
            value.0.checked_sub(start.0)
        })
    }

    pub(crate) fn locate_scheduler_sequence(
        &self,
        sequence: SequenceId,
    ) -> Option<StructuralMemberLocator> {
        locate_at(
            &self.scheduler_sequence_intervals,
            sequence,
            |value, start| value.0.checked_sub(start.0),
        )
    }

    pub(crate) fn locate_public_sequence(
        &self,
        sequence: SequenceId,
    ) -> Option<StructuralMemberLocator> {
        locate_at(&self.public_sequence_intervals, sequence, |value, start| {
            value.0.checked_sub(start.0)
        })
    }

    pub(crate) fn reserved_instance_frontier(&self) -> Option<InstanceId> {
        self.instance_intervals
            .last_key_value()
            .map(|(_, owner)| owner.end_exclusive)
    }

    pub(crate) fn owner_of_instance(&self, instance: InstanceId) -> Option<StructuralFamilyKey> {
        self.locate_instance(instance)
            .map(StructuralMemberLocator::source)
    }

    pub(crate) fn owner_of_scheduler_sequence(
        &self,
        sequence: SequenceId,
    ) -> Option<StructuralFamilyKey> {
        self.locate_scheduler_sequence(sequence)
            .map(StructuralMemberLocator::source)
    }

    pub(crate) fn owner_of_public_sequence(
        &self,
        sequence: SequenceId,
    ) -> Option<StructuralFamilyKey> {
        self.locate_public_sequence(sequence)
            .map(StructuralMemberLocator::source)
    }

    pub(crate) fn validate_reserved_frontiers(
        &self,
        next_scheduler_sequence: SequenceId,
        next_public_sequence: SequenceId,
    ) -> Result<(), EngineV2Error> {
        if self
            .scheduler_sequence_intervals
            .iter()
            .next_back()
            .is_some_and(|(_, owner)| owner.end_exclusive > next_scheduler_sequence)
        {
            return Err(family_invariant(
                "structural fallback scheduler sequence range exceeds its reserved frontier",
            ));
        }
        if self
            .public_sequence_intervals
            .iter()
            .next_back()
            .is_some_and(|(_, owner)| owner.end_exclusive > next_public_sequence)
        {
            return Err(family_invariant(
                "structural fallback public sequence range exceeds its reserved frontier",
            ));
        }
        Ok(())
    }

    pub(crate) fn preflight_edits(
        &self,
        edits: &[StructuralFallbackEdit],
        applying: bool,
        program: &Program,
        cursors: &BTreeMap<CursorId, CursorState>,
        projected_cursors: &BTreeMap<CursorId, Option<CursorState>>,
        cursor_checkpoints: &BTreeMap<CursorId, Vec<CursorState>>,
    ) -> Result<(), EngineV2Error> {
        if edits.is_empty() {
            return Ok(());
        }
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let mut projected =
            BTreeMap::<StructuralFamilyKey, Option<StructuralSourceEnvelope>>::new();
        let mut preflight_edit = |edit: &StructuralFallbackEdit| -> Result<(), EngineV2Error> {
            #[cfg(test)]
            record_structural_family_preflight(|footprint| footprint.endpoint_checks += 1);
            let (before, after) = fallback_edit_endpoints(edit, applying);
            let current = projected
                .get(&edit.key)
                .cloned()
                .unwrap_or_else(|| self.sources.get(&edit.key).cloned());
            if current.as_ref() != before {
                return Err(family_invariant(
                    "structural fallback edit endpoint is stale or missing",
                ));
            }
            if before.is_some() && after.is_some() && before != after {
                return Err(family_invariant(
                    "structural fallback edit changes an immutable source envelope",
                ));
            }
            if let Some(source) = after {
                validate_descriptor_key(&edit.key, source.descriptor())?;
                #[cfg(test)]
                record_structural_family_preflight(|footprint| {
                    footprint.source_validations += 1;
                });
                validate_source_against_cursor_journal(
                    source,
                    program,
                    cursors,
                    projected_cursors,
                    cursor_checkpoints,
                    &context,
                )?;
            }
            projected.insert(edit.key, after.cloned());
            Ok(())
        };
        if applying {
            for edit in edits {
                preflight_edit(edit)?;
            }
        } else {
            for edit in edits.iter().rev() {
                preflight_edit(edit)?;
            }
        }

        let mut removed = BTreeSet::new();
        let mut insertions = Vec::with_capacity(projected.len());
        for (key, after) in &projected {
            let before = self.sources.get(key);
            if before == after.as_ref() {
                continue;
            }
            if let Some(source) = before {
                self.validate_touched_removal(key, source)?;
                removed.insert(*key);
            }
            if let Some(source) = after.as_ref() {
                insertions.push((*key, source));
            }
        }

        let mut local_instances = BTreeMap::new();
        let mut local_scheduler_sequences = BTreeMap::new();
        let mut local_public_sequences = BTreeMap::new();
        for (key, source) in insertions {
            let descriptor = source.descriptor();
            preflight_interval_insertion(
                &self.instance_intervals,
                &mut local_instances,
                &removed,
                descriptor.instances().first(),
                descriptor.instances().end_exclusive(),
                key,
                "structural fallback instance interval overlaps another family",
            )?;
            preflight_interval_insertion(
                &self.scheduler_sequence_intervals,
                &mut local_scheduler_sequences,
                &removed,
                descriptor.scheduler_sequences().first(),
                descriptor.scheduler_sequences().end_exclusive(),
                key,
                "structural fallback scheduler sequence interval overlaps another family",
            )?;
            if let Some((_, public)) = descriptor.public_sequences() {
                preflight_interval_insertion(
                    &self.public_sequence_intervals,
                    &mut local_public_sequences,
                    &removed,
                    public.first(),
                    public.end_exclusive(),
                    key,
                    "structural fallback public sequence interval overlaps another family",
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn commit_preflighted(&mut self, edits: &[StructuralFallbackEdit], applying: bool) {
        let mut projected =
            BTreeMap::<StructuralFamilyKey, Option<StructuralSourceEnvelope>>::new();
        if applying {
            for edit in edits {
                projected.insert(edit.key, edit.after.clone());
            }
        } else {
            for edit in edits.iter().rev() {
                projected.insert(edit.key, edit.before.clone());
            }
        }
        let transitions = projected
            .into_iter()
            .filter_map(|(key, after)| {
                let before = self.sources.get(&key).cloned();
                (before != after).then_some((key, before, after))
            })
            .collect::<Vec<_>>();
        for (key, before, _) in &transitions {
            if let Some(before) = before {
                self.remove_exact(key, before)
                    .expect("structural fallback removal was preflighted");
            }
        }
        for (key, _, after) in transitions {
            if let Some(after) = after {
                self.insert_checked(key, after)
                    .expect("structural fallback insertion was preflighted");
            }
        }
    }

    pub(crate) fn commit_fallback_preflighted(
        &mut self,
        edits: &[StructuralFallbackEdit],
        applying: bool,
    ) {
        self.commit_preflighted(edits, applying);
    }

    pub(crate) fn validate(
        &self,
        program: &Program,
        cursors: &BTreeMap<CursorId, CursorState>,
    ) -> Result<(), EngineV2Error> {
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        self.validate_with_context(program, cursors, &context)
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"SFF1");
        bytes.extend_from_slice(&(self.sources.len() as u64).to_le_bytes());
        for (key, source) in &self.sources {
            key.append_signature(bytes);
            bytes.extend_from_slice(&(source.signature().len() as u64).to_le_bytes());
            bytes.extend_from_slice(source.signature());
        }
    }

    fn validate_with_context(
        &self,
        program: &Program,
        cursors: &BTreeMap<CursorId, CursorState>,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_structural_family_preflight(|footprint| {
            footprint.complete_store_validations += 1;
        });
        let mut expected_instances = BTreeMap::new();
        let mut expected_scheduler_sequences = BTreeMap::new();
        let mut expected_public_sequences = BTreeMap::new();
        let mut expected_sources_by_cursor = BTreeMap::<CursorId, BTreeSet<_>>::new();
        for (key, source) in &self.sources {
            let descriptor = source.descriptor();
            validate_descriptor_key(key, descriptor)?;
            source.validate_persisted_against(
                program,
                cursors.get(&source.cursor().id()),
                context,
            )?;
            expected_sources_by_cursor
                .entry(source.cursor().id())
                .or_default()
                .insert(*key);
            insert_interval(
                &mut expected_instances,
                descriptor.instances().first(),
                descriptor.instances().end_exclusive(),
                key,
                "structural fallback instance interval overlaps another family",
            )?;
            insert_interval(
                &mut expected_scheduler_sequences,
                descriptor.scheduler_sequences().first(),
                descriptor.scheduler_sequences().end_exclusive(),
                key,
                "structural fallback scheduler sequence interval overlaps another family",
            )?;
            if let Some((_, public)) = descriptor.public_sequences() {
                insert_interval(
                    &mut expected_public_sequences,
                    public.first(),
                    public.end_exclusive(),
                    key,
                    "structural fallback public sequence interval overlaps another family",
                )?;
            }
        }
        if self.instance_intervals != expected_instances {
            return Err(family_invariant(
                "structural fallback instance index diverges from fallback authority",
            ));
        }
        if self.scheduler_sequence_intervals != expected_scheduler_sequences {
            return Err(family_invariant(
                "structural fallback scheduler sequence index diverges from fallback authority",
            ));
        }
        if self.public_sequence_intervals != expected_public_sequences {
            return Err(family_invariant(
                "structural fallback public sequence index diverges from fallback authority",
            ));
        }
        if self.sources_by_cursor != expected_sources_by_cursor {
            return Err(family_invariant(
                "structural fallback cursor dependency index diverges from fallback authority",
            ));
        }
        Ok(())
    }

    fn insert_checked(
        &mut self,
        key: StructuralFamilyKey,
        source: StructuralSourceEnvelope,
    ) -> Result<(), EngineV2Error> {
        let descriptor = source.descriptor();
        insert_interval(
            &mut self.instance_intervals,
            descriptor.instances().first(),
            descriptor.instances().end_exclusive(),
            &key,
            "structural fallback instance interval overlaps another family",
        )?;
        insert_interval(
            &mut self.scheduler_sequence_intervals,
            descriptor.scheduler_sequences().first(),
            descriptor.scheduler_sequences().end_exclusive(),
            &key,
            "structural fallback scheduler sequence interval overlaps another family",
        )?;
        if let Some((_, public)) = descriptor.public_sequences() {
            insert_interval(
                &mut self.public_sequence_intervals,
                public.first(),
                public.end_exclusive(),
                &key,
                "structural fallback public sequence interval overlaps another family",
            )?;
        }
        if !self
            .sources_by_cursor
            .entry(source.cursor().id())
            .or_default()
            .insert(key)
        {
            return Err(family_invariant(
                "structural fallback cursor dependency already exists",
            ));
        }
        if self.sources.insert(key, source).is_some() {
            return Err(family_invariant(
                "structural fallback family key already exists",
            ));
        }
        Ok(())
    }

    fn remove_exact(
        &mut self,
        key: &StructuralFamilyKey,
        source: &StructuralSourceEnvelope,
    ) -> Result<(), EngineV2Error> {
        let descriptor = source.descriptor();
        remove_interval_exact(
            &mut self.instance_intervals,
            descriptor.instances().first(),
            descriptor.instances().end_exclusive(),
            key,
            "structural fallback instance index is stale",
        )?;
        remove_interval_exact(
            &mut self.scheduler_sequence_intervals,
            descriptor.scheduler_sequences().first(),
            descriptor.scheduler_sequences().end_exclusive(),
            key,
            "structural fallback scheduler sequence index is stale",
        )?;
        if let Some((_, public)) = descriptor.public_sequences() {
            remove_interval_exact(
                &mut self.public_sequence_intervals,
                public.first(),
                public.end_exclusive(),
                key,
                "structural fallback public sequence index is stale",
            )?;
        }
        let cursor = source.cursor().id();
        let remove_cursor_bucket = {
            let dependencies = self.sources_by_cursor.get_mut(&cursor).ok_or_else(|| {
                family_invariant("structural fallback cursor dependency index is stale")
            })?;
            if !dependencies.remove(key) {
                return Err(family_invariant(
                    "structural fallback cursor dependency index is stale",
                ));
            }
            dependencies.is_empty()
        };
        if remove_cursor_bucket {
            self.sources_by_cursor.remove(&cursor);
        }
        if self.sources.remove(key).as_ref() != Some(source) {
            return Err(family_invariant(
                "structural fallback authority endpoint is stale",
            ));
        }
        Ok(())
    }

    fn validate_touched_removal(
        &self,
        key: &StructuralFamilyKey,
        source: &StructuralSourceEnvelope,
    ) -> Result<(), EngineV2Error> {
        let descriptor = source.descriptor();
        validate_interval_endpoint(
            &self.instance_intervals,
            descriptor.instances().first(),
            descriptor.instances().end_exclusive(),
            key,
            "structural fallback instance index is stale",
        )?;
        validate_interval_endpoint(
            &self.scheduler_sequence_intervals,
            descriptor.scheduler_sequences().first(),
            descriptor.scheduler_sequences().end_exclusive(),
            key,
            "structural fallback scheduler sequence index is stale",
        )?;
        if let Some((_, public)) = descriptor.public_sequences() {
            validate_interval_endpoint(
                &self.public_sequence_intervals,
                public.first(),
                public.end_exclusive(),
                key,
                "structural fallback public sequence index is stale",
            )?;
        }
        if !self
            .sources_by_cursor
            .get(&source.cursor().id())
            .is_some_and(|sources| sources.contains(key))
        {
            return Err(family_invariant(
                "structural fallback cursor dependency index is stale",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn drop_cursor_dependency_for_test(
        &mut self,
        cursor: CursorId,
        key: &StructuralFamilyKey,
    ) {
        if let Some(sources) = self.sources_by_cursor.get_mut(&cursor) {
            sources.remove(key);
            if sources.is_empty() {
                self.sources_by_cursor.remove(&cursor);
            }
        }
    }
}
