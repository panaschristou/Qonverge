#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    projection_shape, take_cursor_scratch, AdmissionEpochCheckpoint,
    AdmissionEpochContinuationProof, AppliedBoundarySegments, AppliedCompactResourceAdvance,
    AppliedCompactScalarAdmission, BoundaryProjectionShape, BoundarySegment,
    CompactCompletionFrame, CompactMaterializationFrame, CursorState, DurationTick, EngineV2Error,
    InstanceId, JobId, JournalAppendToken, KnownSequentialMergeProof, ResourceId, SchedulerState,
    SmallVec, StructuralInterner, StructuralShape, TransitionDelta,
    RUNTIME_PROJECTION_SCHEMA_BUDGET_BYTES,
};
#[cfg(test)]
use crate::engine_v2::{foundation::timeline::EventPhase, scheduler::delta::BoundaryReason};

/// Reusable B4/B5 journal with B11 interned projection shapes.
///
/// The segment pool grows only to the maximum canonical subtransaction count of
/// one live boundary. It is reset and reused at the next boundary, so retained
/// storage is independent of simulated horizon.
pub(in crate::engine_v2) struct SegmentedBoundaryJournal {
    segments: Vec<BoundarySegment>,
    used: usize,
    pub(super) proof: KnownSequentialMergeProof,
    projection_interner: StructuralInterner,
    program_revision: u64,
    rollback: TransitionDelta,
    pub(super) cursor_scratch: Option<CursorState>,
    #[cfg(test)]
    fail_before_segment: Option<usize>,
    #[cfg(test)]
    pub(super) legacy_cursor_scratch_control: bool,
    #[cfg(test)]
    pub(super) compact_scalar_admission_control: bool,
    #[cfg(test)]
    pub(super) compact_resource_advance_control: bool,
    #[cfg(test)]
    pub(super) compact_completion_control: bool,
    #[cfg(test)]
    pub(super) compact_completion_instance_control: bool,
}

impl Default for SegmentedBoundaryJournal {
    fn default() -> Self {
        Self {
            segments: Vec::new(),
            used: 0,
            proof: KnownSequentialMergeProof::default(),
            projection_interner: StructuralInterner::new(RUNTIME_PROJECTION_SCHEMA_BUDGET_BYTES),
            program_revision: 0,
            rollback: TransitionDelta::default(),
            cursor_scratch: None,
            #[cfg(test)]
            fail_before_segment: None,
            #[cfg(test)]
            legacy_cursor_scratch_control: false,
            #[cfg(test)]
            compact_scalar_admission_control: false,
            #[cfg(test)]
            compact_resource_advance_control: false,
            #[cfg(test)]
            compact_completion_control: false,
            #[cfg(test)]
            compact_completion_instance_control: false,
        }
    }
}

#[cfg(test)]
impl From<bool> for SegmentedBoundaryJournal {
    /// Constructs a test journal whose `true` value selects the legacy
    /// no-cursor-scratch control in same-binary retain gates.
    fn from(legacy_cursor_scratch_control: bool) -> Self {
        Self {
            legacy_cursor_scratch_control,
            ..Self::default()
        }
    }
}

impl SegmentedBoundaryJournal {
    pub(in crate::engine_v2::scheduler::kernel) fn recycle_compact_resource_admissions(
        &mut self,
        target: &mut Vec<crate::engine_v2::resource::CompactResourceAdmission>,
    ) {
        for segment in self.segments.iter_mut().take(self.used) {
            if let Some(admission) = segment.compact_admission.take() {
                if let Some(storage) = admission.into_compact_resource_storage() {
                    target.push(storage);
                }
            }
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn with_compact_scalar_admission_control_for_test(
        compact_scalar_admission_control: bool,
    ) -> Self {
        Self {
            compact_scalar_admission_control,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn with_compact_resource_advance_control_for_test(
        compact_resource_advance_control: bool,
    ) -> Self {
        Self {
            compact_resource_advance_control,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn with_compact_completion_control_for_test(
        compact_completion_control: bool,
    ) -> Self {
        Self {
            compact_completion_control,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn with_compact_completion_instance_control_for_test(
        compact_completion_instance_control: bool,
    ) -> Self {
        Self {
            compact_completion_instance_control,
            ..Self::default()
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn begin(&mut self, program_revision: u64) {
        if self.cursor_scratch.is_none() {
            self.cursor_scratch = take_cursor_scratch(&mut self.rollback).or_else(|| {
                self.segments
                    .iter_mut()
                    .take(self.used)
                    .find_map(|segment| {
                        take_cursor_scratch(&mut segment.delta).or_else(|| {
                            segment
                                .compact_materialization
                                .cursors
                                .iter_mut()
                                .find_map(|edit| edit.before.take())
                        })
                    })
            });
        }
        for segment in self.segments.iter_mut().take(self.used) {
            segment.compact_resource_advance = None;
            segment.compact_admission = None;
            segment.compact_completion.reset_reusing_storage();
            segment.compact_completion_active = false;
            segment.compact_materialization.reset_reusing_storage();
            segment.compact_materialization_active = false;
            segment.delta.reset_reusing_storage();
        }
        self.rollback.reset_reusing_storage();
        self.used = 0;
        self.proof.reset();
        self.program_revision = program_revision;
    }

    pub(super) fn admission_epoch_checkpoint(
        &self,
        state: &SchedulerState,
    ) -> AdmissionEpochCheckpoint {
        AdmissionEpochCheckpoint::capture(self.used, self.program_revision, state)
    }

    pub(super) fn certify_admission_epoch_continuation(
        &self,
        checkpoint: AdmissionEpochCheckpoint,
        state: &SchedulerState,
        selected: InstanceId,
    ) -> Option<AdmissionEpochContinuationProof> {
        if checkpoint.program_revision != self.program_revision
            || checkpoint.segment_count >= self.used
        {
            return None;
        }
        let segments = &self.segments[checkpoint.segment_count..self.used];
        let admission = segments.first()?.compact_admission.as_ref()?;
        let mut qec_jobs = SmallVec::<[JobId; 2]>::new();
        if admission.instance != selected || admission.ownership.is_some() {
            return None;
        }
        if let Some(prepared) = admission.qec_process.as_ref() {
            push_qec_job(&mut qec_jobs, prepared.edit().job);
        }

        for segment in &segments[1..] {
            if segment.compact_admission.is_some() {
                return None;
            }
            if segment.compact_completion_active {
                let frame = &segment.compact_completion;
                let identity_changed = frame
                    .completion
                    .as_ref()
                    .is_none_or(|completion| completion.instance != selected)
                    || frame
                        .instance
                        .as_ref()
                        .is_none_or(|instance| instance.instance != selected)
                    || frame
                        .running
                        .as_ref()
                        .is_none_or(|running| running.instance != selected);
                if identity_changed {
                    return None;
                }
                for edit in &frame.qec_processes {
                    push_qec_job(&mut qec_jobs, edit.job);
                }
                if let Some(prepared) = frame.prepared_qec_process.as_ref() {
                    push_qec_job(&mut qec_jobs, prepared.edit().job);
                }
                continue;
            }
            if segment.compact_materialization_active {
                let frame = &segment.compact_materialization;
                if !frame.ready.is_empty()
                    || frame.instances.iter().any(|edit| edit.instance != selected)
                {
                    return None;
                }
                continue;
            }
            for edit in &segment.delta.qec_processes {
                push_qec_job(&mut qec_jobs, edit.job);
            }
            if !delta_preserves_admission_epoch(&segment.delta, selected) {
                return None;
            }
        }

        Some(AdmissionEpochContinuationProof::new(
            selected, checkpoint, state, qec_jobs,
        ))
    }

    pub(super) fn prepare_append(
        &mut self,
        delta: &TransitionDelta,
    ) -> Result<JournalAppendToken, EngineV2Error> {
        self.proof.preflight_append(delta)?;
        #[cfg(test)]
        if self.fail_before_segment == Some(self.used) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: format!("injected failure before segment {}", self.used),
            });
        }
        if self.used == self.segments.len() {
            self.segments.push(BoundarySegment::default());
        }
        let projection = projection_shape(delta);
        let slot = &self.segments[self.used];
        let handle = match slot.handle {
            Some(handle)
                if slot.projection == projection
                    && handle.revision == self.program_revision
                    && self.projection_interner.resolve(handle)
                        == Some(&StructuralShape::BoundaryProjection(projection.bits())) =>
            {
                handle
            }
            _ => self.projection_interner.intern(
                self.program_revision,
                StructuralShape::BoundaryProjection(projection.bits()),
            )?,
        };
        Ok(JournalAppendToken {
            projection: Some(projection),
            handle: Some(handle),
        })
    }

    pub(super) fn prepare_compact_scalar_admission(
        &mut self,
        resource_operation_count: u64,
    ) -> Result<(), EngineV2Error> {
        self.proof
            .preflight_compact_scalar_admission(resource_operation_count)?;
        #[cfg(test)]
        if self.fail_before_segment == Some(self.used) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: format!("injected failure before segment {}", self.used),
            });
        }
        if self.used == self.segments.len() {
            self.segments.push(BoundarySegment::default());
        }
        Ok(())
    }

    pub(super) fn prepare_compact_resource_advance(
        &mut self,
        elapsed: DurationTick,
        active_resources: &[ResourceId],
    ) -> Result<(), EngineV2Error> {
        self.proof
            .preflight_compact_resource_advance(elapsed, active_resources)?;
        #[cfg(test)]
        if self.fail_before_segment == Some(self.used) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: format!("injected failure before segment {}", self.used),
            });
        }
        if self.used == self.segments.len() {
            self.segments.push(BoundarySegment::default());
        }
        Ok(())
    }

    pub(super) fn acquire_compact_completion_storage(
        &mut self,
        scratch: &mut CompactCompletionFrame,
    ) {
        if self.used == self.segments.len() {
            self.segments.push(BoundarySegment::default());
        }
        let slot = &mut self.segments[self.used];
        debug_assert!(!slot.compact_completion_active);
        std::mem::swap(&mut slot.compact_completion, scratch);
    }

    pub(super) fn prepare_compact_completion(
        &mut self,
        frame: &CompactCompletionFrame,
    ) -> Result<(), EngineV2Error> {
        self.proof.preflight_compact_completion(
            frame.resource_operation_count(),
            frame.completed_record.as_ref(),
        )?;
        #[cfg(test)]
        if self.fail_before_segment == Some(self.used) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: format!("injected failure before segment {}", self.used),
            });
        }
        Ok(())
    }

    pub(super) fn acquire_compact_materialization_storage(
        &mut self,
        scratch: &mut CompactMaterializationFrame,
    ) {
        if self.used == self.segments.len() {
            self.segments.push(BoundarySegment::default());
        }
        let slot = &mut self.segments[self.used];
        debug_assert!(!slot.compact_materialization_active);
        std::mem::swap(&mut slot.compact_materialization, scratch);
    }

    pub(super) fn prepare_compact_materialization(&mut self) -> Result<(), EngineV2Error> {
        self.proof.preflight_compact_materialization()?;
        #[cfg(test)]
        if self.fail_before_segment == Some(self.used) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: format!("injected failure before segment {}", self.used),
            });
        }
        Ok(())
    }

    pub(super) fn append_owned(&mut self, delta: TransitionDelta, token: JournalAppendToken) {
        let index = self.used;
        let projection = token
            .projection
            .expect("segmented journal append has a projection shape");
        let handle = token
            .handle
            .expect("segmented journal append has a projection handle");
        {
            let slot = &mut self.segments[index];
            slot.compact_resource_advance = None;
            slot.compact_admission = None;
            slot.compact_completion_active = false;
            slot.compact_materialization_active = false;
            slot.delta = delta;
            debug_assert_eq!(projection_shape(&slot.delta), projection);
            slot.projection = projection;
            slot.handle = Some(handle);
        }
        debug_assert_eq!(
            self.projection_interner.resolve(handle),
            Some(&StructuralShape::BoundaryProjection(projection.bits()))
        );
        self.proof.append_preflighted(&self.segments[index].delta);
        self.used += 1;
    }

    pub(super) fn append_reusing(
        &mut self,
        delta: &mut TransitionDelta,
        token: JournalAppendToken,
    ) {
        let index = self.used;
        let projection = token
            .projection
            .expect("segmented journal append has a projection shape");
        let handle = token
            .handle
            .expect("segmented journal append has a projection handle");
        {
            let slot = &mut self.segments[index];
            slot.compact_resource_advance = None;
            slot.compact_admission = None;
            slot.compact_completion_active = false;
            slot.compact_materialization_active = false;
            std::mem::swap(&mut slot.delta, delta);
            debug_assert_eq!(projection_shape(&slot.delta), projection);
            slot.projection = projection;
            slot.handle = Some(handle);
        }
        debug_assert_eq!(
            self.projection_interner.resolve(handle),
            Some(&StructuralShape::BoundaryProjection(projection.bits()))
        );
        self.proof.append_preflighted(&self.segments[index].delta);
        self.used += 1;
    }

    pub(super) fn append_compact_scalar_admission(
        &mut self,
        applied: AppliedCompactScalarAdmission,
    ) {
        let index = self.used;
        let resource_operation_count = applied.resource_operation_count();
        let slot = &mut self.segments[index];
        slot.delta.reset_reusing_storage();
        slot.compact_resource_advance = None;
        slot.compact_admission = Some(applied);
        slot.compact_completion_active = false;
        slot.compact_materialization_active = false;
        slot.projection = BoundaryProjectionShape::default();
        slot.handle = None;
        self.proof
            .append_compact_scalar_admission(resource_operation_count);
        self.used += 1;
    }

    pub(super) fn append_compact_resource_advance(
        &mut self,
        applied: AppliedCompactResourceAdvance,
    ) {
        let index = self.used;
        let elapsed = applied.elapsed;
        let has_active_resources = !applied.active_resources.is_empty();
        self.proof
            .append_compact_resource_advance(elapsed, &applied.active_resources);
        let slot = &mut self.segments[index];
        slot.delta.reset_reusing_storage();
        slot.compact_resource_advance = Some(applied);
        slot.compact_admission = None;
        slot.compact_completion_active = false;
        slot.compact_materialization_active = false;
        slot.projection = BoundaryProjectionShape {
            active_resource_wall: has_active_resources,
            ..BoundaryProjectionShape::default()
        };
        slot.handle = None;
        self.used += 1;
    }

    pub(super) fn append_compact_completion(&mut self, scratch: &mut CompactCompletionFrame) {
        let index = self.used;
        let slot = &mut self.segments[index];
        debug_assert!(slot.compact_resource_advance.is_none());
        debug_assert!(slot.compact_admission.is_none());
        debug_assert!(!slot.compact_completion_active);
        slot.delta.reset_reusing_storage();
        std::mem::swap(&mut slot.compact_completion, scratch);
        slot.compact_completion_active = true;
        slot.compact_materialization_active = false;
        slot.projection = BoundaryProjectionShape::default();
        slot.handle = None;
        self.proof.append_compact_completion(
            slot.compact_completion.resource_operation_count(),
            slot.compact_completion.completed_record.as_ref(),
        );
        self.used += 1;
    }

    pub(super) fn append_compact_materialization(
        &mut self,
        scratch: &mut CompactMaterializationFrame,
    ) {
        let index = self.used;
        let slot = &mut self.segments[index];
        debug_assert!(slot.compact_resource_advance.is_none());
        debug_assert!(slot.compact_admission.is_none());
        debug_assert!(!slot.compact_completion_active);
        debug_assert!(!slot.compact_materialization_active);
        slot.delta.reset_reusing_storage();
        std::mem::swap(&mut slot.compact_materialization, scratch);
        slot.compact_materialization_active = true;
        slot.projection = BoundaryProjectionShape {
            cursors: true,
            ..BoundaryProjectionShape::default()
        };
        slot.handle = None;
        self.proof.append_compact_materialization();
        self.used += 1;
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.compact_materialization_segments += 1;
        });
    }

    pub(in crate::engine_v2) fn rollback_error(
        &mut self,
        state: &mut SchedulerState,
        error: EngineV2Error,
        phase: &'static str,
    ) -> EngineV2Error {
        if self.used == 0 {
            return error;
        }
        self.rollback.reset_reusing_storage();
        let mut rollback: Option<TransitionDelta> = None;
        for segment in self.segments.iter().take(self.used) {
            let incoming = match segment.compact_resource_advance.as_ref() {
                Some(applied) => applied.materialize_delta(),
                None => match segment.compact_admission.as_ref() {
                    Some(applied) => match applied.materialize_delta(state) {
                        Ok(delta) => delta,
                        Err(rollback_error) => {
                            self.used = 0;
                            self.proof.reset();
                            return EngineV2Error::KernelInvariant {
                            phase,
                            message: format!(
                                "transition failed ({error}); rollback materialization also failed ({rollback_error})"
                            ),
                        };
                        }
                    },
                    None if segment.compact_completion_active => {
                        match segment.compact_completion.materialize_delta(state) {
                            Ok(delta) => delta,
                            Err(rollback_error) => {
                                self.used = 0;
                                self.proof.reset();
                                return EngineV2Error::KernelInvariant {
                                phase,
                                message: format!(
                                    "transition failed ({error}); compact completion rollback materialization also failed ({rollback_error})"
                                ),
                            };
                            }
                        }
                    }
                    None if segment.compact_materialization_active => {
                        segment.compact_materialization.materialize_delta()
                    }
                    None => segment.delta.clone(),
                },
            };
            if let Some(existing) = rollback.as_mut() {
                if let Err(rollback_error) = existing.preflight_known_sequential_merge(&incoming) {
                    self.used = 0;
                    self.proof.reset();
                    return EngineV2Error::KernelInvariant {
                        phase,
                        message: format!(
                            "transition failed ({error}); rollback composition also failed ({rollback_error})"
                        ),
                    };
                }
                existing.merge_preflighted(incoming);
            } else {
                rollback = Some(incoming);
            }
        }
        self.rollback = rollback.unwrap_or_default();
        let rollback = super::super::rollback_error(state, &self.rollback, error, phase);
        self.used = 0;
        self.proof.reset();
        rollback
    }

    pub(in crate::engine_v2) fn consumed_event_keys(
        &self,
        state: &SchedulerState,
    ) -> Result<Vec<super::super::super::EventKey>, EngineV2Error> {
        let mut keys = Vec::new();
        for segment in self.segments.iter().take(self.used) {
            keys.extend(
                materialize_segment(segment, state)?
                    .consumed
                    .into_iter()
                    .map(|event| event.key),
            );
        }
        Ok(keys)
    }

    /// Materializes the already-applied canonical subtransactions for an
    /// observation-only continuation tape.
    ///
    /// Production execution never calls this method. A paused microstep needs
    /// to retain the exact suffix that followed its observation point because
    /// restarting the boundary from an interior state would repeat earlier
    /// phases and could lose resource-completion authority. The tape is
    /// bounded by one live boundary and is discarded once that boundary
    /// completes.
    pub(in crate::engine_v2) fn materialized_segments(
        &self,
        state: &SchedulerState,
    ) -> Result<Vec<TransitionDelta>, EngineV2Error> {
        self.segments
            .iter()
            .take(self.used)
            .map(|segment| materialize_segment(segment, state))
            .collect()
    }

    pub(in crate::engine_v2) fn rollback_suffix(
        &mut self,
        state: &mut SchedulerState,
        keep_segments: usize,
    ) -> Result<(), EngineV2Error> {
        if keep_segments > self.used {
            return Err(EngineV2Error::KernelInvariant {
                phase: "observation-boundary",
                message: format!(
                    "cannot retain {keep_segments} segments from a {}-segment boundary",
                    self.used
                ),
            });
        }
        if keep_segments == self.used {
            return Ok(());
        }
        let mut rollback: Option<TransitionDelta> = None;
        for segment in &self.segments[keep_segments..self.used] {
            let incoming = materialize_segment(segment, state)?;
            if let Some(existing) = rollback.as_mut() {
                existing.preflight_known_sequential_merge(&incoming)?;
                existing.merge_preflighted(incoming);
            } else {
                rollback = Some(incoming);
            }
        }
        if let Some(rollback) = rollback.as_ref() {
            state.revert_known_applied_delta(rollback)?;
        }
        for segment in &mut self.segments[keep_segments..self.used] {
            segment.compact_resource_advance = None;
            segment.compact_admission = None;
            segment.compact_completion.reset_reusing_storage();
            segment.compact_completion_active = false;
            segment.compact_materialization.reset_reusing_storage();
            segment.compact_materialization_active = false;
            segment.delta.reset_reusing_storage();
        }
        self.used = keep_segments;
        self.proof.reset();
        Ok(())
    }

    pub(in crate::engine_v2) fn applied(&self) -> AppliedBoundarySegments<'_> {
        AppliedBoundarySegments {
            segments: &self.segments[..self.used],
            projection_interner: &self.projection_interner,
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn merged_for_test(
        &self,
        state: &SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        let mut merged: Option<TransitionDelta> = None;
        for segment in &self.segments[..self.used] {
            let incoming = match segment.compact_resource_advance.as_ref() {
                Some(applied) => applied.materialize_delta(),
                None => match segment.compact_admission.as_ref() {
                    Some(applied) => applied.materialize_delta(state)?,
                    None if segment.compact_completion_active => {
                        segment.compact_completion.materialize_delta(state)?
                    }
                    None if segment.compact_materialization_active => {
                        segment.compact_materialization.materialize_delta()
                    }
                    None => segment.delta.clone(),
                },
            };
            if let Some(existing) = merged.as_mut() {
                existing.preflight_known_sequential_merge(&incoming)?;
                existing.merge_preflighted(incoming);
            } else {
                merged = Some(incoming);
            }
        }
        Ok(merged.unwrap_or_default())
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn compact_admission_segment_count_for_test(
        &self,
    ) -> usize {
        self.segments[..self.used]
            .iter()
            .filter(|segment| segment.compact_admission.is_some())
            .count()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn compact_resource_advance_segment_count_for_test(&self) -> usize {
        self.segments[..self.used]
            .iter()
            .filter(|segment| segment.compact_resource_advance.is_some())
            .count()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn compact_completion_segment_count_for_test(&self) -> usize {
        self.segments[..self.used]
            .iter()
            .filter(|segment| segment.compact_completion_active)
            .count()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn segment_kinds_for_test(&self) -> Vec<&'static str> {
        self.segments[..self.used]
            .iter()
            .map(|segment| {
                if segment.compact_resource_advance.is_some() {
                    return "resource";
                }
                if segment.compact_admission.is_some() {
                    return "admission";
                }
                if segment.compact_completion_active {
                    return "completion";
                }
                if segment.compact_materialization_active {
                    return "materialization";
                }
                match &segment.delta.boundary {
                    BoundaryReason::Event(EventPhase::Arrival) => "rich:event:arrival",
                    BoundaryReason::Event(EventPhase::Topology) => "rich:event:topology",
                    BoundaryReason::Event(EventPhase::Completion) => "rich:event:completion",
                    BoundaryReason::Event(EventPhase::Materialization) => {
                        "rich:event:materialization"
                    }
                    BoundaryReason::Event(EventPhase::Admission) => "rich:event:admission",
                    BoundaryReason::Event(EventPhase::Dispatch) => "rich:event:dispatch",
                    BoundaryReason::Event(EventPhase::Accounting) => "rich:event:accounting",
                    BoundaryReason::ExternalArrival => "rich:arrival",
                    BoundaryReason::ResourceInternal => "rich:resource",
                    BoundaryReason::PolicyDecision => "rich:admission",
                    BoundaryReason::Materialization => "rich:materialization",
                    BoundaryReason::TopologyChange => "rich:topology",
                    BoundaryReason::RandomDraw => "rich:random",
                    BoundaryReason::RateChange => "rich:rate",
                    BoundaryReason::StructuralFallback(_) => "rich:structural-fallback",
                    BoundaryReason::Unspecified => "rich:unspecified",
                }
            })
            .collect()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn compact_completion_segment_indices_for_test(&self) -> Vec<usize> {
        self.segments[..self.used]
            .iter()
            .enumerate()
            .filter_map(|(index, segment)| segment.compact_completion_active.then_some(index))
            .collect()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn compact_completion_running_allocation_storage_for_test(
        &self,
    ) -> Option<(*const crate::engine_v2::Allocation, usize)> {
        self.segments[..self.used]
            .iter()
            .find(|segment| segment.compact_completion_active)
            .and_then(|segment| segment.compact_completion.running.as_ref())
            .and_then(|running| running.before.as_ref())
            .map(|running| (running.allocations.as_ptr(), running.allocations.capacity()))
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn first_compact_admission_segment_index_for_test(
        &self,
    ) -> Option<usize> {
        self.segments[..self.used]
            .iter()
            .position(|segment| segment.compact_admission.is_some())
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn compact_admission_segment_indices_for_test(
        &self,
    ) -> Vec<usize> {
        self.segments[..self.used]
            .iter()
            .enumerate()
            .filter_map(|(index, segment)| segment.compact_admission.is_some().then_some(index))
            .collect()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn compact_qec_admission_segment_indices_for_test(
        &self,
    ) -> Vec<usize> {
        self.segments[..self.used]
            .iter()
            .enumerate()
            .filter_map(|(index, segment)| {
                segment
                    .compact_admission
                    .as_ref()
                    .is_some_and(|applied| applied.qec_process.is_some())
                    .then_some(index)
            })
            .collect()
    }

    #[cfg(test)]
    pub(in crate::engine_v2) const fn segment_count_for_test(&self) -> usize {
        self.used
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn storage_shape_for_test(
        &self,
    ) -> (usize, usize, usize) {
        (
            self.segments.len(),
            self.projection_interner.live_entries(),
            self.projection_interner.retained_bytes(),
        )
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn interner_counts_for_test(
        &self,
    ) -> (u64, u64, u64) {
        let stats = self.projection_interner.stats();
        (stats.lookups, stats.hits, stats.invalidations)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn fail_before_segment_for_test(&mut self, segment: Option<usize>) {
        self.fail_before_segment = segment;
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn append_proof_delta_for_test(
        &mut self,
        delta: &TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        self.proof.preflight_append(delta)?;
        self.proof.append_preflighted(delta);
        Ok(())
    }
}

fn materialize_segment(
    segment: &BoundarySegment,
    state: &SchedulerState,
) -> Result<TransitionDelta, EngineV2Error> {
    segment.materialize_delta(state)
}

fn delta_preserves_admission_epoch(delta: &TransitionDelta, selected: InstanceId) -> bool {
    delta.time.is_none()
        && delta.topology_epoch.is_none()
        && delta.ready.is_empty()
        && delta.instances.iter().all(|edit| edit.instance == selected)
        && delta.running.iter().all(|edit| edit.instance == selected)
        && delta.started.iter().all(|entry| entry.instance == selected)
        && delta
            .completed
            .iter()
            .all(|entry| entry.instance == selected)
        && delta.cursors.is_empty()
        && delta.structural_families.is_empty()
        && delta.structural_fallbacks.is_empty()
        && delta.structural_completion_tables.is_empty()
        && delta.structural_recurrences.is_empty()
        && delta.structural_lifecycles.is_empty()
        && delta.structural_continuations.is_empty()
        && delta.structural_sticky_bindings.is_empty()
        && delta.ownerships.is_empty()
        && delta.batch_formations.is_empty()
        && delta.batch_completion_anchors.is_empty()
        && delta.batch_completion_issuances.is_empty()
        && delta.batch_completion_dependencies.is_empty()
        && delta.resource_bindings.is_empty()
        && delta.instance_bindings.is_empty()
}

fn push_qec_job(jobs: &mut SmallVec<[JobId; 2]>, job: JobId) {
    if !jobs.contains(&job) {
        jobs.push(job);
    }
}
