use super::super::super::executor::{ShapeHandle, StructuralInterner, StructuralShape};
use super::super::super::state::SchedulerChoiceFrontierAuthority;
use super::super::super::{
    CursorEdit, CursorState, EngineV2Error, EventKey, InstanceId, JobId, ResourceId,
    SchedulerState, SequenceId, TransitionDelta,
};
use super::super::{
    rollback_error, AppliedCompactResourceAdvance, AppliedCompactScalarAdmission,
    CompactCompletionFrame, CompactMaterializationFrame, CompactResourceAdvanceTransaction,
    CompactScalarAdmissionTransaction,
};
use super::SegmentedBoundaryJournal;
use smallvec::SmallVec;

const PROJECT_ACTIVE_RESOURCE_WALL: u8 = 1 << 0;
const PROJECT_CURSORS: u8 = 1 << 1;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct BoundaryProjectionShape {
    pub(super) active_resource_wall: bool,
    pub(super) cursors: bool,
}

impl BoundaryProjectionShape {
    pub(super) const fn bits(self) -> u8 {
        (if self.active_resource_wall {
            PROJECT_ACTIVE_RESOURCE_WALL
        } else {
            0
        }) | (if self.cursors { PROJECT_CURSORS } else { 0 })
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine_v2::scheduler::kernel) struct JournalAppendToken {
    pub(super) projection: Option<BoundaryProjectionShape>,
    pub(super) handle: Option<ShapeHandle>,
}

impl JournalAppendToken {
    const MERGED: Self = Self {
        projection: None,
        handle: None,
    };
}

pub(in crate::engine_v2::scheduler::kernel) struct AdmissionEpochCheckpoint {
    pub(super) segment_count: usize,
    pub(super) program_revision: u64,
    before: AdmissionEpochStateAuthority,
}

pub(in crate::engine_v2::scheduler::kernel) struct AdmissionEpochContinuationProof {
    selected: InstanceId,
    before: AdmissionEpochStateAuthority,
    after: AdmissionEpochStateAuthority,
    qec_jobs: SmallVec<[JobId; 2]>,
}

#[derive(Clone)]
struct AdmissionEpochStateAuthority {
    frontier: SchedulerChoiceFrontierAuthority,
    frontier_generation: u128,
    next_sequence: SequenceId,
    next_queue_sequence: SequenceId,
    ready_len: usize,
}

impl AdmissionEpochStateAuthority {
    fn capture(state: &SchedulerState) -> Self {
        Self {
            frontier: state.scheduler_choice_frontier_authority(),
            frontier_generation: state.scheduler_choice_frontier_generation(),
            next_sequence: state.next_sequence,
            next_queue_sequence: state.next_queue_sequence,
            ready_len: state.ready.0.len(),
        }
    }

    fn matches(
        &self,
        frontier: &SchedulerChoiceFrontierAuthority,
        frontier_generation: u128,
        next_sequence: SequenceId,
        next_queue_sequence: SequenceId,
        ready_len: usize,
    ) -> bool {
        self.frontier == *frontier
            && self.frontier_generation == frontier_generation
            && self.next_sequence == next_sequence
            && self.next_queue_sequence == next_queue_sequence
            && self.ready_len == ready_len
    }

    fn matches_state(&self, state: &SchedulerState) -> bool {
        state.scheduler_choice_frontier_matches(&self.frontier, self.frontier_generation)
            && state.next_sequence == self.next_sequence
            && state.next_queue_sequence == self.next_queue_sequence
            && state.ready.0.len() == self.ready_len
    }
}

impl AdmissionEpochCheckpoint {
    pub(in crate::engine_v2::scheduler::kernel) fn capture(
        segment_count: usize,
        program_revision: u64,
        state: &SchedulerState,
    ) -> Self {
        Self {
            segment_count,
            program_revision,
            before: AdmissionEpochStateAuthority::capture(state),
        }
    }
}

impl AdmissionEpochContinuationProof {
    pub(in crate::engine_v2::scheduler::kernel) fn new(
        selected: InstanceId,
        checkpoint: AdmissionEpochCheckpoint,
        state: &SchedulerState,
        qec_jobs: SmallVec<[JobId; 2]>,
    ) -> Self {
        Self {
            selected,
            before: checkpoint.before,
            after: AdmissionEpochStateAuthority::capture(state),
            qec_jobs,
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn qec_jobs(&self) -> &[JobId] {
        &self.qec_jobs
    }

    pub(in crate::engine_v2::scheduler::kernel) fn validates(
        &self,
        selected: InstanceId,
        before_frontier: &SchedulerChoiceFrontierAuthority,
        before_frontier_generation: u128,
        before_next_sequence: SequenceId,
        before_next_queue_sequence: SequenceId,
        before_ready_len: usize,
        state: &SchedulerState,
    ) -> bool {
        self.selected == selected
            && self.before.matches(
                before_frontier,
                before_frontier_generation,
                before_next_sequence,
                before_next_queue_sequence,
                before_ready_len,
            )
            && self.after.matches_state(state)
    }
}

/// Boundary-local transaction storage selected by the caller.
///
/// Public/canonical composition continues to build one rich delta. Production
/// microstep execution selects the segmented variant, which retains each
/// already applied canonical subtransaction and proves that they can be
/// expanded into the same rich delta without performing that expansion on the
/// success path.
pub(in crate::engine_v2::scheduler::kernel) enum BoundaryJournal<'a> {
    Merged(&'a mut Option<TransitionDelta>),
    Segmented(&'a mut SegmentedBoundaryJournal),
}

impl<'a> BoundaryJournal<'a> {
    pub(in crate::engine_v2::scheduler::kernel) fn merged(
        total: &'a mut Option<TransitionDelta>,
    ) -> Self {
        Self::Merged(total)
    }

    pub(in crate::engine_v2::scheduler::kernel) fn segmented(
        journal: &'a mut SegmentedBoundaryJournal,
    ) -> Self {
        Self::Segmented(journal)
    }

    pub(in crate::engine_v2::scheduler::kernel) fn is_empty(&self) -> bool {
        match self {
            Self::Merged(total) => (**total).is_none(),
            Self::Segmented(journal) => journal.proof.is_empty(),
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn cursor_scratch(
        &mut self,
    ) -> Option<&mut Option<CursorState>> {
        match self {
            Self::Merged(_) => None,
            Self::Segmented(journal) => {
                #[cfg(test)]
                if journal.legacy_cursor_scratch_control {
                    return None;
                }
                Some(&mut journal.cursor_scratch)
            }
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn supports_compact_transactions(&self) -> bool {
        match self {
            Self::Merged(_) => false,
            Self::Segmented(_journal) => {
                #[cfg(test)]
                if _journal.compact_scalar_admission_control {
                    return false;
                }
                true
            }
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn admission_epoch_checkpoint(
        &self,
        state: &SchedulerState,
    ) -> Option<AdmissionEpochCheckpoint> {
        match self {
            Self::Merged(_) => None,
            Self::Segmented(journal) => Some(journal.admission_epoch_checkpoint(state)),
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn certify_admission_epoch_continuation(
        &self,
        checkpoint: AdmissionEpochCheckpoint,
        state: &SchedulerState,
        selected: InstanceId,
    ) -> Option<AdmissionEpochContinuationProof> {
        match self {
            Self::Merged(_) => None,
            Self::Segmented(journal) => {
                journal.certify_admission_epoch_continuation(checkpoint, state, selected)
            }
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn apply_compact_scalar_admission(
        &mut self,
        state: &mut SchedulerState,
        transaction: CompactScalarAdmissionTransaction,
    ) -> Result<(), EngineV2Error> {
        let Self::Segmented(journal) = self else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact admission requires a segmented production journal".to_string(),
            });
        };
        journal.prepare_compact_scalar_admission(transaction.resource_operation_count())?;
        let applied = state.apply_planner_issued_compact_scalar_admission(transaction)?;
        journal.append_compact_scalar_admission(applied);
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::kernel) fn supports_compact_resource_advance(
        &self,
    ) -> bool {
        match self {
            Self::Merged(_) => false,
            Self::Segmented(_journal) => {
                #[cfg(test)]
                if _journal.compact_resource_advance_control {
                    return false;
                }
                true
            }
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn apply_compact_resource_advance(
        &mut self,
        state: &mut SchedulerState,
        transaction: CompactResourceAdvanceTransaction,
    ) -> Result<(), EngineV2Error> {
        let Self::Segmented(journal) = self else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact resource advance requires a segmented production journal"
                    .to_string(),
            });
        };
        journal.prepare_compact_resource_advance(
            transaction.elapsed,
            transaction.active_resources(),
        )?;
        let applied = state.apply_compact_resource_advance(transaction)?;
        journal.append_compact_resource_advance(applied);
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::kernel) fn supports_compact_completion(&self) -> bool {
        match self {
            Self::Merged(_) => false,
            Self::Segmented(_journal) => {
                #[cfg(test)]
                if _journal.compact_completion_control {
                    return false;
                }
                true
            }
        }
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler::kernel) fn compact_completion_instance_control_enabled(
        &self,
    ) -> bool {
        match self {
            Self::Merged(_) => false,
            Self::Segmented(journal) => journal.compact_completion_instance_control,
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn acquire_compact_completion_storage(
        &mut self,
        scratch: &mut CompactCompletionFrame,
    ) -> Result<(), EngineV2Error> {
        let Self::Segmented(journal) = self else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact completion requires a segmented production journal".to_string(),
            });
        };
        journal.acquire_compact_completion_storage(scratch);
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::kernel) fn prepare_compact_completion(
        &mut self,
        frame: &CompactCompletionFrame,
    ) -> Result<(), EngineV2Error> {
        let Self::Segmented(journal) = self else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact completion requires a segmented production journal".to_string(),
            });
        };
        journal.prepare_compact_completion(frame)
    }

    pub(in crate::engine_v2::scheduler::kernel) fn append_compact_completion(
        &mut self,
        scratch: &mut CompactCompletionFrame,
    ) {
        let Self::Segmented(journal) = self else {
            unreachable!("compact completion append requires a segmented production journal");
        };
        journal.append_compact_completion(scratch);
    }

    pub(in crate::engine_v2::scheduler::kernel) fn supports_compact_materialization(&self) -> bool {
        matches!(self, Self::Segmented(_))
    }

    pub(in crate::engine_v2::scheduler::kernel) fn acquire_compact_materialization_storage(
        &mut self,
        scratch: &mut CompactMaterializationFrame,
    ) -> Result<(), EngineV2Error> {
        let Self::Segmented(journal) = self else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact materialization requires a segmented production journal"
                    .to_string(),
            });
        };
        journal.acquire_compact_materialization_storage(scratch);
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::kernel) fn prepare_compact_materialization(
        &mut self,
    ) -> Result<(), EngineV2Error> {
        let Self::Segmented(journal) = self else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact materialization requires a segmented production journal"
                    .to_string(),
            });
        };
        journal.prepare_compact_materialization()
    }

    pub(in crate::engine_v2::scheduler::kernel) fn append_compact_materialization(
        &mut self,
        scratch: &mut CompactMaterializationFrame,
    ) {
        let Self::Segmented(journal) = self else {
            unreachable!("compact materialization append requires a segmented production journal");
        };
        journal.append_compact_materialization(scratch);
    }

    pub(in crate::engine_v2::scheduler::kernel) fn prepare_append(
        &mut self,
        delta: &TransitionDelta,
    ) -> Result<JournalAppendToken, EngineV2Error> {
        match self {
            Self::Merged(total) => {
                if let Some(existing) = (**total).as_ref() {
                    existing.preflight_known_sequential_merge(delta)?;
                }
                Ok(JournalAppendToken::MERGED)
            }
            Self::Segmented(journal) => journal.prepare_append(delta),
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn append_owned(
        &mut self,
        delta: TransitionDelta,
        token: JournalAppendToken,
    ) {
        match self {
            Self::Merged(total) => {
                if let Some(existing) = (**total).as_mut() {
                    existing.merge_preflighted(delta);
                } else {
                    **total = Some(delta);
                }
            }
            Self::Segmented(journal) => journal.append_owned(delta, token),
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn append_reusing(
        &mut self,
        delta: &mut TransitionDelta,
        token: JournalAppendToken,
    ) {
        match self {
            Self::Merged(total) => {
                if let Some(existing) = (**total).as_mut() {
                    existing.merge_preflighted_reusing(delta);
                } else {
                    **total = Some(std::mem::take(delta));
                }
            }
            Self::Segmented(journal) => journal.append_reusing(delta, token),
        }
    }

    pub(in crate::engine_v2::scheduler::kernel) fn rollback_error(
        &mut self,
        state: &mut SchedulerState,
        error: EngineV2Error,
        phase: &'static str,
    ) -> EngineV2Error {
        match self {
            Self::Merged(total) => match (**total).as_ref() {
                Some(applied) => rollback_error(state, applied, error, phase),
                None => error,
            },
            Self::Segmented(journal) => journal.rollback_error(state, error, phase),
        }
    }
}

pub(super) struct BoundarySegment {
    pub(super) delta: TransitionDelta,
    pub(super) compact_resource_advance: Option<AppliedCompactResourceAdvance>,
    pub(super) compact_admission: Option<AppliedCompactScalarAdmission>,
    pub(super) compact_completion: CompactCompletionFrame,
    pub(super) compact_completion_active: bool,
    pub(super) compact_materialization: CompactMaterializationFrame,
    pub(super) compact_materialization_active: bool,
    pub(super) projection: BoundaryProjectionShape,
    pub(super) handle: Option<ShapeHandle>,
}

impl Default for BoundarySegment {
    fn default() -> Self {
        Self {
            delta: TransitionDelta::default(),
            compact_resource_advance: None,
            compact_admission: None,
            compact_completion: CompactCompletionFrame::default(),
            compact_completion_active: false,
            compact_materialization: CompactMaterializationFrame::default(),
            compact_materialization_active: false,
            projection: BoundaryProjectionShape {
                active_resource_wall: false,
                cursors: false,
            },
            handle: None,
        }
    }
}

impl BoundarySegment {
    pub(super) fn materialize_delta(
        &self,
        state: &SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        match self.compact_resource_advance.as_ref() {
            Some(applied) => Ok(applied.materialize_delta()),
            None => match self.compact_admission.as_ref() {
                Some(applied) => applied.materialize_delta(state),
                None if self.compact_completion_active => {
                    self.compact_completion.materialize_delta(state)
                }
                None if self.compact_materialization_active => {
                    Ok(self.compact_materialization.materialize_delta())
                }
                None => Ok(self.delta.clone()),
            },
        }
    }
}

pub(super) fn take_cursor_scratch(delta: &mut TransitionDelta) -> Option<CursorState> {
    delta.cursors.iter_mut().find_map(|edit| edit.before.take())
}

/// Borrowed B12 direct runtime projection of one successfully applied boundary.
pub(in crate::engine_v2) struct AppliedBoundarySegments<'a> {
    pub(super) segments: &'a [BoundarySegment],
    pub(super) projection_interner: &'a StructuralInterner,
}

impl AppliedBoundarySegments<'_> {
    #[cfg(test)]
    pub(in crate::engine_v2) fn segment_kind_counts_for_test(&self) -> [u64; 5] {
        let mut counts = [0_u64; 5];
        for segment in self.segments {
            let index = if segment.compact_resource_advance.is_some() {
                0
            } else if segment.compact_completion_active {
                1
            } else if segment.compact_materialization_active {
                2
            } else if segment.compact_admission.is_some() {
                3
            } else {
                4
            };
            counts[index] = counts[index]
                .checked_add(1)
                .expect("test boundary segment count fits u64");
        }
        counts
    }

    pub(in crate::engine_v2) fn consumed_event_keys(
        &self,
        _state: &SchedulerState,
    ) -> Result<SmallVec<[EventKey; 4]>, EngineV2Error> {
        let mut keys = SmallVec::new();
        for segment in self.segments {
            if segment.compact_resource_advance.is_some() || segment.compact_admission.is_some() {
                continue;
            }
            if segment.compact_completion_active {
                keys.extend(
                    segment
                        .compact_completion
                        .consumed
                        .iter()
                        .map(|event| event.key),
                );
                continue;
            }
            if segment.compact_materialization_active {
                keys.extend(
                    segment
                        .compact_materialization
                        .consumed
                        .iter()
                        .map(|event| event.key),
                );
                continue;
            }
            keys.extend(segment.delta.consumed.iter().map(|event| event.key));
        }
        Ok(keys)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn consumed_event_keys_via_rich_view_for_test(
        &self,
        state: &SchedulerState,
    ) -> Result<Vec<EventKey>, EngineV2Error> {
        let mut keys = Vec::new();
        for segment in self.segments {
            keys.extend(
                segment
                    .materialize_delta(state)?
                    .consumed
                    .into_iter()
                    .map(|event| event.key),
            );
        }
        Ok(keys)
    }

    pub(in crate::engine_v2) fn active_resource_wall(
        &self,
    ) -> impl Iterator<Item = (&[ResourceId], i128)> {
        self.segments.iter().flat_map(|segment| {
            let compact = segment
                .compact_resource_advance
                .as_ref()
                .filter(|advance| !advance.active_resources.is_empty())
                .map(|advance| (advance.active_resources.as_slice(), advance.elapsed.raw()))
                .into_iter();
            let rich = self
                .projection(segment)
                .active_resource_wall
                .then_some(&segment.delta.accounting.active_resource_wall)
                .into_iter()
                .flat_map(|entries| {
                    entries
                        .iter()
                        .map(|(resources, elapsed)| (resources.as_slice(), *elapsed))
                });
            compact.chain(rich)
        })
    }

    pub(in crate::engine_v2) fn cursor_edits(&self) -> impl Iterator<Item = &CursorEdit> {
        self.segments.iter().flat_map(|segment| {
            let cursors: &[CursorEdit] = if segment.compact_materialization_active {
                &segment.compact_materialization.cursors
            } else if self.projection(segment).cursors {
                &segment.delta.cursors
            } else {
                &[]
            };
            cursors.iter()
        })
    }

    fn projection(&self, segment: &BoundarySegment) -> BoundaryProjectionShape {
        match segment.handle.and_then(|handle| {
            self.projection_interner.resolve(handle).filter(|shape| {
                *shape == &StructuralShape::BoundaryProjection(segment.projection.bits())
            })
        }) {
            Some(StructuralShape::BoundaryProjection(bits))
                if *bits == segment.projection.bits() =>
            {
                segment.projection
            }
            _ => projection_shape(&segment.delta),
        }
    }
}

pub(super) fn projection_shape(delta: &TransitionDelta) -> BoundaryProjectionShape {
    BoundaryProjectionShape {
        active_resource_wall: !delta.accounting.active_resource_wall.is_empty(),
        cursors: !delta.cursors.is_empty(),
    }
}
