use std::collections::BTreeMap;

use smallvec::SmallVec;

mod boundary;
mod segmented;

use super::super::delta::SchedulerChoiceAuthorityEdit;
use super::super::executor::{StructuralInterner, StructuralShape};
use super::super::{
    AccountingDelta, CursorState, DurationTick, EngineV2Error, InstanceId, JobId, ResourceId,
    SchedulerState, TransitionDelta,
};
use super::{
    AppliedCompactResourceAdvance, AppliedCompactScalarAdmission, CompactCompletionFrame,
    CompactMaterializationFrame,
};
use crate::engine_v2::accounting::CompletedRecordAccounting;
#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::{
    record_delta_merge_footprint, DeltaMergeFootprint,
};
#[cfg(test)]
use crate::engine_v2::scheduler::state::record_scheduler_preflight_footprint;
pub(in crate::engine_v2) use boundary::AppliedBoundarySegments;
use boundary::{
    projection_shape, take_cursor_scratch, BoundaryProjectionShape, BoundarySegment,
    JournalAppendToken,
};
pub(super) use boundary::{
    AdmissionEpochCheckpoint, AdmissionEpochContinuationProof, BoundaryJournal,
};
pub(in crate::engine_v2) use segmented::SegmentedBoundaryJournal;

const RUNTIME_PROJECTION_SCHEMA_BUDGET_BYTES: usize = 16 * 1024;
const INLINE_PROOF_COLUMN_KEYS: usize = 4;

trait ProofValue: Copy {
    fn checked_proof_add(self, incoming: Self) -> Option<Self>;
    fn overflow_error() -> EngineV2Error;
}

impl ProofValue for i128 {
    fn checked_proof_add(self, incoming: Self) -> Option<Self> {
        self.checked_add(incoming)
    }

    fn overflow_error() -> EngineV2Error {
        EngineV2Error::TickOverflow
    }
}

impl ProofValue for u128 {
    fn checked_proof_add(self, incoming: Self) -> Option<Self> {
        self.checked_add(incoming)
    }

    fn overflow_error() -> EngineV2Error {
        EngineV2Error::CapacityOverflow
    }
}

impl ProofValue for u64 {
    fn checked_proof_add(self, incoming: Self) -> Option<Self> {
        self.checked_add(incoming)
    }

    fn overflow_error() -> EngineV2Error {
        EngineV2Error::IdentityOverflow("accounting count")
    }
}

/// Reusable exact map accumulator for one B5 accounting column.
///
/// Common cardinalities remain sorted in inline storage. The fifth distinct
/// key promotes the current boundary to the canonical tree representation,
/// preserving logarithmic arbitrary-cardinality behavior. Reset retains the
/// inline keys and their owned buffers for the next boundary; tree spill state
/// is bounded to one live boundary.
#[derive(Debug)]
struct ProofColumn<K, V> {
    inline: SmallVec<[(K, V); INLINE_PROOF_COLUMN_KEYS]>,
    used: usize,
    spill: BTreeMap<K, V>,
    spilling: bool,
}

impl<K, V> Default for ProofColumn<K, V> {
    fn default() -> Self {
        Self {
            inline: SmallVec::new(),
            used: 0,
            spill: BTreeMap::new(),
            spilling: false,
        }
    }
}

impl<K: Ord + Clone, V: ProofValue> ProofColumn<K, V> {
    fn reset(&mut self) {
        self.used = 0;
        self.spill.clear();
        self.spilling = false;
    }

    fn preflight_append(&self, incoming: &BTreeMap<K, V>) -> Result<(), EngineV2Error> {
        for (key, value) in incoming {
            self.preflight_one(key, *value)?;
        }
        Ok(())
    }

    fn preflight_one(&self, key: &K, value: V) -> Result<(), EngineV2Error> {
        if let Some(current) = self.get(key) {
            current
                .checked_proof_add(value)
                .ok_or_else(V::overflow_error)?;
        }
        Ok(())
    }

    fn append_preflighted(&mut self, incoming: &BTreeMap<K, V>) {
        for (key, value) in incoming {
            self.append_one_preflighted(key, *value);
        }
    }

    fn append_one_preflighted(&mut self, key: &K, value: V) {
        if self.spilling {
            self.append_spilled(key, value);
            return;
        }
        match self.inline[..self.used].binary_search_by(|entry| entry.0.cmp(key)) {
            Ok(index) => {
                self.inline[index].1 = self.inline[index]
                    .1
                    .checked_proof_add(value)
                    .expect("inline accounting proof merge was preflighted");
            }
            Err(index) if self.used < INLINE_PROOF_COLUMN_KEYS => {
                if self.used < self.inline.len() {
                    self.inline[self.used].0.clone_from(key);
                    self.inline[self.used].1 = value;
                } else {
                    self.inline.push((key.clone(), value));
                }
                self.inline[index..=self.used].rotate_right(1);
                self.used += 1;
            }
            Err(_) => {
                self.promote_to_spill();
                self.append_spilled(key, value);
            }
        }
    }

    fn get(&self, key: &K) -> Option<V> {
        if self.spilling {
            return self.spill.get(key).copied();
        }
        self.inline[..self.used]
            .binary_search_by(|entry| entry.0.cmp(key))
            .ok()
            .map(|index| self.inline[index].1)
    }

    fn promote_to_spill(&mut self) {
        debug_assert!(!self.spilling);
        for (key, value) in &self.inline[..self.used] {
            self.spill.insert(key.clone(), *value);
        }
        self.spilling = true;
    }

    fn append_spilled(&mut self, key: &K, value: V) {
        if let Some(current) = self.spill.get_mut(key) {
            *current = current
                .checked_proof_add(value)
                .expect("spilled accounting proof merge was preflighted");
        } else {
            self.spill.insert(key.clone(), value);
        }
    }
}

impl ProofColumn<Vec<ResourceId>, i128> {
    fn preflight_resource_key(&self, key: &[ResourceId], value: i128) -> Result<(), EngineV2Error> {
        let current = if self.spilling {
            self.spill.get(key).copied()
        } else {
            self.inline[..self.used]
                .binary_search_by(|entry| entry.0.as_slice().cmp(key))
                .ok()
                .map(|index| self.inline[index].1)
        };
        if let Some(current) = current {
            current
                .checked_add(value)
                .ok_or(EngineV2Error::TickOverflow)?;
        }
        Ok(())
    }

    fn append_resource_key_preflighted(&mut self, key: &[ResourceId], value: i128) {
        if self.spilling {
            if let Some(current) = self.spill.get_mut(key) {
                *current = current
                    .checked_add(value)
                    .expect("spilled active-resource proof merge was preflighted");
            } else {
                self.spill.insert(key.to_vec(), value);
            }
            return;
        }
        match self.inline[..self.used].binary_search_by(|entry| entry.0.as_slice().cmp(key)) {
            Ok(index) => {
                self.inline[index].1 = self.inline[index]
                    .1
                    .checked_add(value)
                    .expect("inline active-resource proof merge was preflighted");
            }
            Err(index) if self.used < INLINE_PROOF_COLUMN_KEYS => {
                if self.used < self.inline.len() {
                    self.inline[self.used].0.clear();
                    self.inline[self.used].0.extend_from_slice(key);
                    self.inline[self.used].1 = value;
                } else {
                    self.inline.push((key.to_vec(), value));
                }
                self.inline[index..=self.used].rotate_right(1);
                self.used += 1;
            }
            Err(_) => {
                self.promote_to_spill();
                self.spill.insert(key.to_vec(), value);
            }
        }
    }
}

/// Exact boundary-local authority for the fallible arithmetic performed by a
/// later canonical accounting-delta expansion.
///
/// This is deliberately private to the production journal: B5 adds no new
/// cross-domain visibility surface. It retains aggregate columns and trace
/// cardinality, never rich trace spans.
#[derive(Debug, Default)]
struct AccountingMergeProof {
    elapsed: DurationTick,
    stage_service: ProofColumn<String, i128>,
    stage_wait: ProofColumn<String, i128>,
    resource_busy: ProofColumn<ResourceId, u128>,
    queue_area: ProofColumn<ResourceId, i128>,
    active_resource_wall: ProofColumn<Vec<ResourceId>, i128>,
    base_busy_wall: ProofColumn<String, i128>,
    stage_count: ProofColumn<String, u64>,
    batch_count: ProofColumn<String, u64>,
    trace_span_count: usize,
}

impl AccountingMergeProof {
    fn reset(&mut self) {
        self.elapsed = DurationTick::ZERO;
        self.stage_service.reset();
        self.stage_wait.reset();
        self.resource_busy.reset();
        self.queue_area.reset();
        self.active_resource_wall.reset();
        self.base_busy_wall.reset();
        self.stage_count.reset();
        self.batch_count.reset();
        self.trace_span_count = 0;
    }

    fn preflight_append(&self, other: &AccountingDelta) -> Result<(), EngineV2Error> {
        self.elapsed
            .raw()
            .checked_add(other.elapsed.raw())
            .ok_or(EngineV2Error::TickOverflow)?;
        self.stage_service.preflight_append(&other.stage_service)?;
        self.stage_wait.preflight_append(&other.stage_wait)?;
        self.resource_busy.preflight_append(&other.resource_busy)?;
        self.queue_area.preflight_append(&other.queue_area)?;
        self.active_resource_wall
            .preflight_append(&other.active_resource_wall)?;
        self.base_busy_wall
            .preflight_append(&other.base_busy_wall)?;
        self.stage_count.preflight_append(&other.stage_count)?;
        self.batch_count.preflight_append(&other.batch_count)?;
        self.trace_span_count
            .checked_add(other.trace_spans.len())
            .ok_or(EngineV2Error::IdentityOverflow("trace span"))?;
        Ok(())
    }

    fn append_preflighted(&mut self, other: &AccountingDelta) {
        self.elapsed = self
            .elapsed
            .checked_add(other.elapsed)
            .expect("accounting journal proof was preflighted");
        self.stage_service.append_preflighted(&other.stage_service);
        self.stage_wait.append_preflighted(&other.stage_wait);
        self.resource_busy.append_preflighted(&other.resource_busy);
        self.queue_area.append_preflighted(&other.queue_area);
        self.active_resource_wall
            .append_preflighted(&other.active_resource_wall);
        self.base_busy_wall
            .append_preflighted(&other.base_busy_wall);
        self.stage_count.append_preflighted(&other.stage_count);
        self.batch_count.append_preflighted(&other.batch_count);
        self.trace_span_count = self
            .trace_span_count
            .checked_add(other.trace_spans.len())
            .expect("accounting journal trace count was preflighted");
    }

    fn preflight_completed_record(
        &self,
        completed: &CompletedRecordAccounting,
    ) -> Result<(), EngineV2Error> {
        let record = completed.record();
        self.stage_service
            .preflight_one(&record.stage, completed.service_ticks())?;
        self.stage_wait
            .preflight_one(&record.stage, completed.wait_ticks())?;
        self.resource_busy
            .preflight_one(&record.resource, completed.busy_capacity_ticks())?;
        self.queue_area
            .preflight_one(&record.resource, record.queue_area_ticks)?;
        self.stage_count.preflight_one(&record.stage, 1)?;
        if let Some(batch) = record.batch.as_ref() {
            self.batch_count.preflight_one(batch, 1)?;
        }
        self.trace_span_count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("trace span"))?;
        Ok(())
    }

    fn append_completed_record(&mut self, completed: &CompletedRecordAccounting) {
        let record = completed.record();
        self.stage_service
            .append_one_preflighted(&record.stage, completed.service_ticks());
        self.stage_wait
            .append_one_preflighted(&record.stage, completed.wait_ticks());
        self.resource_busy
            .append_one_preflighted(&record.resource, completed.busy_capacity_ticks());
        self.queue_area
            .append_one_preflighted(&record.resource, record.queue_area_ticks);
        self.stage_count.append_one_preflighted(&record.stage, 1);
        if let Some(batch) = record.batch.as_ref() {
            self.batch_count.append_one_preflighted(batch, 1);
        }
        self.trace_span_count = self
            .trace_span_count
            .checked_add(1)
            .expect("compact completion trace count was preflighted");
    }

    fn preflight_resource_advance(
        &self,
        elapsed: DurationTick,
        active_resources: &[ResourceId],
    ) -> Result<(), EngineV2Error> {
        self.elapsed
            .raw()
            .checked_add(elapsed.raw())
            .ok_or(EngineV2Error::TickOverflow)?;
        if !active_resources.is_empty() {
            self.active_resource_wall
                .preflight_resource_key(active_resources, elapsed.raw())?;
        }
        Ok(())
    }

    fn append_resource_advance(&mut self, elapsed: DurationTick, active_resources: &[ResourceId]) {
        self.elapsed = self
            .elapsed
            .checked_add(elapsed)
            .expect("compact resource-advance accounting proof was preflighted");
        if !active_resources.is_empty() {
            self.active_resource_wall
                .append_resource_key_preflighted(active_resources, elapsed.raw());
        }
    }
}

/// Compact B5 authority for expanding already-applied canonical segments into
/// one rich `TransitionDelta` without doing that expansion on the success path.
#[derive(Debug, Default)]
struct KnownSequentialMergeProof {
    scheduler_choice_authority: Option<SchedulerChoiceAuthorityEdit>,
    accounting: AccountingMergeProof,
    resource_operation_count: u64,
    segments: usize,
}

impl KnownSequentialMergeProof {
    fn reset(&mut self) {
        self.scheduler_choice_authority = None;
        self.accounting.reset();
        self.resource_operation_count = 0;
        self.segments = 0;
    }

    const fn is_empty(&self) -> bool {
        self.segments == 0
    }

    fn preflight_append(&self, delta: &TransitionDelta) -> Result<(), EngineV2Error> {
        let incoming_operation_count = u64::try_from(delta.resource_operations.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("resource operation index"))?;
        if self.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        record_delta_merge_footprint(DeltaMergeFootprint {
            known_sequential_preflights: 1,
            ..DeltaMergeFootprint::default()
        });
        self.scheduler_choice_authority
            .expect("nonempty merge proof has scheduler-choice authority")
            .checked_merged(delta.scheduler_choice_authority)?;
        self.accounting.preflight_append(&delta.accounting)?;
        for index in delta
            .started
            .iter()
            .map(|report| report.operation_index)
            .chain(delta.completed.iter().map(|report| report.operation_index))
        {
            index
                .checked_add(self.resource_operation_count)
                .ok_or(EngineV2Error::IdentityOverflow("resource operation index"))?;
        }
        self.resource_operation_count
            .checked_add(incoming_operation_count)
            .ok_or(EngineV2Error::IdentityOverflow("resource operation index"))?;
        Ok(())
    }

    fn append_preflighted(&mut self, delta: &TransitionDelta) {
        let operation_count = u64::try_from(delta.resource_operations.len())
            .expect("journal resource operation count was preflighted");
        if self.is_empty() {
            self.scheduler_choice_authority = Some(delta.scheduler_choice_authority);
            self.resource_operation_count = operation_count;
        } else {
            let authority = self
                .scheduler_choice_authority
                .expect("nonempty merge proof has scheduler-choice authority");
            self.scheduler_choice_authority = Some(
                authority
                    .checked_merged(delta.scheduler_choice_authority)
                    .expect("scheduler-choice journal proof was preflighted"),
            );
            self.resource_operation_count = self
                .resource_operation_count
                .checked_add(operation_count)
                .expect("journal resource operation count was preflighted");
        }
        self.accounting.append_preflighted(&delta.accounting);
        self.segments = self
            .segments
            .checked_add(1)
            .expect("journal segment count exceeds addressable memory");
    }

    fn preflight_compact_scalar_admission(
        &self,
        resource_operation_count: u64,
    ) -> Result<(), EngineV2Error> {
        if resource_operation_count == 0 {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact admission has no resource operation".to_string(),
            });
        }
        if self.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        record_delta_merge_footprint(DeltaMergeFootprint {
            known_sequential_preflights: 1,
            ..DeltaMergeFootprint::default()
        });
        self.scheduler_choice_authority
            .expect("nonempty merge proof has scheduler-choice authority")
            .checked_merged(SchedulerChoiceAuthorityEdit::default())?;
        self.resource_operation_count
            .checked_add(resource_operation_count)
            .ok_or(EngineV2Error::IdentityOverflow("resource operation index"))?;
        Ok(())
    }

    fn append_compact_scalar_admission(&mut self, resource_operation_count: u64) {
        if self.is_empty() {
            self.scheduler_choice_authority = Some(SchedulerChoiceAuthorityEdit::default());
            self.resource_operation_count = resource_operation_count;
        } else {
            let authority = self
                .scheduler_choice_authority
                .expect("nonempty merge proof has scheduler-choice authority");
            self.scheduler_choice_authority = Some(
                authority
                    .checked_merged(SchedulerChoiceAuthorityEdit::default())
                    .expect("compact admission scheduler-choice proof was preflighted"),
            );
            self.resource_operation_count = self
                .resource_operation_count
                .checked_add(resource_operation_count)
                .expect("compact admission resource operation count was preflighted");
        }
        self.segments = self
            .segments
            .checked_add(1)
            .expect("journal segment count exceeds addressable memory");
    }

    fn preflight_compact_resource_advance(
        &self,
        elapsed: DurationTick,
        active_resources: &[ResourceId],
    ) -> Result<(), EngineV2Error> {
        if !self.is_empty() {
            #[cfg(test)]
            record_delta_merge_footprint(DeltaMergeFootprint {
                known_sequential_preflights: 1,
                ..DeltaMergeFootprint::default()
            });
            self.scheduler_choice_authority
                .expect("nonempty merge proof has scheduler-choice authority")
                .checked_merged(SchedulerChoiceAuthorityEdit::default())?;
            self.resource_operation_count
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("resource operation index"))?;
        }
        self.accounting
            .preflight_resource_advance(elapsed, active_resources)
    }

    fn append_compact_resource_advance(
        &mut self,
        elapsed: DurationTick,
        active_resources: &[ResourceId],
    ) {
        if self.is_empty() {
            self.scheduler_choice_authority = Some(SchedulerChoiceAuthorityEdit::default());
            self.resource_operation_count = 1;
        } else {
            let authority = self
                .scheduler_choice_authority
                .expect("nonempty merge proof has scheduler-choice authority");
            self.scheduler_choice_authority = Some(
                authority
                    .checked_merged(SchedulerChoiceAuthorityEdit::default())
                    .expect("compact resource-advance scheduler-choice proof was preflighted"),
            );
            self.resource_operation_count = self
                .resource_operation_count
                .checked_add(1)
                .expect("compact resource-advance operation count was preflighted");
        }
        self.accounting
            .append_resource_advance(elapsed, active_resources);
        self.segments = self
            .segments
            .checked_add(1)
            .expect("journal segment count exceeds addressable memory");
    }

    fn preflight_compact_completion(
        &self,
        resource_operation_count: u64,
        completed_record: Option<&CompletedRecordAccounting>,
    ) -> Result<(), EngineV2Error> {
        if resource_operation_count == 0 {
            return Err(EngineV2Error::KernelInvariant {
                phase: "segmented-boundary-journal",
                message: "compact completion has no resource operation".to_string(),
            });
        }
        if let Some(completed) = completed_record {
            self.accounting.preflight_completed_record(completed)?;
        }
        if self.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        record_delta_merge_footprint(DeltaMergeFootprint {
            known_sequential_preflights: 1,
            ..DeltaMergeFootprint::default()
        });
        self.scheduler_choice_authority
            .expect("nonempty merge proof has scheduler-choice authority")
            .checked_merged(SchedulerChoiceAuthorityEdit::default())?;
        self.resource_operation_count
            .checked_add(resource_operation_count)
            .ok_or(EngineV2Error::IdentityOverflow("resource operation index"))?;
        Ok(())
    }

    fn append_compact_completion(
        &mut self,
        resource_operation_count: u64,
        completed_record: Option<&CompletedRecordAccounting>,
    ) {
        if self.is_empty() {
            self.scheduler_choice_authority = Some(SchedulerChoiceAuthorityEdit::default());
            self.resource_operation_count = resource_operation_count;
        } else {
            let authority = self
                .scheduler_choice_authority
                .expect("nonempty merge proof has scheduler-choice authority");
            self.scheduler_choice_authority = Some(
                authority
                    .checked_merged(SchedulerChoiceAuthorityEdit::default())
                    .expect("compact completion scheduler-choice proof was preflighted"),
            );
            self.resource_operation_count = self
                .resource_operation_count
                .checked_add(resource_operation_count)
                .expect("compact completion resource operation count was preflighted");
        }
        if let Some(completed) = completed_record {
            self.accounting.append_completed_record(completed);
        }
        self.segments = self
            .segments
            .checked_add(1)
            .expect("journal segment count exceeds addressable memory");
    }

    fn preflight_compact_materialization(&self) -> Result<(), EngineV2Error> {
        if self.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        record_delta_merge_footprint(DeltaMergeFootprint {
            known_sequential_preflights: 1,
            ..DeltaMergeFootprint::default()
        });
        self.scheduler_choice_authority
            .expect("nonempty merge proof has scheduler-choice authority")
            .checked_merged(SchedulerChoiceAuthorityEdit::default())?;
        Ok(())
    }

    fn append_compact_materialization(&mut self) {
        if self.is_empty() {
            self.scheduler_choice_authority = Some(SchedulerChoiceAuthorityEdit::default());
            self.resource_operation_count = 0;
        } else {
            let authority = self
                .scheduler_choice_authority
                .expect("nonempty merge proof has scheduler-choice authority");
            self.scheduler_choice_authority = Some(
                authority
                    .checked_merged(SchedulerChoiceAuthorityEdit::default())
                    .expect("compact materialization scheduler-choice proof was preflighted"),
            );
        }
        self.segments = self
            .segments
            .checked_add(1)
            .expect("journal segment count exceeds addressable memory");
    }
}
