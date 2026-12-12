mod admission;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/admission_continuation.rs"]
mod admission_continuation_tests;
mod compact_transaction;
mod completion;
mod completion_receipt;
mod dispatch;
mod helpers;
mod journal;
mod materialization;
mod phases;
mod prepared;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/prepared_admission.rs"]
mod prepared_admission_tests;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/prepared_completion.rs"]
mod prepared_completion_tests;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/prepared_materialization.rs"]
mod prepared_materialization_tests;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/prepared_resource_advance.rs"]
mod prepared_resource_advance_tests;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/production_materialization.rs"]
mod production_materialization_acceptance_tests;
mod program_authority;
mod qec;
mod recovery;
mod reusable;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/structural_batch_admission.rs"]
mod structural_batch_admission_tests;
#[cfg(test)]
#[path = "../../tests/scheduler/kernel/structural_continuation.rs"]
mod structural_continuation_tests;
mod topology;
use super::state::{
    PreparedKernelCommit, PreparedKernelTransactionKind, SchedulerChoiceFrontierAuthority,
};
use super::{
    resident_structural_authority, AdmissionGuard, Allocation, BatchTimeoutEvent, BoundaryReason,
    CursorState, DqcOwnershipLifecycle, DurationTick, EngineV2Error, EventFrontierAuthority,
    InstanceId, NodeTemplate, PlanningAuthority, PolicyState, ReadyEntry, ResourceId,
    ResourceTransaction, RunningEntry, RuntimeInstance, ScheduledEvent, SchedulerState, SequenceId,
    StructuralAuthoritySource, StructuralLifecycleWitness, TemplateId, Tick, TransitionDelta,
    ValueChange,
};
#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::{
    record_delta_merge_footprint, DeltaMergeFootprint,
};
#[cfg(test)]
pub(in crate::engine_v2) use admission::{
    admission_epoch_continuation_accepts_for_test, admission_epoch_survivor_validations_for_test,
    admission_order_rebuild_footprint_for_test, candidate_projection_count_for_test,
    reset_admission_epoch_survivor_validations_for_test,
    reset_admission_order_rebuild_footprint_for_test, reset_candidate_projection_count_for_test,
    set_admission_order_continuation_control_for_test,
    set_admission_order_transition_profile_tracking_for_test,
};
pub(in crate::engine_v2::scheduler) use compact_transaction::{
    AppliedAdmissionResource, AppliedCompactResourceAdvance, AppliedCompactScalarAdmission,
    CompactAdmissionMaterialization, CompactCompletionFrame, CompactCompletionInstanceEndpoint,
    CompactCompletionRunningEndpoint, CompactCompletionTransaction, CompactMaterializationFrame,
    CompactMaterializationTransaction, CompactResourceAdvanceTransaction,
    CompactScalarAdmissionTransaction, PreparedAdmissionResource,
};
#[cfg(test)]
use completion_receipt::set_sealed_completion_receipt_control_for_test;
pub(in crate::engine_v2::scheduler) use completion_receipt::SealedCompletionReceipt;
use completion_receipt::{
    is_prepared_completion_shape, prepared_completion_path, PreparedCompletionPath,
};
#[cfg(test)]
pub(in crate::engine_v2) use dispatch::{
    compact_qec_admission_authority_control_enabled,
    set_compact_qec_admission_authority_control_for_test,
};
pub(in crate::engine_v2::scheduler::kernel) use helpers::{
    action_delta, action_delta_into, has_effects, prepared_admission_invariant,
    prepared_kernel_transaction_invariant, rollback_error,
};
#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) use helpers::{
    prepared_completion_invariant, prepared_materialization_invariant, record_journal_commit,
    record_reusing_first_assignment, JournalCommitKind,
};
use journal::BoundaryJournal;
pub(in crate::engine_v2) use journal::{AppliedBoundarySegments, SegmentedBoundaryJournal};
pub(in crate::engine_v2::scheduler) use prepared::SealedMaterializationReceipt;
use prepared::{is_prepared_materialization_shape, prepared_materialization_receipt};
use program_authority::PreparedProgramAuthority;
pub(in crate::engine_v2) use reusable::ReusableKernelExecution;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Boundary {
    pub at: Tick,
}

pub struct Kernel;

pub(in crate::engine_v2) struct PreparedAdmissionReceipt {
    planned_at: Tick,
    topology_epoch: u64,
    program: PreparedProgramAuthority,
    template: TemplateId,
    planning_authority: PlanningAuthority,
    policy: PolicyState,
    guard: AdmissionGuard,
    instance: InstanceId,
    duration: DurationTick,
    internally_timed: bool,
    mode: PreparedAdmissionMode,
    scheduler_choice_authority: Option<PreparedSchedulerChoiceAuthority>,
    structural_authority: Option<PreparedStructuralAdmissionAuthority>,
    #[cfg(test)]
    legacy_operation: Option<ResourceTransaction>,
}

struct SealedPreparedAdmission {
    delta: TransitionDelta,
    receipt: PreparedAdmissionReceipt,
}

struct SealedPreparedKernelTransaction {
    delta: TransitionDelta,
    commit: PreparedKernelCommit,
}

struct KernelTransactionCommit {
    delta: TransitionDelta,
    prepared: Option<PreparedKernelCommit>,
}

impl SealedPreparedAdmission {
    fn delta(&self) -> &TransitionDelta {
        &self.delta
    }

    fn into_parts(self) -> (TransitionDelta, PreparedAdmissionReceipt) {
        (self.delta, self.receipt)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PreparedAdmissionMode {
    Scalar,
    Batch {
        resources: Vec<PreparedBatchTimeoutAuthority>,
        newly_issued_timeouts: Vec<BatchTimeoutEvent>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreparedBatchTimeoutAuthority {
    resource: ResourceId,
    generation: u128,
    frontier: EventFrontierAuthority,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreparedSchedulerChoiceAuthority {
    frontier: SchedulerChoiceFrontierAuthority,
    frontier_generation: u128,
    next_sequence: SequenceId,
    next_queue_sequence: SequenceId,
    ready_len: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PreparedStructuralAdmissionAuthority {
    lifecycle: StructuralLifecycleWitness,
    source_authority: StructuralAuthoritySource,
    source_signature: Arc<[u8]>,
    recurrence_signature: Arc<[u8]>,
    cursor_snapshot: Option<CursorState>,
}

#[cfg(test)]
static LEGACY_PREPARED_ADMISSION_OPERATION_CONTROL: AtomicBool = AtomicBool::new(false);

impl PreparedStructuralAdmissionAuthority {
    fn capture(
        state: &SchedulerState,
        instance: InstanceId,
    ) -> Result<Option<Self>, EngineV2Error> {
        let Some(lifecycle) = state.structural_recurrence.lifecycle(instance).cloned() else {
            return Ok(None);
        };
        if !lifecycle.is_queued() {
            return Err(prepared_admission_invariant(
                "prepared admission structural lifecycle is not queued",
            ));
        }
        let family = lifecycle.source().family();
        let (source, source_authority) = resident_structural_authority(
            &state.structural_families,
            &state.structural_fallbacks,
            family,
        )?
        .ok_or_else(|| {
            prepared_admission_invariant("prepared admission structural authority is missing")
        })?;
        let recurrence = state
            .structural_recurrence
            .get(lifecycle.source().recurrence())
            .ok_or_else(|| {
                prepared_admission_invariant("prepared admission structural recurrence is missing")
            })?;
        Ok(Some(Self {
            lifecycle,
            source_authority,
            source_signature: Arc::from(source.signature()),
            recurrence_signature: recurrence.progress_signature(),
            cursor_snapshot: state.cursors.0.get(&recurrence.key().cursor()).cloned(),
        }))
    }

    fn validate(&self, state: &SchedulerState, instance: InstanceId) -> Result<(), EngineV2Error> {
        let stale =
            || prepared_admission_invariant("prepared admission structural authority is stale");
        if state.structural_recurrence.lifecycle(instance) != Some(&self.lifecycle) {
            return Err(stale());
        }
        let family = self.lifecycle.source().family();
        let Some((source, source_authority)) = resident_structural_authority(
            &state.structural_families,
            &state.structural_fallbacks,
            family,
        )?
        else {
            return Err(stale());
        };
        let Some(recurrence) = state
            .structural_recurrence
            .get(self.lifecycle.source().recurrence())
        else {
            return Err(stale());
        };
        if source_authority != self.source_authority
            || source.signature() != self.source_signature.as_ref()
            || recurrence.progress_signature() != self.recurrence_signature
            || state.cursors.0.get(&recurrence.key().cursor()) != self.cursor_snapshot.as_ref()
        {
            return Err(stale());
        }
        Ok(())
    }
}

impl PreparedSchedulerChoiceAuthority {
    fn new(state: &SchedulerState) -> Self {
        Self {
            frontier: state.scheduler_choice_frontier_authority(),
            frontier_generation: state.scheduler_choice_frontier_generation(),
            next_sequence: state.next_sequence,
            next_queue_sequence: state.next_queue_sequence,
            ready_len: state.ready.0.len(),
        }
    }

    fn validate(&self, state: &SchedulerState) -> Result<(), EngineV2Error> {
        let stale = || {
            prepared_admission_invariant("prepared admission scheduler choice frontier is stale")
        };
        if !state.scheduler_choice_frontier_matches(&self.frontier, self.frontier_generation)
            || state.next_sequence != self.next_sequence
            || state.next_queue_sequence != self.next_queue_sequence
            || state.ready.0.len() != self.ready_len
        {
            return Err(stale());
        }
        Ok(())
    }
}

impl PreparedAdmissionReceipt {
    fn new_compact_scalar(
        state: &SchedulerState,
        instance: &RuntimeInstance,
        guard: AdmissionGuard,
        duration: DurationTick,
        internally_timed: bool,
    ) -> Result<Self, EngineV2Error> {
        let structural_authority =
            PreparedStructuralAdmissionAuthority::capture(state, instance.id)?;
        if structural_authority.is_some() {
            return Err(prepared_admission_invariant(
                "compact scalar receipt cannot replace a structural admission",
            ));
        }
        Ok(Self {
            planned_at: state.now,
            topology_epoch: state.topology_epoch,
            program: PreparedProgramAuthority::capture(state, instance.template)?,
            template: instance.template,
            planning_authority: state.planning_authority().clone(),
            policy: state.policy.clone(),
            guard,
            instance: instance.id,
            duration,
            internally_timed,
            mode: PreparedAdmissionMode::Scalar,
            scheduler_choice_authority: None,
            structural_authority,
            #[cfg(test)]
            legacy_operation: None,
        })
    }

    fn new(
        state: &SchedulerState,
        instance: &RuntimeInstance,
        operation: &ResourceTransaction,
        guard: AdmissionGuard,
        duration: DurationTick,
        internally_timed: bool,
    ) -> Result<Self, EngineV2Error> {
        let batch_resources = operation.batch_resource_ids();
        let batch_authorities = batch_resources
            .iter()
            .map(|resource| PreparedBatchTimeoutAuthority {
                resource: *resource,
                generation: state.events.batch_timeout_generation(*resource),
                frontier: state.events.authority(),
            })
            .collect::<Vec<_>>();
        let program = PreparedProgramAuthority::capture(state, instance.template)?;
        let mode = match operation.prepared_batch_timeout_authority()? {
            Some((resources, newly_issued_timeouts)) => {
                if !internally_timed {
                    return Err(prepared_admission_invariant(
                        "prepared batch admission is not internally timed",
                    ));
                }
                if resources != batch_resources {
                    return Err(prepared_admission_invariant(
                        "prepared batch admission resource authority diverged",
                    ));
                }
                PreparedAdmissionMode::Batch {
                    resources: batch_authorities,
                    newly_issued_timeouts,
                }
            }
            None if batch_authorities.is_empty() => PreparedAdmissionMode::Scalar,
            None => {
                return Err(prepared_admission_invariant(
                    "prepared batch admission lost its resource authority",
                ))
            }
        };
        Ok(Self {
            planned_at: state.now,
            topology_epoch: state.topology_epoch,
            program,
            template: instance.template,
            planning_authority: state.planning_authority().clone(),
            policy: state.policy.clone(),
            guard,
            instance: instance.id,
            duration,
            internally_timed,
            mode,
            scheduler_choice_authority: None,
            structural_authority: PreparedStructuralAdmissionAuthority::capture(
                state,
                instance.id,
            )?,
            #[cfg(test)]
            legacy_operation: LEGACY_PREPARED_ADMISSION_OPERATION_CONTROL
                .load(Ordering::Relaxed)
                .then(|| operation.clone()),
        })
    }

    fn with_scheduler_choice_authority(
        mut self,
        authority: PreparedSchedulerChoiceAuthority,
    ) -> Result<Self, EngineV2Error> {
        if self.scheduler_choice_authority.replace(authority).is_some() {
            return Err(prepared_admission_invariant(
                "prepared admission scheduler choice authority is already sealed",
            ));
        }
        Ok(self)
    }

    fn seal(self, delta: TransitionDelta) -> Result<SealedPreparedAdmission, EngineV2Error> {
        self.validate_sealed_delta(&delta)?;
        Ok(SealedPreparedAdmission {
            delta,
            receipt: self,
        })
    }

    fn seal_reusing(self, delta: &TransitionDelta) -> Result<Self, EngineV2Error> {
        self.validate_sealed_delta(delta)?;
        Ok(self)
    }

    fn validate_sealed_delta(&self, delta: &TransitionDelta) -> Result<(), EngineV2Error> {
        if delta.ownerships.len() > 1
            || delta.structural_lifecycles.len() > 1
            || delta
                .structural_lifecycles
                .first()
                .is_some_and(|edit| edit.instance() != self.instance)
        {
            return Err(prepared_admission_invariant(
                "prepared admission lifecycle authorization is noncanonical",
            ));
        }
        Ok(())
    }

    pub(super) fn validate(
        &self,
        state: &SchedulerState,
        delta: &TransitionDelta,
    ) -> Result<usize, EngineV2Error> {
        self.validate_authority(state)?;
        let [started] = delta.started.as_slice() else {
            return Err(prepared_admission_invariant(
                "prepared admission must contain exactly one start",
            ));
        };
        let operation_index = self.operation_index(delta, started.operation_index)?;
        let Some(operation) = delta.resource_operations.get(operation_index) else {
            return Err(prepared_admission_invariant(
                "prepared admission must contain its resource transaction",
            ));
        };
        if delta
            .resource_operations
            .iter()
            .enumerate()
            .any(|(index, operation)| index != operation_index && !operation.is_buffer_claim())
        {
            return Err(prepared_admission_invariant(
                "prepared admission has a non-claim auxiliary resource transaction",
            ));
        }
        if started.instance != self.instance
            || !operation.matches_admission(self.instance, operation.allocations())
        {
            return Err(prepared_admission_invariant(
                "prepared admission receipt does not match its delta",
            ));
        }
        let touches_batch = state
            .resources
            .operations_touch_batch_resource(std::slice::from_ref(operation));
        let scheduled_shape_matches = match &self.mode {
            PreparedAdmissionMode::Scalar => {
                !touches_batch
                    && delta.scheduled.len() <= 1
                    && delta.scheduled.iter().all(|event| {
                        matches!(event.payload, super::EventPayload::Complete(instance) if instance == self.instance)
                    })
            }
            PreparedAdmissionMode::Batch {
                newly_issued_timeouts,
                ..
            } => {
                touches_batch
                    && delta.scheduled.len() == newly_issued_timeouts.len()
                    && delta
                        .scheduled
                        .iter()
                        .zip(newly_issued_timeouts)
                        .all(|(event, timeout)| {
                            matches!(event.payload, super::EventPayload::BatchTimeout(actual) if actual == *timeout)
                        })
            }
        };
        if delta.boundary != BoundaryReason::PolicyDecision
            || delta.diagnostic_boundaries.as_slice()
                != std::slice::from_ref(&BoundaryReason::PolicyDecision)
            || delta.time.is_some()
            || delta.instance_frontier.is_some()
            || delta.topology_epoch.is_some()
            || !delta.consumed.is_empty()
            || !delta.compact_event_sequences.is_empty()
            || !scheduled_shape_matches
            || !delta.completed.is_empty()
            || delta.queue_sequence.is_some()
            || delta.instances.len() != 1
            || delta.ready.len() != 1
            || delta.running.len() != 1
            || !delta.cursors.is_empty()
            || !delta.batch_formations.is_empty()
            || !delta.batch_completion_anchors.is_empty()
            || !delta.batch_completion_issuances.is_empty()
            || !delta.batch_completion_dependencies.is_empty()
            || !delta.resource_bindings.is_empty()
            || !delta.instance_bindings.is_empty()
            || !delta.structural_families.is_empty()
            || !delta.structural_fallbacks.is_empty()
            || !delta.structural_completion_tables.is_empty()
            || !delta.structural_recurrences.is_empty()
            || !delta.structural_sticky_bindings.is_empty()
            || !delta.structural_continuations.is_empty()
        {
            return Err(prepared_admission_invariant(
                "prepared admission delta is not a standalone canonical start",
            ));
        }
        Ok(operation_index)
    }

    fn validate_authority(&self, state: &SchedulerState) -> Result<(), EngineV2Error> {
        if state.now != self.planned_at {
            return Err(prepared_admission_invariant(
                "prepared admission planning time is stale",
            ));
        }
        if state.topology_epoch != self.topology_epoch {
            return Err(prepared_admission_invariant(
                "prepared admission topology epoch is stale",
            ));
        }
        if state.program.revision() != self.program.revision() {
            return Err(prepared_admission_invariant(
                "prepared admission program revision is stale",
            ));
        }
        match &self.structural_authority {
            Some(authority) => authority.validate(state, self.instance)?,
            None if state
                .structural_recurrence
                .lifecycle(self.instance)
                .is_none() => {}
            None => {
                return Err(prepared_admission_invariant(
                    "prepared admission structural authority is stale",
                ))
            }
        }
        self.program.validate_cold(&state.program, self.template)?;
        if state.planning_authority() != &self.planning_authority {
            return Err(prepared_admission_invariant(
                "prepared admission planning authority is stale",
            ));
        }
        if state.policy != self.policy {
            return Err(prepared_admission_invariant(
                "prepared admission policy state is stale",
            ));
        }
        if state.bound_instance_resource(self.instance) != self.guard.instance_binding {
            return Err(prepared_admission_invariant(
                "prepared admission instance binding is stale",
            ));
        }
        if let Some(binding) = &self.guard.sticky_binding {
            if state.try_bound_resource_in_scope(
                binding.key.job,
                &binding.key.scope,
                &binding.key.base,
            )? != binding.expected
            {
                return Err(prepared_admission_invariant(
                    "prepared admission sticky binding is stale",
                ));
            }
        }
        if let Some(ownership) = &self.guard.ownership {
            if state.ownerships.0.get(&ownership.key) != ownership.expected.as_ref() {
                return Err(prepared_admission_invariant(
                    "prepared admission ownership endpoint is stale",
                ));
            }
        }
        if let PreparedAdmissionMode::Batch { resources, .. } = &self.mode {
            for authority in resources {
                if !state.events.has_authority(&authority.frontier)
                    || state.events.batch_timeout_generation(authority.resource)
                        != authority.generation
                {
                    return Err(prepared_admission_invariant(
                        "prepared batch timeout event frontier is stale",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_compact_scalar(
        &self,
        state: &SchedulerState,
        operation: &ResourceTransaction,
        ready: &ReadyEntry,
        running: &RunningEntry,
        scheduled: Option<&ScheduledEvent>,
        sequence: Option<&ValueChange<SequenceId>>,
    ) -> Result<(), EngineV2Error> {
        self.validate_compact_scalar_operands(
            state,
            operation.matches_admission(self.instance, operation.allocations()),
            operation.allocations(),
            state
                .resources
                .operations_touch_batch_resource(std::slice::from_ref(operation)),
            ready,
            running,
            scheduled,
            sequence,
        )
    }

    pub(super) fn validate_flat_compact_scalar(
        &self,
        state: &SchedulerState,
        matches_admission: bool,
        allocations: &[Allocation],
        ready: &ReadyEntry,
        running: &RunningEntry,
        scheduled: Option<&ScheduledEvent>,
        sequence: Option<&ValueChange<SequenceId>>,
    ) -> Result<(), EngineV2Error> {
        self.validate_compact_scalar_operands(
            state,
            matches_admission,
            allocations,
            false,
            ready,
            running,
            scheduled,
            sequence,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn validate_compact_scalar_operands(
        &self,
        state: &SchedulerState,
        matches_admission: bool,
        allocations: &[Allocation],
        touches_batch: bool,
        ready: &ReadyEntry,
        running: &RunningEntry,
        scheduled: Option<&ScheduledEvent>,
        sequence: Option<&ValueChange<SequenceId>>,
    ) -> Result<(), EngineV2Error> {
        self.validate_authority(state)?;
        let event_shape_matches = if self.internally_timed {
            scheduled.is_none() && sequence.is_none()
        } else {
            let completion_at = state.now.checked_add(self.duration)?;
            let next_sequence = state
                .next_sequence
                .0
                .checked_add(1)
                .map(SequenceId)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?;
            scheduled.is_some_and(|scheduled| {
                matches!(
                    scheduled.payload,
                    super::EventPayload::Complete(instance) if instance == self.instance
                ) && scheduled.key.at == completion_at
                    && scheduled.key.sequence == state.next_sequence
            }) && sequence == Some(&ValueChange::new(state.next_sequence, next_sequence))
        };
        if !self.supports_compact_scalar()
            || ready.instance != self.instance
            || running.instance != self.instance
            || !matches_admission
            || allocations
                .iter()
                .any(|allocation| allocation.instance != self.instance)
            || touches_batch
            || !event_shape_matches
        {
            return Err(prepared_admission_invariant(
                "compact scalar admission receipt is noncanonical",
            ));
        }
        Ok(())
    }

    pub(super) fn supports_compact_scalar(&self) -> bool {
        matches!(self.mode, PreparedAdmissionMode::Scalar) && self.structural_authority.is_none()
    }

    pub(super) fn duration_is_zero(&self) -> bool {
        self.duration.raw() == 0
    }

    fn operation_index(
        &self,
        _delta: &TransitionDelta,
        started_operation_index: u64,
    ) -> Result<usize, EngineV2Error> {
        #[cfg(test)]
        if let Some(expected) = &self.legacy_operation {
            return _delta
                .resource_operations
                .iter()
                .position(|operation| operation == expected)
                .ok_or_else(|| {
                    prepared_admission_invariant(
                        "prepared admission must contain its resource transaction",
                    )
                });
        }
        usize::try_from(started_operation_index)
            .map_err(|_| EngineV2Error::IdentityOverflow("resource operation index"))
    }

    pub(super) fn operation_for_commit<'a>(
        &'a self,
        delta: &'a TransitionDelta,
        operation_index: usize,
    ) -> &'a ResourceTransaction {
        #[cfg(test)]
        if let Some(operation) = &self.legacy_operation {
            return operation;
        }
        &delta.resource_operations[operation_index]
    }

    pub(super) fn validate_scheduler_choice(
        &self,
        state: &SchedulerState,
    ) -> Result<(), EngineV2Error> {
        self.scheduler_choice_authority
            .as_ref()
            .ok_or_else(|| {
                prepared_admission_invariant(
                    "prepared admission scheduler choice authority is unsealed",
                )
            })?
            .validate(state)
    }

    pub(super) fn guard(&self) -> &AdmissionGuard {
        &self.guard
    }

    pub(super) fn instance(&self) -> InstanceId {
        self.instance
    }

    pub(super) fn template_snapshot(&self) -> &NodeTemplate {
        self.program.template_snapshot(self.template)
    }

    pub(super) fn lifecycle_snapshot(&self) -> Option<&DqcOwnershipLifecycle> {
        self.program.lifecycle_snapshot(self.template)
    }

    pub(super) fn duration(&self) -> DurationTick {
        self.duration
    }

    pub(super) fn internally_timed(&self) -> bool {
        self.internally_timed
    }

    pub(super) fn is_batch(&self) -> bool {
        matches!(&self.mode, PreparedAdmissionMode::Batch { .. })
    }

    pub(super) fn newly_issued_batch_timeouts(&self) -> &[BatchTimeoutEvent] {
        match &self.mode {
            PreparedAdmissionMode::Scalar => &[],
            PreparedAdmissionMode::Batch {
                newly_issued_timeouts,
                ..
            } => newly_issued_timeouts,
        }
    }

    #[cfg(test)]
    fn retained_scheduler_choice_endpoint_count(&self) -> usize {
        if let Some(authority) = &self.scheduler_choice_authority {
            let PreparedSchedulerChoiceAuthority {
                frontier: _,
                frontier_generation: _,
                next_sequence: _,
                next_queue_sequence: _,
                ready_len: _,
            } = authority;
        }
        0
    }

    #[cfg(test)]
    fn retained_resource_operation_count(&self) -> usize {
        usize::from(self.legacy_operation.is_some())
    }
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_prepared_admission_operation_control_for_test(
    enabled: bool,
) {
    LEGACY_PREPARED_ADMISSION_OPERATION_CONTROL.store(enabled, Ordering::Relaxed);
}

#[cfg(test)]
pub(crate) struct PreparedScalarAdmissionForTest {
    delta: TransitionDelta,
    receipt: PreparedAdmissionReceipt,
    sealed_delta: TransitionDelta,
}

#[cfg(test)]
struct PreparedCompletionForTest {
    delta: TransitionDelta,
    sealed_delta: TransitionDelta,
    commit: PreparedKernelCommit,
}

#[cfg(test)]
struct PreparedMaterializationForTest {
    delta: TransitionDelta,
    sealed_delta: TransitionDelta,
    commit: PreparedKernelCommit,
}

impl Kernel {
    #[cfg(test)]
    pub(crate) fn promote_structural_member(
        state: &SchedulerState,
        recurrence: super::structural_recurrence::StructuralRecurrenceKey,
        structural_ordinal: u64,
    ) -> Result<TransitionDelta, EngineV2Error> {
        materialization::promote_structural_member(state, recurrence, structural_ordinal)
    }

    #[cfg(test)]
    pub(crate) fn plan_single_completion_for_test(
        state: &SchedulerState,
        instance: super::InstanceId,
    ) -> Result<TransitionDelta, EngineV2Error> {
        completion::complete(state, instance)
    }

    #[cfg(test)]
    fn prepare_next_completion_for_test(
        state: &SchedulerState,
    ) -> Result<PreparedCompletionForTest, EngineV2Error> {
        let delta = match state.events.peek().cloned() {
            Some(event) if matches!(event.payload, super::EventPayload::Complete(_)) => {
                phases::apply_event(state, event)?
            }
            _ => {
                let instance = state.running.0.keys().next().copied().ok_or_else(|| {
                    prepared_completion_invariant("test state has no running completion candidate")
                })?;
                completion::complete(state, instance)?
            }
        };
        let plan = prepare_completion_commit(state, delta)?;
        let Some(commit) = plan.prepared else {
            return Err(prepared_completion_invariant(
                "test completion did not match the prepared shape",
            ));
        };
        Ok(PreparedCompletionForTest {
            sealed_delta: plan.delta.clone(),
            delta: plan.delta,
            commit,
        })
    }

    #[cfg(test)]
    fn plan_next_completion_into_for_test(
        state: &SchedulerState,
        delta: &mut TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        match state.events.peek().cloned() {
            Some(event) if matches!(event.payload, super::EventPayload::Complete(_)) => {
                phases::apply_completion_event_into(state, event, delta)
            }
            _ => {
                let instance = state.running.0.keys().next().copied().ok_or_else(|| {
                    prepared_completion_invariant("test state has no running completion candidate")
                })?;
                completion::complete_into(state, instance, delta)
            }
        }
    }

    #[cfg(test)]
    fn commit_prepared_completion_for_test(
        state: &mut SchedulerState,
        prepared: PreparedCompletionForTest,
    ) -> Result<TransitionDelta, EngineV2Error> {
        if prepared.delta != prepared.sealed_delta {
            return Err(prepared_completion_invariant(
                "prepared completion sealed delta is stale",
            ));
        }
        let mut total = None;
        {
            let mut journal = BoundaryJournal::merged(&mut total);
            apply_prepared_kernel_transaction_and_append(
                state,
                &mut journal,
                SealedPreparedKernelTransaction {
                    delta: prepared.delta,
                    commit: prepared.commit,
                },
                "prepared completion",
            )?;
        }
        Ok(total.expect("prepared completion has effects"))
    }

    #[cfg(test)]
    fn prepare_next_materialization_for_test(
        state: &SchedulerState,
    ) -> Result<PreparedMaterializationForTest, EngineV2Error> {
        let event = state.events.peek().cloned().ok_or_else(|| {
            prepared_materialization_invariant("test state has no materialization event")
        })?;
        if !matches!(event.payload, super::EventPayload::Materialize(_)) {
            return Err(prepared_materialization_invariant(
                "test state next event is not materialization",
            ));
        }
        let delta = phases::apply_event(state, event)?;
        let plan = prepare_materialization_commit(state, delta)?;
        let Some(commit) = plan.prepared else {
            return Err(prepared_materialization_invariant(
                "test materialization did not match the prepared shape",
            ));
        };
        Ok(PreparedMaterializationForTest {
            sealed_delta: plan.delta.clone(),
            delta: plan.delta,
            commit,
        })
    }

    #[cfg(test)]
    fn plan_next_materialization_into_for_test(
        state: &SchedulerState,
        delta: &mut TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        let event = state.events.peek().cloned().ok_or_else(|| {
            prepared_materialization_invariant("test state has no materialization event")
        })?;
        phases::apply_materialization_event_into(state, event, delta)
    }

    #[cfg(test)]
    fn commit_prepared_materialization_for_test(
        state: &mut SchedulerState,
        prepared: PreparedMaterializationForTest,
    ) -> Result<TransitionDelta, EngineV2Error> {
        if prepared.delta != prepared.sealed_delta {
            return Err(prepared_materialization_invariant(
                "prepared materialization sealed delta is stale",
            ));
        }
        let mut total = None;
        {
            let mut journal = BoundaryJournal::merged(&mut total);
            apply_prepared_kernel_transaction_and_append(
                state,
                &mut journal,
                SealedPreparedKernelTransaction {
                    delta: prepared.delta,
                    commit: prepared.commit,
                },
                "prepared materialization",
            )?;
        }
        Ok(total.expect("prepared materialization has effects"))
    }

    #[cfg(test)]
    pub(crate) fn plan_external_arrival_for_test(
        state: &SchedulerState,
        job: super::JobId,
    ) -> Result<TransitionDelta, EngineV2Error> {
        materialization::arrival(state, job)
    }

    #[cfg(test)]
    pub(crate) fn prepare_single_scalar_admission_for_test(
        state: &SchedulerState,
    ) -> Result<PreparedScalarAdmissionForTest, EngineV2Error> {
        dispatch::prepare_single_scalar_admission_for_test(state)
    }

    #[cfg(test)]
    pub(crate) fn prepare_single_batch_admission_for_test(
        state: &SchedulerState,
    ) -> Result<PreparedScalarAdmissionForTest, EngineV2Error> {
        dispatch::prepare_single_batch_admission_for_test(state)
    }

    #[cfg(test)]
    pub(crate) fn commit_prepared_scalar_admission_for_test(
        state: &mut SchedulerState,
        prepared: PreparedScalarAdmissionForTest,
    ) -> Result<TransitionDelta, EngineV2Error> {
        if prepared.delta != prepared.sealed_delta {
            return Err(prepared_admission_invariant(
                "prepared admission sealed delta is stale",
            ));
        }
        let mut total = None;
        let prepared = prepared.receipt.seal(prepared.delta)?;
        {
            let mut journal = BoundaryJournal::merged(&mut total);
            apply_prepared_and_append(state, &mut journal, prepared)?;
        }
        Ok(total.expect("prepared scalar admission has effects"))
    }

    #[cfg(test)]
    pub(crate) fn commit_prepared_batch_admission_for_test(
        state: &mut SchedulerState,
        prepared: PreparedScalarAdmissionForTest,
    ) -> Result<TransitionDelta, EngineV2Error> {
        if prepared.delta != prepared.sealed_delta {
            return Err(prepared_admission_invariant(
                "prepared admission sealed delta is stale",
            ));
        }
        let mut total = None;
        let prepared = prepared.receipt.seal(prepared.delta)?;
        {
            let mut journal = BoundaryJournal::merged(&mut total);
            apply_prepared_and_append(state, &mut journal, prepared)?;
        }
        Ok(total.expect("prepared batch admission has effects"))
    }

    #[cfg(test)]
    pub(crate) fn dispatch_to_fixed_point_forced_scalar_for_test(
        state: &mut SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        dispatch::run(state)
    }

    pub(in crate::engine_v2) fn apply_boundary_forced_scalar(
        state: &mut SchedulerState,
        boundary: Boundary,
    ) -> Result<TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        let expected = Self::peek_next_boundary(state).ok_or(EngineV2Error::NoBoundary)?;
        if expected != boundary {
            return Err(EngineV2Error::KernelInvariant {
                phase: "kernel-boundary",
                message: format!(
                    "requested boundary {} does not match canonical boundary {}",
                    boundary.at.raw(),
                    expected.at.raw()
                ),
            });
        }
        phases::apply_boundary_forced_scalar(state, boundary)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn apply_boundary_reusing<'a>(
        state: &mut SchedulerState,
        boundary: Boundary,
        execution: &'a mut ReusableKernelExecution,
    ) -> Result<&'a TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        let expected = Self::peek_next_boundary(state).ok_or(EngineV2Error::NoBoundary)?;
        if expected != boundary {
            return Err(EngineV2Error::KernelInvariant {
                phase: "kernel-boundary",
                message: format!(
                    "requested boundary {} does not match canonical boundary {}",
                    boundary.at.raw(),
                    expected.at.raw()
                ),
            });
        }
        phases::apply_boundary_reusing(state, boundary, execution)
    }

    pub(in crate::engine_v2) fn apply_boundary_segmented_reusing<'a>(
        state: &mut SchedulerState,
        boundary: Boundary,
        execution: &mut ReusableKernelExecution,
        journal: &'a mut SegmentedBoundaryJournal,
    ) -> Result<AppliedBoundarySegments<'a>, EngineV2Error> {
        state.validate_program_if_changed()?;
        let expected = Self::peek_next_boundary(state).ok_or(EngineV2Error::NoBoundary)?;
        if expected != boundary {
            return Err(EngineV2Error::KernelInvariant {
                phase: "kernel-boundary",
                message: format!(
                    "requested boundary {} does not match canonical boundary {}",
                    boundary.at.raw(),
                    expected.at.raw()
                ),
            });
        }
        phases::apply_boundary_segmented_reusing(state, boundary, execution, journal)
    }

    #[cfg(test)]
    pub(crate) fn apply_boundary_forced_scalar_for_test(
        state: &mut SchedulerState,
        boundary: Boundary,
    ) -> Result<TransitionDelta, EngineV2Error> {
        Self::apply_boundary_forced_scalar(state, boundary)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn apply_boundary_forced_scalar_reusing_for_test<'a>(
        state: &mut SchedulerState,
        boundary: Boundary,
        execution: &'a mut ReusableKernelExecution,
    ) -> Result<&'a TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        let expected = Self::peek_next_boundary(state).ok_or(EngineV2Error::NoBoundary)?;
        if expected != boundary {
            return Err(EngineV2Error::KernelInvariant {
                phase: "kernel-boundary",
                message: format!(
                    "requested boundary {} does not match canonical boundary {}",
                    boundary.at.raw(),
                    expected.at.raw()
                ),
            });
        }
        if reusable::boundary_control_enabled() {
            execution.boundary = phases::apply_boundary_forced_scalar(state, boundary)?;
            return Ok(&execution.boundary);
        }
        phases::apply_boundary_forced_scalar_reusing(state, boundary, execution)
    }

    pub fn peek_next_boundary(state: &SchedulerState) -> Option<Boundary> {
        let event = state.events.peek().map(|event| event.key.at);
        let resource = state.resources.next_internal_boundary(state.now);
        event
            .into_iter()
            .chain(resource)
            .min()
            .map(|at| Boundary { at })
    }

    pub fn apply_boundary(
        state: &mut SchedulerState,
        boundary: Boundary,
    ) -> Result<TransitionDelta, EngineV2Error> {
        Self::apply_boundary_with_domain_strategy(state, boundary, false)
    }

    pub(in crate::engine_v2) fn apply_boundary_with_parallel_domains(
        state: &mut SchedulerState,
        boundary: Boundary,
    ) -> Result<TransitionDelta, EngineV2Error> {
        Self::apply_boundary_with_domain_strategy(state, boundary, true)
    }

    fn apply_boundary_with_domain_strategy(
        state: &mut SchedulerState,
        boundary: Boundary,
        parallel_domains: bool,
    ) -> Result<TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        let expected = Self::peek_next_boundary(state).ok_or(EngineV2Error::NoBoundary)?;
        if expected != boundary {
            return Err(EngineV2Error::KernelInvariant {
                phase: "kernel-boundary",
                message: format!(
                    "requested boundary {} does not match canonical boundary {}",
                    boundary.at.raw(),
                    expected.at.raw()
                ),
            });
        }
        if parallel_domains {
            phases::apply_boundary_parallel(state, boundary)
        } else {
            phases::apply_boundary(state, boundary)
        }
    }

    pub fn dispatch_to_fixed_point(
        state: &mut SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        dispatch::run(state)
    }

    pub fn step(state: &mut SchedulerState) -> Result<TransitionDelta, EngineV2Error> {
        Self::step_with_domain_strategy(state, false)
    }

    pub(in crate::engine_v2) fn step_with_parallel_domains(
        state: &mut SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        Self::step_with_domain_strategy(state, true)
    }

    fn step_with_domain_strategy(
        state: &mut SchedulerState,
        parallel_domains: bool,
    ) -> Result<TransitionDelta, EngineV2Error> {
        state.validate_program_if_changed()?;
        let boundary = Self::peek_next_boundary(state).ok_or(EngineV2Error::NoBoundary)?;
        boundary.at.checked_duration_since(state.now)?;
        Self::apply_boundary_with_domain_strategy(state, boundary, parallel_domains)
    }
}

fn apply_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    mut delta: TransitionDelta,
) -> Result<(), EngineV2Error> {
    state.reconcile_batch_timeout_tokens(&mut delta)?;
    apply_reconciled_and_append(state, journal, delta)
}

fn apply_reconciled_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: TransitionDelta,
) -> Result<(), EngineV2Error> {
    if !has_effects(&delta) {
        return Ok(());
    }
    #[cfg(test)]
    let merged = !journal.is_empty();
    let token = journal.prepare_append(&delta)?;
    state.apply_kernel_planned_delta(&delta)?;
    journal.append_owned(delta, token);
    #[cfg(test)]
    record_journal_commit(JournalCommitKind::Apply, merged);
    Ok(())
}

fn apply_completion_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: TransitionDelta,
) -> Result<(), EngineV2Error> {
    let plan = prepare_completion_commit(state, delta)?;
    match plan.prepared {
        Some(commit) => apply_prepared_kernel_transaction_and_append(
            state,
            journal,
            SealedPreparedKernelTransaction {
                delta: plan.delta,
                commit,
            },
            "prepared completion",
        ),
        None => apply_reconciled_and_append(state, journal, plan.delta),
    }
}

fn prepare_completion_commit(
    state: &SchedulerState,
    mut delta: TransitionDelta,
) -> Result<KernelTransactionCommit, EngineV2Error> {
    state.reconcile_batch_timeout_tokens(&mut delta)?;
    let prepared = is_prepared_completion_shape(&delta)
        .then(|| {
            state.prepare_kernel_transaction_commit(
                &delta,
                PreparedKernelTransactionKind::Completion,
            )
        })
        .transpose()?;
    Ok(KernelTransactionCommit { delta, prepared })
}

fn apply_materialization_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: TransitionDelta,
) -> Result<(), EngineV2Error> {
    let plan = prepare_materialization_commit(state, delta)?;
    match plan.prepared {
        Some(commit) => apply_prepared_kernel_transaction_and_append(
            state,
            journal,
            SealedPreparedKernelTransaction {
                delta: plan.delta,
                commit,
            },
            "prepared materialization",
        ),
        None => apply_reconciled_and_append(state, journal, plan.delta),
    }
}

fn prepare_materialization_commit(
    state: &SchedulerState,
    mut delta: TransitionDelta,
) -> Result<KernelTransactionCommit, EngineV2Error> {
    state.reconcile_batch_timeout_tokens(&mut delta)?;
    let prepared = is_prepared_materialization_shape(state, &delta)
        .then(|| {
            state.prepare_kernel_transaction_commit(
                &delta,
                PreparedKernelTransactionKind::Materialization,
            )
        })
        .transpose()?;
    Ok(KernelTransactionCommit { delta, prepared })
}

fn apply_prepared_kernel_transaction_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    prepared: SealedPreparedKernelTransaction,
    description: &'static str,
) -> Result<(), EngineV2Error> {
    if !has_effects(&prepared.delta) {
        return Err(prepared_kernel_transaction_invariant(format!(
            "{description} delta has no effects"
        )));
    }
    #[cfg(test)]
    let merged = !journal.is_empty();
    let token = journal.prepare_append(&prepared.delta)?;
    state.apply_prepared_kernel_transaction(&prepared.delta, prepared.commit)?;
    journal.append_owned(prepared.delta, token);
    #[cfg(test)]
    record_journal_commit(JournalCommitKind::Prepared, merged);
    Ok(())
}

fn apply_prepared_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    prepared: SealedPreparedAdmission,
) -> Result<(), EngineV2Error> {
    let delta = prepared.delta();
    if !has_effects(delta) {
        return Err(prepared_admission_invariant(
            "prepared admission delta has no effects",
        ));
    }
    #[cfg(test)]
    let merged = !journal.is_empty();
    let token = journal.prepare_append(delta)?;
    let (delta, receipt) = prepared.into_parts();
    state.apply_prepared_admission(&delta, receipt)?;
    journal.append_owned(delta, token);
    #[cfg(test)]
    record_journal_commit(JournalCommitKind::Prepared, merged);
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/scheduler/kernel/step.rs"]
mod step_tests;
