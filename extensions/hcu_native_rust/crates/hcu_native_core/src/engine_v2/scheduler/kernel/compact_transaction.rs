use super::super::state::PreparedKernelCommit;
use super::super::{
    AppliedCompactResourceAdmission, BoundaryReason, CompactResourceAdmission, CompletedAllocation,
    CursorEdit, DurationTick, EngineV2Error, EventPhase, InstanceEdit, InstanceId, InstanceStatus,
    LogicalOpId, OwnershipEdit, PreparedCompactResourceAdmission,
    PreparedResourceAdmissionAuthority, PreparedResourceAdvance, QecBufferTokenEdit,
    QecProcessEdit, QecTransitionKind, ReadyEdit, ReadyEntry, ResourceId, ResourceTransaction,
    RunningEdit, RunningEntry, RuntimeInstance, ScheduledEvent, SchedulerState, SequenceId,
    StartedAllocation, TemplateId, Tick, TransitionDelta, ValueChange, WorkAmount,
};
use super::qec::ReclaimableBufferPrefix;
use super::{
    prepared_kernel_transaction_invariant, PreparedAdmissionReceipt, SealedCompletionReceipt,
};
use crate::engine_v2::accounting::CompletedRecordAccounting;
use crate::engine_v2::qec::PreparedQecProcessEdit;

mod resource_advance;

pub(in crate::engine_v2::scheduler) use resource_advance::{
    AppliedCompactResourceAdvance, CompactAdmissionMaterialization,
    CompactResourceAdvanceTransaction, CompactScalarAdmissionTransaction,
};

/// Exact inverse authority retained by the boundary journal after commit.
///
/// The post-admission running endpoint remains authoritative in scheduler
/// state. Rollback removes it and restores the owned ready endpoint. Keeping
/// only the changed status, event, sequence and resource journal avoids the
/// duplicate rich before/after graph on the success path.
///
/// Authoritative B8/B14 operands for one scheduler/resource clock advance.
///
/// The canonical resource journal remains owned by this transaction, while
/// elapsed accounting is retained as one typed scalar plus the exact ordered
/// active-resource key. The rich `TransitionDelta` and its tree-backed
/// accounting map are materialized only for the public merged path, explicit
/// inspection, or rollback after a later segment fails.
pub(in crate::engine_v2::scheduler) struct AppliedCompactScalarAdmission {
    pub(in crate::engine_v2::scheduler) resource: AppliedAdmissionResource,
    pub(in crate::engine_v2::scheduler) instance: InstanceId,
    pub(in crate::engine_v2::scheduler) ready: ReadyEntry,
    pub(in crate::engine_v2::scheduler) scheduled: Option<ScheduledEvent>,
    pub(in crate::engine_v2::scheduler) sequence: Option<ValueChange<SequenceId>>,
    pub(in crate::engine_v2::scheduler) qec_process: Option<PreparedQecProcessEdit>,
    pub(in crate::engine_v2::scheduler) qec_buffer_prefix: Option<ReclaimableBufferPrefix>,
    pub(in crate::engine_v2::scheduler) ownership: Option<OwnershipEdit>,
    pub(in crate::engine_v2::scheduler) materialization: CompactAdmissionMaterialization,
}

pub(in crate::engine_v2::scheduler) enum PreparedAdmissionResource {
    Rich {
        authority: PreparedResourceAdmissionAuthority,
        operation: ResourceTransaction,
    },
    Compact(PreparedCompactResourceAdmission),
}

pub(in crate::engine_v2::scheduler) enum AppliedAdmissionResource {
    Rich(ResourceTransaction),
    Compact(AppliedCompactResourceAdmission),
}

impl PreparedAdmissionResource {
    pub(in crate::engine_v2::scheduler) fn allocations(&self) -> &[super::super::Allocation] {
        match self {
            Self::Rich { operation, .. } => operation.allocations(),
            Self::Compact(operation) => operation.allocations(),
        }
    }

    pub(in crate::engine_v2::scheduler) fn matches_admission(&self, instance: InstanceId) -> bool {
        match self {
            Self::Rich { operation, .. } => {
                operation.matches_admission(instance, operation.allocations())
            }
            Self::Compact(operation) => operation.matches_admission(instance),
        }
    }

    pub(in crate::engine_v2::scheduler) fn update_allocation_count(
        &self,
        current: usize,
    ) -> Result<usize, EngineV2Error> {
        match self {
            Self::Rich { operation, .. } => operation.update_allocation_count(current, true),
            Self::Compact(operation) => operation.update_allocation_count(current),
        }
    }

    pub(in crate::engine_v2::scheduler) fn materialize_operation(&self) -> ResourceTransaction {
        match self {
            Self::Rich { operation, .. } => operation.clone(),
            Self::Compact(operation) => operation.materialize_operation(),
        }
    }
}

impl AppliedAdmissionResource {
    pub(in crate::engine_v2::scheduler) fn materialize_operation(&self) -> ResourceTransaction {
        match self {
            Self::Rich(operation) => operation.clone(),
            Self::Compact(operation) => operation.materialize_operation(),
        }
    }

    pub(in crate::engine_v2::scheduler) fn into_compact_storage(
        self,
    ) -> Option<CompactResourceAdmission> {
        match self {
            Self::Rich(_) => None,
            Self::Compact(operation) => Some(operation.into_reusable_storage()),
        }
    }
}

impl CompactScalarAdmissionTransaction {
    pub(super) fn new(
        receipt: PreparedAdmissionReceipt,
        resource: PreparedAdmissionResource,
        ready: ReadyEntry,
        running: RunningEntry,
        scheduled: Option<ScheduledEvent>,
        sequence: Option<ValueChange<SequenceId>>,
        qec_process: Option<PreparedQecProcessEdit>,
        qec_buffer_prefix: Option<ReclaimableBufferPrefix>,
        ownership: Option<OwnershipEdit>,
    ) -> Result<Self, EngineV2Error> {
        let instance = receipt.instance();
        if ready.instance != instance
            || running.instance != instance
            || !resource.matches_admission(instance)
            || scheduled.as_ref().is_some_and(|scheduled| {
                !matches!(
                    scheduled.payload,
                    crate::engine_v2::EventPayload::Complete(completion) if completion == instance
                )
            })
            || scheduled.is_some() != sequence.is_some()
            || qec_process
                .as_ref()
                .is_some_and(|prepared| prepared.edit().transition != QecTransitionKind::Admission)
            || (qec_buffer_prefix.is_some() && qec_process.is_none())
            || ownership
                .as_ref()
                .is_some_and(|edit| edit.before.is_none() || edit.after.is_none())
        {
            return Err(super::prepared_admission_invariant(
                "compact scalar admission operands are noncanonical",
            ));
        }
        let retain_materialization_endpoints = receipt.duration_is_zero();
        Ok(Self {
            receipt,
            resource,
            instance,
            ready,
            running,
            scheduled,
            sequence,
            qec_process,
            qec_buffer_prefix,
            ownership,
            retain_materialization_endpoints,
        })
    }

    pub(in crate::engine_v2::scheduler) fn resource_operation_count(&self) -> u64 {
        1 + u64::from(self.qec_buffer_prefix.is_some())
    }

    pub(in crate::engine_v2::scheduler) fn prepared_qec_process(
        &self,
    ) -> Option<&PreparedQecProcessEdit> {
        self.qec_process.as_ref()
    }

    pub(in crate::engine_v2::scheduler) fn qec_buffer_token_edits(&self) -> &[QecBufferTokenEdit] {
        self.qec_buffer_prefix
            .as_ref()
            .map_or(&[], |prefix| prefix.token_edits.as_slice())
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn materialize_planned_delta(
        &self,
        state: &SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        let before = state
            .instances
            .0
            .get(&self.instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(self.instance.0))?;
        let mut after = before.clone();
        after.status = InstanceStatus::Running;
        let reason = BoundaryReason::PolicyDecision;
        let mut resource_operations = Vec::with_capacity(self.resource_operation_count() as usize);
        if let Some(prefix) = self.qec_buffer_prefix.as_ref() {
            resource_operations.push(prefix.operation.clone());
        }
        let operation_index = resource_operations.len() as u64;
        resource_operations.push(self.resource.materialize_operation());
        Ok(TransitionDelta {
            boundary: reason.clone(),
            diagnostic_boundaries: vec![reason],
            sequence: self.sequence.clone(),
            scheduled: self.scheduled.iter().cloned().collect(),
            resource_operations,
            started: vec![StartedAllocation {
                instance: self.instance,
                operation_index,
            }],
            qec_processes: self
                .qec_process
                .as_ref()
                .map(|prepared| prepared.edit().clone())
                .into_iter()
                .collect(),
            qec_buffer_tokens: self
                .qec_buffer_prefix
                .as_ref()
                .map_or_else(Vec::new, |prefix| prefix.token_edits.clone()),
            ownerships: self.ownership.iter().cloned().collect(),
            instances: vec![InstanceEdit {
                instance: self.instance,
                before: Some(before),
                after: Some(after),
            }],
            ready: vec![ReadyEdit {
                instance: self.instance,
                before: Some(self.ready.clone()),
                after: None,
            }],
            running: vec![RunningEdit {
                instance: self.instance,
                before: None,
                after: Some(self.running.clone()),
            }],
            ..TransitionDelta::default()
        })
    }
}

impl AppliedCompactScalarAdmission {
    pub(in crate::engine_v2::scheduler) fn into_compact_resource_storage(
        self,
    ) -> Option<CompactResourceAdmission> {
        self.resource.into_compact_storage()
    }

    pub(in crate::engine_v2::scheduler) fn resource_operation_count(&self) -> u64 {
        1 + u64::from(self.qec_buffer_prefix.is_some())
    }

    pub(in crate::engine_v2::scheduler) fn materialize_delta(
        &self,
        state: &SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        let (before, after, running) = match &self.materialization {
            CompactAdmissionMaterialization::Resident => {
                let after = state
                    .instances
                    .0
                    .get(&self.instance)
                    .cloned()
                    .ok_or(EngineV2Error::UnknownInstance(self.instance.0))?;
                if after.status != InstanceStatus::Running {
                    return Err(super::prepared_admission_invariant(
                        "compact admission public view lost its running instance endpoint",
                    ));
                }
                let mut before = after.clone();
                before.status = InstanceStatus::Queued;
                let running = state
                    .running
                    .0
                    .get(&self.instance)
                    .cloned()
                    .ok_or_else(|| {
                        super::prepared_admission_invariant(
                            "compact admission public view lost its running ownership endpoint",
                        )
                    })?;
                (before, after, running)
            }
            CompactAdmissionMaterialization::Owned { before, running } => {
                if before.status != InstanceStatus::Queued || running.instance != self.instance {
                    return Err(super::prepared_admission_invariant(
                        "compact admission owned public endpoints are noncanonical",
                    ));
                }
                let mut after = before.clone();
                after.status = InstanceStatus::Running;
                (before.clone(), after, running.clone())
            }
        };
        if running.instance != self.instance {
            return Err(super::prepared_admission_invariant(
                "compact admission public view has a foreign running endpoint",
            ));
        }
        let reason = BoundaryReason::PolicyDecision;
        let mut resource_operations = Vec::with_capacity(self.resource_operation_count() as usize);
        if let Some(prefix) = self.qec_buffer_prefix.as_ref() {
            resource_operations.push(prefix.operation.clone());
        }
        let operation_index = resource_operations.len() as u64;
        resource_operations.push(self.resource.materialize_operation());
        Ok(TransitionDelta {
            boundary: reason.clone(),
            diagnostic_boundaries: vec![reason],
            sequence: self.sequence.clone(),
            scheduled: self.scheduled.iter().cloned().collect(),
            resource_operations,
            started: vec![StartedAllocation {
                instance: self.instance,
                operation_index,
            }],
            qec_processes: self
                .qec_process
                .as_ref()
                .map(|prepared| prepared.edit().clone())
                .into_iter()
                .collect(),
            qec_buffer_tokens: self
                .qec_buffer_prefix
                .as_ref()
                .map_or_else(Vec::new, |prefix| prefix.token_edits.clone()),
            ownerships: self.ownership.iter().cloned().collect(),
            instances: vec![InstanceEdit {
                instance: self.instance,
                before: Some(before),
                after: Some(after),
            }],
            ready: vec![ReadyEdit {
                instance: self.instance,
                before: Some(self.ready.clone()),
                after: None,
            }],
            running: vec![RunningEdit {
                instance: self.instance,
                before: None,
                after: Some(running),
            }],
            ..TransitionDelta::default()
        })
    }
}

/// Reusable authoritative operands for one sealed completion transaction.
///
/// Only the fields admitted by `SealedCompletionReceipt` are resident here.
/// All other `TransitionDelta` families are proven absent before extraction.
/// The vectors and accounting columns are swapped with the caller-owned rich
/// scratch frame, so both representations retain their allocations across
/// boundaries without coexisting on the production success path.
#[derive(Debug)]
pub(in crate::engine_v2::scheduler) struct CompactCompletionInstanceEndpoint {
    pub(in crate::engine_v2::scheduler) instance: InstanceId,
    identity: LogicalOpId,
    runtime_template: TemplateId,
    before_remaining_work: WorkAmount,
    pub(in crate::engine_v2::scheduler) after_status: InstanceStatus,
    after_remaining_work: WorkAmount,
}

impl CompactCompletionInstanceEndpoint {
    pub(in crate::engine_v2::scheduler) fn planned(
        before: &RuntimeInstance,
        after_status: InstanceStatus,
        after_remaining_work: WorkAmount,
    ) -> Result<Self, EngineV2Error> {
        let canonical_remaining = match after_status {
            InstanceStatus::Completed => WorkAmount::ZERO,
            InstanceStatus::Failed => before.remaining_work,
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion has a nonterminal runtime target",
                ));
            }
        };
        if before.status != InstanceStatus::Running
            || !before.has_canonical_identity()
            || after_remaining_work != canonical_remaining
        {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion runtime transition is noncanonical",
            ));
        }
        Ok(Self {
            instance: before.id,
            identity: before.identity.clone(),
            runtime_template: before.template,
            before_remaining_work: before.remaining_work,
            after_status,
            after_remaining_work,
        })
    }

    fn take_rich(edit: InstanceEdit) -> Result<Self, EngineV2Error> {
        let InstanceEdit {
            instance,
            before: Some(before),
            after: Some(after),
        } = edit
        else {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion requires an instance replacement",
            ));
        };
        if instance != before.id
            || instance != after.id
            || !after.is_canonical_transition_from(&before)
        {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion rich runtime endpoints are noncanonical",
            ));
        }
        Self::planned(&before, after.status, after.remaining_work)
    }

    fn matches_identity(&self, runtime: &RuntimeInstance) -> bool {
        runtime.id == self.instance
            && runtime.identity == self.identity
            && runtime.template == self.runtime_template
            && runtime.has_canonical_identity()
    }

    pub(in crate::engine_v2::scheduler) fn planned_before<'a>(
        &'a self,
        state: &'a SchedulerState,
    ) -> Result<&'a RuntimeInstance, EngineV2Error> {
        let resident = state.instances.0.get(&self.instance).ok_or_else(|| {
            prepared_kernel_transaction_invariant(
                "compact completion lost its resident runtime endpoint",
            )
        })?;
        if !self.matches_identity(resident)
            || resident.status != InstanceStatus::Running
            || resident.remaining_work != self.before_remaining_work
        {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion runtime endpoint is stale",
            ));
        }
        Ok(resident)
    }

    pub(in crate::engine_v2::scheduler) fn materialize_edit(
        &self,
        state: &SchedulerState,
    ) -> Result<InstanceEdit, EngineV2Error> {
        if let Some(resident) = state.instances.0.get(&self.instance) {
            if !self.matches_identity(resident) {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion public runtime identity is stale",
                ));
            }
            if !((resident.status == InstanceStatus::Running
                && resident.remaining_work == self.before_remaining_work)
                || (resident.status == self.after_status
                    && resident.remaining_work == self.after_remaining_work))
            {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion public runtime endpoint is neither before nor after",
                ));
            }
        };
        let before = RuntimeInstance {
            id: self.instance,
            identity: self.identity.clone(),
            template: self.runtime_template,
            status: InstanceStatus::Running,
            remaining_work: self.before_remaining_work,
        };
        let mut after = before.clone();
        after.status = self.after_status;
        after.remaining_work = self.after_remaining_work;
        if !after.is_canonical_transition_from(&before) {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion public runtime transition is noncanonical",
            ));
        }
        Ok(InstanceEdit {
            instance: self.instance,
            before: Some(before),
            after: Some(after),
        })
    }

    pub(in crate::engine_v2::scheduler) fn commit_preflighted(&self, state: &mut SchedulerState) {
        let resident = state
            .instances
            .0
            .get_mut(&self.instance)
            .expect("compact completion preflight validated the runtime endpoint");
        debug_assert!(self.matches_identity(resident));
        debug_assert_eq!(resident.status, InstanceStatus::Running);
        debug_assert_eq!(resident.remaining_work, self.before_remaining_work);
        resident.status = self.after_status;
        resident.remaining_work = self.after_remaining_work;
    }
}

#[derive(Debug)]
pub(in crate::engine_v2::scheduler) struct CompactCompletionRunningEndpoint {
    pub(in crate::engine_v2::scheduler) instance: InstanceId,
    pub(in crate::engine_v2::scheduler) before: Option<RunningEntry>,
}

impl CompactCompletionRunningEndpoint {
    pub(in crate::engine_v2::scheduler) const fn planned(instance: InstanceId) -> Self {
        Self {
            instance,
            before: None,
        }
    }

    fn take_rich(edit: RunningEdit) -> Result<Self, EngineV2Error> {
        let RunningEdit {
            instance,
            before: Some(before),
            after: None,
        } = edit
        else {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion requires a running removal",
            ));
        };
        if before.instance != instance {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion running endpoint has a foreign instance",
            ));
        }
        Ok(Self {
            instance,
            before: Some(before),
        })
    }

    pub(in crate::engine_v2::scheduler) fn materialize_edit(
        &self,
        state: &SchedulerState,
    ) -> Result<RunningEdit, EngineV2Error> {
        let before = match self.before.as_ref() {
            Some(before) => before.clone(),
            None => state
                .running
                .0
                .get(&self.instance)
                .cloned()
                .ok_or_else(|| {
                    prepared_kernel_transaction_invariant(
                        "compact completion public view lost its running inverse",
                    )
                })?,
        };
        if before.instance != self.instance {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion public view has a foreign running inverse",
            ));
        }
        Ok(RunningEdit {
            instance: self.instance,
            before: Some(before),
            after: None,
        })
    }

    pub(in crate::engine_v2::scheduler) fn planned_before<'a>(
        &'a self,
        state: &'a SchedulerState,
    ) -> Result<&'a RunningEntry, EngineV2Error> {
        let resident = state.running.0.get(&self.instance).ok_or_else(|| {
            prepared_kernel_transaction_invariant(
                "compact completion lost its resident running endpoint",
            )
        })?;
        if self
            .before
            .as_ref()
            .is_some_and(|before| before != resident)
        {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion running endpoint is stale",
            ));
        }
        if resident.instance != self.instance {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion resident running endpoint has a foreign instance",
            ));
        }
        Ok(resident)
    }
}

#[derive(Debug, Default)]
pub(in crate::engine_v2::scheduler) struct CompactCompletionFrame {
    pub(in crate::engine_v2::scheduler) completion: Option<CompletedAllocation>,
    pub(in crate::engine_v2::scheduler) sequence: Option<ValueChange<SequenceId>>,
    pub(in crate::engine_v2::scheduler) scheduled: Option<ScheduledEvent>,
    pub(in crate::engine_v2::scheduler) consumed: Option<ScheduledEvent>,
    pub(in crate::engine_v2::scheduler) resource_operations: Vec<ResourceTransaction>,
    pub(in crate::engine_v2::scheduler) qec_processes: Vec<QecProcessEdit>,
    pub(in crate::engine_v2::scheduler) prepared_qec_process: Option<PreparedQecProcessEdit>,
    pub(in crate::engine_v2::scheduler) qec_buffer_tokens: Vec<QecBufferTokenEdit>,
    pub(in crate::engine_v2::scheduler) instance: Option<CompactCompletionInstanceEndpoint>,
    pub(in crate::engine_v2::scheduler) running: Option<CompactCompletionRunningEndpoint>,
    pub(in crate::engine_v2::scheduler) completed_record: Option<CompletedRecordAccounting>,
}

pub(in crate::engine_v2::scheduler) struct CompactCompletionTransaction<'a> {
    pub(in crate::engine_v2::scheduler) frame: &'a mut CompactCompletionFrame,
    pub(in crate::engine_v2::scheduler) commit: PreparedKernelCommit,
}

impl CompactCompletionFrame {
    pub(in crate::engine_v2::scheduler) fn reset_reusing_storage(&mut self) {
        self.completion = None;
        self.sequence = None;
        self.scheduled = None;
        self.consumed = None;
        self.resource_operations.clear();
        self.qec_processes.clear();
        self.prepared_qec_process = None;
        self.qec_buffer_tokens.clear();
        self.instance = None;
        self.running = None;
        self.completed_record = None;
    }

    pub(in crate::engine_v2::scheduler) fn resource_operation_count(&self) -> u64 {
        u64::try_from(self.resource_operations.len())
            .expect("sealed completion resource operation count exceeds u64")
    }

    pub(in crate::engine_v2::scheduler) fn take_from_reusing_delta(
        delta: &mut TransitionDelta,
        receipt: &SealedCompletionReceipt,
        planned_instance: &mut Option<CompactCompletionInstanceEndpoint>,
        planned_running: &mut Option<CompactCompletionRunningEndpoint>,
        planned_completed_record: &mut Option<CompletedRecordAccounting>,
        planned_qec_process: &mut Option<PreparedQecProcessEdit>,
        frame: &mut Self,
    ) -> Result<(), EngineV2Error> {
        let [completion] = delta.completed.as_slice() else {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion requires one completion report",
            ));
        };
        let instance_id = match (planned_instance.as_ref(), delta.instances.as_slice()) {
            (Some(instance), []) => instance.instance,
            (None, [instance]) => instance.instance,
            (Some(_), [_]) => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion has duplicate runtime-instance authority",
                ));
            }
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion requires one runtime-instance endpoint",
                ));
            }
        };
        let running_instance = match (planned_running.as_ref(), delta.running.as_slice()) {
            (Some(running), []) => running.instance,
            (None, [running]) => running.instance,
            (Some(_), [_]) => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion has duplicate running authority",
                ));
            }
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion requires one running endpoint",
                ));
            }
        };
        if completion.instance != receipt.completion()
            || instance_id != receipt.completion()
            || running_instance != receipt.completion()
            || delta.boundary != BoundaryReason::Event(EventPhase::Completion)
            || delta.diagnostic_boundaries.as_slice() != std::slice::from_ref(&delta.boundary)
            || !delta.started.is_empty()
            || !delta.ready.is_empty()
            || !delta.ownerships.is_empty()
            || !delta.batch_formations.is_empty()
            || !delta.batch_completion_anchors.is_empty()
            || !delta.batch_completion_issuances.is_empty()
            || !delta.batch_completion_dependencies.is_empty()
            || !delta.resource_bindings.is_empty()
            || !delta.instance_bindings.is_empty()
            || !delta.cursors.is_empty()
            || !delta.structural_families.is_empty()
            || !delta.structural_fallbacks.is_empty()
            || !delta.structural_completion_tables.is_empty()
            || !delta.structural_recurrences.is_empty()
            || !delta.structural_lifecycles.is_empty()
            || !delta.structural_continuations.is_empty()
            || !delta.structural_sticky_bindings.is_empty()
            || !delta.canonical_lifecycle_spans.is_empty()
            || !delta.compact_event_sequences.is_empty()
            || delta.time.is_some()
            || delta.instance_frontier.is_some()
            || delta.queue_sequence.is_some()
            || delta.topology_epoch.is_some()
            || (planned_qec_process.is_some() && !delta.qec_processes.is_empty())
        {
            return Err(prepared_kernel_transaction_invariant(
                "compact completion operands are outside the sealed completion family",
            ));
        }
        match (
            receipt.scheduled_materialization(),
            delta.scheduled.as_slice(),
        ) {
            (None, []) => {}
            (Some(expected), [event])
                if matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::Materialize(instance)
                        if instance == expected
                ) => {}
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion scheduled endpoint diverged from its receipt",
                ));
            }
        }
        match (receipt.consumes_completion(), delta.consumed.as_slice()) {
            (false, []) => {}
            (true, [event])
                if matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::Complete(instance)
                        if instance == receipt.completion()
                ) => {}
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion consumed endpoint diverged from its receipt",
                ));
            }
        }

        let rich_completed_record = delta
            .accounting
            .take_completed_record_accounting_reusing()?;
        let completed_record = match (planned_completed_record.take(), rich_completed_record) {
            (Some(completed), None) | (None, Some(completed)) => Some(completed),
            (None, None) => None,
            (Some(_), Some(_)) => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion has duplicate accounting authority",
                ));
            }
        };

        frame.reset_reusing_storage();
        frame.completion = delta.completed.pop();
        frame.sequence = delta.sequence.take();
        frame.scheduled = delta.scheduled.pop();
        frame.consumed = delta.consumed.pop();
        std::mem::swap(
            &mut frame.resource_operations,
            &mut delta.resource_operations,
        );
        std::mem::swap(&mut frame.qec_processes, &mut delta.qec_processes);
        frame.prepared_qec_process = planned_qec_process.take();
        std::mem::swap(&mut frame.qec_buffer_tokens, &mut delta.qec_buffer_tokens);
        frame.instance = match (planned_instance.take(), delta.instances.pop()) {
            (Some(instance), None) => Some(instance),
            (None, Some(instance)) => Some(CompactCompletionInstanceEndpoint::take_rich(instance)?),
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion runtime authority changed during extraction",
                ));
            }
        };
        frame.running = match (planned_running.take(), delta.running.pop()) {
            (Some(running), None) => Some(running),
            (None, Some(running)) => Some(CompactCompletionRunningEndpoint::take_rich(running)?),
            _ => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion running authority changed during extraction",
                ));
            }
        };
        frame.completed_record = completed_record;
        delta.reset_reusing_storage();
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn materialize_delta(
        &self,
        state: &SchedulerState,
    ) -> Result<TransitionDelta, EngineV2Error> {
        let completion = self.completion.clone().ok_or_else(|| {
            prepared_kernel_transaction_invariant(
                "compact completion public view has no completion report",
            )
        })?;
        let instance = self
            .instance
            .as_ref()
            .ok_or_else(|| {
                prepared_kernel_transaction_invariant(
                    "compact completion public view has no instance edit",
                )
            })?
            .materialize_edit(state)?;
        let running = self
            .running
            .as_ref()
            .ok_or_else(|| {
                prepared_kernel_transaction_invariant(
                    "compact completion public view has no running edit",
                )
            })?
            .materialize_edit(state)?;
        let qec_processes = match (
            self.prepared_qec_process.as_ref(),
            self.qec_processes.as_slice(),
        ) {
            (Some(prepared), []) => vec![prepared.edit().clone()],
            (None, rich) => rich.to_vec(),
            (Some(_), _) => {
                return Err(prepared_kernel_transaction_invariant(
                    "compact completion public view has duplicate QEC authority",
                ));
            }
        };
        let reason = BoundaryReason::Event(EventPhase::Completion);
        Ok(TransitionDelta {
            boundary: reason.clone(),
            diagnostic_boundaries: vec![reason],
            sequence: self.sequence.clone(),
            scheduled: self.scheduled.iter().cloned().collect(),
            consumed: self.consumed.iter().cloned().collect(),
            resource_operations: self.resource_operations.clone(),
            completed: vec![completion],
            qec_processes,
            qec_buffer_tokens: self.qec_buffer_tokens.clone(),
            instances: vec![instance],
            running: vec![running],
            accounting: self
                .completed_record
                .as_ref()
                .map(CompletedRecordAccounting::materialize_delta)
                .unwrap_or_default(),
            ..TransitionDelta::default()
        })
    }
}

/// Authoritative B1/B4/B8/B12 materialization operands retained by the
/// production boundary journal.
///
/// The general planner and prepared preflight still prove the complete rich
/// delta before this frame is extracted. The sealed shape guard exhaustively
/// proves every omitted column empty or implicit, so the hot success path can
/// commit and retain only the columns that materialization actually changes.
#[derive(Debug, Default)]
pub(in crate::engine_v2::scheduler) struct CompactMaterializationFrame {
    pub(in crate::engine_v2::scheduler) instance_frontier: Option<ValueChange<InstanceId>>,
    pub(in crate::engine_v2::scheduler) sequence: Option<ValueChange<SequenceId>>,
    pub(in crate::engine_v2::scheduler) queue_sequence: Option<ValueChange<SequenceId>>,
    pub(in crate::engine_v2::scheduler) consumed: Option<ScheduledEvent>,
    pub(in crate::engine_v2::scheduler) instances: Vec<InstanceEdit>,
    pub(in crate::engine_v2::scheduler) ready: Vec<ReadyEdit>,
    pub(in crate::engine_v2::scheduler) cursors: Vec<CursorEdit>,
}

pub(in crate::engine_v2::scheduler) struct CompactMaterializationTransaction<'a> {
    pub(in crate::engine_v2::scheduler) frame: &'a mut CompactMaterializationFrame,
    pub(in crate::engine_v2::scheduler) commit: PreparedKernelCommit,
}

impl CompactMaterializationFrame {
    pub(in crate::engine_v2::scheduler) fn reset_reusing_storage(&mut self) {
        self.instance_frontier = None;
        self.sequence = None;
        self.queue_sequence = None;
        self.consumed = None;
        self.instances.clear();
        self.ready.clear();
        self.cursors.clear();
    }

    pub(in crate::engine_v2::scheduler) fn take_from_reusing_delta(
        delta: &mut TransitionDelta,
        receipt: super::SealedMaterializationReceipt,
        frame: &mut Self,
    ) -> Result<(), EngineV2Error> {
        if !receipt.validates_extraction(delta) {
            return Err(prepared_kernel_transaction_invariant(
                "compact materialization operands diverged from their exhaustive shape receipt",
            ));
        }

        frame.reset_reusing_storage();
        frame.instance_frontier = delta.instance_frontier.take();
        frame.sequence = delta.sequence.take();
        frame.queue_sequence = delta.queue_sequence.take();
        frame.consumed = delta.consumed.pop();
        std::mem::swap(&mut frame.instances, &mut delta.instances);
        std::mem::swap(&mut frame.ready, &mut delta.ready);
        std::mem::swap(&mut frame.cursors, &mut delta.cursors);
        delta.reset_reusing_storage();
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn materialize_delta(&self) -> TransitionDelta {
        let reason = BoundaryReason::Event(EventPhase::Materialization);
        TransitionDelta {
            boundary: reason.clone(),
            diagnostic_boundaries: vec![reason],
            instance_frontier: self.instance_frontier.clone(),
            sequence: self.sequence.clone(),
            queue_sequence: self.queue_sequence.clone(),
            consumed: self.consumed.iter().cloned().collect(),
            instances: self.instances.clone(),
            ready: self.ready.clone(),
            cursors: self.cursors.clone(),
            ..TransitionDelta::default()
        }
    }
}
