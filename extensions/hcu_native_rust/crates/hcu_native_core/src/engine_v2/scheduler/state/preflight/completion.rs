#[cfg(test)]
use super::super::record_scheduler_preflight_footprint;
use super::super::{
    delta_invariant, preflight_change, preflight_map_edits, EngineV2Error, PreflightedScalarState,
    PreflightedStateDelta, PreparedKernelCommit, SchedulerState, SealedCompletionReceipt,
    TracePlan, TransitionDelta,
};
use crate::engine_v2::accounting::CompletedRecordAccounting;
use crate::engine_v2::foundation::SequenceId;
use crate::engine_v2::qec::{PreparedQecProcessEdit, QecBufferTokenEdit, QecProcessEdit};
use crate::engine_v2::resource::ResourceTransaction;
use crate::engine_v2::scheduler::delta::{CompletedAllocation, ValueChange};
use crate::engine_v2::scheduler::event::ScheduledEvent;
use crate::engine_v2::scheduler::kernel::{
    CompactCompletionFrame, CompactCompletionInstanceEndpoint, CompactCompletionRunningEndpoint,
};

struct SealedCompletionParts<'a> {
    completion: &'a CompletedAllocation,
    instance: &'a CompactCompletionInstanceEndpoint,
    running: &'a CompactCompletionRunningEndpoint,
    scheduled: Option<&'a ScheduledEvent>,
    consumed: Option<&'a ScheduledEvent>,
    sequence: Option<&'a ValueChange<SequenceId>>,
    resource_operations: &'a [ResourceTransaction],
    qec_processes: &'a [QecProcessEdit],
    prepared_qec_process: Option<&'a PreparedQecProcessEdit>,
    qec_buffer_tokens: &'a [QecBufferTokenEdit],
    completed_record: Option<&'a CompletedRecordAccounting>,
}

impl SchedulerState {
    pub(in crate::engine_v2::scheduler) fn prepare_sealed_completion_commit(
        &self,
        delta: &TransitionDelta,
        receipt: &SealedCompletionReceipt,
    ) -> Result<PreparedKernelCommit, EngineV2Error> {
        let [instance] = delta.instances.as_slice() else {
            return Err(delta_invariant(
                "sealed completion receipt requires one instance edit",
            ));
        };
        let [running] = delta.running.as_slice() else {
            return Err(delta_invariant(
                "sealed completion receipt requires one running edit",
            ));
        };
        let (Some(instance_before), Some(instance_after)) = (&instance.before, &instance.after)
        else {
            return Err(delta_invariant(
                "sealed completion receipt requires an instance replacement",
            ));
        };
        let (Some(running_before), None) = (&running.before, &running.after) else {
            return Err(delta_invariant(
                "sealed completion receipt requires a running removal",
            ));
        };
        let completion = receipt.completion();
        if instance.instance != completion
            || running.instance != completion
            || instance_before.id != completion
            || instance_after.id != completion
            || running_before.instance != completion
        {
            return Err(delta_invariant(
                "sealed completion receipt instance identity diverged",
            ));
        }

        let scheduled = match (
            receipt.scheduled_materialization(),
            delta.scheduled.as_slice(),
        ) {
            (None, []) => None,
            (Some(materialization), [event])
                if matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::Materialize(instance)
                        if instance == materialization
                ) =>
            {
                Some(event)
            }
            _ => {
                return Err(delta_invariant(
                    "sealed completion scheduled-event receipt diverged",
                ));
            }
        };
        let consumed = match (receipt.consumes_completion(), delta.consumed.as_slice()) {
            (false, []) => None,
            (true, [event])
                if matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::Complete(instance)
                        if instance == completion
                ) =>
            {
                Some(event)
            }
            _ => {
                return Err(delta_invariant(
                    "sealed completion consumed-event receipt diverged",
                ));
            }
        };

        let scheduler_choice_authority = self.scheduler_choice_authority_edit(delta, true)?;
        preflight_map_edits(
            &self.instances.0,
            &delta.instances,
            true,
            "sealed completion instance",
            |edit| edit.instance,
            |edit, _| (&edit.before, &edit.after),
        )?;
        preflight_map_edits(
            &self.running.0,
            &delta.running,
            true,
            "sealed completion running",
            |edit| edit.instance,
            |edit, _| (&edit.before, &edit.after),
        )?;
        self.events.preflight_sealed_completion_transition(
            scheduled,
            receipt.scheduled_materialization(),
            consumed,
            completion,
        )?;
        self.preflight_sequence(delta, true)?;
        let executable_indexes =
            self.preflight_sealed_completion_executable_indexes(running_before)?;

        let diagnostic_count = self
            .diagnostics
            .boundary_reasons
            .get(&delta.boundary)
            .copied()
            .unwrap_or_default();
        diagnostic_count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;

        self.qec
            .preflight_edits(&self.program, &delta.qec_processes, true)?;
        self.qec
            .preflight_buffer_token_edits(&self.program, &delta.qec_buffer_tokens, true)?;
        let running_allocations = self
            .running_allocation_count
            .checked_sub(running_before.allocations.len())
            .ok_or_else(|| {
                delta_invariant("sealed completion running allocation count underflowed")
            })?;
        let ownership_allocations = self.ownership_allocation_count;
        let qec_buffer_allocations = self.qec.projected_buffer_allocation_count(
            &self.program,
            &delta.qec_buffer_tokens,
            true,
        )?;
        let mut resource_allocations = self.resources.allocation_count();
        for operation in &delta.resource_operations {
            resource_allocations = operation.update_allocation_count(resource_allocations, true)?;
        }
        let runtime_allocations = running_allocations
            .checked_add(ownership_allocations)
            .and_then(|count| count.checked_add(qec_buffer_allocations))
            .ok_or(EngineV2Error::IdentityOverflow(
                "sealed completion allocation count",
            ))?;
        if resource_allocations != runtime_allocations {
            return Err(delta_invariant(
                "sealed completion resource allocations diverge from runtime ownership",
            ));
        }

        self.accounting
            .preflight_apply_known_valid(&delta.accounting)?;
        let trace_plan = self.trace.plan_known_valid_delta(&delta.accounting, true)?;
        let preflighted = PreflightedStateDelta::scalar(
            trace_plan,
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                running_allocations,
                ownership_allocations,
            ),
            true,
        );
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_completion_consumed_events += delta.consumed.len();
            footprint.prepared_completion_scheduled_events += delta.scheduled.len();
            footprint.prepared_completion_scheduled_batch_timeouts += delta
                .scheduled
                .iter()
                .filter(|event| {
                    matches!(
                        event.payload,
                        crate::engine_v2::EventPayload::BatchTimeout(_)
                    )
                })
                .count();
            footprint.prepared_completion_scheduled_materializations += delta
                .scheduled
                .iter()
                .filter(|event| {
                    matches!(
                        event.payload,
                        crate::engine_v2::EventPayload::Materialize(_)
                    )
                })
                .count();
            footprint.prepared_completion_resource_operations += delta.resource_operations.len();
            footprint.prepared_completion_qec_process_edits += delta.qec_processes.len();
            footprint.prepared_completion_qec_buffer_token_edits += delta.qec_buffer_tokens.len();
            footprint.prepared_completion_structural_edits += delta
                .structural_families
                .len()
                .saturating_add(delta.structural_fallbacks.len())
                .saturating_add(delta.structural_completion_tables.len())
                .saturating_add(delta.structural_recurrences.len())
                .saturating_add(delta.structural_lifecycles.len())
                .saturating_add(delta.structural_continuations.len())
                .saturating_add(delta.structural_sticky_bindings.len());
            footprint.prepared_completion_batch_edits += delta
                .batch_formations
                .len()
                .saturating_add(delta.batch_completion_anchors.len())
                .saturating_add(delta.batch_completion_issuances.len())
                .saturating_add(delta.batch_completion_dependencies.len());
            footprint.prepared_completion_ownership_edits += delta.ownerships.len();
            footprint.prepared_completion_instance_binding_edits += delta.instance_bindings.len();
            footprint.prepared_completion_accounting_trace_spans +=
                delta.accounting.trace_spans.len();
            footprint.prepared_completion_direct_receipts += 1;
        });
        Ok(PreparedKernelCommit::sealed_completion(self, preflighted))
    }

    pub(in crate::engine_v2::scheduler) fn prepare_compact_completion_commit(
        &self,
        frame: &CompactCompletionFrame,
        receipt: &SealedCompletionReceipt,
    ) -> Result<PreparedKernelCommit, EngineV2Error> {
        let parts = SealedCompletionParts {
            completion: frame.completion.as_ref().ok_or_else(|| {
                delta_invariant("compact completion receipt requires one completion report")
            })?,
            instance: frame.instance.as_ref().ok_or_else(|| {
                delta_invariant("compact completion receipt requires one instance edit")
            })?,
            running: frame.running.as_ref().ok_or_else(|| {
                delta_invariant("compact completion receipt requires one running edit")
            })?,
            scheduled: frame.scheduled.as_ref(),
            consumed: frame.consumed.as_ref(),
            sequence: frame.sequence.as_ref(),
            resource_operations: &frame.resource_operations,
            qec_processes: &frame.qec_processes,
            prepared_qec_process: frame.prepared_qec_process.as_ref(),
            qec_buffer_tokens: &frame.qec_buffer_tokens,
            completed_record: frame.completed_record.as_ref(),
        };
        let instance_before = parts.instance.planned_before(self)?;
        let running_before = parts.running.planned_before(self)?;
        let completion = receipt.completion();
        if parts.completion.instance != completion
            || parts.instance.instance != completion
            || parts.running.instance != completion
            || instance_before.id != completion
            || running_before.instance != completion
        {
            return Err(delta_invariant(
                "compact completion instance identity diverged",
            ));
        }
        let operation_index = usize::try_from(parts.completion.operation_index)
            .map_err(|_| EngineV2Error::IdentityOverflow("resource operation index"))?;
        let operation = parts
            .resource_operations
            .get(operation_index)
            .ok_or_else(|| {
                delta_invariant("compact completion report has no resource operation")
            })?;
        if !operation.matches_completion(completion, operation.allocations())
            || parts
                .resource_operations
                .iter()
                .enumerate()
                .any(|(index, operation)| index != operation_index && !operation.is_buffer_claim())
        {
            return Err(delta_invariant(
                "compact completion resource-operation chain is noncanonical",
            ));
        }

        let scheduled = match (
            receipt.scheduled_materialization(),
            parts.scheduled,
            parts.sequence,
        ) {
            (None, None, None) => None,
            (Some(materialization), Some(event), Some(sequence))
                if matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::Materialize(instance)
                        if instance == materialization
                ) && event.key.sequence == sequence.before
                    && event.key.phase == crate::engine_v2::EventPhase::Materialization
                    && event.key.at >= self.now
                    && sequence.before == self.next_sequence
                    && sequence.after
                        == SequenceId(
                            sequence
                                .before
                                .0
                                .checked_add(1)
                                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                        ) =>
            {
                Some(event)
            }
            _ => {
                return Err(delta_invariant(
                    "compact completion scheduled-event receipt diverged",
                ));
            }
        };
        let consumed = match (receipt.consumes_completion(), parts.consumed) {
            (false, None) => None,
            (true, Some(event))
                if matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::Complete(instance)
                        if instance == completion
                ) && event.key.phase == crate::engine_v2::EventPhase::Completion
                    && event.key.at == self.now =>
            {
                Some(event)
            }
            _ => {
                return Err(delta_invariant(
                    "compact completion consumed-event receipt diverged",
                ));
            }
        };

        let scheduler_choice_authority = self.scheduler_choice_frontier.edit(1, true)?;
        self.events.preflight_sealed_completion_transition(
            scheduled,
            receipt.scheduled_materialization(),
            consumed,
            completion,
        )?;
        if let Some(change) = parts.sequence {
            preflight_change(&self.next_sequence, change, true, "sequence")?;
        }
        let executable_indexes =
            self.preflight_sealed_completion_executable_indexes(running_before)?;

        self.diagnostics
            .boundary_reasons
            .get(&crate::engine_v2::BoundaryReason::Event(
                crate::engine_v2::EventPhase::Completion,
            ))
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;

        match (parts.prepared_qec_process, parts.qec_processes) {
            (Some(prepared), []) => {
                self.qec.preflight_prepared_edit(
                    &self.program,
                    self.program.revision(),
                    prepared,
                    true,
                )?;
                #[cfg(test)]
                record_scheduler_preflight_footprint(|footprint| {
                    footprint.prepared_completion_qec_authority_hits += 1;
                });
            }
            (None, rich) => {
                #[cfg(test)]
                record_scheduler_preflight_footprint(|footprint| {
                    footprint.prepared_completion_qec_generic_recomputations += rich.len();
                });
                self.qec.preflight_edits(&self.program, rich, true)?;
            }
            (Some(_), _) => {
                return Err(delta_invariant(
                    "compact completion has duplicate QEC process authority",
                ));
            }
        }
        self.qec
            .preflight_buffer_token_edits(&self.program, parts.qec_buffer_tokens, true)?;
        let running_allocations = self
            .running_allocation_count
            .checked_sub(running_before.allocations.len())
            .ok_or_else(|| {
                delta_invariant("compact completion running allocation count underflowed")
            })?;
        let ownership_allocations = self.ownership_allocation_count;
        let qec_buffer_allocations = self.qec.projected_buffer_allocation_count(
            &self.program,
            parts.qec_buffer_tokens,
            true,
        )?;
        let mut resource_allocations = self.resources.allocation_count();
        for operation in parts.resource_operations {
            resource_allocations = operation.update_allocation_count(resource_allocations, true)?;
        }
        let runtime_allocations = running_allocations
            .checked_add(ownership_allocations)
            .and_then(|count| count.checked_add(qec_buffer_allocations))
            .ok_or(EngineV2Error::IdentityOverflow(
                "compact completion allocation count",
            ))?;
        if resource_allocations != runtime_allocations {
            return Err(delta_invariant(
                "compact completion resource allocations diverge from runtime ownership",
            ));
        }

        let trace_plan = match parts.completed_record {
            Some(completed) => {
                self.accounting
                    .preflight_completed_record(completed, true)?;
                self.trace.plan_completed_record(completed, true)?
            }
            None => TracePlan::default(),
        };
        let preflighted = PreflightedStateDelta::scalar(
            trace_plan,
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                running_allocations,
                ownership_allocations,
            ),
            true,
        );
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_completion_consumed_events += usize::from(consumed.is_some());
            footprint.prepared_completion_scheduled_events += usize::from(scheduled.is_some());
            footprint.prepared_completion_scheduled_materializations +=
                usize::from(scheduled.is_some());
            footprint.prepared_completion_resource_operations += parts.resource_operations.len();
            footprint.prepared_completion_qec_process_edits +=
                parts.qec_processes.len() + usize::from(parts.prepared_qec_process.is_some());
            footprint.prepared_completion_qec_buffer_token_edits += parts.qec_buffer_tokens.len();
            footprint.prepared_completion_accounting_trace_spans +=
                usize::from(parts.completed_record.is_some());
            footprint.prepared_completion_direct_receipts += 1;
        });
        Ok(PreparedKernelCommit::sealed_completion(self, preflighted))
    }

    /// Converts the opaque operands emitted by the canonical completion
    /// planner into a mutation-local receipt without revalidating the rich
    /// transaction that was exhaustively sealed before extraction.
    ///
    /// This entry point is private to the immediate planner/executor path. A
    /// delayed, external, or reconstructed transaction must continue through
    /// `prepare_compact_completion_commit`.
    pub(in crate::engine_v2::scheduler) fn prepare_planner_issued_compact_completion_commit(
        &self,
        frame: &CompactCompletionFrame,
        receipt: &SealedCompletionReceipt,
    ) -> Result<PreparedKernelCommit, EngineV2Error> {
        #[cfg(test)]
        if super::planner_issued_shadow_validation_enabled() {
            self.prepare_compact_completion_commit(frame, receipt)?;
        }

        let completion = frame.completion.as_ref().ok_or_else(|| {
            delta_invariant("planner-issued compact completion lost its completion report")
        })?;
        let instance = frame.instance.as_ref().ok_or_else(|| {
            delta_invariant("planner-issued compact completion lost its instance endpoint")
        })?;
        let running = frame.running.as_ref().ok_or_else(|| {
            delta_invariant("planner-issued compact completion lost its running endpoint")
        })?;
        if completion.instance != receipt.completion()
            || instance.instance != receipt.completion()
            || running.instance != receipt.completion()
        {
            return Err(delta_invariant(
                "planner-issued compact completion identity diverged",
            ));
        }
        instance.planned_before(self)?;
        let running_before = running.planned_before(self)?;
        let executable_indexes =
            self.preflight_sealed_completion_executable_indexes(running_before)?;
        let running_allocations = self
            .running_allocation_count
            .checked_sub(running_before.allocations.len())
            .ok_or_else(|| {
                delta_invariant(
                    "planner-issued compact completion running allocation count underflowed",
                )
            })?;
        let trace_plan = match frame.completed_record.as_ref() {
            Some(completed) => self.trace.plan_completed_record(completed, true)?,
            None => TracePlan::default(),
        };
        let scheduler_choice_authority = self.scheduler_choice_frontier.edit(1, true)?;
        let preflighted = PreflightedStateDelta::scalar(
            trace_plan,
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                running_allocations,
                self.ownership_allocation_count,
            ),
            true,
        );
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_completion_direct_receipts += 1;
        });
        Ok(PreparedKernelCommit::planner_issued_completion(
            self,
            preflighted,
        ))
    }
}
