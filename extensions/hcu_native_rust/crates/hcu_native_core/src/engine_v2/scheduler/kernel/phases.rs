use std::collections::BTreeSet;

mod event;
#[cfg(test)]
mod telemetry;

#[cfg(test)]
use telemetry::event_execution_phase;
#[cfg(test)]
pub(super) use telemetry::{
    begin_boundary_execution_phase, finish_boundary_execution_phase, BoundaryExecutionPhase,
};

pub(super) use event::apply_completion_event_into_compact_accounting;
use event::apply_event_and_append;
#[cfg(test)]
pub(super) use event::{
    apply_completion_event_into, apply_event, apply_materialization_event_into,
};

use super::super::{
    ActiveBatchReceipt, BatchCompletionAnchor, BatchCompletionAnchorEdit, BatchCompletionIssuance,
    BatchCompletionIssuanceEdit, BatchCompletionIssuanceMember, BatchDiscipline, BatchFormation,
    BatchFormationEdit, BatchFormationKey, BatchFormationProvenance, BatchFormationReason,
    BatchQueueOrigin, BatchTraceDescriptor, BoundaryReason, DurationTick, EngineV2Error,
    EventPayload, InstanceId, NodeTemplate, QueueIdentity, ResourceId, RunningEdit, RunningEntry,
    ScheduledEvent, SchedulerState, SequenceId, StructuralBindingProvenance,
    StructuralLifecycleEdit, TransitionDelta, ValueChange,
};
use super::reusable::apply_completion_and_append as apply_completion_reusing_and_append;
use super::{
    action_delta, apply_and_append, apply_completion_and_append, completion,
    AppliedBoundarySegments, Boundary, BoundaryJournal, CompactResourceAdvanceTransaction,
    ReusableKernelExecution, SegmentedBoundaryJournal,
};

pub(super) fn apply_boundary(
    state: &mut SchedulerState,
    boundary: Boundary,
) -> Result<TransitionDelta, EngineV2Error> {
    apply_boundary_with_strategy(state, boundary, false, None)
}

pub(super) fn apply_boundary_parallel(
    state: &mut SchedulerState,
    boundary: Boundary,
) -> Result<TransitionDelta, EngineV2Error> {
    apply_boundary_with_strategy(state, boundary, true, None)
}

#[cfg(test)]
pub(super) fn apply_boundary_reusing<'a>(
    state: &mut SchedulerState,
    boundary: Boundary,
    execution: &'a mut ReusableKernelExecution,
) -> Result<&'a TransitionDelta, EngineV2Error> {
    apply_boundary_with_reusable_strategy(state, boundary, execution)
}

pub(super) fn apply_boundary_forced_scalar(
    state: &mut SchedulerState,
    boundary: Boundary,
) -> Result<TransitionDelta, EngineV2Error> {
    apply_boundary_with_strategy(state, boundary, false, None)
}

#[cfg(test)]
pub(super) fn apply_boundary_forced_scalar_reusing<'a>(
    state: &mut SchedulerState,
    boundary: Boundary,
    execution: &'a mut ReusableKernelExecution,
) -> Result<&'a TransitionDelta, EngineV2Error> {
    apply_boundary_with_reusable_strategy(state, boundary, execution)
}

fn apply_boundary_with_strategy(
    state: &mut SchedulerState,
    boundary: Boundary,
    parallel_domains: bool,
    execution: Option<&mut ReusableKernelExecution>,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut total = None;
    {
        let mut journal = BoundaryJournal::merged(&mut total);
        apply_boundary_into_with_strategy(
            state,
            boundary,
            parallel_domains,
            execution,
            &mut journal,
        )?;
    }
    Ok(total.unwrap_or_default())
}

#[cfg(test)]
fn apply_boundary_with_reusable_strategy<'a>(
    state: &mut SchedulerState,
    boundary: Boundary,
    execution: &'a mut ReusableKernelExecution,
) -> Result<&'a TransitionDelta, EngineV2Error> {
    execution.boundary.reset_reusing_storage();
    let mut total = None;
    let result = {
        let mut journal = BoundaryJournal::merged(&mut total);
        apply_boundary_into_with_strategy(state, boundary, false, Some(execution), &mut journal)
    };
    execution.boundary = total.take().unwrap_or_default();
    result?;
    Ok(&execution.boundary)
}

pub(super) fn apply_boundary_segmented_reusing<'a>(
    state: &mut SchedulerState,
    boundary: Boundary,
    execution: &mut ReusableKernelExecution,
    segmented: &'a mut SegmentedBoundaryJournal,
) -> Result<AppliedBoundarySegments<'a>, EngineV2Error> {
    segmented.recycle_compact_resource_admissions(&mut execution.compact_resource_admissions);
    segmented.begin(state.program.revision());
    {
        let mut journal = BoundaryJournal::segmented(segmented);
        apply_boundary_into_with_strategy(state, boundary, false, Some(execution), &mut journal)?;
    }
    Ok(segmented.applied())
}

fn apply_boundary_into_with_strategy(
    state: &mut SchedulerState,
    boundary: Boundary,
    parallel_domains: bool,
    mut execution: Option<&mut ReusableKernelExecution>,
    journal: &mut BoundaryJournal<'_>,
) -> Result<(), EngineV2Error> {
    let result = (|| {
        let elapsed = boundary.at.checked_duration_since(state.now)?;
        let time = ValueChange::new(state.now, boundary.at);
        #[cfg(test)]
        let resource_advance_timer =
            begin_boundary_execution_phase(BoundaryExecutionPhase::ResourceAdvance);
        let (completed_allocations, formations) = if journal.supports_compact_resource_advance() {
            let prepared = state.resources.plan_prepared_advance_to(boundary.at)?;
            let completed_allocations = prepared.operation().outcome().boundary_completed.clone();
            let formations = prepared.operation().outcome().formed_batches.clone();
            let transaction = CompactResourceAdvanceTransaction::new(prepared, time, elapsed)?;
            journal.apply_compact_resource_advance(state, transaction)?;
            #[cfg(test)]
            {
                super::record_reusing_first_assignment();
                super::record_journal_commit(super::JournalCommitKind::Apply, false);
            }
            (completed_allocations, formations)
        } else {
            let active_resources = if elapsed == DurationTick::ZERO {
                Vec::new()
            } else {
                state.resources.active_capacity_resources()?
            };
            let operation = state.resources.plan_advance_to(boundary.at)?;
            let completed_allocations = operation.outcome().boundary_completed.clone();
            let formations = operation.outcome().formed_batches.clone();
            if let Some(execution) = execution.as_deref_mut() {
                let advance = &mut execution.boundary;
                advance.reset_reusing_storage();
                advance.boundary = BoundaryReason::ResourceInternal;
                advance
                    .diagnostic_boundaries
                    .push(BoundaryReason::ResourceInternal);
                advance.time = Some(time);
                advance.accounting.elapsed = elapsed;
                if !active_resources.is_empty() {
                    advance
                        .accounting
                        .active_resource_wall
                        .insert(active_resources, elapsed.raw());
                }
                advance.resource_operations.push(operation);
                let token = journal.prepare_append(advance)?;
                if let Err(error) = state.apply_kernel_planned_delta(advance) {
                    advance.reset_reusing_storage();
                    return Err(error);
                }
                journal.append_reusing(advance, token);
                #[cfg(test)]
                {
                    super::record_reusing_first_assignment();
                    super::record_journal_commit(super::JournalCommitKind::Apply, false);
                }
            } else {
                let mut advance = action_delta(BoundaryReason::ResourceInternal);
                advance.time = Some(time);
                advance.accounting.elapsed = elapsed;
                if !active_resources.is_empty() {
                    advance
                        .accounting
                        .active_resource_wall
                        .insert(active_resources, elapsed.raw());
                }
                advance.resource_operations.push(operation);
                apply_and_append(state, journal, advance)?;
            }
            (completed_allocations, formations)
        };
        #[cfg(test)]
        finish_boundary_execution_phase(resource_advance_timer);
        #[cfg(test)]
        let batch_formation_timer =
            begin_boundary_execution_phase(BoundaryExecutionPhase::BatchFormations);
        apply_batch_formations(state, journal, &formations)?;
        #[cfg(test)]
        finish_boundary_execution_phase(batch_formation_timer);

        while state.events.peek().is_some_and(|event| {
            event.key.at == boundary.at && event.key.phase == super::super::EventPhase::Topology
        }) {
            let event = state
                .events
                .peek()
                .cloned()
                .ok_or(EngineV2Error::NoBoundary)?;
            #[cfg(test)]
            let event_timer = begin_boundary_execution_phase(event_execution_phase(&event));
            apply_event_and_append(state, journal, event, execution.as_deref_mut())?;
            #[cfg(test)]
            finish_boundary_execution_phase(event_timer);
        }

        #[cfg(test)]
        let completion_timer =
            begin_boundary_execution_phase(BoundaryExecutionPhase::BoundaryCompletions);
        complete_boundary_allocations(
            state,
            journal,
            &completed_allocations,
            execution.as_deref_mut(),
        )?;
        #[cfg(test)]
        finish_boundary_execution_phase(completion_timer);

        loop {
            while state.events.peek().is_some_and(|event| {
                event.key.at == boundary.at
                    && event.key.phase != super::super::EventPhase::Accounting
            }) {
                if state
                    .events
                    .peek()
                    .is_some_and(|event| matches!(event.payload, EventPayload::BatchTimeout(_)))
                {
                    #[cfg(test)]
                    let dispatch_timer =
                        begin_boundary_execution_phase(BoundaryExecutionPhase::Dispatch);
                    dispatch_into_boundary_journal(
                        state,
                        parallel_domains,
                        execution.as_deref_mut(),
                        journal,
                    )?;
                    #[cfg(test)]
                    finish_boundary_execution_phase(dispatch_timer);
                }
                let event = state
                    .events
                    .peek()
                    .cloned()
                    .ok_or(EngineV2Error::NoBoundary)?;
                #[cfg(test)]
                let event_timer = begin_boundary_execution_phase(event_execution_phase(&event));
                apply_event_and_append(state, journal, event, execution.as_deref_mut())?;
                #[cfg(test)]
                finish_boundary_execution_phase(event_timer);
            }
            #[cfg(test)]
            let dispatch_timer = begin_boundary_execution_phase(BoundaryExecutionPhase::Dispatch);
            dispatch_into_boundary_journal(
                state,
                parallel_domains,
                execution.as_deref_mut(),
                journal,
            )?;
            #[cfg(test)]
            finish_boundary_execution_phase(dispatch_timer);
            if !state.events.peek().is_some_and(|event| {
                event.key.at == boundary.at
                    && event.key.phase != super::super::EventPhase::Accounting
            }) {
                break;
            }
        }

        while state.events.peek().is_some_and(|event| {
            event.key.at == boundary.at && event.key.phase == super::super::EventPhase::Accounting
        }) {
            let event = state
                .events
                .peek()
                .cloned()
                .ok_or(EngineV2Error::NoBoundary)?;
            #[cfg(test)]
            let accounting_timer =
                begin_boundary_execution_phase(BoundaryExecutionPhase::AccountingEvents);
            apply_event_and_append(state, journal, event, execution.as_deref_mut())?;
            #[cfg(test)]
            finish_boundary_execution_phase(accounting_timer);
        }
        Ok(())
    })();
    match result {
        Ok(()) => Ok(()),
        Err(error) => Err(journal.rollback_error(state, error, "kernel-boundary")),
    }
}

fn dispatch_into_boundary_journal(
    state: &mut SchedulerState,
    parallel_domains: bool,
    execution: Option<&mut ReusableKernelExecution>,
    journal: &mut BoundaryJournal<'_>,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    if nested_dispatch_journal_ablation_enabled() {
        let dispatched = if parallel_domains {
            super::dispatch::run_with_parallel_domains(state)?
        } else {
            super::dispatch::run(state)?
        };
        return append_applied_for_ablation(state, journal, dispatched);
    }
    super::dispatch::run_into_boundary_journal(state, parallel_domains, execution, journal)
}

#[cfg(test)]
fn nested_dispatch_journal_ablation_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_NESTED_DISPATCH_JOURNAL").is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
fn append_applied_for_ablation(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: TransitionDelta,
) -> Result<(), EngineV2Error> {
    if !super::has_effects(&delta) {
        return Ok(());
    }
    let merged = !journal.is_empty();
    let token = match journal.prepare_append(&delta) {
        Ok(token) => token,
        Err(error) => {
            return Err(super::rollback_error(
                state,
                &delta,
                error,
                "kernel-append-applied",
            ))
        }
    };
    journal.append_owned(delta, token);
    super::record_journal_commit(super::JournalCommitKind::AlreadyApplied, merged);
    Ok(())
}

pub(super) fn apply_due_resource_boundary(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    execution: Option<&mut ReusableKernelExecution>,
) -> Result<bool, EngineV2Error> {
    if state.resources.next_internal_boundary(state.now) != Some(state.now) {
        return Ok(false);
    }
    let operation = state.resources.plan_advance_to(state.now)?;
    let completed = operation.outcome().boundary_completed.clone();
    let formations = operation.outcome().formed_batches.clone();
    let mut delta = action_delta(BoundaryReason::ResourceInternal);
    delta.resource_operations.push(operation);
    apply_and_append(state, journal, delta)?;
    apply_batch_formations(state, journal, &formations)?;
    complete_boundary_allocations(state, journal, &completed, execution)?;
    Ok(true)
}

fn apply_batch_formations(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    formations: &[BatchFormation],
) -> Result<(), EngineV2Error> {
    if formations.is_empty() {
        return Ok(());
    }
    let mut delta = action_delta(BoundaryReason::ResourceInternal);
    let mut sequence = state.next_sequence;
    let mut batch_sequence = state.next_queue_sequence;
    for formation in formations {
        let (label, duration) = match formation.discipline {
            BatchDiscipline::Independent | BatchDiscipline::EventDrivenIndependent => {
                let ticks = i128::try_from(formation.cost.raw())
                    .map_err(|_| EngineV2Error::TickOverflow)?;
                ("DQC_BATCH", DurationTick::new(ticks)?)
            }
            BatchDiscipline::DrainBeforeRefill { .. } => ("DQC_COHORT", DurationTick::ZERO),
        };
        let completion_at = state.now.checked_add(duration)?;
        let batch_trace = if formation.discipline == BatchDiscipline::Independent {
            let leader =
                *formation
                    .members
                    .first()
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "batch-formation",
                        message: "independent batch has no leader".to_string(),
                    })?;
            let running =
                state
                    .running
                    .0
                    .get(&leader)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "batch-formation",
                        message: "independent batch leader is not running".to_string(),
                    })?;
            let physical = running
                .allocations
                .iter()
                .find(|allocation| allocation.resource != formation.resource)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "batch-formation",
                    message: "independent batch has no capacity controller allocation".to_string(),
                })?;
            let runtime = state
                .instances
                .0
                .get(&leader)
                .ok_or(EngineV2Error::UnknownInstance(leader.0))?;
            let operation = match state.program.template(runtime.template)? {
                NodeTemplate::Operation(operation) => operation,
                _ => {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "batch-formation",
                        message: "independent batch leader is not an operation".to_string(),
                    })
                }
            };
            let enqueued_at = formation
                .members
                .iter()
                .filter_map(|member| state.running.0.get(member))
                .filter_map(|running| running.public_queue)
                .map(|queue| queue.enqueued_at)
                .min()
                .unwrap_or(state.now);
            let resource_label = operation
                .scheduling
                .public_trace
                .as_ref()
                .and_then(|public| public.resource_labels.get(&physical.resource).cloned())
                .unwrap_or_else(|| format!("resource_{}", physical.resource.0));
            let queue = QueueIdentity::batch(
                BatchQueueOrigin {
                    resource: formation.resource,
                    batch: formation.id,
                    leader,
                    compatibility: formation.compatibility,
                },
                enqueued_at,
                batch_sequence,
            );
            batch_sequence = SequenceId(
                batch_sequence
                    .0
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("batch queue sequence"))?,
            );
            Some(BatchTraceDescriptor {
                source: "batch".to_string(),
                stage_signature: "batch:DQC_BATCH".to_string(),
                resource_label,
                queue,
                started_at: state.now,
                duration,
                capacity_units: u128::from(
                    physical.capacity.qubits.max(physical.capacity.lanes).max(1),
                ),
                queue_area_ticks: 0,
            })
        } else {
            None
        };
        for (index, member) in formation.members.iter().copied().enumerate() {
            let before = state.running.0.get(&member).cloned().ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "batch-formation",
                    message: format!("batch member {} is not running", member.0),
                }
            })?;
            let mut after = before.clone();
            after.service_started_at = Some(state.now);
            after.batch = Some(label.to_string());
            after.batch_leader = index == 0;
            if formation.discipline == BatchDiscipline::Independent {
                after.batch_resource = Some(formation.resource);
            }
            if index == 0 {
                after.batch_trace = batch_trace.clone();
            }
            delta.running.push(RunningEdit {
                instance: member,
                before: Some(before),
                after: Some(after),
            });
            delta.scheduled.push(ScheduledEvent::new(
                completion_at,
                sequence,
                EventPayload::Complete(member),
            ));
            sequence = SequenceId(
                sequence
                    .0
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
            );
        }
    }
    delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    if batch_sequence != state.next_queue_sequence {
        delta.queue_sequence = Some(ValueChange::new(state.next_queue_sequence, batch_sequence));
    }
    apply_and_append(state, journal, delta)
}

fn batch_timeout(
    state: &SchedulerState,
    timeout: super::super::BatchTimeoutEvent,
) -> Result<TransitionDelta, EngineV2Error> {
    let resource = timeout.resource;
    let mut batch_operation = state.resources.plan_batch_timeout(timeout, state.now)?;
    let Some(formation) = batch_operation.outcome().formed_batches.first().cloned() else {
        return Ok(action_delta(BoundaryReason::Event(
            super::super::EventPhase::Admission,
        )));
    };
    let leader = *formation
        .members
        .first()
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "batch-formation",
            message: "formed controller batch has no leader".to_string(),
        })?;
    let controller = ResourceId(
        u32::try_from(formation.compatibility.0)
            .map_err(|_| EngineV2Error::IdentityOverflow("controller resource"))?,
    );
    let service_operation = match state
        .resources
        .plan_batch_service_start(leader, controller, state.now)
    {
        Ok(operation) => operation,
        Err(EngineV2Error::AdmissionRejected(_)) => {
            return Ok(action_delta(BoundaryReason::Event(
                super::super::EventPhase::Admission,
            )))
        }
        Err(error) => return Err(error),
    };
    let physical = service_operation
        .allocations()
        .first()
        .cloned()
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "batch-formation",
            message: "controller batch service has no physical allocation".to_string(),
        })?;
    let duration = DurationTick::new(
        i128::try_from(formation.cost.raw()).map_err(|_| EngineV2Error::TickOverflow)?,
    )?;
    let completion_at = state.now.checked_add(duration)?;
    let member_enqueued_at = formation
        .members
        .iter()
        .filter_map(|member| state.running.0.get(member))
        .filter_map(|running| running.public_queue)
        .map(|queue| queue.enqueued_at)
        .min()
        .or_else(|| {
            formation
                .allocations
                .iter()
                .filter_map(|allocation| state.resources.allocation_record(*allocation))
                .map(|allocation| allocation.started_at)
                .min()
        })
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "batch-formation",
            message: "formed controller batch has no canonical member enqueue".to_string(),
        })?;
    let enqueued_at = match formation.reason {
        BatchFormationReason::Capacity => member_enqueued_at,
        BatchFormationReason::Timeout => state.now,
    };
    let runtime = state
        .instances
        .0
        .get(&leader)
        .ok_or(EngineV2Error::UnknownInstance(leader.0))?;
    let NodeTemplate::Operation(operation) = state.program.template(runtime.template)? else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "batch-formation",
            message: "controller batch leader is not an operation".to_string(),
        });
    };
    let resource_label = operation
        .scheduling
        .public_trace
        .as_ref()
        .map(|public| {
            public
                .resource_labels
                .get(&physical.resource)
                .cloned()
                .unwrap_or_else(|| public.resource_label.clone())
        })
        .unwrap_or_else(|| format!("resource_{}", physical.resource.0));
    let batch_sequence = state.next_queue_sequence;
    let next_queue_sequence = SequenceId(
        batch_sequence
            .0
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("batch queue sequence"))?,
    );
    let physical_capacity = physical.capacity.qubits.max(physical.capacity.lanes).max(1);
    let formation_key = BatchFormationKey::new(resource, formation.id);
    let queue_identity = QueueIdentity::batch(
        BatchQueueOrigin {
            resource,
            batch: formation.id,
            leader,
            compatibility: formation.compatibility,
        },
        enqueued_at,
        batch_sequence,
    );
    let batch_trace = BatchTraceDescriptor {
        source: "batch".to_string(),
        stage_signature: "batch:DQC_BATCH".to_string(),
        resource_label: resource_label.clone(),
        queue: queue_identity,
        started_at: state.now,
        duration,
        capacity_units: u128::from(physical_capacity),
        queue_area_ticks: 0,
    };
    let mut completion_sequence = state.next_sequence;
    let mut completion_sequences = std::collections::BTreeMap::new();
    let mut completion_events = Vec::with_capacity(formation.members.len());
    for member in &formation.members {
        completion_sequences.insert(*member, completion_sequence);
        completion_events.push(ScheduledEvent::new(
            completion_at,
            completion_sequence,
            EventPayload::Complete(*member),
        ));
        completion_sequence = SequenceId(
            completion_sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    state.resources.bind_active_batch_receipt(
        &mut batch_operation,
        ActiveBatchReceipt {
            resource,
            batch: formation.id,
            formed_at: formation.formed_at,
            evidence: formation.evidence,
            compatibility: formation.compatibility,
            leader,
            members: formation.member_views.clone(),
            cost_function_version: 0,
            cost_function_signature: Vec::new(),
            formed_work: formation.cost,
            controller,
            physical_allocation: physical.clone(),
            descriptor: batch_trace.clone(),
            completion_events: completion_events.clone(),
        },
        formation.eligible_member_views.clone(),
    )?;
    let mut delta = action_delta(BoundaryReason::Event(super::super::EventPhase::Admission));
    delta.resource_operations.push(batch_operation);
    delta.resource_operations.push(service_operation);
    delta.batch_formations.push(BatchFormationEdit {
        key: formation_key,
        before: None,
        after: Some(BatchFormationProvenance {
            key: formation_key,
            compatibility: formation.compatibility,
            reason: formation.reason,
            evidence: formation.evidence,
            leader,
            members: formation.members.clone(),
            member_allocations: formation.allocations.clone(),
            controller,
            physical_allocation: physical.clone(),
            formed_at: formation.formed_at,
            formed_work: formation.cost,
            duration,
            completion_at,
            completion_sequences,
            queue: queue_identity,
            resource_label,
            capacity_units: u128::from(physical_capacity),
        }),
    });
    delta
        .batch_completion_anchors
        .push(BatchCompletionAnchorEdit {
            key: formation_key,
            before: None,
            after: Some(BatchCompletionAnchor {
                resource,
                batch: formation.id,
                eligible_count: formation.eligible_count(),
                members: formation.members.clone(),
                events: completion_events.clone(),
            }),
        });
    let issuance_members = formation
        .member_views
        .iter()
        .cloned()
        .zip(&completion_events)
        .map(|(member, event)| {
            let logical = state
                .instances
                .0
                .get(&member.instance)
                .ok_or(EngineV2Error::UnknownInstance(member.instance.0))?
                .identity
                .clone();
            Ok(BatchCompletionIssuanceMember {
                member,
                logical,
                event: event.clone(),
            })
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    let issuance = BatchCompletionIssuance {
        key: formation_key,
        members: issuance_members,
    };
    delta
        .batch_completion_issuances
        .push(BatchCompletionIssuanceEdit {
            key: formation_key,
            before: None,
            after: Some(issuance),
        });
    let mut sequence = state.next_sequence;
    for (index, member) in formation.members.iter().copied().enumerate() {
        let before = state.running.0.get(&member).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "batch-formation",
                message: format!("batch member {} is not waiting in BatchServer", member.0),
            }
        })?;
        let mut after = before.clone();
        if index == 0 {
            after.allocations.insert(0, physical.clone());
            after.batch_trace = Some(batch_trace.clone());
        }
        after.service_started_at = Some(state.now);
        after.batch = Some("DQC_BATCH".to_string());
        after.batch_leader = index == 0;
        after.batch_resource = Some(resource);
        after.batch_formation = Some(formation_key);
        append_structural_batch_binding(state, &mut delta, &before, &after)?;
        delta.running.push(RunningEdit {
            instance: member,
            before: Some(before),
            after: Some(after),
        });
        delta.scheduled.push(ScheduledEvent::new(
            completion_at,
            sequence,
            EventPayload::Complete(member),
        ));
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    delta.queue_sequence = Some(ValueChange::new(
        state.next_queue_sequence,
        next_queue_sequence,
    ));
    Ok(delta)
}

fn append_structural_batch_binding(
    state: &SchedulerState,
    delta: &mut TransitionDelta,
    before_running: &RunningEntry,
    after_running: &RunningEntry,
) -> Result<(), EngineV2Error> {
    if before_running.allocations == after_running.allocations {
        return Ok(());
    }
    let Some(before) = state
        .structural_recurrence
        .lifecycle(before_running.instance)
        .cloned()
    else {
        return Ok(());
    };
    if before.running_allocations() != Some(before_running.allocations.as_slice()) {
        return Err(EngineV2Error::KernelInvariant {
            phase: "batch-formation",
            message: "structural batch member has stale binding provenance".to_string(),
        });
    }
    let binding = before
        .binding_provenance()
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "batch-formation",
            message: "structural batch member is not running".to_string(),
        })?;
    let after_binding = match binding.ownership() {
        Some((key, owner, allocations)) => StructuralBindingProvenance::composite(
            after_running.allocations.clone(),
            key.clone(),
            owner,
            allocations.to_vec(),
        ),
        None => StructuralBindingProvenance::direct(after_running.allocations.clone()),
    };
    let after = before.rebind(after_binding)?;
    delta
        .structural_lifecycles
        .push(StructuralLifecycleEdit::replace(before, after)?);
    Ok(())
}

fn complete_boundary_allocations(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    allocations: &[super::super::AllocationId],
    mut execution: Option<&mut ReusableKernelExecution>,
) -> Result<(), EngineV2Error> {
    let completed_instances = allocations
        .iter()
        .map(|allocation| {
            state
                .resources
                .allocation_owner(*allocation)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "resource-completion",
                    message: format!("completed allocation {} has no owner", allocation.0),
                })
        })
        .collect::<Result<BTreeSet<InstanceId>, _>>()?;
    for instance in completed_instances {
        let running =
            state
                .running
                .0
                .get(&instance)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "resource-completion",
                    message: format!("completed instance {} has no running bundle", instance.0),
                })?;
        if state
            .resources
            .bundle_ready_to_complete(&running.allocations)?
        {
            if let Some(execution) = execution.as_deref_mut() {
                completion::complete_into_compact_accounting(
                    state,
                    instance,
                    &mut execution.completion,
                    &mut execution.completion_instance,
                    &mut execution.completion_running,
                    &mut execution.completion_accounting,
                    &mut execution.completion_qec_process,
                )?;
                apply_completion_reusing_and_append(
                    state,
                    journal,
                    &mut execution.completion,
                    &mut execution.completion_instance,
                    &mut execution.completion_running,
                    &mut execution.completion_accounting,
                    &mut execution.completion_qec_process,
                    &mut execution.compact_completion,
                )?;
            } else {
                let delta = completion::complete(state, instance)?;
                apply_completion_and_append(state, journal, delta)?;
            }
        }
    }
    Ok(())
}
