use super::super::{
    EffectDirection, EffectInstruction, LifecycleReceiptDirection, SchedulerChoiceDirection,
};
use super::validation_error;
use crate::engine_v2::foundation::EngineV2Error;
use crate::engine_v2::scheduler::delta::CanonicalLifecycleSpan;
use crate::engine_v2::scheduler::{
    AccountingDelta, BatchCompletionAnchorEdit, BatchCompletionDependencyEdit,
    BatchCompletionIssuanceEdit, BatchFormationEdit, BoundaryReason, CompletedAllocation,
    CursorEdit, InstanceBindingEdit, InstanceEdit, InstanceId, OwnershipEdit, QecBufferTokenEdit,
    QecProcessEdit, ReadyEdit, ResourceBindingEdit, ResourceBundleOperation, RunningEdit,
    ScheduledEvent, SequenceId, SequenceRange, StartedAllocation, Tick, TransitionDelta,
    ValueChange,
};
use crate::engine_v2::workload::structural::contracts::{
    StructuralCompletionTableEdit, StructuralContinuationEdit, StructuralFallbackEdit,
    StructuralFamilyEdit, StructuralLifecycleEdit, StructuralRecurrenceEdit,
    StructuralStickyBindingEdit,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CanonicalEffectSnapshot {
    pub(super) canonical_lifecycle_spans: Vec<CanonicalLifecycleSpan>,
    pub(super) scheduler_choice: Option<(u128, SchedulerChoiceDirection)>,
    pub(super) time: Option<ValueChange<Tick>>,
    pub(super) instance_frontier: Option<ValueChange<InstanceId>>,
    pub(super) event_sequence: Option<ValueChange<SequenceId>>,
    pub(super) queue_sequence: Option<ValueChange<SequenceId>>,
    pub(super) topology_epoch: Option<ValueChange<u64>>,
    pub(super) scheduled: Vec<ScheduledEvent>,
    pub(super) consumed: Vec<ScheduledEvent>,
    pub(super) compact_event_sequences: Vec<SequenceRange>,
    pub(super) resource_operations: Vec<ResourceBundleOperation>,
    pub(super) started: Vec<StartedAllocation>,
    pub(super) completed: Vec<CompletedAllocation>,
    pub(super) instances: Vec<InstanceEdit>,
    pub(super) ready: Vec<ReadyEdit>,
    pub(super) running: Vec<RunningEdit>,
    pub(super) cursors: Vec<CursorEdit>,
    pub(super) structural_families: Vec<StructuralFamilyEdit>,
    pub(super) structural_fallbacks: Vec<StructuralFallbackEdit>,
    pub(super) structural_completion_tables: Vec<StructuralCompletionTableEdit>,
    pub(super) structural_recurrences: Vec<StructuralRecurrenceEdit>,
    pub(super) structural_lifecycles: Vec<StructuralLifecycleEdit>,
    pub(super) structural_continuations: Vec<StructuralContinuationEdit>,
    pub(super) structural_sticky_bindings: Vec<StructuralStickyBindingEdit>,
    pub(super) ownerships: Vec<OwnershipEdit>,
    pub(super) batch_formations: Vec<BatchFormationEdit>,
    pub(super) batch_completion_anchors: Vec<BatchCompletionAnchorEdit>,
    pub(super) batch_completion_issuances: Vec<BatchCompletionIssuanceEdit>,
    pub(super) batch_completion_dependencies: Vec<BatchCompletionDependencyEdit>,
    pub(super) resource_bindings: Vec<ResourceBindingEdit>,
    pub(super) instance_bindings: Vec<InstanceBindingEdit>,
    pub(super) qec_processes: Vec<QecProcessEdit>,
    pub(super) qec_buffer_tokens: Vec<QecBufferTokenEdit>,
    pub(super) diagnostics: Vec<BoundaryReason>,
    pub(super) accounting: Option<AccountingDelta>,
    pub(super) trace: Option<AccountingDelta>,
}

pub(super) fn reconstruct_snapshot(
    effects: &[EffectInstruction],
) -> Result<CanonicalEffectSnapshot, EngineV2Error> {
    let mut snapshot = CanonicalEffectSnapshot {
        canonical_lifecycle_spans: Vec::new(),
        scheduler_choice: None,
        time: None,
        instance_frontier: None,
        event_sequence: None,
        queue_sequence: None,
        topology_epoch: None,
        scheduled: Vec::new(),
        consumed: Vec::new(),
        compact_event_sequences: Vec::new(),
        resource_operations: Vec::new(),
        started: Vec::new(),
        completed: Vec::new(),
        instances: Vec::new(),
        ready: Vec::new(),
        running: Vec::new(),
        cursors: Vec::new(),
        structural_families: Vec::new(),
        structural_fallbacks: Vec::new(),
        structural_completion_tables: Vec::new(),
        structural_recurrences: Vec::new(),
        structural_lifecycles: Vec::new(),
        structural_continuations: Vec::new(),
        structural_sticky_bindings: Vec::new(),
        ownerships: Vec::new(),
        batch_formations: Vec::new(),
        batch_completion_anchors: Vec::new(),
        batch_completion_issuances: Vec::new(),
        batch_completion_dependencies: Vec::new(),
        resource_bindings: Vec::new(),
        instance_bindings: Vec::new(),
        qec_processes: Vec::new(),
        qec_buffer_tokens: Vec::new(),
        diagnostics: Vec::new(),
        accounting: None,
        trace: None,
    };
    let mut previous_rank = None;
    for effect in effects {
        let rank = canonical_rank(effect);
        if previous_rank.is_some_and(|previous| rank < previous) {
            return Err(validation_error(
                "typed instructions violate canonical effect-family order",
            ));
        }
        previous_rank = Some(rank);
        match effect {
            EffectInstruction::DeclareCanonicalLifecycleSpan {
                ordinal,
                span,
                direction,
            } => {
                require_apply(*direction, "canonical lifecycle span")?;
                if usize::try_from(*ordinal).ok() != Some(snapshot.canonical_lifecycle_spans.len())
                {
                    return Err(validation_error(
                        "canonical lifecycle span ordinals are not contiguous",
                    ));
                }
                snapshot
                    .canonical_lifecycle_spans
                    .push(span.as_ref().clone());
            }
            EffectInstruction::MoveSchedulerChoice { steps, direction } => replace_once(
                &mut snapshot.scheduler_choice,
                (*steps, *direction),
                "scheduler choice",
            )?,
            EffectInstruction::SetTime { change } => {
                replace_once(&mut snapshot.time, change.clone(), "time")?;
            }
            EffectInstruction::SetInstanceFrontier { change } => replace_once(
                &mut snapshot.instance_frontier,
                change.clone(),
                "instance frontier",
            )?,
            EffectInstruction::SetEventSequence { change } => replace_once(
                &mut snapshot.event_sequence,
                change.clone(),
                "event sequence",
            )?,
            EffectInstruction::SetQueueSequence { change } => replace_once(
                &mut snapshot.queue_sequence,
                change.clone(),
                "queue sequence",
            )?,
            EffectInstruction::SetTopologyEpoch { change } => replace_once(
                &mut snapshot.topology_epoch,
                change.clone(),
                "topology epoch",
            )?,
            EffectInstruction::ScheduleEvent { event, change } => {
                require_presence_change(change, false, true, "scheduled event")?;
                snapshot.scheduled.push(event.as_ref().clone());
            }
            EffectInstruction::ConsumeEvent { event, change } => {
                require_presence_change(change, true, false, "consumed event")?;
                snapshot.consumed.push(event.as_ref().clone());
            }
            EffectInstruction::JournalCompactEventSequence { range, direction } => {
                require_apply(*direction, "compact event sequence")?;
                snapshot.compact_event_sequences.push(*range);
            }
            EffectInstruction::ApplyResourceBundle {
                operation,
                direction,
            } => {
                if *direction != EffectDirection::Apply {
                    return Err(validation_error(
                        "forward typed program contains a reverted resource operation",
                    ));
                }
                snapshot.resource_operations.push(operation.clone());
            }
            EffectInstruction::RecordStartedAllocation { report, direction } => {
                require_emit(*direction, "started allocation report")?;
                snapshot.started.push(report.clone());
            }
            EffectInstruction::RecordCompletedAllocation { report, direction } => {
                require_emit(*direction, "completed allocation report")?;
                snapshot.completed.push(report.clone());
            }
            EffectInstruction::EditInstance(edit) => snapshot.instances.push(edit.clone()),
            EffectInstruction::EditReady(edit) => snapshot.ready.push(edit.clone()),
            EffectInstruction::EditRunning(edit) => snapshot.running.push(edit.as_ref().clone()),
            EffectInstruction::EditCursor(edit) => snapshot.cursors.push(edit.clone()),
            EffectInstruction::EditStructuralFamily { edit, direction } => {
                require_apply(*direction, "structural family")?;
                snapshot.structural_families.push(edit.as_ref().clone());
            }
            EffectInstruction::EditStructuralFallback { edit, direction } => {
                require_apply(*direction, "structural fallback")?;
                snapshot.structural_fallbacks.push(edit.as_ref().clone());
            }
            EffectInstruction::EditStructuralCompletionTable { edit, direction } => {
                require_apply(*direction, "structural completion table")?;
                snapshot
                    .structural_completion_tables
                    .push(edit.as_ref().clone());
            }
            EffectInstruction::EditStructuralRecurrence { edit, direction } => {
                require_apply(*direction, "structural recurrence")?;
                snapshot.structural_recurrences.push(edit.as_ref().clone());
            }
            EffectInstruction::EditStructuralLifecycle { edit, direction } => {
                require_apply(*direction, "structural lifecycle")?;
                snapshot.structural_lifecycles.push(edit.as_ref().clone());
            }
            EffectInstruction::EditStructuralContinuation { edit, direction } => {
                require_apply(*direction, "structural continuation")?;
                snapshot
                    .structural_continuations
                    .push(edit.as_ref().clone());
            }
            EffectInstruction::EditStructuralStickyBinding { edit, direction } => {
                require_apply(*direction, "structural sticky binding")?;
                snapshot
                    .structural_sticky_bindings
                    .push(edit.as_ref().clone());
            }
            EffectInstruction::EditOwnership(edit) => snapshot.ownerships.push(edit.clone()),
            EffectInstruction::EditBatchFormation(edit) => {
                snapshot.batch_formations.push(edit.as_ref().clone());
            }
            EffectInstruction::EditBatchCompletionAnchor(edit) => {
                snapshot
                    .batch_completion_anchors
                    .push(edit.as_ref().clone());
            }
            EffectInstruction::EditBatchCompletionIssuance(edit) => {
                snapshot
                    .batch_completion_issuances
                    .push(edit.as_ref().clone());
            }
            EffectInstruction::EditBatchCompletionDependency(edit) => {
                snapshot
                    .batch_completion_dependencies
                    .push(edit.as_ref().clone());
            }
            EffectInstruction::EditResourceBinding(edit) => {
                snapshot.resource_bindings.push(edit.clone());
            }
            EffectInstruction::EditInstanceBinding(edit) => {
                snapshot.instance_bindings.push(edit.clone());
            }
            EffectInstruction::EditQecProcess(edit) => {
                snapshot.qec_processes.push(edit.as_ref().clone());
            }
            EffectInstruction::EditQecBufferToken { edit, direction } => {
                if *direction != EffectDirection::Apply {
                    return Err(validation_error(
                        "forward typed program reverses a QEC buffer-token edit",
                    ));
                }
                snapshot.qec_buffer_tokens.push(edit.as_ref().clone());
            }
            EffectInstruction::RecordDiagnosticBoundary { reason, direction } => {
                require_emit(*direction, "diagnostic boundary")?;
                snapshot.diagnostics.push(reason.clone());
            }
            EffectInstruction::ApplyAccounting { delta, direction } => {
                require_apply(*direction, "accounting")?;
                replace_once(
                    &mut snapshot.accounting,
                    delta.as_ref().clone(),
                    "accounting",
                )?;
            }
            EffectInstruction::ApplyTrace { delta, direction } => {
                require_apply(*direction, "trace")?;
                replace_once(&mut snapshot.trace, delta.as_ref().clone(), "trace")?;
            }
        }
    }
    Ok(snapshot)
}

fn canonical_rank(effect: &EffectInstruction) -> u8 {
    match effect {
        EffectInstruction::DeclareCanonicalLifecycleSpan { .. } => 0,
        EffectInstruction::MoveSchedulerChoice { .. } => 1,
        EffectInstruction::SetTime { .. } => 2,
        EffectInstruction::SetInstanceFrontier { .. } => 3,
        EffectInstruction::SetEventSequence { .. } => 4,
        EffectInstruction::SetQueueSequence { .. } => 5,
        EffectInstruction::SetTopologyEpoch { .. } => 6,
        EffectInstruction::ScheduleEvent { .. } => 7,
        EffectInstruction::ConsumeEvent { .. } => 8,
        EffectInstruction::JournalCompactEventSequence { .. } => 9,
        EffectInstruction::ApplyResourceBundle { .. } => 10,
        EffectInstruction::RecordStartedAllocation { .. } => 11,
        EffectInstruction::RecordCompletedAllocation { .. } => 12,
        EffectInstruction::EditInstance(_) => 13,
        EffectInstruction::EditReady(_) => 14,
        EffectInstruction::EditRunning(_) => 15,
        EffectInstruction::EditCursor(_) => 16,
        EffectInstruction::EditStructuralFamily { .. } => 17,
        EffectInstruction::EditStructuralFallback { .. } => 18,
        EffectInstruction::EditStructuralCompletionTable { .. } => 19,
        EffectInstruction::EditStructuralRecurrence { .. } => 20,
        EffectInstruction::EditStructuralLifecycle { .. } => 21,
        EffectInstruction::EditStructuralContinuation { .. } => 22,
        EffectInstruction::EditStructuralStickyBinding { .. } => 23,
        EffectInstruction::EditOwnership(_) => 24,
        EffectInstruction::EditBatchFormation(_) => 25,
        EffectInstruction::EditBatchCompletionAnchor(_) => 26,
        EffectInstruction::EditBatchCompletionIssuance(_) => 27,
        EffectInstruction::EditBatchCompletionDependency(_) => 28,
        EffectInstruction::EditResourceBinding(_) => 29,
        EffectInstruction::EditInstanceBinding(_) => 30,
        EffectInstruction::EditQecProcess(_) => 31,
        EffectInstruction::EditQecBufferToken { .. } => 32,
        EffectInstruction::RecordDiagnosticBoundary { .. } => 33,
        EffectInstruction::ApplyAccounting { .. } => 34,
        EffectInstruction::ApplyTrace { .. } => 35,
    }
}

fn require_apply(direction: EffectDirection, name: &str) -> Result<(), EngineV2Error> {
    if direction == EffectDirection::Apply {
        Ok(())
    } else {
        Err(validation_error(format!(
            "forward typed program reverses {name}"
        )))
    }
}

fn require_emit(direction: LifecycleReceiptDirection, name: &str) -> Result<(), EngineV2Error> {
    if direction == LifecycleReceiptDirection::Emit {
        Ok(())
    } else {
        Err(validation_error(format!(
            "forward typed program retracts {name}"
        )))
    }
}

fn require_presence_change(
    change: &ValueChange<bool>,
    before: bool,
    after: bool,
    name: &str,
) -> Result<(), EngineV2Error> {
    if change == &ValueChange::new(before, after) {
        Ok(())
    } else {
        Err(validation_error(format!(
            "forward typed program has an invalid {name} presence change"
        )))
    }
}

fn replace_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), EngineV2Error> {
    if slot.replace(value).is_some() {
        Err(validation_error(format!("duplicate {name} effect")))
    } else {
        Ok(())
    }
}

pub(super) fn assert_complete_transition_surface(delta: &TransitionDelta) {
    let TransitionDelta {
        boundary: _,
        diagnostic_boundaries: _,
        canonical_lifecycle_spans: _,
        scheduler_choice_authority: _,
        time: _,
        instance_frontier: _,
        sequence: _,
        queue_sequence: _,
        topology_epoch: _,
        scheduled: _,
        consumed: _,
        compact_event_sequences: _,
        resource_operations: _,
        started: _,
        completed: _,
        instances: _,
        ready: _,
        running: _,
        cursors: _,
        structural_families: _,
        structural_fallbacks: _,
        structural_completion_tables: _,
        structural_recurrences: _,
        structural_lifecycles: _,
        structural_continuations: _,
        structural_sticky_bindings: _,
        ownerships: _,
        batch_formations: _,
        batch_completion_anchors: _,
        batch_completion_issuances: _,
        batch_completion_dependencies: _,
        resource_bindings: _,
        instance_bindings: _,
        qec_processes: _,
        qec_buffer_tokens: _,
        accounting: _,
    } = delta;
}
