use std::collections::{BTreeMap, BTreeSet};

use super::super::{
    AccountingDelta, BatchCompletionAnchor, BatchCompletionAnchorEdit, BatchCompletionDependency,
    BatchCompletionDependencyEdit, BatchCompletionDependencyKey, BatchCompletionIssuance,
    BatchCompletionIssuanceEdit, BatchFormationEdit, BatchFormationKey, BatchFormationProvenance,
    BoundaryReason, CompletedAllocation, CursorEdit, CursorId, CursorState, EngineV2Error,
    InstanceBindingEdit, InstanceEdit, InstanceId, JobId, OwnershipEdit, OwnershipKey,
    OwnershipRecord, QecBufferToken, QecBufferTokenEdit, QecProcessEdit, QecProcessState,
    ReadyEdit, ReadyEntry, ResourceBindingEdit, ResourceBindingKey, ResourceId, RunningEdit,
    RunningEntry, RuntimeInstance, ScheduledEvent, SchedulerState, SequenceId, StartedAllocation,
    Tick, TransitionDelta, ValueChange,
};
use super::interner::with_shadow_effect_interner;
use super::{
    AccountingEffect, DenseDeltaPlan, DenseSchedulerColumns, DenseSchedulerIndexes,
    EffectDirection, EffectInstruction, EffectInverse, EffectOperand, EffectPartition,
    EffectProgram, EffectSurface, LifecycleReceiptDirection, SchedulerChoiceDirection,
    StructuralInterner, StructuralShape, TraceEffect,
};
use crate::engine_v2::qec::QecBufferTokenKey;

mod batch;
mod dense;
mod lifecycle;
mod preflight;
mod snapshot;
mod tape;

use batch::validate_batch_identities;
use dense::{validate_dense_bindings, validate_dense_tape_bindings};
use lifecycle::validate_resource_lifecycle;
use preflight::preflight_effects;
use snapshot::{assert_complete_transition_surface, reconstruct_snapshot, CanonicalEffectSnapshot};
pub(in crate::engine_v2::scheduler) use tape::validate_shadow_tape;
#[cfg(test)]
pub(in crate::engine_v2::scheduler) use tape::{
    validate_shadow_tape_with_injected_failure, TapeValidationFailurePhase,
};

pub(crate) fn validate_shadow_effects(
    state: &SchedulerState,
    delta: &TransitionDelta,
    program: &EffectProgram,
) -> Result<(), EngineV2Error> {
    with_shadow_effect_interner(|interner| {
        validate_shadow_effects_with_interner(state, delta, program, interner)
    })
}

pub(in crate::engine_v2::scheduler) fn validate_shadow_tape_with_dense(
    state: &SchedulerState,
    delta: &TransitionDelta,
    tape: &super::tape::TransactionTape,
    indexes: &mut DenseSchedulerIndexes,
    columns: &DenseSchedulerColumns,
    dense_plan: &DenseDeltaPlan,
    applying: bool,
) -> Result<(), EngineV2Error> {
    validate_shadow_tape(delta, tape)?;
    validate_dense_tape_bindings(state, delta, indexes, columns, dense_plan, applying)?;
    #[cfg(test)]
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.tapes_validated = telemetry
            .tapes_validated
            .checked_add(1)
            .expect("transaction-tape validation telemetry overflowed");
    });
    Ok(())
}

pub(crate) fn validate_shadow_effects_with_interner(
    state: &SchedulerState,
    delta: &TransitionDelta,
    program: &EffectProgram,
    interner: &StructuralInterner,
) -> Result<(), EngineV2Error> {
    validate_shadow_effects_with_context(state, delta, program, interner, None)
}

pub(in crate::engine_v2::scheduler) fn validate_shadow_effects_with_dense(
    state: &SchedulerState,
    delta: &TransitionDelta,
    program: &EffectProgram,
    indexes: &mut DenseSchedulerIndexes,
    columns: &DenseSchedulerColumns,
    dense_plan: &DenseDeltaPlan,
) -> Result<(), EngineV2Error> {
    with_shadow_effect_interner(|interner| {
        validate_shadow_effects_with_context(
            state,
            delta,
            program,
            interner,
            Some((indexes, columns, dense_plan)),
        )
    })
}

fn validate_shadow_effects_with_context(
    state: &SchedulerState,
    delta: &TransitionDelta,
    program: &EffectProgram,
    interner: &StructuralInterner,
    dense: Option<(
        &mut DenseSchedulerIndexes,
        &DenseSchedulerColumns,
        &DenseDeltaPlan,
    )>,
) -> Result<(), EngineV2Error> {
    if program.boundary != delta.boundary
        || program.diagnostic_boundaries != delta.diagnostic_boundaries
    {
        return Err(validation_error("transition envelope mismatch"));
    }

    let expected_opaque = independent_opaque_surfaces(delta);
    if program.opaque_surfaces != expected_opaque {
        return Err(validation_error("opaque effect declaration mismatch"));
    }
    if !expected_opaque.is_empty() {
        return Err(validation_error(format!(
            "opaque typed-effect surface: {expected_opaque:?}"
        )));
    }

    let expected_surfaces = independent_declared_surfaces(delta);
    if program.declared_surfaces != expected_surfaces {
        return Err(validation_error("declared effect surface mismatch"));
    }
    if program.effects.len() != program.declarations.len() {
        return Err(validation_error("instruction/declaration count mismatch"));
    }
    match dense {
        Some((indexes, columns, dense_plan)) => {
            validate_dense_bindings(state, delta, program, indexes, columns, dense_plan)?;
        }
        None if program.dense_bindings_complete || !program.dense_bindings.is_empty() => {
            return Err(validation_error(
                "dense bindings supplied without dense validation authority",
            ));
        }
        None => {}
    }

    let actual = reconstruct_snapshot(&program.effects)?;
    preflight_effects(state, &actual)?;

    let mut guard_projection = GuardProjection::new(state);
    for (index, (effect, declaration_handle)) in program
        .effects
        .iter()
        .zip(&program.declarations)
        .enumerate()
    {
        let expected_shape = independent_declaration_shape(index, effect);
        let Some(StructuralShape::EffectDeclaration(declaration)) =
            interner.resolve(*declaration_handle)
        else {
            return Err(validation_error(format!(
                "stale interned effect shape at instruction {index}"
            )));
        };
        if declaration != &expected_shape {
            return Err(validation_error(format!(
                "effect declaration mismatch at instruction {index}"
            )));
        }
        guard_projection.validate_and_advance(effect)?;
    }

    let expected = CanonicalEffectSnapshot {
        canonical_lifecycle_spans: delta.canonical_lifecycle_spans.clone(),
        scheduler_choice: Some((
            delta.scheduler_choice_authority_steps()?,
            SchedulerChoiceDirection::Advance,
        )),
        time: delta.time.clone(),
        instance_frontier: delta.instance_frontier.clone(),
        event_sequence: delta.sequence.clone(),
        queue_sequence: delta.queue_sequence.clone(),
        topology_epoch: delta.topology_epoch.clone(),
        scheduled: delta.scheduled.clone(),
        consumed: delta.consumed.clone(),
        compact_event_sequences: delta.compact_event_sequences.clone(),
        resource_operations: delta.resource_operations.clone(),
        started: delta.started.clone(),
        completed: delta.completed.clone(),
        instances: delta.instances.clone(),
        ready: delta.ready.clone(),
        running: delta.running.clone(),
        cursors: delta.cursors.clone(),
        structural_families: delta.structural_families.clone(),
        structural_fallbacks: delta.structural_fallbacks.clone(),
        structural_completion_tables: delta.structural_completion_tables.clone(),
        structural_recurrences: delta.structural_recurrences.clone(),
        structural_lifecycles: delta.structural_lifecycles.clone(),
        structural_continuations: delta.structural_continuations.clone(),
        structural_sticky_bindings: delta.structural_sticky_bindings.clone(),
        ownerships: delta.ownerships.clone(),
        batch_formations: delta.batch_formations.clone(),
        batch_completion_anchors: delta.batch_completion_anchors.clone(),
        batch_completion_issuances: delta.batch_completion_issuances.clone(),
        batch_completion_dependencies: delta.batch_completion_dependencies.clone(),
        resource_bindings: delta.resource_bindings.clone(),
        instance_bindings: delta.instance_bindings.clone(),
        qec_processes: delta.qec_processes.clone(),
        qec_buffer_tokens: delta.qec_buffer_tokens.clone(),
        diagnostics: { delta.diagnostic_reasons().cloned().collect() },
        accounting: (delta.accounting != AccountingDelta::default())
            .then(|| delta.accounting.clone()),
        trace: (delta.accounting != AccountingDelta::default()).then(|| delta.accounting.clone()),
    };
    if actual != expected {
        return Err(validation_error("canonical effect snapshot mismatch"));
    }
    validate_batch_identities(&actual)?;
    validate_resource_lifecycle(&actual)?;
    #[cfg(test)]
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.typed_programs_validated = telemetry
            .typed_programs_validated
            .checked_add(1)
            .expect("typed validation telemetry overflowed");
    });
    Ok(())
}

fn independent_declaration_shape(
    index: usize,
    effect: &EffectInstruction,
) -> super::EffectDeclarationShape {
    let (surface, partition, inverse) = match effect {
        EffectInstruction::DeclareCanonicalLifecycleSpan { .. } => (
            EffectSurface::CanonicalLifecycleSpans,
            EffectPartition::Authority,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::MoveSchedulerChoice { .. } => (
            EffectSurface::SchedulerChoiceAuthority,
            EffectPartition::Authority,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::SetTime { .. } => (
            EffectSurface::Time,
            EffectPartition::Materialization,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::SetInstanceFrontier { .. } => (
            EffectSurface::InstanceFrontier,
            EffectPartition::Materialization,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::SetEventSequence { .. } => (
            EffectSurface::EventSequence,
            EffectPartition::Authority,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::SetQueueSequence { .. } => (
            EffectSurface::QueueSequence,
            EffectPartition::Policy,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::SetTopologyEpoch { .. } => (
            EffectSurface::TopologyEpoch,
            EffectPartition::Event,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::ScheduleEvent { .. } => (
            EffectSurface::ScheduledEvents,
            EffectPartition::Event,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::ConsumeEvent { .. } => (
            EffectSurface::ConsumedEvents,
            EffectPartition::Event,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::JournalCompactEventSequence { .. } => (
            EffectSurface::CompactEventSequences,
            EffectPartition::Event,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::ApplyResourceBundle { .. } => (
            EffectSurface::ResourceOperations,
            EffectPartition::Resource,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::RecordStartedAllocation { .. } => (
            EffectSurface::StartedAllocations,
            EffectPartition::Resource,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::RecordCompletedAllocation { .. } => (
            EffectSurface::CompletedAllocations,
            EffectPartition::Resource,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditInstance(_) => (
            EffectSurface::Instances,
            EffectPartition::Materialization,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditReady(_) => (
            EffectSurface::Ready,
            EffectPartition::Policy,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditRunning(_) => (
            EffectSurface::Running,
            EffectPartition::Resource,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditCursor(_) => (
            EffectSurface::Cursors,
            EffectPartition::CursorProgress,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditStructuralFamily { .. } => (
            EffectSurface::StructuralFamilies,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditStructuralFallback { .. } => (
            EffectSurface::StructuralFallbacks,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditStructuralCompletionTable { .. } => (
            EffectSurface::StructuralCompletionTables,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditStructuralRecurrence { .. } => (
            EffectSurface::StructuralRecurrences,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditStructuralLifecycle { .. } => (
            EffectSurface::StructuralLifecycles,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditStructuralContinuation { .. } => (
            EffectSurface::StructuralContinuations,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditStructuralStickyBinding { .. } => (
            EffectSurface::StructuralStickyBindings,
            EffectPartition::Structural,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::EditOwnership(_) => (
            EffectSurface::Ownerships,
            EffectPartition::Resource,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditBatchFormation(_) => (
            EffectSurface::BatchFormations,
            EffectPartition::Batch,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditBatchCompletionAnchor(_) => (
            EffectSurface::BatchCompletionAnchors,
            EffectPartition::Batch,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditBatchCompletionIssuance(_) => (
            EffectSurface::BatchCompletionIssuances,
            EffectPartition::Batch,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditBatchCompletionDependency(_) => (
            EffectSurface::BatchCompletionDependencies,
            EffectPartition::Batch,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditResourceBinding(_) => (
            EffectSurface::ResourceBindings,
            EffectPartition::Resource,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditInstanceBinding(_) => (
            EffectSurface::InstanceBindings,
            EffectPartition::Resource,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditQecProcess(_) => (
            EffectSurface::QecProcesses,
            EffectPartition::Qec,
            EffectInverse::EndpointSwap,
        ),
        EffectInstruction::EditQecBufferToken { .. } => (
            EffectSurface::QecBufferTokens,
            EffectPartition::Qec,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::RecordDiagnosticBoundary { .. } => (
            EffectSurface::Diagnostics,
            EffectPartition::Observability,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::ApplyAccounting { .. } => (
            EffectSurface::Accounting,
            EffectPartition::Observability,
            EffectInverse::DirectionSwap,
        ),
        EffectInstruction::ApplyTrace { .. } => (
            EffectSurface::Trace,
            EffectPartition::Observability,
            EffectInverse::DirectionSwap,
        ),
    };
    let (accounting, trace) = match effect {
        EffectInstruction::ApplyAccounting { .. } => {
            (AccountingEffect::Update, TraceEffect::Preserve)
        }
        EffectInstruction::ApplyTrace { .. } => (AccountingEffect::Preserve, TraceEffect::Update),
        _ => (AccountingEffect::Preserve, TraceEffect::Preserve),
    };
    super::EffectDeclarationShape {
        surface,
        partition,
        operand_coverage: super::EffectOperandCoverage::All,
        reads: true,
        writes: true,
        before_value_guard: true,
        ordered_after_previous: index != 0,
        inverse: Some(inverse),
        accounting: Some(accounting),
        trace: Some(trace),
        failure_points: super::EffectFailureSet::ALL,
    }
}

struct GuardProjection<'a> {
    state: &'a SchedulerState,
    scheduler_choice: u128,
    time: Tick,
    instance_frontier: InstanceId,
    event_sequence: SequenceId,
    queue_sequence: SequenceId,
    topology_epoch: u64,
    events: BTreeMap<ScheduledEvent, bool>,
    instances: BTreeMap<InstanceId, Option<RuntimeInstance>>,
    ready: BTreeMap<InstanceId, Option<ReadyEntry>>,
    running: BTreeMap<InstanceId, Option<RunningEntry>>,
    cursors: BTreeMap<CursorId, Option<CursorState>>,
    ownerships: BTreeMap<OwnershipKey, Option<OwnershipRecord>>,
    batch_formations: BTreeMap<BatchFormationKey, Option<BatchFormationProvenance>>,
    batch_completion_anchors: BTreeMap<BatchFormationKey, Option<BatchCompletionAnchor>>,
    batch_completion_issuances: BTreeMap<BatchFormationKey, Option<BatchCompletionIssuance>>,
    batch_completion_dependencies:
        BTreeMap<BatchCompletionDependencyKey, Option<BatchCompletionDependency>>,
    resource_bindings: BTreeMap<ResourceBindingKey, Option<ResourceId>>,
    instance_bindings: BTreeMap<InstanceId, Option<ResourceId>>,
    qec_processes: BTreeMap<JobId, Option<QecProcessState>>,
    qec_buffer_tokens: BTreeMap<QecBufferTokenKey, Option<QecBufferToken>>,
    diagnostics: BTreeMap<BoundaryReason, u64>,
}

impl<'a> GuardProjection<'a> {
    fn new(state: &'a SchedulerState) -> Self {
        Self {
            state,
            scheduler_choice: state.scheduler_choice_frontier_generation(),
            time: state.now,
            instance_frontier: state.next_instance,
            event_sequence: state.next_sequence,
            queue_sequence: state.next_queue_sequence,
            topology_epoch: state.topology_epoch,
            events: BTreeMap::new(),
            instances: BTreeMap::new(),
            ready: BTreeMap::new(),
            running: BTreeMap::new(),
            cursors: BTreeMap::new(),
            ownerships: BTreeMap::new(),
            batch_formations: BTreeMap::new(),
            batch_completion_anchors: BTreeMap::new(),
            batch_completion_issuances: BTreeMap::new(),
            batch_completion_dependencies: BTreeMap::new(),
            resource_bindings: BTreeMap::new(),
            instance_bindings: BTreeMap::new(),
            qec_processes: BTreeMap::new(),
            qec_buffer_tokens: BTreeMap::new(),
            diagnostics: BTreeMap::new(),
        }
    }

    fn validate_and_advance(&mut self, effect: &EffectInstruction) -> Result<(), EngineV2Error> {
        let matches = match effect {
            EffectInstruction::DeclareCanonicalLifecycleSpan { direction, .. } => {
                *direction == EffectDirection::Apply
            }
            EffectInstruction::MoveSchedulerChoice { steps, direction } => {
                let Some(after) = (match direction {
                    SchedulerChoiceDirection::Advance => self.scheduler_choice.checked_add(*steps),
                    SchedulerChoiceDirection::Retreat => self.scheduler_choice.checked_sub(*steps),
                }) else {
                    return Err(validation_error(
                        "before-value guard overflow for SchedulerChoiceAuthority",
                    ));
                };
                self.scheduler_choice = after;
                true
            }
            EffectInstruction::SetTime { change } => {
                let matches = self.time == change.before;
                if matches {
                    self.time = change.after;
                }
                matches
            }
            EffectInstruction::SetInstanceFrontier { change } => {
                let matches = self.instance_frontier == change.before;
                if matches {
                    self.instance_frontier = change.after;
                }
                matches
            }
            EffectInstruction::SetEventSequence { change } => {
                let matches = self.event_sequence == change.before;
                if matches {
                    self.event_sequence = change.after;
                }
                matches
            }
            EffectInstruction::SetQueueSequence { change } => {
                let matches = self.queue_sequence == change.before;
                if matches {
                    self.queue_sequence = change.after;
                }
                matches
            }
            EffectInstruction::SetTopologyEpoch { change } => {
                let matches = self.topology_epoch == change.before;
                if matches {
                    self.topology_epoch = change.after;
                }
                matches
            }
            EffectInstruction::ScheduleEvent { event, change }
            | EffectInstruction::ConsumeEvent { event, change } => {
                let endpoint = self
                    .events
                    .entry(event.as_ref().clone())
                    .or_insert_with(|| self.state.events.contains(event.as_ref()));
                let matches = *endpoint == change.before;
                if matches {
                    *endpoint = change.after;
                }
                matches
            }
            EffectInstruction::JournalCompactEventSequence { direction, .. } => {
                *direction == EffectDirection::Apply
            }
            EffectInstruction::ApplyResourceBundle { direction, .. } => {
                *direction == EffectDirection::Apply
            }
            EffectInstruction::RecordStartedAllocation { direction, .. } => {
                *direction == LifecycleReceiptDirection::Emit
            }
            EffectInstruction::RecordCompletedAllocation { direction, .. } => {
                *direction == LifecycleReceiptDirection::Emit
            }
            EffectInstruction::EditInstance(edit) => {
                let endpoint = self
                    .instances
                    .entry(edit.instance)
                    .or_insert_with(|| self.state.instances.0.get(&edit.instance).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditReady(edit) => {
                let endpoint = self
                    .ready
                    .entry(edit.instance)
                    .or_insert_with(|| self.state.ready.0.get(&edit.instance).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditRunning(edit) => {
                let endpoint = self
                    .running
                    .entry(edit.instance)
                    .or_insert_with(|| self.state.running.0.get(&edit.instance).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditCursor(edit) => {
                let endpoint = self
                    .cursors
                    .entry(edit.cursor)
                    .or_insert_with(|| self.state.cursors.0.get(&edit.cursor).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditStructuralFamily { direction, .. }
            | EffectInstruction::EditStructuralFallback { direction, .. }
            | EffectInstruction::EditStructuralCompletionTable { direction, .. }
            | EffectInstruction::EditStructuralRecurrence { direction, .. }
            | EffectInstruction::EditStructuralLifecycle { direction, .. }
            | EffectInstruction::EditStructuralContinuation { direction, .. }
            | EffectInstruction::EditStructuralStickyBinding { direction, .. } => {
                *direction == EffectDirection::Apply
            }
            EffectInstruction::EditOwnership(edit) => {
                let endpoint = self
                    .ownerships
                    .entry(edit.key.clone())
                    .or_insert_with(|| self.state.ownerships.0.get(&edit.key).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditBatchFormation(edit) => {
                let endpoint = self
                    .batch_formations
                    .entry(edit.key)
                    .or_insert_with(|| self.state.batch_formations.0.get(&edit.key).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditBatchCompletionAnchor(edit) => {
                let endpoint = self
                    .batch_completion_anchors
                    .entry(edit.key)
                    .or_insert_with(|| {
                        self.state
                            .batch_completion_anchors
                            .0
                            .get(&edit.key)
                            .cloned()
                    });
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditBatchCompletionIssuance(edit) => {
                let endpoint = self
                    .batch_completion_issuances
                    .entry(edit.key)
                    .or_insert_with(|| {
                        self.state
                            .batch_completion_issuances
                            .0
                            .get(&edit.key)
                            .cloned()
                    });
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditBatchCompletionDependency(edit) => {
                let endpoint = self
                    .batch_completion_dependencies
                    .entry(edit.key)
                    .or_insert_with(|| {
                        self.state
                            .batch_completion_dependencies
                            .0
                            .get(&edit.key)
                            .cloned()
                    });
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditResourceBinding(edit) => {
                let endpoint = self
                    .resource_bindings
                    .entry(edit.key.clone())
                    .or_insert_with(|| self.state.resource_bindings.get(&edit.key).copied());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after;
                }
                matches
            }
            EffectInstruction::EditInstanceBinding(edit) => {
                let endpoint = self
                    .instance_bindings
                    .entry(edit.instance)
                    .or_insert_with(|| self.state.instance_bindings.get(&edit.instance).copied());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after;
                }
                matches
            }
            EffectInstruction::EditQecProcess(edit) => {
                let endpoint = self
                    .qec_processes
                    .entry(edit.job)
                    .or_insert_with(|| self.state.qec.state(edit.job).cloned());
                let matches = endpoint == &edit.before;
                if matches {
                    *endpoint = edit.after.clone();
                }
                matches
            }
            EffectInstruction::EditQecBufferToken { edit, direction } => {
                let (forward_before, forward_after) = edit.endpoints();
                let (before, after) = match direction {
                    EffectDirection::Apply => (forward_before, forward_after),
                    EffectDirection::Revert => (forward_after, forward_before),
                };
                let endpoint = self
                    .qec_buffer_tokens
                    .entry(*edit.key())
                    .or_insert_with(|| self.state.qec.buffer_token(edit.key()).cloned());
                let matches = endpoint == before;
                if matches {
                    endpoint.clone_from(after);
                }
                matches
            }
            EffectInstruction::RecordDiagnosticBoundary { reason, direction } => {
                if *direction != LifecycleReceiptDirection::Emit {
                    false
                } else {
                    let count = self.diagnostics.entry(reason.clone()).or_insert_with(|| {
                        self.state
                            .diagnostics
                            .boundary_reasons
                            .get(reason)
                            .copied()
                            .unwrap_or_default()
                    });
                    let Some(after) = count.checked_add(1) else {
                        return Err(validation_error(
                            "before-value guard overflow for diagnostic boundary",
                        ));
                    };
                    *count = after;
                    true
                }
            }
            EffectInstruction::ApplyAccounting { direction, .. }
            | EffectInstruction::ApplyTrace { direction, .. } => {
                *direction == EffectDirection::Apply
            }
        };
        if matches {
            Ok(())
        } else {
            Err(validation_error(format!(
                "before-value guard mismatch for {:?}",
                independent_operand(effect)
            )))
        }
    }
}

fn independent_operand(effect: &EffectInstruction) -> EffectOperand {
    match effect {
        EffectInstruction::DeclareCanonicalLifecycleSpan { ordinal, .. } => {
            EffectOperand::CanonicalLifecycleSpan(*ordinal)
        }
        EffectInstruction::MoveSchedulerChoice { .. } => EffectOperand::SchedulerChoiceAuthority,
        EffectInstruction::SetTime { .. } => EffectOperand::Clock,
        EffectInstruction::SetInstanceFrontier { .. } => EffectOperand::InstanceFrontier,
        EffectInstruction::SetEventSequence { .. } => EffectOperand::EventSequenceFrontier,
        EffectInstruction::SetQueueSequence { .. } => EffectOperand::QueueSequenceFrontier,
        EffectInstruction::SetTopologyEpoch { .. } => EffectOperand::TopologyEpoch,
        EffectInstruction::ScheduleEvent { event, .. }
        | EffectInstruction::ConsumeEvent { event, .. } => EffectOperand::Event(event.clone()),
        EffectInstruction::JournalCompactEventSequence { range, .. } => {
            EffectOperand::CompactEventSequence(*range)
        }
        EffectInstruction::ApplyResourceBundle { .. } => EffectOperand::ResourceAdvanceFrontier,
        EffectInstruction::RecordStartedAllocation { report, .. } => {
            EffectOperand::StartedAllocation(report.instance, report.operation_index)
        }
        EffectInstruction::RecordCompletedAllocation { report, .. } => {
            EffectOperand::CompletedAllocation(report.instance, report.operation_index)
        }
        EffectInstruction::EditInstance(edit) => EffectOperand::Instance(edit.instance),
        EffectInstruction::EditReady(edit) => EffectOperand::Ready(edit.instance),
        EffectInstruction::EditRunning(edit) => EffectOperand::Running(edit.instance),
        EffectInstruction::EditCursor(edit) => EffectOperand::Cursor(edit.cursor),
        EffectInstruction::EditStructuralFamily { edit, .. } => {
            EffectOperand::StructuralFamily(*edit.key())
        }
        EffectInstruction::EditStructuralFallback { edit, .. } => {
            EffectOperand::StructuralFallback(*edit.key())
        }
        EffectInstruction::EditStructuralCompletionTable { edit, .. } => {
            EffectOperand::StructuralCompletionTable(*edit.key())
        }
        EffectInstruction::EditStructuralRecurrence { edit, .. } => {
            EffectOperand::StructuralRecurrence(edit.key().clone())
        }
        EffectInstruction::EditStructuralLifecycle { edit, .. } => {
            EffectOperand::StructuralLifecycle(edit.instance())
        }
        EffectInstruction::EditStructuralContinuation { edit, .. } => {
            EffectOperand::StructuralContinuation(edit.instance())
        }
        EffectInstruction::EditStructuralStickyBinding { edit, .. } => {
            EffectOperand::StructuralStickyBinding(edit.key().clone())
        }
        EffectInstruction::EditOwnership(edit) => EffectOperand::Ownership(edit.key.clone()),
        EffectInstruction::EditBatchFormation(edit) => EffectOperand::BatchFormation(edit.key),
        EffectInstruction::EditBatchCompletionAnchor(edit) => {
            EffectOperand::BatchCompletionAnchor(edit.key)
        }
        EffectInstruction::EditBatchCompletionIssuance(edit) => {
            EffectOperand::BatchCompletionIssuance(edit.key)
        }
        EffectInstruction::EditBatchCompletionDependency(edit) => {
            EffectOperand::BatchCompletionDependency(edit.key)
        }
        EffectInstruction::EditResourceBinding(edit) => {
            EffectOperand::ResourceBinding(edit.key.clone())
        }
        EffectInstruction::EditInstanceBinding(edit) => {
            EffectOperand::InstanceBinding(edit.instance)
        }
        EffectInstruction::EditQecProcess(edit) => EffectOperand::QecProcess(edit.job),
        EffectInstruction::EditQecBufferToken { edit, .. } => {
            EffectOperand::QecBufferToken(*edit.key())
        }
        EffectInstruction::RecordDiagnosticBoundary { reason, .. } => {
            EffectOperand::DiagnosticBoundary(reason.clone())
        }
        EffectInstruction::ApplyAccounting { .. } => EffectOperand::AccountingLedger,
        EffectInstruction::ApplyTrace { .. } => EffectOperand::TraceSink,
    }
}

fn independent_declared_surfaces(delta: &TransitionDelta) -> BTreeSet<EffectSurface> {
    let mut surfaces = BTreeSet::from([EffectSurface::TransitionEnvelope]);
    surfaces.insert(EffectSurface::SchedulerChoiceAuthority);
    surfaces.insert(EffectSurface::Diagnostics);
    if !delta.canonical_lifecycle_spans.is_empty() {
        surfaces.insert(EffectSurface::CanonicalLifecycleSpans);
    }
    if delta.time.is_some() {
        surfaces.insert(EffectSurface::Time);
    }
    if delta.instance_frontier.is_some() {
        surfaces.insert(EffectSurface::InstanceFrontier);
    }
    if delta.sequence.is_some() {
        surfaces.insert(EffectSurface::EventSequence);
    }
    if delta.queue_sequence.is_some() {
        surfaces.insert(EffectSurface::QueueSequence);
    }
    if delta.topology_epoch.is_some() {
        surfaces.insert(EffectSurface::TopologyEpoch);
    }
    if !delta.scheduled.is_empty() {
        surfaces.insert(EffectSurface::ScheduledEvents);
    }
    if !delta.consumed.is_empty() {
        surfaces.insert(EffectSurface::ConsumedEvents);
    }
    if !delta.compact_event_sequences.is_empty() {
        surfaces.insert(EffectSurface::CompactEventSequences);
    }
    if !delta.resource_operations.is_empty() {
        surfaces.insert(EffectSurface::ResourceOperations);
    }
    if !delta.started.is_empty() {
        surfaces.insert(EffectSurface::StartedAllocations);
    }
    if !delta.completed.is_empty() {
        surfaces.insert(EffectSurface::CompletedAllocations);
    }
    if !delta.instances.is_empty() {
        surfaces.insert(EffectSurface::Instances);
    }
    if !delta.ready.is_empty() {
        surfaces.insert(EffectSurface::Ready);
    }
    if !delta.running.is_empty() {
        surfaces.insert(EffectSurface::Running);
    }
    if !delta.cursors.is_empty() {
        surfaces.insert(EffectSurface::Cursors);
    }
    if !delta.structural_families.is_empty() {
        surfaces.insert(EffectSurface::StructuralFamilies);
    }
    if !delta.structural_fallbacks.is_empty() {
        surfaces.insert(EffectSurface::StructuralFallbacks);
    }
    if !delta.structural_completion_tables.is_empty() {
        surfaces.insert(EffectSurface::StructuralCompletionTables);
    }
    if !delta.structural_recurrences.is_empty() {
        surfaces.insert(EffectSurface::StructuralRecurrences);
    }
    if !delta.structural_lifecycles.is_empty() {
        surfaces.insert(EffectSurface::StructuralLifecycles);
    }
    if !delta.structural_continuations.is_empty() {
        surfaces.insert(EffectSurface::StructuralContinuations);
    }
    if !delta.structural_sticky_bindings.is_empty() {
        surfaces.insert(EffectSurface::StructuralStickyBindings);
    }
    if !delta.ownerships.is_empty() {
        surfaces.insert(EffectSurface::Ownerships);
    }
    if !delta.batch_formations.is_empty() {
        surfaces.insert(EffectSurface::BatchFormations);
    }
    if !delta.batch_completion_anchors.is_empty() {
        surfaces.insert(EffectSurface::BatchCompletionAnchors);
    }
    if !delta.batch_completion_issuances.is_empty() {
        surfaces.insert(EffectSurface::BatchCompletionIssuances);
    }
    if !delta.batch_completion_dependencies.is_empty() {
        surfaces.insert(EffectSurface::BatchCompletionDependencies);
    }
    if !delta.resource_bindings.is_empty() {
        surfaces.insert(EffectSurface::ResourceBindings);
    }
    if !delta.instance_bindings.is_empty() {
        surfaces.insert(EffectSurface::InstanceBindings);
    }
    if !delta.qec_processes.is_empty() {
        surfaces.insert(EffectSurface::QecProcesses);
    }
    if !delta.qec_buffer_tokens.is_empty() {
        surfaces.insert(EffectSurface::QecBufferTokens);
    }
    if delta.accounting != AccountingDelta::default() {
        surfaces.insert(EffectSurface::Accounting);
        surfaces.insert(EffectSurface::Trace);
    }
    surfaces
}

fn independent_opaque_surfaces(delta: &TransitionDelta) -> Vec<EffectSurface> {
    assert_complete_transition_surface(delta);
    Vec::new()
}

fn validation_error(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "typed-effect-validator",
        message: message.into(),
    }
}
