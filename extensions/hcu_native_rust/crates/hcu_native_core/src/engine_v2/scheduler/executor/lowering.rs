use std::collections::BTreeSet;

use super::super::{AccountingDelta, EngineV2Error, TransitionDelta};
use super::interner::{with_shadow_effect_interner, EFFECT_SCHEMA_REVISION};
use super::{
    DenseDeltaPlan, EffectDeclarationShape, EffectDirection, EffectInstruction, EffectProgram,
    EffectSurface, LifecycleReceiptDirection, SchedulerChoiceDirection, ShapeHandle,
    StructuralInterner, StructuralShape,
};
#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry;

pub(crate) fn lower_shadow_effects(
    delta: &TransitionDelta,
) -> Result<EffectProgram, EngineV2Error> {
    with_shadow_effect_interner(|interner| {
        lower_shadow_effects_with_interner(delta, interner, EFFECT_SCHEMA_REVISION)
    })
}

pub(in crate::engine_v2::scheduler) fn lower_shadow_effects_with_dense(
    delta: &TransitionDelta,
    dense_plan: &DenseDeltaPlan,
) -> Result<EffectProgram, EngineV2Error> {
    let mut program = lower_shadow_effects(delta)?;
    program
        .dense_bindings
        .extend_from_slice(dense_plan.bindings());
    program.dense_bindings_complete = true;
    #[cfg(test)]
    if dense_plan.bindings_spilled() {
        record_ccee_telemetry(|telemetry| {
            telemetry.dense_slot_spills = telemetry
                .dense_slot_spills
                .checked_add(1)
                .expect("dense-slot spill telemetry overflowed");
        });
    }
    Ok(program)
}

pub(crate) fn lower_shadow_effects_with_interner(
    delta: &TransitionDelta,
    interner: &mut StructuralInterner,
    revision: u64,
) -> Result<EffectProgram, EngineV2Error> {
    #[cfg(test)]
    let interner_before = interner.stats();
    let mut effects = Vec::with_capacity(
        12_usize
            .saturating_add(delta.canonical_lifecycle_spans.len())
            .saturating_add(delta.scheduled.len())
            .saturating_add(delta.consumed.len())
            .saturating_add(delta.compact_event_sequences.len())
            .saturating_add(delta.resource_operations.len())
            .saturating_add(delta.started.len())
            .saturating_add(delta.completed.len())
            .saturating_add(delta.instances.len())
            .saturating_add(delta.ready.len())
            .saturating_add(delta.running.len())
            .saturating_add(delta.cursors.len())
            .saturating_add(delta.structural_families.len())
            .saturating_add(delta.structural_fallbacks.len())
            .saturating_add(delta.structural_completion_tables.len())
            .saturating_add(delta.structural_recurrences.len())
            .saturating_add(delta.structural_lifecycles.len())
            .saturating_add(delta.structural_continuations.len())
            .saturating_add(delta.structural_sticky_bindings.len())
            .saturating_add(delta.ownerships.len())
            .saturating_add(delta.batch_formations.len())
            .saturating_add(delta.batch_completion_anchors.len())
            .saturating_add(delta.batch_completion_issuances.len())
            .saturating_add(delta.batch_completion_dependencies.len())
            .saturating_add(delta.resource_bindings.len())
            .saturating_add(delta.instance_bindings.len())
            .saturating_add(delta.qec_processes.len())
            .saturating_add(delta.qec_buffer_tokens.len())
            .saturating_add(delta.diagnostic_reasons().count()),
    );

    for (ordinal, span) in delta.canonical_lifecycle_spans.iter().enumerate() {
        effects.push(EffectInstruction::DeclareCanonicalLifecycleSpan {
            ordinal: u64::try_from(ordinal)
                .map_err(|_| EngineV2Error::IdentityOverflow("canonical lifecycle span"))?,
            span: Box::new(span.clone()),
            direction: EffectDirection::Apply,
        });
    }
    effects.push(EffectInstruction::MoveSchedulerChoice {
        steps: delta.scheduler_choice_authority_steps()?,
        direction: SchedulerChoiceDirection::Advance,
    });
    if let Some(change) = &delta.time {
        effects.push(EffectInstruction::SetTime {
            change: change.clone(),
        });
    }
    if let Some(change) = &delta.instance_frontier {
        effects.push(EffectInstruction::SetInstanceFrontier {
            change: change.clone(),
        });
    }
    if let Some(change) = &delta.sequence {
        effects.push(EffectInstruction::SetEventSequence {
            change: change.clone(),
        });
    }
    if let Some(change) = &delta.queue_sequence {
        effects.push(EffectInstruction::SetQueueSequence {
            change: change.clone(),
        });
    }
    if let Some(change) = &delta.topology_epoch {
        effects.push(EffectInstruction::SetTopologyEpoch {
            change: change.clone(),
        });
    }
    effects.extend(
        delta
            .scheduled
            .iter()
            .cloned()
            .map(|event| EffectInstruction::ScheduleEvent {
                event: Box::new(event),
                change: super::super::ValueChange::new(false, true),
            }),
    );
    effects.extend(
        delta
            .consumed
            .iter()
            .cloned()
            .map(|event| EffectInstruction::ConsumeEvent {
                event: Box::new(event),
                change: super::super::ValueChange::new(true, false),
            }),
    );
    effects.extend(delta.compact_event_sequences.iter().copied().map(|range| {
        EffectInstruction::JournalCompactEventSequence {
            range,
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(delta.resource_operations.iter().cloned().map(|operation| {
        EffectInstruction::ApplyResourceBundle {
            operation,
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(delta.started.iter().cloned().map(|report| {
        EffectInstruction::RecordStartedAllocation {
            report,
            direction: LifecycleReceiptDirection::Emit,
        }
    }));
    effects.extend(delta.completed.iter().cloned().map(|report| {
        EffectInstruction::RecordCompletedAllocation {
            report,
            direction: LifecycleReceiptDirection::Emit,
        }
    }));
    effects.extend(
        delta
            .instances
            .iter()
            .cloned()
            .map(EffectInstruction::EditInstance),
    );
    effects.extend(
        delta
            .ready
            .iter()
            .cloned()
            .map(EffectInstruction::EditReady),
    );
    effects.extend(
        delta
            .running
            .iter()
            .cloned()
            .map(Box::new)
            .map(EffectInstruction::EditRunning),
    );
    effects.extend(
        delta
            .cursors
            .iter()
            .cloned()
            .map(EffectInstruction::EditCursor),
    );
    effects.extend(delta.structural_families.iter().cloned().map(|edit| {
        EffectInstruction::EditStructuralFamily {
            edit: Box::new(edit),
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(delta.structural_fallbacks.iter().cloned().map(|edit| {
        EffectInstruction::EditStructuralFallback {
            edit: Box::new(edit),
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(
        delta
            .structural_completion_tables
            .iter()
            .cloned()
            .map(|edit| EffectInstruction::EditStructuralCompletionTable {
                edit: Box::new(edit),
                direction: EffectDirection::Apply,
            }),
    );
    effects.extend(delta.structural_recurrences.iter().cloned().map(|edit| {
        EffectInstruction::EditStructuralRecurrence {
            edit: Box::new(edit),
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(delta.structural_lifecycles.iter().cloned().map(|edit| {
        EffectInstruction::EditStructuralLifecycle {
            edit: Box::new(edit),
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(delta.structural_continuations.iter().cloned().map(|edit| {
        EffectInstruction::EditStructuralContinuation {
            edit: Box::new(edit),
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(
        delta
            .structural_sticky_bindings
            .iter()
            .cloned()
            .map(|edit| EffectInstruction::EditStructuralStickyBinding {
                edit: Box::new(edit),
                direction: EffectDirection::Apply,
            }),
    );
    effects.extend(
        delta
            .ownerships
            .iter()
            .cloned()
            .map(EffectInstruction::EditOwnership),
    );
    effects.extend(
        delta
            .batch_formations
            .iter()
            .cloned()
            .map(Box::new)
            .map(EffectInstruction::EditBatchFormation),
    );
    effects.extend(
        delta
            .batch_completion_anchors
            .iter()
            .cloned()
            .map(Box::new)
            .map(EffectInstruction::EditBatchCompletionAnchor),
    );
    effects.extend(
        delta
            .batch_completion_issuances
            .iter()
            .cloned()
            .map(Box::new)
            .map(EffectInstruction::EditBatchCompletionIssuance),
    );
    effects.extend(
        delta
            .batch_completion_dependencies
            .iter()
            .cloned()
            .map(Box::new)
            .map(EffectInstruction::EditBatchCompletionDependency),
    );
    effects.extend(
        delta
            .resource_bindings
            .iter()
            .cloned()
            .map(EffectInstruction::EditResourceBinding),
    );
    effects.extend(
        delta
            .instance_bindings
            .iter()
            .cloned()
            .map(EffectInstruction::EditInstanceBinding),
    );
    effects.extend(
        delta
            .qec_processes
            .iter()
            .cloned()
            .map(Box::new)
            .map(EffectInstruction::EditQecProcess),
    );
    effects.extend(delta.qec_buffer_tokens.iter().cloned().map(|edit| {
        EffectInstruction::EditQecBufferToken {
            edit: Box::new(edit),
            direction: EffectDirection::Apply,
        }
    }));
    effects.extend(delta.diagnostic_reasons().map(|reason| {
        EffectInstruction::RecordDiagnosticBoundary {
            reason: reason.clone(),
            direction: LifecycleReceiptDirection::Emit,
        }
    }));
    if delta.accounting != AccountingDelta::default() {
        effects.push(EffectInstruction::ApplyAccounting {
            delta: Box::new(delta.accounting.clone()),
            direction: EffectDirection::Apply,
        });
        effects.push(EffectInstruction::ApplyTrace {
            delta: Box::new(delta.accounting.clone()),
            direction: EffectDirection::Apply,
        });
    }

    let declarations = effects
        .iter()
        .enumerate()
        .map(|(index, effect)| {
            interner.intern(
                revision,
                StructuralShape::EffectDeclaration(EffectDeclarationShape::lower(
                    effect,
                    index != 0,
                )),
            )
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    let mut declared_surfaces = BTreeSet::from([EffectSurface::TransitionEnvelope]);
    declared_surfaces.extend(effects.iter().map(EffectInstruction::surface));
    let opaque_surfaces = opaque_surfaces(delta);

    #[cfg(test)]
    record_ccee_telemetry(|telemetry| {
        let instruction_count =
            u64::try_from(effects.len()).expect("typed effect count exceeds u64");
        let instruction_inline_bytes = effects
            .len()
            .checked_mul(std::mem::size_of::<EffectInstruction>())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .expect("typed instruction inline bytes exceed u64");
        let declaration_inline_bytes = declarations
            .len()
            .checked_mul(std::mem::size_of::<ShapeHandle>())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .expect("typed declaration inline bytes exceed u64");
        telemetry.typed_programs_lowered = telemetry
            .typed_programs_lowered
            .checked_add(1)
            .expect("typed-program telemetry overflowed");
        telemetry.declared_effects = telemetry
            .declared_effects
            .checked_add(instruction_count)
            .expect("declared-effect telemetry overflowed");
        telemetry.opaque_effects = telemetry
            .opaque_effects
            .checked_add(
                u64::try_from(opaque_surfaces.len()).expect("opaque effect count exceeds u64"),
            )
            .expect("opaque-effect telemetry overflowed");
        telemetry.instruction_inline_bytes = telemetry
            .instruction_inline_bytes
            .checked_add(instruction_inline_bytes)
            .expect("typed instruction-byte telemetry overflowed");
        telemetry.declaration_inline_bytes = telemetry
            .declaration_inline_bytes
            .checked_add(declaration_inline_bytes)
            .expect("typed declaration-byte telemetry overflowed");
        let interner_after = interner.stats();
        telemetry.interner_hits = telemetry
            .interner_hits
            .checked_add(interner_after.hits.saturating_sub(interner_before.hits))
            .expect("structural-interner hit telemetry overflowed");
        telemetry.interner_misses = telemetry
            .interner_misses
            .checked_add(interner_after.misses.saturating_sub(interner_before.misses))
            .expect("structural-interner miss telemetry overflowed");
        telemetry.interner_bytes = telemetry
            .interner_bytes
            .max(u64::try_from(interner.retained_bytes()).expect("interner bytes exceed u64"));
    });

    Ok(EffectProgram {
        boundary: delta.boundary.clone(),
        diagnostic_boundaries: delta.diagnostic_boundaries.clone(),
        effects,
        declarations,
        declared_surfaces,
        opaque_surfaces,
        dense_bindings: Default::default(),
        dense_bindings_complete: false,
    })
}

#[cfg(test)]
pub(crate) fn shadow_declaration_shape(
    program: &EffectProgram,
    index: usize,
) -> Result<EffectDeclarationShape, EngineV2Error> {
    let handle = *program.declarations.get(index).ok_or_else(|| {
        EngineV2Error::ModelValidation("missing interned effect declaration".to_string())
    })?;
    with_shadow_effect_interner(|interner| match interner.resolve(handle) {
        Some(StructuralShape::EffectDeclaration(shape)) => Ok(*shape),
        _ => Err(EngineV2Error::ModelValidation(
            "stale interned effect declaration".to_string(),
        )),
    })
}

#[cfg(test)]
pub(crate) fn expanded_shadow_declaration(
    program: &EffectProgram,
    index: usize,
) -> Result<super::EffectDeclaration, EngineV2Error> {
    let effect = program.effects.get(index).ok_or_else(|| {
        EngineV2Error::ModelValidation("missing typed effect instruction".to_string())
    })?;
    let shape = shadow_declaration_shape(program, index)?;
    let expected_shape = EffectDeclarationShape::lower(effect, index != 0);
    if shape != expected_shape {
        return Err(EngineV2Error::ModelValidation(
            "interned effect declaration shape mismatch".to_string(),
        ));
    }
    Ok(super::EffectDeclaration::lower(
        super::EffectInstructionId::new(index)?,
        effect,
        index
            .checked_sub(1)
            .map(super::EffectInstructionId::new)
            .transpose()?,
    ))
}

#[cfg(test)]
pub(crate) fn mutate_shadow_declaration_shape(
    program: &mut EffectProgram,
    index: usize,
    mutation: impl FnOnce(&mut EffectDeclarationShape),
) -> Result<(), EngineV2Error> {
    let handle = *program.declarations.get(index).ok_or_else(|| {
        EngineV2Error::ModelValidation("missing interned effect declaration".to_string())
    })?;
    with_shadow_effect_interner(|interner| {
        let mut shape = match interner.resolve(handle) {
            Some(StructuralShape::EffectDeclaration(shape)) => *shape,
            _ => {
                return Err(EngineV2Error::ModelValidation(
                    "stale interned effect declaration".to_string(),
                ))
            }
        };
        mutation(&mut shape);
        program.declarations[index] =
            interner.intern(handle.revision, StructuralShape::EffectDeclaration(shape))?;
        Ok(())
    })
}

#[cfg(test)]
pub(crate) fn reintern_shadow_declarations(
    program: &mut EffectProgram,
) -> Result<(), EngineV2Error> {
    let revision = program
        .declarations
        .first()
        .map_or(EFFECT_SCHEMA_REVISION, |handle| handle.revision);
    with_shadow_effect_interner(|interner| {
        program.declarations = program
            .effects
            .iter()
            .enumerate()
            .map(|(index, effect)| {
                interner.intern(
                    revision,
                    StructuralShape::EffectDeclaration(EffectDeclarationShape::lower(
                        effect,
                        index != 0,
                    )),
                )
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        Ok(())
    })
}

fn opaque_surfaces(delta: &TransitionDelta) -> Vec<EffectSurface> {
    assert_complete_transition_surface(delta);
    Vec::new()
}

fn assert_complete_transition_surface(delta: &TransitionDelta) {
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
