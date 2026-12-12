use super::super::opcode::{EffectReference, OpcodeTag, TapeOpcode};
use super::super::tape::{TransactionTape, INLINE_TAPE_OPCODES};
use super::validation_error;
use crate::engine_v2::foundation::EngineV2Error;
use crate::engine_v2::scheduler::{AccountingDelta, TransitionDelta};

pub(in crate::engine_v2::scheduler) fn validate_shadow_tape(
    delta: &TransitionDelta,
    tape: &TransactionTape,
) -> Result<(), EngineV2Error> {
    validate_shadow_tape_with_cursor(delta, tape, TapeCursor::new(tape.forward_opcodes()))
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::scheduler) enum TapeValidationFailurePhase {
    Before,
    After,
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler) fn validate_shadow_tape_with_injected_failure(
    delta: &TransitionDelta,
    tape: &TransactionTape,
    opcode: usize,
    phase: TapeValidationFailurePhase,
) -> Result<(), EngineV2Error> {
    validate_shadow_tape_with_cursor(
        delta,
        tape,
        TapeCursor::with_injected_failure(tape.forward_opcodes(), opcode, phase),
    )
}

fn validate_shadow_tape_with_cursor(
    delta: &TransitionDelta,
    tape: &TransactionTape,
    mut cursor: TapeCursor<'_>,
) -> Result<(), EngineV2Error> {
    cursor.expect_many(
        OpcodeTag::CanonicalLifecycleSpan,
        delta.canonical_lifecycle_spans.len(),
    )?;
    cursor.expect_one(OpcodeTag::SchedulerChoice)?;
    cursor.expect_optional(OpcodeTag::Time, delta.time.is_some())?;
    cursor.expect_optional(
        OpcodeTag::InstanceFrontier,
        delta.instance_frontier.is_some(),
    )?;
    cursor.expect_optional(OpcodeTag::EventSequence, delta.sequence.is_some())?;
    cursor.expect_optional(OpcodeTag::QueueSequence, delta.queue_sequence.is_some())?;
    cursor.expect_optional(OpcodeTag::TopologyEpoch, delta.topology_epoch.is_some())?;
    cursor.expect_many(OpcodeTag::ScheduledEvent, delta.scheduled.len())?;
    cursor.expect_many(OpcodeTag::ConsumedEvent, delta.consumed.len())?;
    cursor.expect_many(
        OpcodeTag::CompactEventSequence,
        delta.compact_event_sequences.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::ResourceOperation,
        delta.resource_operations.len(),
    )?;
    cursor.expect_many(OpcodeTag::StartedAllocation, delta.started.len())?;
    cursor.expect_many(OpcodeTag::CompletedAllocation, delta.completed.len())?;
    cursor.expect_many(OpcodeTag::Instance, delta.instances.len())?;
    cursor.expect_many(OpcodeTag::Ready, delta.ready.len())?;
    cursor.expect_many(OpcodeTag::Running, delta.running.len())?;
    cursor.expect_many(OpcodeTag::Cursor, delta.cursors.len())?;
    cursor.expect_many(OpcodeTag::StructuralFamily, delta.structural_families.len())?;
    cursor.expect_many(
        OpcodeTag::StructuralFallback,
        delta.structural_fallbacks.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::StructuralCompletionTable,
        delta.structural_completion_tables.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::StructuralRecurrence,
        delta.structural_recurrences.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::StructuralLifecycle,
        delta.structural_lifecycles.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::StructuralContinuation,
        delta.structural_continuations.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::StructuralStickyBinding,
        delta.structural_sticky_bindings.len(),
    )?;
    cursor.expect_many(OpcodeTag::Ownership, delta.ownerships.len())?;
    cursor.expect_many(OpcodeTag::BatchFormation, delta.batch_formations.len())?;
    cursor.expect_many(
        OpcodeTag::BatchCompletionAnchor,
        delta.batch_completion_anchors.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::BatchCompletionIssuance,
        delta.batch_completion_issuances.len(),
    )?;
    cursor.expect_many(
        OpcodeTag::BatchCompletionDependency,
        delta.batch_completion_dependencies.len(),
    )?;
    cursor.expect_many(OpcodeTag::ResourceBinding, delta.resource_bindings.len())?;
    cursor.expect_many(OpcodeTag::InstanceBinding, delta.instance_bindings.len())?;
    cursor.expect_many(OpcodeTag::QecProcess, delta.qec_processes.len())?;
    cursor.expect_many(OpcodeTag::QecBufferToken, delta.qec_buffer_tokens.len())?;
    cursor.expect_many(
        OpcodeTag::Diagnostic,
        if delta.diagnostic_boundaries.is_empty() {
            1
        } else {
            delta.diagnostic_boundaries.len()
        },
    )?;
    if delta.accounting != AccountingDelta::default() {
        cursor.expect_one(OpcodeTag::Accounting)?;
        cursor.expect_one(OpcodeTag::Trace)?;
    }
    cursor.finish()?;

    if tape.inverse_opcodes().len() != tape.forward_opcodes().len() {
        return Err(validation_error("forward/inverse tape length mismatch"));
    }
    for (forward, inverse) in tape
        .forward_opcodes()
        .iter()
        .rev()
        .zip(tape.inverse_opcodes())
    {
        if *inverse != TapeOpcode::inverse(forward.reference) {
            return Err(validation_error(
                "inverse tape is not the exact reverse program",
            ));
        }
    }
    if tape.spilled() != (tape.forward_len() > INLINE_TAPE_OPCODES) {
        return Err(validation_error("tape spill marker mismatch"));
    }
    Ok(())
}

struct TapeCursor<'a> {
    opcodes: &'a [TapeOpcode],
    position: usize,
    #[cfg(test)]
    injected_failure: Option<(usize, TapeValidationFailurePhase)>,
}

impl<'a> TapeCursor<'a> {
    fn new(opcodes: &'a [TapeOpcode]) -> Self {
        Self {
            opcodes,
            position: 0,
            #[cfg(test)]
            injected_failure: None,
        }
    }

    #[cfg(test)]
    fn with_injected_failure(
        opcodes: &'a [TapeOpcode],
        opcode: usize,
        phase: TapeValidationFailurePhase,
    ) -> Self {
        Self {
            opcodes,
            position: 0,
            injected_failure: Some((opcode, phase)),
        }
    }

    fn expect_optional(&mut self, tag: OpcodeTag, present: bool) -> Result<(), EngineV2Error> {
        if present {
            self.expect_one(tag)?;
        }
        Ok(())
    }

    fn expect_one(&mut self, tag: OpcodeTag) -> Result<(), EngineV2Error> {
        self.expect_many(tag, 1)
    }

    fn expect_many(&mut self, tag: OpcodeTag, count: usize) -> Result<(), EngineV2Error> {
        for ordinal in 0..count {
            #[cfg(test)]
            let position = self.position;
            #[cfg(test)]
            self.inject_failure(position, TapeValidationFailurePhase::Before)?;
            let expected = EffectReference::new(
                tag,
                u32::try_from(ordinal)
                    .map_err(|_| EngineV2Error::IdentityOverflow("transaction tape opcode"))?,
            );
            let actual = self
                .opcodes
                .get(self.position)
                .ok_or_else(|| validation_error("transaction tape ended before full coverage"))?;
            if actual.reference.tag() != expected.tag()
                || actual.reference.raw_ordinal() != expected.raw_ordinal()
                || *actual != TapeOpcode::forward(expected)
            {
                return Err(validation_error(format!(
                    "transaction tape mismatch at opcode {}",
                    self.position
                )));
            }
            self.position += 1;
            #[cfg(test)]
            self.inject_failure(position, TapeValidationFailurePhase::After)?;
        }
        Ok(())
    }

    fn finish(self) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        if self.injected_failure.is_some() {
            return Err(validation_error(
                "injected transaction-tape failure index is outside the program",
            ));
        }
        if self.position == self.opcodes.len() {
            Ok(())
        } else {
            Err(validation_error(
                "transaction tape contains undeclared trailing opcodes",
            ))
        }
    }

    #[cfg(test)]
    fn inject_failure(
        &mut self,
        opcode: usize,
        phase: TapeValidationFailurePhase,
    ) -> Result<(), EngineV2Error> {
        if self.injected_failure == Some((opcode, phase)) {
            self.injected_failure = None;
            Err(validation_error(format!(
                "injected transaction-tape failure {phase:?} opcode {opcode}"
            )))
        } else {
            Ok(())
        }
    }
}
