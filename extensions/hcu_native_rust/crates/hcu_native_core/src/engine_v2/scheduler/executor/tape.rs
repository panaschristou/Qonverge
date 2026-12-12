use smallvec::SmallVec;

use super::super::{AccountingDelta, EngineV2Error, TransitionDelta};
use super::opcode::{EffectReference, OpcodeTag, TapeOpcode};
use super::EffectInstruction;

pub(in crate::engine_v2::scheduler) const INLINE_TAPE_OPCODES: usize = 64;
type OpcodeBlock = SmallVec<[TapeOpcode; INLINE_TAPE_OPCODES]>;
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::scheduler) struct TransactionTape {
    forward: OpcodeBlock,
    inverse: OpcodeBlock,
    spilled: bool,
}

impl Default for TransactionTape {
    fn default() -> Self {
        Self {
            forward: SmallVec::new(),
            inverse: SmallVec::new(),
            spilled: false,
        }
    }
}

impl TransactionTape {
    pub(super) fn compile(&mut self, delta: &TransitionDelta) -> Result<(), EngineV2Error> {
        validate_lengths(delta)?;
        delta.scheduler_choice_authority_steps()?;

        self.forward.clear();
        self.inverse.clear();

        self.extend(
            OpcodeTag::CanonicalLifecycleSpan,
            delta.canonical_lifecycle_spans.len(),
        );
        self.push(OpcodeTag::SchedulerChoice, 0);
        self.push_optional(OpcodeTag::Time, delta.time.is_some());
        self.push_optional(
            OpcodeTag::InstanceFrontier,
            delta.instance_frontier.is_some(),
        );
        self.push_optional(OpcodeTag::EventSequence, delta.sequence.is_some());
        self.push_optional(OpcodeTag::QueueSequence, delta.queue_sequence.is_some());
        self.push_optional(OpcodeTag::TopologyEpoch, delta.topology_epoch.is_some());
        self.extend(OpcodeTag::ScheduledEvent, delta.scheduled.len());
        self.extend(OpcodeTag::ConsumedEvent, delta.consumed.len());
        self.extend(
            OpcodeTag::CompactEventSequence,
            delta.compact_event_sequences.len(),
        );
        self.extend(
            OpcodeTag::ResourceOperation,
            delta.resource_operations.len(),
        );
        self.extend(OpcodeTag::StartedAllocation, delta.started.len());
        self.extend(OpcodeTag::CompletedAllocation, delta.completed.len());
        self.extend(OpcodeTag::Instance, delta.instances.len());
        self.extend(OpcodeTag::Ready, delta.ready.len());
        self.extend(OpcodeTag::Running, delta.running.len());
        self.extend(OpcodeTag::Cursor, delta.cursors.len());
        self.extend(OpcodeTag::StructuralFamily, delta.structural_families.len());
        self.extend(
            OpcodeTag::StructuralFallback,
            delta.structural_fallbacks.len(),
        );
        self.extend(
            OpcodeTag::StructuralCompletionTable,
            delta.structural_completion_tables.len(),
        );
        self.extend(
            OpcodeTag::StructuralRecurrence,
            delta.structural_recurrences.len(),
        );
        self.extend(
            OpcodeTag::StructuralLifecycle,
            delta.structural_lifecycles.len(),
        );
        self.extend(
            OpcodeTag::StructuralContinuation,
            delta.structural_continuations.len(),
        );
        self.extend(
            OpcodeTag::StructuralStickyBinding,
            delta.structural_sticky_bindings.len(),
        );
        self.extend(OpcodeTag::Ownership, delta.ownerships.len());
        self.extend(OpcodeTag::BatchFormation, delta.batch_formations.len());
        self.extend(
            OpcodeTag::BatchCompletionAnchor,
            delta.batch_completion_anchors.len(),
        );
        self.extend(
            OpcodeTag::BatchCompletionIssuance,
            delta.batch_completion_issuances.len(),
        );
        self.extend(
            OpcodeTag::BatchCompletionDependency,
            delta.batch_completion_dependencies.len(),
        );
        self.extend(OpcodeTag::ResourceBinding, delta.resource_bindings.len());
        self.extend(OpcodeTag::InstanceBinding, delta.instance_bindings.len());
        self.extend(OpcodeTag::QecProcess, delta.qec_processes.len());
        self.extend(OpcodeTag::QecBufferToken, delta.qec_buffer_tokens.len());
        let diagnostic_count = if delta.diagnostic_boundaries.is_empty() {
            1
        } else {
            delta.diagnostic_boundaries.len()
        };
        self.extend(OpcodeTag::Diagnostic, diagnostic_count);
        if delta.accounting != AccountingDelta::default() {
            self.push(OpcodeTag::Accounting, 0);
            self.push(OpcodeTag::Trace, 0);
        }

        self.inverse.extend(
            self.forward
                .iter()
                .rev()
                .map(|opcode| TapeOpcode::inverse(opcode.reference)),
        );
        self.spilled = self.forward.len() > INLINE_TAPE_OPCODES;
        debug_assert_eq!(self.forward.len(), self.inverse.len());
        Ok(())
    }

    fn push_optional(&mut self, tag: OpcodeTag, present: bool) {
        if present {
            self.push(tag, 0);
        }
    }

    fn extend(&mut self, tag: OpcodeTag, count: usize) {
        for ordinal in 0..count {
            self.push(
                tag,
                u32::try_from(ordinal).expect("tape lengths were validated before compilation"),
            );
        }
    }

    fn push(&mut self, tag: OpcodeTag, ordinal: u32) {
        self.forward
            .push(TapeOpcode::forward(EffectReference::new(tag, ordinal)));
    }

    pub(in crate::engine_v2::scheduler) fn expand_forward(
        &self,
        delta: &TransitionDelta,
    ) -> Result<Vec<EffectInstruction>, EngineV2Error> {
        self.forward
            .iter()
            .map(|opcode| opcode.expand(delta))
            .collect()
    }

    pub(in crate::engine_v2::scheduler) fn expand_inverse(
        &self,
        delta: &TransitionDelta,
    ) -> Result<Vec<EffectInstruction>, EngineV2Error> {
        self.inverse
            .iter()
            .map(|opcode| opcode.expand(delta))
            .collect()
    }

    pub(in crate::engine_v2::scheduler) fn forward_len(&self) -> usize {
        self.forward.len()
    }

    pub(in crate::engine_v2::scheduler) fn inverse_len(&self) -> usize {
        self.inverse.len()
    }

    pub(in crate::engine_v2::scheduler) fn spilled(&self) -> bool {
        self.spilled
    }

    pub(super) fn forward_opcodes(&self) -> &[TapeOpcode] {
        &self.forward
    }

    pub(super) fn inverse_opcodes(&self) -> &[TapeOpcode] {
        &self.inverse
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn storage_capacity(&self) -> usize {
        self.forward
            .capacity()
            .saturating_add(self.inverse.capacity())
    }

    #[cfg(test)]
    pub(super) fn corrupt_first_reference_for_test(&mut self) {
        self.forward
            .first_mut()
            .expect("compiled test tape is nonempty")
            .reference = EffectReference::invalid();
    }

    #[cfg(test)]
    pub(super) fn corrupt_first_inverse_for_test(&mut self) {
        self.inverse
            .first_mut()
            .expect("compiled test tape is nonempty")
            .reference = EffectReference::invalid();
    }
}

fn validate_lengths(delta: &TransitionDelta) -> Result<(), EngineV2Error> {
    assert_complete_transition_surface(delta);
    let lengths = [
        delta.canonical_lifecycle_spans.len(),
        delta.scheduled.len(),
        delta.consumed.len(),
        delta.compact_event_sequences.len(),
        delta.resource_operations.len(),
        delta.started.len(),
        delta.completed.len(),
        delta.instances.len(),
        delta.ready.len(),
        delta.running.len(),
        delta.cursors.len(),
        delta.structural_families.len(),
        delta.structural_fallbacks.len(),
        delta.structural_completion_tables.len(),
        delta.structural_recurrences.len(),
        delta.structural_lifecycles.len(),
        delta.structural_continuations.len(),
        delta.structural_sticky_bindings.len(),
        delta.ownerships.len(),
        delta.batch_formations.len(),
        delta.batch_completion_anchors.len(),
        delta.batch_completion_issuances.len(),
        delta.batch_completion_dependencies.len(),
        delta.resource_bindings.len(),
        delta.instance_bindings.len(),
        delta.qec_processes.len(),
        delta.qec_buffer_tokens.len(),
        delta.diagnostic_boundaries.len(),
    ];
    if lengths
        .into_iter()
        .any(|length| u32::try_from(length).is_err())
    {
        Err(EngineV2Error::IdentityOverflow("transaction tape opcode"))
    } else {
        Ok(())
    }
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
