use super::super::{AccountingDelta, EngineV2Error, TransitionDelta, ValueChange};
use super::{
    EffectDirection, EffectInstruction, LifecycleReceiptDirection, SchedulerChoiceDirection,
};

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OpcodeTag {
    CanonicalLifecycleSpan,
    SchedulerChoice,
    Time,
    InstanceFrontier,
    EventSequence,
    QueueSequence,
    TopologyEpoch,
    ScheduledEvent,
    ConsumedEvent,
    CompactEventSequence,
    ResourceOperation,
    StartedAllocation,
    CompletedAllocation,
    Instance,
    Ready,
    Running,
    Cursor,
    StructuralFamily,
    StructuralFallback,
    StructuralCompletionTable,
    StructuralRecurrence,
    StructuralLifecycle,
    StructuralContinuation,
    StructuralStickyBinding,
    Ownership,
    BatchFormation,
    BatchCompletionAnchor,
    BatchCompletionIssuance,
    BatchCompletionDependency,
    ResourceBinding,
    InstanceBinding,
    QecProcess,
    QecBufferToken,
    Diagnostic,
    Accounting,
    Trace,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct EffectReference {
    tag: OpcodeTag,
    ordinal: u32,
}

impl EffectReference {
    pub(super) const fn new(tag: OpcodeTag, ordinal: u32) -> Self {
        Self { tag, ordinal }
    }

    #[cfg(test)]
    pub(super) const fn invalid() -> Self {
        Self::new(OpcodeTag::CanonicalLifecycleSpan, u32::MAX)
    }

    fn ordinal(self) -> Result<usize, EngineV2Error> {
        usize::try_from(self.ordinal)
            .map_err(|_| invalid_tape("opcode ordinal is not representable"))
    }

    pub(super) const fn tag(self) -> OpcodeTag {
        self.tag
    }

    pub(super) const fn raw_ordinal(self) -> u32 {
        self.ordinal
    }

    pub(super) fn expand(
        self,
        delta: &TransitionDelta,
    ) -> Result<EffectInstruction, EngineV2Error> {
        let ordinal = self.ordinal()?;
        let effect = match self.tag {
            OpcodeTag::CanonicalLifecycleSpan => {
                let span = indexed(&delta.canonical_lifecycle_spans, ordinal, "lifecycle span")?;
                EffectInstruction::DeclareCanonicalLifecycleSpan {
                    ordinal: u64::from(self.ordinal),
                    span: Box::new(span.clone()),
                    direction: EffectDirection::Apply,
                }
            }
            OpcodeTag::SchedulerChoice => {
                require_zero(ordinal, "scheduler-choice")?;
                EffectInstruction::MoveSchedulerChoice {
                    steps: delta.scheduler_choice_authority_steps()?,
                    direction: SchedulerChoiceDirection::Advance,
                }
            }
            OpcodeTag::Time => EffectInstruction::SetTime {
                change: singleton(&delta.time, ordinal, "time")?.clone(),
            },
            OpcodeTag::InstanceFrontier => EffectInstruction::SetInstanceFrontier {
                change: singleton(&delta.instance_frontier, ordinal, "instance frontier")?.clone(),
            },
            OpcodeTag::EventSequence => EffectInstruction::SetEventSequence {
                change: singleton(&delta.sequence, ordinal, "event sequence")?.clone(),
            },
            OpcodeTag::QueueSequence => EffectInstruction::SetQueueSequence {
                change: singleton(&delta.queue_sequence, ordinal, "queue sequence")?.clone(),
            },
            OpcodeTag::TopologyEpoch => EffectInstruction::SetTopologyEpoch {
                change: singleton(&delta.topology_epoch, ordinal, "topology epoch")?.clone(),
            },
            OpcodeTag::ScheduledEvent => EffectInstruction::ScheduleEvent {
                event: Box::new(indexed(&delta.scheduled, ordinal, "scheduled event")?.clone()),
                change: ValueChange::new(false, true),
            },
            OpcodeTag::ConsumedEvent => EffectInstruction::ConsumeEvent {
                event: Box::new(indexed(&delta.consumed, ordinal, "consumed event")?.clone()),
                change: ValueChange::new(true, false),
            },
            OpcodeTag::CompactEventSequence => EffectInstruction::JournalCompactEventSequence {
                range: *indexed(
                    &delta.compact_event_sequences,
                    ordinal,
                    "compact event sequence",
                )?,
                direction: EffectDirection::Apply,
            },
            OpcodeTag::ResourceOperation => EffectInstruction::ApplyResourceBundle {
                operation: indexed(&delta.resource_operations, ordinal, "resource operation")?
                    .clone(),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::StartedAllocation => EffectInstruction::RecordStartedAllocation {
                report: indexed(&delta.started, ordinal, "started allocation")?.clone(),
                direction: LifecycleReceiptDirection::Emit,
            },
            OpcodeTag::CompletedAllocation => EffectInstruction::RecordCompletedAllocation {
                report: indexed(&delta.completed, ordinal, "completed allocation")?.clone(),
                direction: LifecycleReceiptDirection::Emit,
            },
            OpcodeTag::Instance => EffectInstruction::EditInstance(
                indexed(&delta.instances, ordinal, "instance edit")?.clone(),
            ),
            OpcodeTag::Ready => {
                EffectInstruction::EditReady(indexed(&delta.ready, ordinal, "ready edit")?.clone())
            }
            OpcodeTag::Running => EffectInstruction::EditRunning(Box::new(
                indexed(&delta.running, ordinal, "running edit")?.clone(),
            )),
            OpcodeTag::Cursor => EffectInstruction::EditCursor(
                indexed(&delta.cursors, ordinal, "cursor edit")?.clone(),
            ),
            OpcodeTag::StructuralFamily => EffectInstruction::EditStructuralFamily {
                edit: Box::new(
                    indexed(
                        &delta.structural_families,
                        ordinal,
                        "structural family edit",
                    )?
                    .clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::StructuralFallback => EffectInstruction::EditStructuralFallback {
                edit: Box::new(
                    indexed(
                        &delta.structural_fallbacks,
                        ordinal,
                        "structural fallback edit",
                    )?
                    .clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::StructuralCompletionTable => {
                EffectInstruction::EditStructuralCompletionTable {
                    edit: Box::new(
                        indexed(
                            &delta.structural_completion_tables,
                            ordinal,
                            "structural completion-table edit",
                        )?
                        .clone(),
                    ),
                    direction: EffectDirection::Apply,
                }
            }
            OpcodeTag::StructuralRecurrence => EffectInstruction::EditStructuralRecurrence {
                edit: Box::new(
                    indexed(
                        &delta.structural_recurrences,
                        ordinal,
                        "structural recurrence edit",
                    )?
                    .clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::StructuralLifecycle => EffectInstruction::EditStructuralLifecycle {
                edit: Box::new(
                    indexed(
                        &delta.structural_lifecycles,
                        ordinal,
                        "structural lifecycle edit",
                    )?
                    .clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::StructuralContinuation => EffectInstruction::EditStructuralContinuation {
                edit: Box::new(
                    indexed(
                        &delta.structural_continuations,
                        ordinal,
                        "structural continuation edit",
                    )?
                    .clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::StructuralStickyBinding => EffectInstruction::EditStructuralStickyBinding {
                edit: Box::new(
                    indexed(
                        &delta.structural_sticky_bindings,
                        ordinal,
                        "structural sticky-binding edit",
                    )?
                    .clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::Ownership => EffectInstruction::EditOwnership(
                indexed(&delta.ownerships, ordinal, "ownership edit")?.clone(),
            ),
            OpcodeTag::BatchFormation => EffectInstruction::EditBatchFormation(Box::new(
                indexed(&delta.batch_formations, ordinal, "batch-formation edit")?.clone(),
            )),
            OpcodeTag::BatchCompletionAnchor => {
                EffectInstruction::EditBatchCompletionAnchor(Box::new(
                    indexed(
                        &delta.batch_completion_anchors,
                        ordinal,
                        "batch-completion-anchor edit",
                    )?
                    .clone(),
                ))
            }
            OpcodeTag::BatchCompletionIssuance => {
                EffectInstruction::EditBatchCompletionIssuance(Box::new(
                    indexed(
                        &delta.batch_completion_issuances,
                        ordinal,
                        "batch-completion-issuance edit",
                    )?
                    .clone(),
                ))
            }
            OpcodeTag::BatchCompletionDependency => {
                EffectInstruction::EditBatchCompletionDependency(Box::new(
                    indexed(
                        &delta.batch_completion_dependencies,
                        ordinal,
                        "batch-completion-dependency edit",
                    )?
                    .clone(),
                ))
            }
            OpcodeTag::ResourceBinding => EffectInstruction::EditResourceBinding(
                indexed(&delta.resource_bindings, ordinal, "resource-binding edit")?.clone(),
            ),
            OpcodeTag::InstanceBinding => EffectInstruction::EditInstanceBinding(
                indexed(&delta.instance_bindings, ordinal, "instance-binding edit")?.clone(),
            ),
            OpcodeTag::QecProcess => EffectInstruction::EditQecProcess(Box::new(
                indexed(&delta.qec_processes, ordinal, "QEC process edit")?.clone(),
            )),
            OpcodeTag::QecBufferToken => EffectInstruction::EditQecBufferToken {
                edit: Box::new(
                    indexed(&delta.qec_buffer_tokens, ordinal, "QEC buffer-token edit")?.clone(),
                ),
                direction: EffectDirection::Apply,
            },
            OpcodeTag::Diagnostic => EffectInstruction::RecordDiagnosticBoundary {
                reason: diagnostic(delta, ordinal)?.clone(),
                direction: LifecycleReceiptDirection::Emit,
            },
            OpcodeTag::Accounting => {
                require_zero(ordinal, "accounting")?;
                if delta.accounting == AccountingDelta::default() {
                    return Err(invalid_tape(
                        "accounting opcode has an empty canonical delta",
                    ));
                }
                EffectInstruction::ApplyAccounting {
                    delta: Box::new(delta.accounting.clone()),
                    direction: EffectDirection::Apply,
                }
            }
            OpcodeTag::Trace => {
                require_zero(ordinal, "trace")?;
                if delta.accounting == AccountingDelta::default() {
                    return Err(invalid_tape("trace opcode has an empty canonical delta"));
                }
                EffectInstruction::ApplyTrace {
                    delta: Box::new(delta.accounting.clone()),
                    direction: EffectDirection::Apply,
                }
            }
        };
        Ok(effect)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TapeDirection {
    Forward,
    Inverse,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct TapeOpcode {
    pub(super) reference: EffectReference,
    direction: TapeDirection,
}

impl TapeOpcode {
    pub(super) const fn forward(reference: EffectReference) -> Self {
        Self {
            reference,
            direction: TapeDirection::Forward,
        }
    }

    pub(super) const fn inverse(reference: EffectReference) -> Self {
        Self {
            reference,
            direction: TapeDirection::Inverse,
        }
    }

    pub(super) fn expand(
        self,
        delta: &TransitionDelta,
    ) -> Result<EffectInstruction, EngineV2Error> {
        let effect = self.reference.expand(delta)?;
        Ok(match self.direction {
            TapeDirection::Forward => effect,
            TapeDirection::Inverse => effect.inverse(),
        })
    }
}

fn indexed<'a, T>(values: &'a [T], index: usize, name: &str) -> Result<&'a T, EngineV2Error> {
    values.get(index).ok_or_else(|| {
        invalid_tape(format!(
            "{name} opcode index is outside the canonical delta"
        ))
    })
}

fn singleton<'a, T>(
    value: &'a Option<T>,
    index: usize,
    name: &str,
) -> Result<&'a T, EngineV2Error> {
    require_zero(index, name)?;
    value
        .as_ref()
        .ok_or_else(|| invalid_tape(format!("{name} opcode has no canonical edit")))
}

fn diagnostic(
    delta: &TransitionDelta,
    index: usize,
) -> Result<&super::super::BoundaryReason, EngineV2Error> {
    if delta.diagnostic_boundaries.is_empty() {
        require_zero(index, "diagnostic")?;
        Ok(&delta.boundary)
    } else {
        indexed(&delta.diagnostic_boundaries, index, "diagnostic")
    }
}

fn require_zero(index: usize, name: &str) -> Result<(), EngineV2Error> {
    if index == 0 {
        Ok(())
    } else {
        Err(invalid_tape(format!(
            "singleton {name} opcode has a nonzero index"
        )))
    }
}

fn invalid_tape(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::ModelValidation(format!(
        "invalid reversible transaction tape: {}",
        message.into()
    ))
}
