use std::collections::BTreeSet;

use smallvec::{smallvec, SmallVec};

use super::super::delta::CanonicalLifecycleSpan;
use super::super::{
    AccountingDelta, AllocationId, BatchCompletionAnchorEdit, BatchCompletionDependencyEdit,
    BatchCompletionDependencyKey, BatchCompletionIssuanceEdit, BatchFormationEdit,
    BatchFormationKey, BoundaryReason, CompletedAllocation, CursorEdit, CursorId,
    InstanceBindingEdit, InstanceEdit, InstanceId, JobId, OwnershipEdit, OwnershipKey,
    QecBufferTokenEdit, QecProcessEdit, ReadyEdit, ResourceBindingEdit, ResourceBindingKey,
    ResourceBundleOperation, ResourceId, RunningEdit, ScheduledEvent, SequenceId, SequenceRange,
    StartedAllocation, Tick, ValueChange,
};
use super::{DenseBindingList, ShapeHandle};
use crate::engine_v2::foundation::EngineV2Error;
use crate::engine_v2::qec::QecBufferTokenKey;
use crate::engine_v2::workload::structural::contracts::{
    StructuralCompletionTableEdit, StructuralContinuationEdit, StructuralFallbackEdit,
    StructuralFamilyEdit, StructuralLifecycleEdit, StructuralRecurrenceEdit,
    StructuralStickyBindingEdit,
};
use crate::engine_v2::workload::structural::family::StructuralFamilyKey;
use crate::engine_v2::workload::structural::recurrence::StructuralRecurrenceKey;
use crate::engine_v2::workload::structural::sticky_binding::StructuralStickyBindingKey;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum EffectPartition {
    Authority,
    Event,
    Materialization,
    Policy,
    Resource,
    Batch,
    Qec,
    CursorProgress,
    Structural,
    Observability,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum EffectSurface {
    TransitionEnvelope,
    CanonicalLifecycleSpans,
    SchedulerChoiceAuthority,
    Time,
    InstanceFrontier,
    EventSequence,
    QueueSequence,
    TopologyEpoch,
    ScheduledEvents,
    ConsumedEvents,
    CompactEventSequences,
    ResourceOperations,
    StartedAllocations,
    CompletedAllocations,
    Instances,
    Ready,
    Running,
    Cursors,
    StructuralFamilies,
    StructuralFallbacks,
    StructuralCompletionTables,
    StructuralRecurrences,
    StructuralLifecycles,
    StructuralContinuations,
    StructuralStickyBindings,
    Ownerships,
    BatchFormations,
    BatchCompletionAnchors,
    BatchCompletionIssuances,
    BatchCompletionDependencies,
    ResourceBindings,
    InstanceBindings,
    QecProcesses,
    QecBufferTokens,
    Accounting,
    Diagnostics,
    Trace,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum EffectOperand {
    SchedulerChoiceAuthority,
    CanonicalLifecycleSpan(u64),
    Clock,
    InstanceFrontier,
    EventSequenceFrontier,
    QueueSequenceFrontier,
    TopologyEpoch,
    Event(Box<ScheduledEvent>),
    CompactEventSequence(SequenceRange),
    ResourceAdvanceFrontier,
    ResourceAllocationFrontier,
    Resource(ResourceId),
    AllocationOwner(AllocationId),
    StartedAllocation(InstanceId, u64),
    CompletedAllocation(InstanceId, u64),
    Instance(InstanceId),
    Ready(InstanceId),
    Running(InstanceId),
    Cursor(CursorId),
    StructuralFamily(StructuralFamilyKey),
    StructuralFallback(StructuralFamilyKey),
    StructuralCompletionTable(StructuralFamilyKey),
    StructuralRecurrence(StructuralRecurrenceKey),
    StructuralLifecycle(InstanceId),
    StructuralContinuation(InstanceId),
    StructuralStickyBinding(StructuralStickyBindingKey),
    Ownership(OwnershipKey),
    BatchFormation(BatchFormationKey),
    BatchCompletionAnchor(BatchFormationKey),
    BatchCompletionIssuance(BatchFormationKey),
    BatchCompletionDependency(BatchCompletionDependencyKey),
    ResourceBinding(ResourceBindingKey),
    InstanceBinding(InstanceId),
    QecProcess(JobId),
    QecBufferToken(QecBufferTokenKey),
    DiagnosticBoundary(BoundaryReason),
    AccountingLedger,
    TraceSink,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EffectAccessKind {
    Read,
    Write,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EffectAccess {
    pub(super) operand: EffectOperand,
    pub(super) kind: EffectAccessKind,
}

impl EffectAccess {
    pub(crate) fn new(operand: EffectOperand, kind: EffectAccessKind) -> Self {
        Self { operand, kind }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum EffectGuard {
    BeforeValue(EffectOperand),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EffectFailurePoint {
    Preflight,
    Commit,
    Rollback,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum EffectInverse {
    EndpointSwap,
    DirectionSwap,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum AccountingEffect {
    Preserve,
    Update,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum TraceEffect {
    Preserve,
    Update,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SchedulerChoiceDirection {
    Advance,
    Retreat,
}

impl SchedulerChoiceDirection {
    fn inverse(self) -> Self {
        match self {
            Self::Advance => Self::Retreat,
            Self::Retreat => Self::Advance,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EffectDirection {
    Apply,
    Revert,
}

impl EffectDirection {
    fn inverse(self) -> Self {
        match self {
            Self::Apply => Self::Revert,
            Self::Revert => Self::Apply,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LifecycleReceiptDirection {
    Emit,
    Retract,
}

impl LifecycleReceiptDirection {
    fn inverse(self) -> Self {
        match self {
            Self::Emit => Self::Retract,
            Self::Retract => Self::Emit,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct EffectInstructionId(u32);

impl EffectInstructionId {
    pub(crate) fn new(index: usize) -> Result<Self, EngineV2Error> {
        Ok(Self(u32::try_from(index).map_err(|_| {
            EngineV2Error::IdentityOverflow("typed effect instruction")
        })?))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum EffectInstruction {
    DeclareCanonicalLifecycleSpan {
        ordinal: u64,
        span: Box<CanonicalLifecycleSpan>,
        direction: EffectDirection,
    },
    MoveSchedulerChoice {
        steps: u128,
        direction: SchedulerChoiceDirection,
    },
    SetTime {
        change: ValueChange<Tick>,
    },
    SetInstanceFrontier {
        change: ValueChange<InstanceId>,
    },
    SetEventSequence {
        change: ValueChange<SequenceId>,
    },
    SetQueueSequence {
        change: ValueChange<SequenceId>,
    },
    SetTopologyEpoch {
        change: ValueChange<u64>,
    },
    ScheduleEvent {
        event: Box<ScheduledEvent>,
        change: ValueChange<bool>,
    },
    ConsumeEvent {
        event: Box<ScheduledEvent>,
        change: ValueChange<bool>,
    },
    JournalCompactEventSequence {
        range: SequenceRange,
        direction: EffectDirection,
    },
    ApplyResourceBundle {
        operation: ResourceBundleOperation,
        direction: EffectDirection,
    },
    RecordStartedAllocation {
        report: StartedAllocation,
        direction: LifecycleReceiptDirection,
    },
    RecordCompletedAllocation {
        report: CompletedAllocation,
        direction: LifecycleReceiptDirection,
    },
    EditInstance(InstanceEdit),
    EditReady(ReadyEdit),
    EditRunning(Box<RunningEdit>),
    EditCursor(CursorEdit),
    EditStructuralFamily {
        edit: Box<StructuralFamilyEdit>,
        direction: EffectDirection,
    },
    EditStructuralFallback {
        edit: Box<StructuralFallbackEdit>,
        direction: EffectDirection,
    },
    EditStructuralCompletionTable {
        edit: Box<StructuralCompletionTableEdit>,
        direction: EffectDirection,
    },
    EditStructuralRecurrence {
        edit: Box<StructuralRecurrenceEdit>,
        direction: EffectDirection,
    },
    EditStructuralLifecycle {
        edit: Box<StructuralLifecycleEdit>,
        direction: EffectDirection,
    },
    EditStructuralContinuation {
        edit: Box<StructuralContinuationEdit>,
        direction: EffectDirection,
    },
    EditStructuralStickyBinding {
        edit: Box<StructuralStickyBindingEdit>,
        direction: EffectDirection,
    },
    EditOwnership(OwnershipEdit),
    EditBatchFormation(Box<BatchFormationEdit>),
    EditBatchCompletionAnchor(Box<BatchCompletionAnchorEdit>),
    EditBatchCompletionIssuance(Box<BatchCompletionIssuanceEdit>),
    EditBatchCompletionDependency(Box<BatchCompletionDependencyEdit>),
    EditResourceBinding(ResourceBindingEdit),
    EditInstanceBinding(InstanceBindingEdit),
    EditQecProcess(Box<QecProcessEdit>),
    EditQecBufferToken {
        edit: Box<QecBufferTokenEdit>,
        direction: EffectDirection,
    },
    RecordDiagnosticBoundary {
        reason: BoundaryReason,
        direction: LifecycleReceiptDirection,
    },
    ApplyAccounting {
        delta: Box<AccountingDelta>,
        direction: EffectDirection,
    },
    ApplyTrace {
        delta: Box<AccountingDelta>,
        direction: EffectDirection,
    },
}

impl EffectInstruction {
    pub(crate) fn operand(&self) -> EffectOperand {
        self.dependency_operands()
            .into_iter()
            .next()
            .expect("every typed effect has at least one operand")
    }

    pub(crate) fn operands(&self) -> Vec<EffectOperand> {
        self.dependency_operands().into_vec()
    }

    pub(crate) fn dependency_operands(&self) -> SmallVec<[EffectOperand; 4]> {
        match self {
            Self::DeclareCanonicalLifecycleSpan { ordinal, .. } => {
                smallvec![EffectOperand::CanonicalLifecycleSpan(*ordinal)]
            }
            Self::MoveSchedulerChoice { .. } => smallvec![EffectOperand::SchedulerChoiceAuthority],
            Self::SetTime { .. } => smallvec![EffectOperand::Clock],
            Self::SetInstanceFrontier { .. } => smallvec![EffectOperand::InstanceFrontier],
            Self::SetEventSequence { .. } => smallvec![EffectOperand::EventSequenceFrontier],
            Self::SetQueueSequence { .. } => smallvec![EffectOperand::QueueSequenceFrontier],
            Self::SetTopologyEpoch { .. } => smallvec![EffectOperand::TopologyEpoch],
            Self::ScheduleEvent { event, .. } | Self::ConsumeEvent { event, .. } => {
                smallvec![EffectOperand::Event(event.clone())]
            }
            Self::JournalCompactEventSequence { range, .. } => {
                smallvec![EffectOperand::CompactEventSequence(*range)]
            }
            Self::ApplyResourceBundle { operation, .. } => {
                let mut operands = smallvec![
                    EffectOperand::ResourceAdvanceFrontier,
                    EffectOperand::ResourceAllocationFrontier,
                ];
                operands.extend(
                    operation
                        .touched_resource_ids()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .map(EffectOperand::Resource),
                );
                operands.extend(
                    operation
                        .allocation_mapping_endpoints()
                        .map(|(allocation, _, _)| allocation)
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .map(EffectOperand::AllocationOwner),
                );
                operands
            }
            Self::RecordStartedAllocation { report, .. } => {
                smallvec![EffectOperand::StartedAllocation(
                    report.instance,
                    report.operation_index,
                )]
            }
            Self::RecordCompletedAllocation { report, .. } => {
                smallvec![EffectOperand::CompletedAllocation(
                    report.instance,
                    report.operation_index,
                )]
            }
            Self::EditInstance(edit) => smallvec![EffectOperand::Instance(edit.instance)],
            Self::EditReady(edit) => smallvec![EffectOperand::Ready(edit.instance)],
            Self::EditRunning(edit) => smallvec![EffectOperand::Running(edit.instance)],
            Self::EditCursor(edit) => smallvec![EffectOperand::Cursor(edit.cursor)],
            Self::EditStructuralFamily { edit, .. } => {
                smallvec![EffectOperand::StructuralFamily(*edit.key())]
            }
            Self::EditStructuralFallback { edit, .. } => {
                smallvec![EffectOperand::StructuralFallback(*edit.key())]
            }
            Self::EditStructuralCompletionTable { edit, .. } => {
                smallvec![EffectOperand::StructuralCompletionTable(*edit.key())]
            }
            Self::EditStructuralRecurrence { edit, .. } => {
                smallvec![EffectOperand::StructuralRecurrence(edit.key().clone())]
            }
            Self::EditStructuralLifecycle { edit, .. } => {
                smallvec![EffectOperand::StructuralLifecycle(edit.instance())]
            }
            Self::EditStructuralContinuation { edit, .. } => {
                smallvec![EffectOperand::StructuralContinuation(edit.instance())]
            }
            Self::EditStructuralStickyBinding { edit, .. } => {
                smallvec![EffectOperand::StructuralStickyBinding(edit.key().clone())]
            }
            Self::EditOwnership(edit) => smallvec![EffectOperand::Ownership(edit.key.clone())],
            Self::EditBatchFormation(edit) => smallvec![EffectOperand::BatchFormation(edit.key)],
            Self::EditBatchCompletionAnchor(edit) => {
                smallvec![EffectOperand::BatchCompletionAnchor(edit.key)]
            }
            Self::EditBatchCompletionIssuance(edit) => {
                smallvec![EffectOperand::BatchCompletionIssuance(edit.key)]
            }
            Self::EditBatchCompletionDependency(edit) => {
                smallvec![EffectOperand::BatchCompletionDependency(edit.key)]
            }
            Self::EditResourceBinding(edit) => {
                smallvec![EffectOperand::ResourceBinding(edit.key.clone())]
            }
            Self::EditInstanceBinding(edit) => {
                smallvec![EffectOperand::InstanceBinding(edit.instance)]
            }
            Self::EditQecProcess(edit) => smallvec![EffectOperand::QecProcess(edit.job)],
            Self::EditQecBufferToken { edit, .. } => {
                smallvec![EffectOperand::QecBufferToken(*edit.key())]
            }
            Self::RecordDiagnosticBoundary { reason, .. } => {
                smallvec![EffectOperand::DiagnosticBoundary(reason.clone())]
            }
            Self::ApplyAccounting { .. } => smallvec![EffectOperand::AccountingLedger],
            Self::ApplyTrace { .. } => smallvec![EffectOperand::TraceSink],
        }
    }

    /// Canonical dependency metadata for this typed effect.
    ///
    /// Component closure, the independent shadow validator, and future native
    /// lowering all consume this one declaration.  An operand is guarded by
    /// its exact before value and may be replaced only by the declared write.
    fn accesses(&self) -> Vec<EffectAccess> {
        self.dependency_operands()
            .into_iter()
            .flat_map(|operand| {
                [
                    EffectAccess::new(operand.clone(), EffectAccessKind::Read),
                    EffectAccess::new(operand, EffectAccessKind::Write),
                ]
            })
            .collect()
    }

    fn guards(&self) -> Vec<EffectGuard> {
        self.dependency_operands()
            .into_iter()
            .map(EffectGuard::BeforeValue)
            .collect()
    }

    pub(crate) fn partition(&self) -> EffectPartition {
        match self {
            Self::DeclareCanonicalLifecycleSpan { .. } => EffectPartition::Authority,
            Self::MoveSchedulerChoice { .. } => EffectPartition::Authority,
            Self::SetTime { .. } | Self::SetInstanceFrontier { .. } | Self::EditInstance(_) => {
                EffectPartition::Materialization
            }
            Self::SetEventSequence { .. } => EffectPartition::Authority,
            Self::SetQueueSequence { .. } | Self::EditReady(_) => EffectPartition::Policy,
            Self::SetTopologyEpoch { .. }
            | Self::ScheduleEvent { .. }
            | Self::ConsumeEvent { .. }
            | Self::JournalCompactEventSequence { .. } => EffectPartition::Event,
            Self::ApplyResourceBundle { .. }
            | Self::RecordStartedAllocation { .. }
            | Self::RecordCompletedAllocation { .. }
            | Self::EditRunning(_)
            | Self::EditOwnership(_)
            | Self::EditResourceBinding(_)
            | Self::EditInstanceBinding(_) => EffectPartition::Resource,
            Self::EditBatchFormation(_)
            | Self::EditBatchCompletionAnchor(_)
            | Self::EditBatchCompletionIssuance(_)
            | Self::EditBatchCompletionDependency(_) => EffectPartition::Batch,
            Self::EditQecProcess(_) | Self::EditQecBufferToken { .. } => EffectPartition::Qec,
            Self::EditCursor(_) => EffectPartition::CursorProgress,
            Self::EditStructuralFamily { .. }
            | Self::EditStructuralFallback { .. }
            | Self::EditStructuralCompletionTable { .. }
            | Self::EditStructuralRecurrence { .. }
            | Self::EditStructuralLifecycle { .. }
            | Self::EditStructuralContinuation { .. }
            | Self::EditStructuralStickyBinding { .. } => EffectPartition::Structural,
            Self::RecordDiagnosticBoundary { .. }
            | Self::ApplyAccounting { .. }
            | Self::ApplyTrace { .. } => EffectPartition::Observability,
        }
    }

    pub(crate) fn surface(&self) -> EffectSurface {
        match self {
            Self::DeclareCanonicalLifecycleSpan { .. } => EffectSurface::CanonicalLifecycleSpans,
            Self::MoveSchedulerChoice { .. } => EffectSurface::SchedulerChoiceAuthority,
            Self::SetTime { .. } => EffectSurface::Time,
            Self::SetInstanceFrontier { .. } => EffectSurface::InstanceFrontier,
            Self::SetEventSequence { .. } => EffectSurface::EventSequence,
            Self::SetQueueSequence { .. } => EffectSurface::QueueSequence,
            Self::SetTopologyEpoch { .. } => EffectSurface::TopologyEpoch,
            Self::ScheduleEvent { .. } => EffectSurface::ScheduledEvents,
            Self::ConsumeEvent { .. } => EffectSurface::ConsumedEvents,
            Self::JournalCompactEventSequence { .. } => EffectSurface::CompactEventSequences,
            Self::ApplyResourceBundle { .. } => EffectSurface::ResourceOperations,
            Self::RecordStartedAllocation { .. } => EffectSurface::StartedAllocations,
            Self::RecordCompletedAllocation { .. } => EffectSurface::CompletedAllocations,
            Self::EditInstance(_) => EffectSurface::Instances,
            Self::EditReady(_) => EffectSurface::Ready,
            Self::EditRunning(_) => EffectSurface::Running,
            Self::EditCursor(_) => EffectSurface::Cursors,
            Self::EditStructuralFamily { .. } => EffectSurface::StructuralFamilies,
            Self::EditStructuralFallback { .. } => EffectSurface::StructuralFallbacks,
            Self::EditStructuralCompletionTable { .. } => EffectSurface::StructuralCompletionTables,
            Self::EditStructuralRecurrence { .. } => EffectSurface::StructuralRecurrences,
            Self::EditStructuralLifecycle { .. } => EffectSurface::StructuralLifecycles,
            Self::EditStructuralContinuation { .. } => EffectSurface::StructuralContinuations,
            Self::EditStructuralStickyBinding { .. } => EffectSurface::StructuralStickyBindings,
            Self::EditOwnership(_) => EffectSurface::Ownerships,
            Self::EditBatchFormation(_) => EffectSurface::BatchFormations,
            Self::EditBatchCompletionAnchor(_) => EffectSurface::BatchCompletionAnchors,
            Self::EditBatchCompletionIssuance(_) => EffectSurface::BatchCompletionIssuances,
            Self::EditBatchCompletionDependency(_) => EffectSurface::BatchCompletionDependencies,
            Self::EditResourceBinding(_) => EffectSurface::ResourceBindings,
            Self::EditInstanceBinding(_) => EffectSurface::InstanceBindings,
            Self::EditQecProcess(_) => EffectSurface::QecProcesses,
            Self::EditQecBufferToken { .. } => EffectSurface::QecBufferTokens,
            Self::RecordDiagnosticBoundary { .. } => EffectSurface::Diagnostics,
            Self::ApplyAccounting { .. } => EffectSurface::Accounting,
            Self::ApplyTrace { .. } => EffectSurface::Trace,
        }
    }

    pub(crate) fn inverse(&self) -> Self {
        match self {
            Self::DeclareCanonicalLifecycleSpan {
                ordinal,
                span,
                direction,
            } => Self::DeclareCanonicalLifecycleSpan {
                ordinal: *ordinal,
                span: span.clone(),
                direction: direction.inverse(),
            },
            Self::MoveSchedulerChoice { steps, direction } => Self::MoveSchedulerChoice {
                steps: *steps,
                direction: direction.inverse(),
            },
            Self::SetTime { change } => Self::SetTime {
                change: ValueChange::new(change.after, change.before),
            },
            Self::SetInstanceFrontier { change } => Self::SetInstanceFrontier {
                change: ValueChange::new(change.after, change.before),
            },
            Self::SetEventSequence { change } => Self::SetEventSequence {
                change: ValueChange::new(change.after, change.before),
            },
            Self::SetQueueSequence { change } => Self::SetQueueSequence {
                change: ValueChange::new(change.after, change.before),
            },
            Self::SetTopologyEpoch { change } => Self::SetTopologyEpoch {
                change: ValueChange::new(change.after, change.before),
            },
            Self::ScheduleEvent { event, change } => Self::ScheduleEvent {
                event: event.clone(),
                change: ValueChange::new(change.after, change.before),
            },
            Self::ConsumeEvent { event, change } => Self::ConsumeEvent {
                event: event.clone(),
                change: ValueChange::new(change.after, change.before),
            },
            Self::JournalCompactEventSequence { range, direction } => {
                Self::JournalCompactEventSequence {
                    range: *range,
                    direction: direction.inverse(),
                }
            }
            Self::ApplyResourceBundle {
                operation,
                direction,
            } => Self::ApplyResourceBundle {
                operation: operation.clone(),
                direction: direction.inverse(),
            },
            Self::RecordStartedAllocation { report, direction } => Self::RecordStartedAllocation {
                report: report.clone(),
                direction: direction.inverse(),
            },
            Self::RecordCompletedAllocation { report, direction } => {
                Self::RecordCompletedAllocation {
                    report: report.clone(),
                    direction: direction.inverse(),
                }
            }
            Self::EditInstance(edit) => Self::EditInstance(InstanceEdit {
                instance: edit.instance,
                before: edit.after.clone(),
                after: edit.before.clone(),
            }),
            Self::EditReady(edit) => Self::EditReady(ReadyEdit {
                instance: edit.instance,
                before: edit.after.clone(),
                after: edit.before.clone(),
            }),
            Self::EditRunning(edit) => Self::EditRunning(Box::new(RunningEdit {
                instance: edit.instance,
                before: edit.after.clone(),
                after: edit.before.clone(),
            })),
            Self::EditCursor(edit) => Self::EditCursor(CursorEdit {
                cursor: edit.cursor,
                before: edit.after.clone(),
                after: edit.before.clone(),
            }),
            Self::EditStructuralFamily { edit, direction } => Self::EditStructuralFamily {
                edit: edit.clone(),
                direction: direction.inverse(),
            },
            Self::EditStructuralFallback { edit, direction } => Self::EditStructuralFallback {
                edit: edit.clone(),
                direction: direction.inverse(),
            },
            Self::EditStructuralCompletionTable { edit, direction } => {
                Self::EditStructuralCompletionTable {
                    edit: edit.clone(),
                    direction: direction.inverse(),
                }
            }
            Self::EditStructuralRecurrence { edit, direction } => Self::EditStructuralRecurrence {
                edit: edit.clone(),
                direction: direction.inverse(),
            },
            Self::EditStructuralLifecycle { edit, direction } => Self::EditStructuralLifecycle {
                edit: edit.clone(),
                direction: direction.inverse(),
            },
            Self::EditStructuralContinuation { edit, direction } => {
                Self::EditStructuralContinuation {
                    edit: edit.clone(),
                    direction: direction.inverse(),
                }
            }
            Self::EditStructuralStickyBinding { edit, direction } => {
                Self::EditStructuralStickyBinding {
                    edit: edit.clone(),
                    direction: direction.inverse(),
                }
            }
            Self::EditOwnership(edit) => Self::EditOwnership(OwnershipEdit {
                key: edit.key.clone(),
                before: edit.after.clone(),
                after: edit.before.clone(),
            }),
            Self::EditBatchFormation(edit) => {
                Self::EditBatchFormation(Box::new(BatchFormationEdit {
                    key: edit.key,
                    before: edit.after.clone(),
                    after: edit.before.clone(),
                }))
            }
            Self::EditBatchCompletionAnchor(edit) => {
                Self::EditBatchCompletionAnchor(Box::new(BatchCompletionAnchorEdit {
                    key: edit.key,
                    before: edit.after.clone(),
                    after: edit.before.clone(),
                }))
            }
            Self::EditBatchCompletionIssuance(edit) => {
                Self::EditBatchCompletionIssuance(Box::new(BatchCompletionIssuanceEdit {
                    key: edit.key,
                    before: edit.after.clone(),
                    after: edit.before.clone(),
                }))
            }
            Self::EditBatchCompletionDependency(edit) => {
                Self::EditBatchCompletionDependency(Box::new(BatchCompletionDependencyEdit {
                    key: edit.key,
                    before: edit.after.clone(),
                    after: edit.before.clone(),
                }))
            }
            Self::EditResourceBinding(edit) => Self::EditResourceBinding(ResourceBindingEdit {
                key: edit.key.clone(),
                before: edit.after,
                after: edit.before,
            }),
            Self::EditInstanceBinding(edit) => Self::EditInstanceBinding(InstanceBindingEdit {
                instance: edit.instance,
                before: edit.after,
                after: edit.before,
            }),
            Self::EditQecProcess(edit) => Self::EditQecProcess(Box::new(QecProcessEdit {
                job: edit.job,
                process: edit.process,
                identity: edit.identity.clone(),
                phase: edit.phase,
                transition: edit.transition,
                retry_attempt: edit.retry_attempt,
                decoder_lane: edit.decoder_lane,
                round_detection: edit.round_detection.clone(),
                decode_request: edit.decode_request.clone(),
                before: edit.after.clone(),
                after: edit.before.clone(),
            })),
            Self::EditQecBufferToken { edit, direction } => Self::EditQecBufferToken {
                edit: edit.clone(),
                direction: direction.inverse(),
            },
            Self::RecordDiagnosticBoundary { reason, direction } => {
                Self::RecordDiagnosticBoundary {
                    reason: reason.clone(),
                    direction: direction.inverse(),
                }
            }
            Self::ApplyAccounting { delta, direction } => Self::ApplyAccounting {
                delta: delta.clone(),
                direction: direction.inverse(),
            },
            Self::ApplyTrace { delta, direction } => Self::ApplyTrace {
                delta: delta.clone(),
                direction: direction.inverse(),
            },
        }
    }

    pub(super) fn inverse_declaration(&self) -> EffectInverse {
        match self {
            Self::ApplyResourceBundle { .. }
            | Self::RecordStartedAllocation { .. }
            | Self::RecordCompletedAllocation { .. }
            | Self::EditQecBufferToken { .. }
            | Self::DeclareCanonicalLifecycleSpan { .. }
            | Self::JournalCompactEventSequence { .. }
            | Self::EditStructuralFamily { .. }
            | Self::EditStructuralFallback { .. }
            | Self::EditStructuralCompletionTable { .. }
            | Self::EditStructuralRecurrence { .. }
            | Self::EditStructuralLifecycle { .. }
            | Self::EditStructuralContinuation { .. }
            | Self::EditStructuralStickyBinding { .. }
            | Self::RecordDiagnosticBoundary { .. }
            | Self::ApplyAccounting { .. }
            | Self::ApplyTrace { .. } => EffectInverse::DirectionSwap,
            _ => EffectInverse::EndpointSwap,
        }
    }

    pub(super) fn accounting_and_trace(&self) -> (AccountingEffect, TraceEffect) {
        match self {
            Self::ApplyAccounting { .. } => (AccountingEffect::Update, TraceEffect::Preserve),
            Self::ApplyTrace { .. } => (AccountingEffect::Preserve, TraceEffect::Update),
            _ => (AccountingEffect::Preserve, TraceEffect::Preserve),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EffectDeclaration {
    pub(super) id: EffectInstructionId,
    pub(super) partition: EffectPartition,
    pub(super) accesses: Vec<EffectAccess>,
    pub(super) guards: Vec<EffectGuard>,
    pub(super) order_after: Vec<EffectInstructionId>,
    pub(super) inverse: Option<EffectInverse>,
    pub(super) accounting: Option<AccountingEffect>,
    pub(super) trace: Option<TraceEffect>,
    pub(super) failure_points: Vec<EffectFailurePoint>,
}

impl EffectDeclaration {
    pub(super) fn lower(
        id: EffectInstructionId,
        effect: &EffectInstruction,
        predecessor: Option<EffectInstructionId>,
    ) -> Self {
        let (accounting, trace) = effect.accounting_and_trace();
        Self {
            id,
            partition: effect.partition(),
            accesses: effect.accesses(),
            guards: effect.guards(),
            order_after: predecessor.into_iter().collect(),
            inverse: Some(effect.inverse_declaration()),
            accounting: Some(accounting),
            trace: Some(trace),
            failure_points: vec![
                EffectFailurePoint::Preflight,
                EffectFailurePoint::Commit,
                EffectFailurePoint::Rollback,
            ],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EffectProgram {
    pub(super) boundary: BoundaryReason,
    pub(super) diagnostic_boundaries: Vec<BoundaryReason>,
    pub(super) effects: Vec<EffectInstruction>,
    pub(super) declarations: Vec<ShapeHandle>,
    pub(super) declared_surfaces: BTreeSet<EffectSurface>,
    pub(super) opaque_surfaces: Vec<EffectSurface>,
    pub(super) dense_bindings: DenseBindingList,
    pub(super) dense_bindings_complete: bool,
}

impl EffectProgram {
    pub(crate) fn effects(&self) -> &[EffectInstruction] {
        &self.effects
    }

    pub(crate) fn opaque_surfaces(&self) -> &[EffectSurface] {
        &self.opaque_surfaces
    }
}
