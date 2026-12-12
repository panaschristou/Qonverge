#[cfg(test)]
use super::{record_delta_merge_footprint, DeltaMergeFootprint};
use super::{BoundaryReason, EngineV2Error, SchedulerState, TransitionDelta};

pub(super) fn has_effects(delta: &TransitionDelta) -> bool {
    delta.time.is_some()
        || delta.sequence.is_some()
        || delta.queue_sequence.is_some()
        || delta.topology_epoch.is_some()
        || !delta.scheduled.is_empty()
        || !delta.consumed.is_empty()
        || !delta.compact_event_sequences.is_empty()
        || !delta.resource_operations.is_empty()
        || !delta.started.is_empty()
        || !delta.completed.is_empty()
        || !delta.instances.is_empty()
        || !delta.ready.is_empty()
        || !delta.running.is_empty()
        || !delta.cursors.is_empty()
        || !delta.ownerships.is_empty()
        || !delta.batch_formations.is_empty()
        || !delta.batch_completion_anchors.is_empty()
        || !delta.batch_completion_issuances.is_empty()
        || !delta.batch_completion_dependencies.is_empty()
        || !delta.resource_bindings.is_empty()
        || !delta.instance_bindings.is_empty()
        || !delta.structural_families.is_empty()
        || !delta.structural_fallbacks.is_empty()
        || !delta.structural_completion_tables.is_empty()
        || !delta.structural_recurrences.is_empty()
        || !delta.structural_lifecycles.is_empty()
        || !delta.structural_continuations.is_empty()
        || !delta.structural_sticky_bindings.is_empty()
        || !delta.qec_processes.is_empty()
        || !delta.qec_buffer_tokens.is_empty()
        || delta.accounting.elapsed.raw() != 0
}

pub(super) fn action_delta(reason: BoundaryReason) -> TransitionDelta {
    TransitionDelta {
        boundary: reason.clone(),
        diagnostic_boundaries: vec![reason],
        ..TransitionDelta::default()
    }
}

pub(super) fn action_delta_into(delta: &mut TransitionDelta, reason: BoundaryReason) {
    delta.reset_reusing_storage();
    delta.boundary = reason.clone();
    delta.diagnostic_boundaries.push(reason);
}

pub(super) fn rollback_error(
    state: &mut SchedulerState,
    delta: &TransitionDelta,
    error: EngineV2Error,
    phase: &'static str,
) -> EngineV2Error {
    if !has_effects(delta) {
        return error;
    }
    match state.revert_known_applied_delta(delta) {
        Ok(()) => error,
        Err(rollback) => EngineV2Error::KernelInvariant {
            phase,
            message: format!("transition failed ({error}); rollback also failed ({rollback})"),
        },
    }
}

pub(super) fn prepared_admission_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "prepared-admission",
        message: message.into(),
    }
}

#[cfg(test)]
pub(super) fn prepared_completion_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "prepared-completion",
        message: message.into(),
    }
}

#[cfg(test)]
pub(super) fn prepared_materialization_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "prepared-materialization",
        message: message.into(),
    }
}

pub(super) fn prepared_kernel_transaction_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "prepared-kernel-transaction",
        message: message.into(),
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) enum JournalCommitKind {
    Apply,
    Prepared,
    AlreadyApplied,
}

#[cfg(test)]
pub(super) fn record_journal_commit(kind: JournalCommitKind, merged: bool) {
    let mut footprint = DeltaMergeFootprint {
        journal_first_assignments: u64::from(!merged),
        journal_merge_appends: u64::from(merged),
        ..DeltaMergeFootprint::default()
    };
    match kind {
        JournalCommitKind::Apply => footprint.journal_apply_and_append_commits = 1,
        JournalCommitKind::Prepared => footprint.journal_prepared_and_append_commits = 1,
        JournalCommitKind::AlreadyApplied => {
            footprint.journal_append_applied_commits = 1;
            footprint.journal_nested_merge_appends = u64::from(merged);
        }
    }
    record_delta_merge_footprint(footprint);
}

#[cfg(test)]
pub(super) fn record_reusing_first_assignment() {
    record_delta_merge_footprint(DeltaMergeFootprint {
        reusing_first_assignments: 1,
        ..DeltaMergeFootprint::default()
    });
}
