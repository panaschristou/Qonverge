use super::super::{
    BoundaryReason, EventPayload, EventPhase, InstanceId, InstanceStatus, SchedulerState,
    SequenceId, TransitionDelta,
};

#[derive(Clone, Copy)]
pub(in crate::engine_v2::scheduler) struct SealedMaterializationReceipt {
    completion: InstanceId,
}

pub(super) fn prepared_materialization_receipt(
    state: &SchedulerState,
    delta: &TransitionDelta,
) -> Option<SealedMaterializationReceipt> {
    if !is_prepared_materialization_shape(state, delta) {
        return None;
    }
    let [event] = delta.consumed.as_slice() else {
        unreachable!("the exhaustive materialization guard proved one consumed event");
    };
    let EventPayload::Materialize(completion) = event.payload else {
        unreachable!("the exhaustive materialization guard proved a materialization event");
    };
    Some(SealedMaterializationReceipt { completion })
}

impl SealedMaterializationReceipt {
    pub(in crate::engine_v2::scheduler) const fn completion(self) -> InstanceId {
        self.completion
    }

    pub(in crate::engine_v2::scheduler) fn validates_extraction(
        self,
        delta: &TransitionDelta,
    ) -> bool {
        matches!(
            delta.consumed.as_slice(),
            [event]
                if matches!(
                    event.payload,
                    EventPayload::Materialize(completion) if completion == self.completion
                )
        ) && delta.instance_frontier.is_some()
            && delta.sequence.is_some()
            && !delta.ready.is_empty()
            && !delta.cursors.is_empty()
    }
}

pub(super) fn is_prepared_materialization_shape(
    state: &SchedulerState,
    delta: &TransitionDelta,
) -> bool {
    #[cfg(test)]
    if generic_materialization_control_enabled() {
        return false;
    }
    let TransitionDelta {
        boundary,
        diagnostic_boundaries,
        canonical_lifecycle_spans,
        scheduler_choice_authority: _,
        time,
        instance_frontier,
        sequence,
        queue_sequence,
        topology_epoch,
        scheduled,
        consumed,
        compact_event_sequences,
        resource_operations,
        started,
        completed,
        instances,
        ready,
        running,
        cursors,
        structural_families,
        structural_fallbacks,
        structural_completion_tables,
        structural_recurrences,
        structural_lifecycles,
        structural_continuations,
        structural_sticky_bindings,
        ownerships,
        batch_formations,
        batch_completion_anchors,
        batch_completion_issuances,
        batch_completion_dependencies,
        resource_bindings,
        instance_bindings,
        qec_processes,
        qec_buffer_tokens,
        accounting,
    } = delta;
    let [event] = consumed.as_slice() else {
        return false;
    };
    let EventPayload::Materialize(completed_instance) = &event.payload else {
        return false;
    };
    let Some(instance_frontier) = instance_frontier else {
        return false;
    };
    let Some(sequence) = sequence else {
        return false;
    };
    if instance_frontier.after <= instance_frontier.before
        || sequence.after <= sequence.before
        || ready.is_empty()
        || cursors.is_empty()
    {
        return false;
    }

    let mut next_scheduler_sequence = sequence.before;
    let mut next_public_sequence = queue_sequence.as_ref().map(|change| change.before);
    let mut public_ready_entries = 0_u64;
    for edit in ready {
        let (None, Some(after)) = (&edit.before, &edit.after) else {
            return false;
        };
        if edit.instance != after.instance
            || after.enqueued_at != event.key.at
            || after.queue_sequence != next_scheduler_sequence
        {
            return false;
        }
        let Some(next) = next_scheduler_sequence.0.checked_add(1) else {
            return false;
        };
        next_scheduler_sequence = SequenceId(next);
        if let Some(public_queue) = after.public_queue {
            let Some(expected) = next_public_sequence else {
                return false;
            };
            if public_queue.sequence != expected {
                return false;
            }
            let Some(next) = expected.0.checked_add(1) else {
                return false;
            };
            next_public_sequence = Some(SequenceId(next));
            public_ready_entries += 1;
        }
    }
    if next_scheduler_sequence != sequence.after
        || match queue_sequence {
            Some(change) => public_ready_entries == 0 || next_public_sequence != Some(change.after),
            None => public_ready_entries != 0,
        }
    {
        return false;
    }

    let instance_edits_are_self_identifying = instances.iter().all(|edit| {
        edit.before
            .as_ref()
            .is_none_or(|runtime| runtime.id == edit.instance)
            && edit
                .after
                .as_ref()
                .is_none_or(|runtime| runtime.id == edit.instance)
    });
    let consumed_completion_is_terminal =
        state
            .instances
            .0
            .get(completed_instance)
            .is_some_and(|runtime| {
                matches!(
                    runtime.status,
                    InstanceStatus::Completed | InstanceStatus::Failed
                )
            });

    boundary == &BoundaryReason::Event(EventPhase::Materialization)
        && diagnostic_boundaries.as_slice() == std::slice::from_ref(boundary)
        && event.key.phase == EventPhase::Materialization
        && event.key.at == state.now
        && delta.scheduler_choice_authority_steps().ok() == Some(1)
        && canonical_lifecycle_spans.is_empty()
        && time.is_none()
        && topology_epoch.is_none()
        && scheduled.is_empty()
        && compact_event_sequences.is_empty()
        && resource_operations.is_empty()
        && started.is_empty()
        && completed.is_empty()
        && running.is_empty()
        && cursors
            .iter()
            .all(|edit| edit.before.is_some() && edit.after.is_some())
        && structural_families.is_empty()
        && structural_fallbacks.is_empty()
        && structural_completion_tables.is_empty()
        && structural_recurrences.is_empty()
        && structural_lifecycles.is_empty()
        && structural_continuations.is_empty()
        && structural_sticky_bindings.is_empty()
        && ownerships.is_empty()
        && batch_formations.is_empty()
        && batch_completion_anchors.is_empty()
        && batch_completion_issuances.is_empty()
        && batch_completion_dependencies.is_empty()
        && resource_bindings.is_empty()
        && instance_bindings.is_empty()
        && qec_processes.is_empty()
        && qec_buffer_tokens.is_empty()
        && accounting == &Default::default()
        && instance_edits_are_self_identifying
        && consumed_completion_is_terminal
}

#[cfg(test)]
fn generic_materialization_control_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_GENERIC_MATERIALIZATION_CONTROL")
            .is_some_and(|value| value == "1")
    })
}
