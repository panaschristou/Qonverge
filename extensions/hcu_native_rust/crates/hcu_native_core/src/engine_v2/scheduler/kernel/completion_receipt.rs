use super::super::{
    BoundaryReason, EventPayload, EventPhase, InstanceId, InstanceStatus, SchedulerState,
    SequenceId, TransitionDelta,
};
use super::{CompactCompletionInstanceEndpoint, CompactCompletionRunningEndpoint};

pub(in crate::engine_v2::scheduler) struct SealedCompletionReceipt {
    completion: InstanceId,
    scheduled_materialization: Option<InstanceId>,
    consumes_completion: bool,
}

pub(super) enum PreparedCompletionPath {
    Generic,
    Sealed(SealedCompletionReceipt),
}

impl SealedCompletionReceipt {
    pub(in crate::engine_v2::scheduler) const fn completion(&self) -> InstanceId {
        self.completion
    }

    pub(in crate::engine_v2::scheduler) const fn scheduled_materialization(
        &self,
    ) -> Option<InstanceId> {
        self.scheduled_materialization
    }

    pub(in crate::engine_v2::scheduler) const fn consumes_completion(&self) -> bool {
        self.consumes_completion
    }
}

pub(super) fn prepared_completion_path(
    state: &SchedulerState,
    delta: &TransitionDelta,
    planned_instance: Option<&CompactCompletionInstanceEndpoint>,
    planned_running: Option<&CompactCompletionRunningEndpoint>,
) -> Option<PreparedCompletionPath> {
    let prepared_shape = match (planned_instance, planned_running) {
        (None, None) => is_prepared_completion_shape(delta),
        (Some(instance), Some(running)) => {
            is_prepared_compact_completion_shape(delta, instance, running)
        }
        #[cfg(test)]
        (None, Some(running)) => {
            is_prepared_rich_instance_compact_running_completion_shape(delta, running)
        }
        _ => false,
    };
    if !prepared_shape {
        return None;
    }
    #[cfg(test)]
    if sealed_completion_receipt_control_enabled() {
        return Some(PreparedCompletionPath::Generic);
    }
    let [completed] = delta.completed.as_slice() else {
        unreachable!("the prepared completion guard proved one completion report");
    };
    if delta.diagnostic_boundaries.as_slice() != std::slice::from_ref(&delta.boundary)
        || !delta.canonical_lifecycle_spans.is_empty()
        || !delta.compact_event_sequences.is_empty()
        || !delta.instance_bindings.is_empty()
        || delta.scheduler_choice_authority_steps().ok() != Some(1)
    {
        return Some(PreparedCompletionPath::Generic);
    }

    let scheduled_materialization = match delta.scheduled.as_slice() {
        [] if delta.sequence.is_none() => None,
        [event] => {
            let EventPayload::Materialize(instance) = event.payload else {
                return Some(PreparedCompletionPath::Generic);
            };
            let Some(sequence) = delta.sequence.as_ref() else {
                return Some(PreparedCompletionPath::Generic);
            };
            let Some(expected_after) = sequence.before.0.checked_add(1).map(SequenceId) else {
                return Some(PreparedCompletionPath::Generic);
            };
            if sequence.before != state.next_sequence
                || sequence.after != expected_after
                || event.key.sequence != sequence.before
                || event.key.phase != EventPhase::Materialization
                || event.key.at < state.now
            {
                return Some(PreparedCompletionPath::Generic);
            }
            Some(instance)
        }
        _ => return Some(PreparedCompletionPath::Generic),
    };

    let consumes_completion = match delta.consumed.as_slice() {
        [] => false,
        [event]
            if matches!(
                event.payload,
                EventPayload::Complete(instance) if instance == completed.instance
            ) && event.key.phase == EventPhase::Completion
                && event.key.at == state.now =>
        {
            true
        }
        _ => return Some(PreparedCompletionPath::Generic),
    };

    Some(PreparedCompletionPath::Sealed(SealedCompletionReceipt {
        completion: completed.instance,
        scheduled_materialization,
        consumes_completion,
    }))
}

pub(super) fn is_prepared_completion_shape(delta: &TransitionDelta) -> bool {
    let [completed] = delta.completed.as_slice() else {
        return false;
    };
    let [instance] = delta.instances.as_slice() else {
        return false;
    };
    let [running] = delta.running.as_slice() else {
        return false;
    };
    let (Some(instance_before), Some(instance_after)) = (&instance.before, &instance.after) else {
        return false;
    };
    let (Some(running_before), None) = (&running.before, &running.after) else {
        return false;
    };
    is_prepared_completion_common_shape(delta)
        && instance.instance == completed.instance
        && instance_before.id == completed.instance
        && instance_after.id == completed.instance
        && instance_before.status == InstanceStatus::Running
        && matches!(
            instance_after.status,
            InstanceStatus::Completed | InstanceStatus::Failed
        )
        && running.instance == completed.instance
        && running_before.instance == completed.instance
}

fn is_prepared_compact_completion_shape(
    delta: &TransitionDelta,
    instance: &CompactCompletionInstanceEndpoint,
    running: &CompactCompletionRunningEndpoint,
) -> bool {
    let [completed] = delta.completed.as_slice() else {
        return false;
    };
    delta.instances.is_empty()
        && delta.running.is_empty()
        && instance.instance == completed.instance
        && matches!(
            instance.after_status,
            InstanceStatus::Completed | InstanceStatus::Failed
        )
        && running.instance == completed.instance
        && is_prepared_completion_common_shape(delta)
}

#[cfg(test)]
fn is_prepared_rich_instance_compact_running_completion_shape(
    delta: &TransitionDelta,
    running: &CompactCompletionRunningEndpoint,
) -> bool {
    let [completed] = delta.completed.as_slice() else {
        return false;
    };
    let [instance] = delta.instances.as_slice() else {
        return false;
    };
    let (Some(instance_before), Some(instance_after)) = (&instance.before, &instance.after) else {
        return false;
    };
    delta.running.is_empty()
        && instance.instance == completed.instance
        && instance_before.id == completed.instance
        && instance_after.id == completed.instance
        && instance_before.status == InstanceStatus::Running
        && matches!(
            instance_after.status,
            InstanceStatus::Completed | InstanceStatus::Failed
        )
        && running.instance == completed.instance
        && is_prepared_completion_common_shape(delta)
}

fn is_prepared_completion_common_shape(delta: &TransitionDelta) -> bool {
    #[cfg(test)]
    if generic_completion_control_enabled() {
        return false;
    }
    let [completed] = delta.completed.as_slice() else {
        return false;
    };
    let Some(operation_index) = usize::try_from(completed.operation_index).ok() else {
        return false;
    };
    let Some(operation) = delta.resource_operations.get(operation_index) else {
        return false;
    };
    let completion = completed.instance;
    let consumed_matches = delta.consumed.iter().all(
        |event| matches!(event.payload, EventPayload::Complete(instance) if instance == completion),
    );
    delta.boundary == BoundaryReason::Event(EventPhase::Completion)
        && delta
            .diagnostic_boundaries
            .first()
            .is_some_and(|reason| reason == &delta.boundary)
        && delta.time.is_none()
        && delta.instance_frontier.is_none()
        && delta.queue_sequence.is_none()
        && delta.topology_epoch.is_none()
        && delta.started.is_empty()
        && delta.ready.is_empty()
        && delta.cursors.is_empty()
        && delta.ownerships.is_empty()
        && delta.batch_formations.is_empty()
        && delta.batch_completion_anchors.is_empty()
        && delta.batch_completion_issuances.is_empty()
        && delta.batch_completion_dependencies.is_empty()
        && delta.resource_bindings.is_empty()
        && delta.structural_families.is_empty()
        && delta.structural_fallbacks.is_empty()
        && delta.structural_completion_tables.is_empty()
        && delta.structural_recurrences.is_empty()
        && delta.structural_lifecycles.is_empty()
        && delta.structural_continuations.is_empty()
        && delta.structural_sticky_bindings.is_empty()
        && delta.consumed.len() <= 1
        && consumed_matches
        && operation.matches_completion(completion, operation.allocations())
        && delta
            .resource_operations
            .iter()
            .enumerate()
            .all(|(index, operation)| index == operation_index || operation.is_buffer_claim())
        && delta.instance_bindings.len() <= 1
        && delta.instance_bindings.iter().all(|edit| {
            edit.instance == completion && edit.before.is_some() && edit.after.is_none()
        })
}

#[cfg(test)]
fn generic_completion_control_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_GENERIC_COMPLETION_CONTROL")
            .is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
thread_local! {
    static SEALED_COMPLETION_RECEIPT_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn set_sealed_completion_receipt_control_for_test(enabled: bool) {
    SEALED_COMPLETION_RECEIPT_CONTROL.with(|control| control.set(enabled));
}

#[cfg(test)]
fn sealed_completion_receipt_control_enabled() -> bool {
    SEALED_COMPLETION_RECEIPT_CONTROL.with(std::cell::Cell::get)
}
