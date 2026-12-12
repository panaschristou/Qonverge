use super::super::super::{
    BoundaryReason, CursorState, EngineV2Error, EventPayload, ScheduledEvent, SchedulerState,
    TransitionDelta,
};
use super::super::reusable::{
    apply_completion_and_append as apply_completion_reusing_and_append,
    apply_materialization_and_append as apply_materialization_reusing_and_append,
};
use super::super::{
    action_delta, apply_and_append, apply_completion_and_append, apply_materialization_and_append,
    completion, materialization, topology, BoundaryJournal, CompactCompletionInstanceEndpoint,
    CompactCompletionRunningEndpoint, ReusableKernelExecution,
};
use super::batch_timeout;
use crate::engine_v2::ir::MaterializationAction;

pub(super) fn apply_event_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    event: ScheduledEvent,
    mut execution: Option<&mut ReusableKernelExecution>,
) -> Result<(), EngineV2Error> {
    let completion = matches!(event.payload, EventPayload::Complete(_));
    let materialization = matches!(event.payload, EventPayload::Materialize(_));
    if completion {
        if let Some(execution) = execution.as_deref_mut() {
            apply_completion_event_into_compact_accounting(
                state,
                event,
                &mut execution.completion,
                &mut execution.completion_instance,
                &mut execution.completion_running,
                &mut execution.completion_accounting,
                &mut execution.completion_qec_process,
            )?;
            return apply_completion_reusing_and_append(
                state,
                journal,
                &mut execution.completion,
                &mut execution.completion_instance,
                &mut execution.completion_running,
                &mut execution.completion_accounting,
                &mut execution.completion_qec_process,
                &mut execution.compact_completion,
            );
        }
    }
    if materialization {
        if let Some(execution) = execution {
            if let Some(cursor_scratch) = journal.cursor_scratch() {
                #[cfg(test)]
                let action_scratch =
                    if super::super::reusable::materialization_action_reuse_control_enabled() {
                        None
                    } else {
                        Some(&mut execution.materialization_action)
                    };
                #[cfg(not(test))]
                let action_scratch = Some(&mut execution.materialization_action);
                apply_materialization_event_into_reusing_cursor(
                    state,
                    event,
                    cursor_scratch,
                    action_scratch,
                    &mut execution.materialization,
                )?;
            } else {
                apply_materialization_event_into(state, event, &mut execution.materialization)?;
            }
            return apply_materialization_reusing_and_append(
                state,
                journal,
                &mut execution.materialization,
                &mut execution.compact_materialization,
            );
        }
    }
    let delta = apply_event(state, event)?;
    if completion {
        apply_completion_and_append(state, journal, delta)
    } else if materialization {
        apply_materialization_and_append(state, journal, delta)
    } else {
        apply_and_append(state, journal, delta)
    }
}

pub(in crate::engine_v2::scheduler::kernel) fn apply_event(
    state: &SchedulerState,
    event: ScheduledEvent,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut delta = match &event.payload {
        EventPayload::Topology(transition) => topology::apply(state, transition)?,
        EventPayload::Complete(instance) => completion::complete(state, *instance)?,
        EventPayload::Materialize(instance) => materialization::instance(state, *instance)?,
        EventPayload::Retry(job) => materialization::retry(state, *job)?,
        EventPayload::Arrive(job) => materialization::arrival(state, *job)?,
        EventPayload::BatchTimeout(timeout) => batch_timeout(state, *timeout)?,
        EventPayload::Dispatch(_) | EventPayload::AccountingCheckpoint => {
            action_delta(BoundaryReason::Event(event.key.phase))
        }
    };
    decorate_event_delta(&mut delta, event);
    Ok(delta)
}

pub(in crate::engine_v2::scheduler::kernel) fn apply_materialization_event_into(
    state: &SchedulerState,
    event: ScheduledEvent,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let EventPayload::Materialize(instance) = event.payload else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "caller-owned materialization planner received a different event".to_string(),
        });
    };
    materialization::instance_into(state, instance, delta)?;
    decorate_event_delta(delta, event);
    Ok(())
}

fn apply_materialization_event_into_reusing_cursor(
    state: &SchedulerState,
    event: ScheduledEvent,
    cursor_scratch: &mut Option<CursorState>,
    action_scratch: Option<&mut MaterializationAction>,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let EventPayload::Materialize(instance) = event.payload else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "caller-owned materialization planner received a different event".to_string(),
        });
    };
    materialization::instance_into_reusing_cursor(
        state,
        instance,
        cursor_scratch,
        action_scratch,
        delta,
    )?;
    decorate_event_delta(delta, event);
    Ok(())
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) fn apply_completion_event_into(
    state: &SchedulerState,
    event: ScheduledEvent,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let EventPayload::Complete(instance) = event.payload else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "completion",
            message: "caller-owned completion planner received a different event".to_string(),
        });
    };
    completion::complete_into(state, instance, delta)?;
    decorate_event_delta(delta, event);
    Ok(())
}

pub(in crate::engine_v2::scheduler::kernel) fn apply_completion_event_into_compact_accounting(
    state: &SchedulerState,
    event: ScheduledEvent,
    delta: &mut TransitionDelta,
    instance_endpoint: &mut Option<CompactCompletionInstanceEndpoint>,
    running_endpoint: &mut Option<CompactCompletionRunningEndpoint>,
    completed_record: &mut Option<crate::engine_v2::accounting::CompletedRecordAccounting>,
    prepared_qec_process: &mut Option<crate::engine_v2::qec::PreparedQecProcessEdit>,
) -> Result<(), EngineV2Error> {
    let EventPayload::Complete(instance) = event.payload else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "completion",
            message: "compact completion planner received a different event".to_string(),
        });
    };
    completion::complete_into_compact_accounting(
        state,
        instance,
        delta,
        instance_endpoint,
        running_endpoint,
        completed_record,
        prepared_qec_process,
    )?;
    decorate_event_delta(delta, event);
    Ok(())
}

fn decorate_event_delta(delta: &mut TransitionDelta, event: ScheduledEvent) {
    let random_draws = delta
        .diagnostic_reasons()
        .into_iter()
        .filter(|reason| **reason == BoundaryReason::RandomDraw)
        .count();
    delta.boundary = BoundaryReason::Event(event.key.phase);
    delta.diagnostic_boundaries.clear();
    delta.diagnostic_boundaries.push(delta.boundary.clone());
    delta.diagnostic_boundaries.extend(std::iter::repeat_n(
        BoundaryReason::RandomDraw,
        random_draws,
    ));
    delta.consumed.push(event);
}
