use std::collections::{BTreeMap, BTreeSet};

use super::super::{
    BatchCompletionAnchorEdit, BatchCompletionIssuanceEdit, BatchFormationEdit, CursorEdit,
    CursorId, EngineV2Error, EventPayload, FaultAction, InstanceBindingEdit, InstanceEdit,
    InstanceId, InstanceStatus, JobId, OwnershipEdit, QecProcessEdit, QecWindowStreamId, ReadyEdit,
    ResourceCatalog, RetryLockPolicy, RetryScope, RunningEdit, RuntimeInstance, ScheduledEvent,
    SequenceId, TopologyChange, TopologyEvent, TransitionDelta,
};

pub(super) struct CompletionRecovery {
    pub(super) sequence: SequenceId,
    pub(super) suppress_default_materialization: bool,
}

pub(super) fn plan_completion_recovery(
    state: &super::super::SchedulerState,
    trigger: &RuntimeInstance,
    completion: &QecProcessEdit,
    delta: &mut TransitionDelta,
    sequence: SequenceId,
) -> Result<CompletionRecovery, EngineV2Error> {
    let Some(action) = completion.resolved_fault_action().cloned() else {
        return Ok(CompletionRecovery {
            sequence,
            suppress_default_materialization: false,
        });
    };
    match action {
        FaultAction::Retry { scope, delay } => {
            plan_retry(state, trigger, completion, scope, delay, delta, sequence)
        }
        FaultAction::FailJob => {
            plan_failed_job(state, trigger, delta)?;
            Ok(CompletionRecovery {
                sequence,
                suppress_default_materialization: true,
            })
        }
        FaultAction::DrainResource {
            resource,
            recovery_at,
        } => {
            let next = schedule(
                delta,
                state.now,
                sequence,
                EventPayload::Topology(TopologyEvent::increment_current(vec![
                    TopologyChange::DrainResource {
                        resource,
                        recovery_at,
                    },
                ])),
            )?;
            Ok(CompletionRecovery {
                sequence: next,
                suppress_default_materialization: false,
            })
        }
        FaultAction::Reroute { transfer } => {
            plan_reroute(state, trigger, transfer, delta, sequence)
        }
    }
}

fn plan_retry(
    state: &super::super::SchedulerState,
    trigger: &RuntimeInstance,
    completion: &QecProcessEdit,
    scope: RetryScope,
    delay: super::super::DurationTick,
    delta: &mut TransitionDelta,
    sequence: SequenceId,
) -> Result<CompletionRecovery, EngineV2Error> {
    let process = state
        .program
        .qec_process(completion.process)
        .ok_or_else(|| recovery_invariant("retry has no immutable QEC process authority"))?;
    let policy = process
        .profile
        .fault_policy
        .retry_policy()
        .ok_or_else(|| recovery_invariant("retry action has no retry policy"))?;
    if policy.scope() != scope || policy.delay() != delay {
        return Err(recovery_invariant(
            "resolved retry action diverges from its immutable policy",
        ));
    }
    let current_attempt = completion.identity.attempt.max(
        completion
            .after
            .as_ref()
            .map_or(completion.identity.attempt, |state| state.attempt),
    );
    if policy.next_attempt(current_attempt)?.is_none() {
        plan_failed_job(state, trigger, delta)?;
        return Ok(CompletionRecovery {
            sequence,
            suppress_default_materialization: true,
        });
    }

    let retry_edit = state.qec.plan_retry_after(&state.program, completion)?;
    let retry_attempt = retry_edit
        .retry_attempt
        .ok_or_else(|| recovery_invariant("QEC retry edit has no attempt identity"))?;
    let cursor_id = cursor_id(trigger.identity.job);
    let before_cursor = state
        .cursors
        .0
        .get(&cursor_id)
        .cloned()
        .ok_or_else(|| recovery_invariant("retry has no active cursor"))?;
    let mut after_cursor = before_cursor.clone();
    let action = match scope {
        RetryScope::CurrentOperation => after_cursor.retry_current_operation(
            &state.program,
            trigger.id,
            policy.max_attempts(),
        )?,
        RetryScope::FullSegment => after_cursor.retry_segment(&state.program, trigger.id)?,
        RetryScope::FullJob => after_cursor.retry_job(&state.program, policy.max_attempts())?,
    };
    if action.attempt != retry_attempt || !action.cancelled.contains(&trigger.id) {
        return Err(recovery_invariant(
            "cursor and QEC retry authorities selected different attempts or scopes",
        ));
    }

    let mut projected_resources = projected_resources(state, delta)?;
    let terminal = terminalize_instances(
        state,
        trigger.id,
        &action.cancelled,
        false,
        true,
        &mut projected_resources,
        delta,
    )?;
    delta.cursors.push(CursorEdit {
        cursor: cursor_id,
        before: Some(before_cursor),
        after: Some(after_cursor),
    });
    delta.qec_processes.push(retry_edit);

    if matches!(scope, RetryScope::FullSegment | RetryScope::FullJob) {
        let streams = if scope == RetryScope::FullJob {
            active_job_streams(state, delta, trigger.identity.job)?
        } else {
            BTreeSet::from([QecWindowStreamId::new(
                trigger.identity.job,
                completion.process,
                completion.identity.attempt,
            )])
        };
        release_buffer_streams(state, streams, &mut projected_resources, delta)?;
    }
    if policy.lock_policy() == RetryLockPolicy::Release {
        release_ownerships(
            state,
            trigger.identity.job,
            Some((&terminal, scope)),
            &mut projected_resources,
            delta,
        )?;
    }
    retire_terminal_batches(state, &terminal, delta)?;

    let at = state.now.checked_add(delay)?;
    let next = schedule(
        delta,
        at,
        sequence,
        EventPayload::Retry(trigger.identity.job),
    )?;
    Ok(CompletionRecovery {
        sequence: next,
        suppress_default_materialization: true,
    })
}

fn plan_failed_job(
    state: &super::super::SchedulerState,
    trigger: &RuntimeInstance,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let active = state
        .instances
        .0
        .values()
        .filter(|runtime| {
            runtime.identity.job == trigger.identity.job && !runtime.status.is_terminal()
        })
        .map(|runtime| runtime.id)
        .collect::<Vec<_>>();
    let mut projected_resources = projected_resources(state, delta)?;
    let terminal = terminalize_instances(
        state,
        trigger.id,
        &active,
        true,
        true,
        &mut projected_resources,
        delta,
    )?;
    let cursor = cursor_id(trigger.identity.job);
    if let Some(before) = state.cursors.0.get(&cursor).cloned() {
        delta.cursors.push(CursorEdit {
            cursor,
            before: Some(before),
            after: None,
        });
    }
    let streams = active_job_streams(state, delta, trigger.identity.job)?;
    release_buffer_streams(state, streams, &mut projected_resources, delta)?;
    release_ownerships(
        state,
        trigger.identity.job,
        None,
        &mut projected_resources,
        delta,
    )?;
    retire_terminal_batches(state, &terminal, delta)
}

fn plan_reroute(
    state: &super::super::SchedulerState,
    trigger: &RuntimeInstance,
    transfer: InstanceId,
    delta: &mut TransitionDelta,
    sequence: SequenceId,
) -> Result<CompletionRecovery, EngineV2Error> {
    if transfer == trigger.id {
        return Err(recovery_invariant(
            "QEC readout recovery cannot reroute the completing readout instance",
        ));
    }
    let transfer_runtime = state
        .instances
        .0
        .get(&transfer)
        .ok_or(EngineV2Error::UnknownInstance(transfer.0))?;
    if transfer_runtime.identity.job != trigger.identity.job
        || transfer_runtime.status.is_terminal()
    {
        return Err(recovery_invariant(
            "reroute target is not a live instance in the faulting job",
        ));
    }
    let cursor_id = cursor_id(trigger.identity.job);
    let before_cursor = state
        .cursors
        .0
        .get(&cursor_id)
        .cloned()
        .ok_or_else(|| recovery_invariant("reroute has no active cursor"))?;
    let mut after_cursor = before_cursor.clone();
    let action = after_cursor.retry_current_operation(&state.program, transfer, u32::MAX)?;
    if action.cancelled.as_slice() != [transfer] {
        return Err(recovery_invariant(
            "reroute cursor reset selected a nonlocal cancellation scope",
        ));
    }
    let mut projected_resources = projected_resources(state, delta)?;
    let terminal = terminalize_instances(
        state,
        trigger.id,
        &action.cancelled,
        false,
        false,
        &mut projected_resources,
        delta,
    )?;
    retire_terminal_batches(state, &terminal, delta)?;
    delta.cursors.push(CursorEdit {
        cursor: cursor_id,
        before: Some(before_cursor),
        after: Some(after_cursor),
    });
    let next = schedule(
        delta,
        state.now,
        sequence,
        EventPayload::Retry(trigger.identity.job),
    )?;
    Ok(CompletionRecovery {
        sequence: next,
        suppress_default_materialization: true,
    })
}

fn terminalize_instances(
    state: &super::super::SchedulerState,
    trigger: InstanceId,
    instances: &[InstanceId],
    fail_all: bool,
    require_failed_trigger: bool,
    projected_resources: &mut ResourceCatalog,
    delta: &mut TransitionDelta,
) -> Result<BTreeSet<InstanceId>, EngineV2Error> {
    let terminal = instances.iter().copied().collect::<BTreeSet<_>>();
    if require_failed_trigger && !terminal.contains(&trigger) {
        return Err(recovery_invariant(
            "recovery cancellation scope omits its faulting instance",
        ));
    }
    let trigger_is_failed = delta.instances.iter().any(|edit| {
        edit.instance == trigger
            && edit
                .before
                .as_ref()
                .is_some_and(|before| before.status == InstanceStatus::Running)
            && edit
                .after
                .as_ref()
                .is_some_and(|after| after.status == InstanceStatus::Failed)
    });
    if require_failed_trigger && !trigger_is_failed {
        return Err(recovery_invariant(
            "faulting completion is not represented as a failed terminal transition",
        ));
    }

    for instance in terminal
        .iter()
        .copied()
        .filter(|instance| *instance != trigger)
    {
        let before = state
            .instances
            .0
            .get(&instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
        if before.status.is_terminal() {
            return Err(recovery_invariant(
                "recovery cursor references an already-terminal instance",
            ));
        }
        if let Some(ready) = state.ready.0.get(&instance).cloned() {
            delta.ready.push(ReadyEdit {
                instance,
                before: Some(ready),
                after: None,
            });
        }
        if let Some(running) = state.running.0.get(&instance).cloned() {
            if running.allocations.is_empty() {
                return Err(recovery_invariant(
                    "running recovery target has no cancellable resource authority",
                ));
            }
            let cancellation = projected_resources.plan_cancel_atomic(
                instance,
                &running.allocations,
                state.now,
            )?;
            projected_resources
                .commit_prepared_bundle_operation_chain(std::slice::from_ref(&cancellation))?;
            delta.resource_operations.push(cancellation);
            delta.running.push(RunningEdit {
                instance,
                before: Some(running),
                after: None,
            });
            consume_completion_events(state, instance, delta);
        }
        if let Some(resource) = state.bound_instance_resource(instance) {
            delta.instance_bindings.push(InstanceBindingEdit {
                instance,
                before: Some(resource),
                after: None,
            });
        }
        let mut after = before.clone();
        after.status = if fail_all {
            InstanceStatus::Failed
        } else {
            InstanceStatus::Cancelled
        };
        delta.instances.push(InstanceEdit {
            instance,
            before: Some(before),
            after: Some(after),
        });
    }
    Ok(terminal)
}

fn active_job_streams(
    state: &super::super::SchedulerState,
    delta: &TransitionDelta,
    job: JobId,
) -> Result<BTreeSet<QecWindowStreamId>, EngineV2Error> {
    let mut qec = state.qec.clone();
    if !delta.qec_buffer_tokens.is_empty() {
        qec.preflight_buffer_token_edits(&state.program, &delta.qec_buffer_tokens, true)?;
        qec.commit_buffer_token_preflighted(&delta.qec_buffer_tokens, true);
    }
    Ok(qec
        .active_buffer_tokens()
        .filter(|token| token.key().stream.job == job)
        .map(|token| token.key().stream)
        .collect())
}

fn release_buffer_streams(
    state: &super::super::SchedulerState,
    streams: BTreeSet<QecWindowStreamId>,
    projected_resources: &mut ResourceCatalog,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    if streams.is_empty() {
        return Ok(());
    }
    let mut qec = state.qec.clone();
    if !delta.qec_buffer_tokens.is_empty() {
        qec.preflight_buffer_token_edits(&state.program, &delta.qec_buffer_tokens, true)?;
        qec.commit_buffer_token_preflighted(&delta.qec_buffer_tokens, true);
    }
    let edits = streams
        .into_iter()
        .flat_map(|stream| qec.plan_buffer_stream_release(stream))
        .collect::<Vec<_>>();
    if edits.is_empty() {
        return Ok(());
    }
    qec.preflight_buffer_token_edits(&state.program, &edits, true)?;
    let mut tokens = BTreeMap::new();
    for edit in &edits {
        let token = edit
            .before()
            .ok_or_else(|| recovery_invariant("buffer release edit has no owned token"))?;
        tokens
            .entry(token.resource())
            .or_insert_with(Vec::new)
            .push(token.token());
    }
    for (resource, mut resource_tokens) in tokens {
        resource_tokens.sort_unstable();
        resource_tokens.dedup();
        let release = projected_resources.plan_buffer_claim(
            resource,
            &resource_tokens,
            &resource_tokens,
            state.now,
        )?;
        projected_resources
            .commit_prepared_bundle_operation_chain(std::slice::from_ref(&release))?;
        delta.resource_operations.push(release);
    }
    delta.qec_buffer_tokens.extend(edits);
    Ok(())
}

fn release_ownerships(
    state: &super::super::SchedulerState,
    job: JobId,
    retry: Option<(&BTreeSet<InstanceId>, RetryScope)>,
    projected_resources: &mut ResourceCatalog,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let already_removed = delta
        .ownerships
        .iter()
        .filter(|edit| edit.before.is_some() && edit.after.is_none())
        .map(|edit| edit.key.clone())
        .collect::<BTreeSet<_>>();
    let scopes = retry.map(|(instances, _)| {
        instances
            .iter()
            .filter_map(|instance| state.instances.0.get(instance))
            .map(|runtime| runtime.identity.scope.clone())
            .collect::<Vec<_>>()
    });
    let records = state
        .ownerships
        .0
        .values()
        .filter(|record| record.key.job == job && !already_removed.contains(&record.key))
        .filter(|record| match retry {
            None | Some((_, RetryScope::FullJob)) => true,
            Some(_) => scopes.as_ref().is_some_and(|scopes| {
                scopes.iter().any(|scope| {
                    record.key.scope.is_ancestor_of(scope)
                        || scope.is_ancestor_of(&record.key.scope)
                })
            }),
        })
        .cloned()
        .collect::<Vec<_>>();
    for record in records {
        let release = projected_resources.plan_release_ownership(
            record.owner_instance,
            &record.allocations,
            state.now,
        )?;
        projected_resources
            .commit_prepared_bundle_operation_chain(std::slice::from_ref(&release))?;
        delta.resource_operations.push(release);
        delta.ownerships.push(OwnershipEdit {
            key: record.key.clone(),
            before: Some(record),
            after: None,
        });
    }
    Ok(())
}

fn retire_terminal_batches(
    state: &super::super::SchedulerState,
    terminal: &BTreeSet<InstanceId>,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let keys = terminal
        .iter()
        .filter_map(|instance| state.running.0.get(instance))
        .filter_map(|running| running.batch_formation)
        .collect::<BTreeSet<_>>();
    for key in keys {
        if delta
            .batch_formations
            .iter()
            .any(|edit| edit.key == key && edit.after.is_none())
        {
            continue;
        }
        let provenance = state
            .batch_formations
            .0
            .get(&key)
            .cloned()
            .ok_or_else(|| recovery_invariant("terminal batch has no formation provenance"))?;
        let has_survivor = provenance.members.iter().any(|member| {
            !terminal.contains(member)
                && state
                    .running
                    .0
                    .get(member)
                    .is_some_and(|running| running.batch_formation == Some(key))
        });
        if has_survivor {
            continue;
        }
        let anchor = state
            .batch_completion_anchors
            .0
            .get(&key)
            .cloned()
            .ok_or_else(|| recovery_invariant("terminal batch has no completion anchor"))?;
        let issuance = state
            .batch_completion_issuances
            .0
            .get(&key)
            .cloned()
            .ok_or_else(|| recovery_invariant("terminal batch has no completion issuance"))?;
        delta.batch_formations.push(BatchFormationEdit {
            key,
            before: Some(provenance),
            after: None,
        });
        delta
            .batch_completion_anchors
            .push(BatchCompletionAnchorEdit {
                key,
                before: Some(anchor),
                after: None,
            });
        delta
            .batch_completion_issuances
            .push(BatchCompletionIssuanceEdit {
                key,
                before: Some(issuance),
                after: None,
            });
    }
    Ok(())
}

fn projected_resources(
    state: &super::super::SchedulerState,
    delta: &TransitionDelta,
) -> Result<ResourceCatalog, EngineV2Error> {
    let mut resources = state.resources.clone();
    resources.commit_prepared_bundle_operation_chain(&delta.resource_operations)?;
    Ok(resources)
}

fn consume_completion_events(
    state: &super::super::SchedulerState,
    instance: InstanceId,
    delta: &mut TransitionDelta,
) {
    for event in state
        .events
        .iter()
        .filter(|event| event.payload == EventPayload::Complete(instance))
    {
        if !delta.consumed.contains(event) {
            delta.consumed.push(event.clone());
        }
    }
}

fn schedule(
    delta: &mut TransitionDelta,
    at: super::super::Tick,
    sequence: SequenceId,
    payload: EventPayload,
) -> Result<SequenceId, EngineV2Error> {
    delta
        .scheduled
        .push(ScheduledEvent::new(at, sequence, payload));
    Ok(SequenceId(sequence.0.checked_add(1).ok_or(
        EngineV2Error::IdentityOverflow("event sequence"),
    )?))
}

fn cursor_id(job: JobId) -> CursorId {
    CursorId(u64::from_ne_bytes(job.0.to_ne_bytes()))
}

fn recovery_invariant(message: &'static str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "recovery",
        message: message.to_string(),
    }
}
