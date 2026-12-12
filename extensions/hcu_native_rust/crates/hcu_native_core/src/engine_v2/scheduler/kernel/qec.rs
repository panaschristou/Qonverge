use super::super::{
    EngineV2Error, QecBufferToken, QecBufferTokenEdit, QecPhase, QecProcessEdit, QecProcessState,
    QecTransitionKind, ResourceId, ResourceTransaction, SchedulerState, TransitionDelta,
};

pub(in crate::engine_v2::scheduler) struct ReclaimableBufferPrefix {
    pub(in crate::engine_v2::scheduler) operation: ResourceTransaction,
    pub(in crate::engine_v2::scheduler) token_edits: Vec<QecBufferTokenEdit>,
}

pub(super) fn plan_reclaimable_buffer_prefix(
    state: &SchedulerState,
    process_edit: &QecProcessEdit,
) -> Result<Option<ReclaimableBufferPrefix>, EngineV2Error> {
    let Some(resource) = consumed_buffer(state, process_edit)? else {
        return Ok(None);
    };
    let queue = state.resources.buffer_tokens(resource)?;
    let mut released = Vec::new();

    for physical_token in queue {
        let Some(owned) = state
            .qec
            .buffer_token_for_physical_token(resource, physical_token)
        else {
            break;
        };
        if token_is_active_after(state, process_edit, owned) {
            break;
        }
        released.push(owned.clone());
    }
    if released.is_empty() {
        return Ok(None);
    }

    let tokens = released
        .iter()
        .map(QecBufferToken::token)
        .collect::<Vec<_>>();
    Ok(Some(ReclaimableBufferPrefix {
        operation: state
            .resources
            .plan_buffer_claim(resource, &tokens, &tokens, state.now)?,
        token_edits: released
            .into_iter()
            .map(QecBufferTokenEdit::remove)
            .collect(),
    }))
}

pub(super) fn append_reclaimable_buffer_prefix(
    state: &SchedulerState,
    process_edit: &QecProcessEdit,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let Some(prefix) = plan_reclaimable_buffer_prefix(state, process_edit)? else {
        return Ok(());
    };
    delta.resource_operations.push(prefix.operation);
    delta.qec_buffer_tokens.extend(prefix.token_edits);
    Ok(())
}

fn consumed_buffer(
    state: &SchedulerState,
    edit: &QecProcessEdit,
) -> Result<Option<ResourceId>, EngineV2Error> {
    let process =
        state
            .program
            .qec_process(edit.process)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "qec-buffer-release",
                message: "QEC buffer release has no immutable process authority".to_string(),
            })?;
    Ok(match (edit.transition, edit.phase) {
        (QecTransitionKind::Admission, QecPhase::Decode) => process
            .profile
            .binding
            .syndrome_buffer
            .map(|binding| binding.resource),
        (QecTransitionKind::Completion, QecPhase::Apply) => process
            .profile
            .binding
            .feedback_buffer
            .map(|binding| binding.resource),
        _ => None,
    })
}

fn token_is_active_after(
    state: &SchedulerState,
    edit: &QecProcessEdit,
    token: &QecBufferToken,
) -> bool {
    projected_process_state(state, edit, token).is_some_and(|process| {
        process.process == token.key().stream.process
            && process.attempt == token.key().stream.attempt
            && process.window().contains_active_token(token.token())
    })
}

fn projected_process_state<'a>(
    state: &'a SchedulerState,
    edit: &'a QecProcessEdit,
    token: &QecBufferToken,
) -> Option<&'a QecProcessState> {
    if token.producer().job == edit.job {
        edit.after.as_ref()
    } else {
        state.qec.state(token.producer().job)
    }
}
