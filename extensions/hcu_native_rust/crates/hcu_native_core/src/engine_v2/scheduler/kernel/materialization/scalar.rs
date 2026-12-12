#[cfg(test)]
use std::collections::BTreeSet;

use smallvec::SmallVec;

#[cfg(test)]
use super::super::phases::{
    begin_boundary_execution_phase, finish_boundary_execution_phase, BoundaryExecutionPhase,
};
use super::{
    action_delta_into, issues_public_queue_identity, plan_queued_runtime,
    plan_spawn_family_registration, plan_structural_continuation_handoff,
    plan_structural_issue_window, plan_structural_ready_exposure, public_source_template,
    resident_structural_authority, resolve_current_branch, BTreeMap, BoundaryReason,
    CanonicalInstanceIds, CursorEdit, CursorId, CursorState, EngineV2Error, InstanceEdit,
    InstanceId, InstanceStatus, JobId, MaterializationBlock, MaterializationChunk,
    ResourceBindingKey, ResourceId, RuntimeInstance, SchedulerState, SequenceId, TransitionDelta,
    ValueChange,
};
use crate::engine_v2::ir::MaterializationAction;
use crate::engine_v2::scheduler::{EventPayload, PublicQueueOrigin};

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;

fn clone_cursor_snapshot(cursor: &CursorState) -> CursorState {
    #[cfg(test)]
    record_performance_footprint(|footprint| {
        footprint.cursor_snapshot_clones += 1;
    });
    cursor.clone()
}

struct CursorTransaction<'a> {
    cursor: Option<CursorState>,
    recycle: Option<&'a mut Option<CursorState>>,
}

impl<'a> CursorTransaction<'a> {
    fn new(
        cursor: CursorState,
        recycle: Option<&'a mut Option<CursorState>>,
    ) -> CursorTransaction<'a> {
        Self {
            cursor: Some(cursor),
            recycle,
        }
    }

    fn finish(mut self) -> CursorState {
        self.cursor
            .take()
            .expect("cursor transaction finishes exactly once")
    }
}

impl std::ops::Deref for CursorTransaction<'_> {
    type Target = CursorState;

    fn deref(&self) -> &Self::Target {
        self.cursor
            .as_ref()
            .expect("cursor transaction remains live while borrowed")
    }
}

impl std::ops::DerefMut for CursorTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.cursor
            .as_mut()
            .expect("cursor transaction remains live while mutably borrowed")
    }
}

impl Drop for CursorTransaction<'_> {
    fn drop(&mut self) {
        let (Some(cursor), Some(recycle)) = (self.cursor.take(), self.recycle.as_deref_mut())
        else {
            return;
        };
        debug_assert!(recycle.is_none());
        *recycle = Some(cursor);
    }
}

struct MaterializationActionTransaction<'a> {
    action: Option<MaterializationAction>,
    recycle: Option<&'a mut MaterializationAction>,
}

fn reset_materialization_action(action: &mut MaterializationAction) {
    action.instances.clear();
    action.chunks.clear();
    action.exact_fallbacks.clear();
    action.blocked = None;
}

impl<'a> MaterializationActionTransaction<'a> {
    fn new(recycle: Option<&'a mut MaterializationAction>) -> Self {
        let mut recycle = recycle;
        let mut action = recycle
            .as_deref_mut()
            .map(std::mem::take)
            .unwrap_or_default();
        reset_materialization_action(&mut action);
        Self {
            action: Some(action),
            recycle,
        }
    }
}

impl std::ops::Deref for MaterializationActionTransaction<'_> {
    type Target = MaterializationAction;

    fn deref(&self) -> &Self::Target {
        self.action
            .as_ref()
            .expect("materialization action transaction remains live while borrowed")
    }
}

impl std::ops::DerefMut for MaterializationActionTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.action
            .as_mut()
            .expect("materialization action transaction remains live while mutably borrowed")
    }
}

impl Drop for MaterializationActionTransaction<'_> {
    fn drop(&mut self) {
        let Some(mut action) = self.action.take() else {
            return;
        };
        reset_materialization_action(&mut action);
        if let Some(recycle) = self.recycle.as_deref_mut() {
            *recycle = action;
        }
    }
}

pub(super) fn cursor_id(job: JobId) -> CursorId {
    CursorId(u64::from_ne_bytes(job.0.to_ne_bytes()))
}

pub(super) fn materialize_cursor(
    state: &SchedulerState,
    job: JobId,
    completed: Option<InstanceId>,
    reason: BoundaryReason,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut delta = TransitionDelta::default();
    materialize_cursor_into(state, job, completed, reason, &mut delta)?;
    Ok(delta)
}

pub(super) fn materialize_cursor_into(
    state: &SchedulerState,
    job: JobId,
    completed: Option<InstanceId>,
    reason: BoundaryReason,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    materialize_cursor_inner(state, job, completed, reason, false, None, None, delta)
}

pub(super) fn materialize_cursor_into_reusing(
    state: &SchedulerState,
    job: JobId,
    completed: Option<InstanceId>,
    reason: BoundaryReason,
    cursor_scratch: &mut Option<CursorState>,
    action_scratch: Option<&mut MaterializationAction>,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    materialize_cursor_inner(
        state,
        job,
        completed,
        reason,
        false,
        Some(cursor_scratch),
        action_scratch,
        delta,
    )
}

pub(super) fn resume_cursor(
    state: &SchedulerState,
    job: JobId,
    reason: BoundaryReason,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut delta = TransitionDelta::default();
    materialize_cursor_inner(state, job, None, reason, true, None, None, &mut delta)?;
    Ok(delta)
}

fn materialize_cursor_inner(
    state: &SchedulerState,
    job: JobId,
    completed: Option<InstanceId>,
    reason: BoundaryReason,
    resume_existing: bool,
    cursor_scratch: Option<&mut Option<CursorState>>,
    action_scratch: Option<&mut MaterializationAction>,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    let materialization_cursor_prepare =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationCursorPrepare);
    action_delta_into(delta, reason);
    let id = cursor_id(job);
    let before = state.cursors.0.get(&id).map(clone_cursor_snapshot);
    let (cursor, recycle) = match (before.as_ref(), cursor_scratch) {
        (Some(source), Some(recycle)) => {
            let cursor = if let Some(mut reusable) = recycle.take() {
                reusable.reuse_unique_from(source);
                reusable
            } else {
                clone_cursor_snapshot(source)
            };
            (cursor, Some(recycle))
        }
        (Some(source), None) => (clone_cursor_snapshot(source), None),
        (None, _) => (CursorState::at_root(state.program.root(job)?), None),
    };
    let mut cursor = CursorTransaction::new(cursor, recycle);
    let continuation_handoff = completed
        .map(|instance| plan_structural_continuation_handoff(state, id, instance))
        .transpose()?
        .flatten();
    let mut structural_refill = None;
    if let Some(instance) = completed {
        if let Some((family, max_in_flight)) = cursor
            .structural_family_window_for_instance(instance)
            .map(|(family, max_in_flight)| (*family, max_in_flight))
        {
            if continuation_handoff
                .as_ref()
                .is_some_and(|handoff| handoff.family != family)
            {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: "structural continuation handoff belongs to a different cursor family"
                        .to_string(),
                });
            }
            let descriptor = resident_structural_authority(
                &state.structural_families,
                &state.structural_fallbacks,
                &family,
            )?
            .map(|(descriptor, _)| descriptor.clone());
            let terminal_handoff = continuation_handoff
                .as_ref()
                .is_some_and(|handoff| handoff.terminal);
            cursor
                .complete_structural_member(instance, descriptor.is_none() || terminal_handoff)?;
            if let Some(descriptor) = descriptor.filter(|_| !terminal_handoff) {
                structural_refill = Some((descriptor, family, max_in_flight));
            }
        } else if continuation_handoff.is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "structural continuation handoff is not owned by the cursor".to_string(),
            });
        } else {
            cursor.complete_instance(instance)?;
        }
    } else if before.is_some() && !resume_existing {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: format!("job {} arrived more than once", job.0),
        });
    }
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_cursor_prepare);

    #[cfg(test)]
    let materialization_action =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationAction);
    let next = next_unreserved_instance(state)?;
    let mut ids = CanonicalInstanceIds { next };
    let mut random_draws = 0_usize;
    let mut aggregate = MaterializationActionTransaction::new(action_scratch);
    loop {
        let aggregate_blocked = aggregate.blocked;
        cursor.materialize_ready_ordered_in_place(&state.program, job, &mut ids, &mut aggregate)?;
        let blocked = aggregate.blocked;
        if blocked.is_none() {
            aggregate.blocked = aggregate_blocked;
        }
        let Some(MaterializationBlock::BranchChoice(site)) = blocked else {
            break;
        };
        let Some(resolution) = resolve_current_branch(state, &cursor, job, site)? else {
            break;
        };
        if resolution.binding_hints.is_empty() {
            cursor.resolve_branch(resolution.choice)?;
        } else {
            cursor.resolve_branch_with_bindings(
                &state.program,
                resolution.choice,
                resolution.binding_hints,
            )?;
        }
        if resolution.drew_random {
            random_draws = random_draws
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("random draw count"))?;
        }
    }
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_action);

    #[cfg(test)]
    let materialization_projection =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationProjection);
    if let Some(handoff) = continuation_handoff {
        handoff.append_to(delta);
    }
    let mut cursor_checkpoint = before;
    delta.diagnostic_boundaries.extend(std::iter::repeat_n(
        BoundaryReason::RandomDraw,
        random_draws,
    ));
    delta.diagnostic_boundaries.extend(
        aggregate
            .exact_fallbacks
            .iter()
            .copied()
            .map(BoundaryReason::StructuralFallback),
    );
    let mut sequence = state.next_sequence;
    let mut public_sequence = state.next_queue_sequence;
    let mut planned_queue = BTreeMap::<ResourceId, u64>::new();
    let mut planned_sticky = BTreeMap::<ResourceBindingKey, ResourceId>::new();
    let mut next_instance = ids.next;
    if let Some((descriptor, family, max_in_flight)) = structural_refill {
        let refill = state.structural_recurrence.plan_refill(
            &family,
            id,
            max_in_flight,
            state.now,
            |count| plan_structural_ready_exposure(state, &descriptor, count, &mut planned_queue),
        )?;
        delta.structural_recurrences.extend(refill.exposure_edits);
        plan_structural_issue_window(
            state,
            &descriptor,
            refill.issues,
            delta,
            &mut planned_queue,
            &mut planned_sticky,
        )?;
    }
    let MaterializationAction {
        instances: scalar_instances,
        chunks,
        ..
    } = &mut *aggregate;
    for chunk in chunks.drain(..) {
        match chunk {
            MaterializationChunk::Scalar(index) => {
                let runtime = scalar_instances.get(index).cloned().ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "ordered materialization references a missing scalar instance"
                            .to_string(),
                    }
                })?;
                plan_scalar_materialization(
                    state,
                    &cursor,
                    runtime,
                    delta,
                    &mut sequence,
                    &mut public_sequence,
                    &mut planned_queue,
                    &mut planned_sticky,
                )?;
            }
            MaterializationChunk::SpawnFamily(plan) => {
                plan_spawn_family_registration(
                    state,
                    id,
                    &mut cursor,
                    *plan,
                    delta,
                    &mut next_instance,
                    &mut sequence,
                    &mut public_sequence,
                    &mut planned_queue,
                    &mut planned_sticky,
                )?;
                append_cursor_checkpoint(delta, id, &mut cursor_checkpoint, &cursor);
            }
        }
    }
    scalar_instances.clear();
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_projection);

    #[cfg(test)]
    let materialization_reclamation =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationReclamation);
    if let Some(completed) = completed.filter(|_| state.qec.state(job).is_some()) {
        append_reclaimable_terminal_instances(state, job, completed, id, &cursor, delta)?;
    }
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_reclamation);

    #[cfg(test)]
    let materialization_seal =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationSeal);
    append_final_cursor_checkpoint(delta, id, cursor_checkpoint, cursor.finish());
    let allocated_frontier = InstanceId(ids.next.max(next_instance));
    if allocated_frontier > state.next_instance {
        delta.instance_frontier = Some(ValueChange::new(state.next_instance, allocated_frontier));
    }
    if sequence != state.next_sequence {
        delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    }
    if public_sequence != state.next_queue_sequence {
        delta.queue_sequence = Some(ValueChange::new(state.next_queue_sequence, public_sequence));
    }
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_seal);
    Ok(())
}

fn append_reclaimable_terminal_instances(
    state: &SchedulerState,
    job: JobId,
    consumed_completion: InstanceId,
    updated_cursor_id: CursorId,
    updated_cursor: &CursorState,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    if reclaimable_terminal_control_enabled() {
        append_reclaimable_terminal_instances_control(
            state,
            job,
            consumed_completion,
            updated_cursor_id,
            updated_cursor,
            &mut delta.instances,
        )?;
        return Ok(());
    }
    #[cfg(test)]
    let expected = if production_commit_path_enabled() {
        None
    } else {
        let mut expected = Vec::new();
        append_reclaimable_terminal_instances_control(
            state,
            job,
            consumed_completion,
            updated_cursor_id,
            updated_cursor,
            &mut expected,
        )?;
        Some(expected)
    };

    #[cfg(test)]
    let start = delta.instances.len();
    let mut candidates = ReclaimableTerminalCandidates::new(state, job);
    if candidates.is_empty() {
        #[cfg(test)]
        assert_eq!(expected.as_deref(), Some(&[][..]));
        return Ok(());
    }

    for instance in state.ready.0.keys().copied() {
        candidates.protect(instance);
    }
    for instance in state.running.0.keys().copied() {
        candidates.protect(instance);
    }
    for instance in state.instance_bindings.keys().copied() {
        candidates.protect(instance);
    }
    for record in state.ownerships.0.values() {
        candidates.protect(record.owner_instance);
        for queue in record.service_queues.values() {
            if let PublicQueueOrigin::Source(origin) = queue.origin {
                candidates.protect(origin.enqueue_instance);
            }
        }
    }
    for formation in state.batch_formations.0.values() {
        for member in formation.members.iter().copied() {
            candidates.protect(member);
        }
    }
    for anchor in state.batch_completion_anchors.0.values() {
        for member in anchor.members.iter().copied() {
            candidates.protect(member);
        }
    }
    for issuance in state.batch_completion_issuances.0.values() {
        for member in &issuance.members {
            candidates.protect(member.member.instance);
        }
    }
    for dependency in state.batch_completion_dependencies.0.values() {
        candidates.protect(dependency.member.instance);
    }
    candidates.protect_where(|instance| {
        if state
            .structural_families
            .locate_instance(instance)
            .is_some()
            || state
                .structural_fallbacks
                .locate_instance(instance)
                .is_some()
            || state.structural_recurrence.lifecycle(instance).is_some()
            || state.structural_recurrence.continuation(instance).is_some()
        {
            return true;
        }
        false
    });
    for event in state.events.iter() {
        match event.payload {
            EventPayload::Complete(instance) => {
                candidates.protect(instance);
            }
            EventPayload::Materialize(instance) if instance != consumed_completion => {
                candidates.protect(instance);
            }
            _ => {}
        }
    }
    for (cursor_id, cursor) in &state.cursors.0 {
        let cursor = if *cursor_id == updated_cursor_id {
            updated_cursor
        } else {
            cursor
        };
        cursor.visit_active_instances(&mut |instance| candidates.protect(instance));
    }

    for (key, resource) in &state.resource_bindings {
        let has_active_owner = state.instances.0.values().any(|runtime| {
            matches!(
                runtime.status,
                InstanceStatus::Queued | InstanceStatus::Running
            ) && state.runtime_owns_sticky_binding(
                runtime,
                state.instance_bindings.get(&runtime.id).copied(),
                key,
                *resource,
            )
        });
        if has_active_owner {
            continue;
        }
        if let Some(witness) = state.instances.0.values().find(|runtime| {
            runtime.status == InstanceStatus::Completed
                && state.runtime_owns_sticky_binding(runtime, None, key, *resource)
        }) {
            candidates.protect(witness.id);
        }
    }

    candidates.append_removals(state, delta)?;

    #[cfg(test)]
    if let Some(expected) = expected {
        assert_eq!(
            &delta.instances[start..],
            expected.as_slice(),
            "candidate-local terminal reclamation diverged from its full protected-set oracle"
        );
    }
    Ok(())
}

const INLINE_RECLAIMABLE_TERMINALS: usize = 16;

struct ReclaimableTerminalCandidates {
    entries: SmallVec<[(InstanceId, bool); INLINE_RECLAIMABLE_TERMINALS]>,
}

impl ReclaimableTerminalCandidates {
    fn new(state: &SchedulerState, job: JobId) -> Self {
        Self {
            entries: state
                .instances
                .0
                .values()
                .filter(|runtime| runtime.identity.job == job && runtime.status.is_terminal())
                .map(|runtime| (runtime.id, false))
                .collect(),
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn protect(&mut self, instance: InstanceId) {
        if let Ok(index) = self
            .entries
            .binary_search_by_key(&instance, |(candidate, _)| *candidate)
        {
            self.entries[index].1 = true;
        }
    }

    fn protect_where(&mut self, mut predicate: impl FnMut(InstanceId) -> bool) {
        for (instance, protected) in &mut self.entries {
            *protected |= predicate(*instance);
        }
    }

    fn append_removals(
        self,
        state: &SchedulerState,
        delta: &mut TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        for (instance, protected) in self.entries {
            if protected {
                continue;
            }
            let runtime =
                state
                    .instances
                    .0
                    .get(&instance)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: format!(
                            "reclaimable terminal instance {} disappeared during planning",
                            instance.0
                        ),
                    })?;
            delta.instances.push(InstanceEdit {
                instance,
                before: Some(runtime.clone()),
                after: None,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
fn reclaimable_terminal_control_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_RECLAIMABLE_TERMINAL_CONTROL")
            .is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
fn production_commit_path_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_PRODUCTION_DELTA_COMMIT").is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
fn append_reclaimable_terminal_instances_control(
    state: &SchedulerState,
    job: JobId,
    consumed_completion: InstanceId,
    updated_cursor_id: CursorId,
    updated_cursor: &CursorState,
    edits: &mut Vec<InstanceEdit>,
) -> Result<(), EngineV2Error> {
    let mut protected = BTreeSet::new();
    protected.extend(state.ready.0.keys().copied());
    protected.extend(state.running.0.keys().copied());
    protected.extend(state.instance_bindings.keys().copied());
    for record in state.ownerships.0.values() {
        protected.insert(record.owner_instance);
        for queue in record.service_queues.values() {
            if let PublicQueueOrigin::Source(origin) = queue.origin {
                protected.insert(origin.enqueue_instance);
            }
        }
    }
    for formation in state.batch_formations.0.values() {
        protected.extend(formation.members.iter().copied());
    }
    for anchor in state.batch_completion_anchors.0.values() {
        protected.extend(anchor.members.iter().copied());
    }
    for issuance in state.batch_completion_issuances.0.values() {
        protected.extend(issuance.members.iter().map(|member| member.member.instance));
    }
    protected.extend(
        state
            .batch_completion_dependencies
            .0
            .values()
            .map(|dependency| dependency.member.instance),
    );
    for runtime in state.instances.0.values() {
        let instance = runtime.id;
        if state
            .structural_families
            .locate_instance(instance)
            .is_some()
            || state
                .structural_fallbacks
                .locate_instance(instance)
                .is_some()
            || state.structural_recurrence.lifecycle(instance).is_some()
            || state.structural_recurrence.continuation(instance).is_some()
        {
            protected.insert(instance);
        }
    }
    for event in state.events.iter() {
        match event.payload {
            EventPayload::Complete(instance) => {
                protected.insert(instance);
            }
            EventPayload::Materialize(instance) if instance != consumed_completion => {
                protected.insert(instance);
            }
            _ => {}
        }
    }
    for (cursor_id, cursor) in &state.cursors.0 {
        let cursor = if *cursor_id == updated_cursor_id {
            updated_cursor
        } else {
            cursor
        };
        for runtime in state.instances.0.values() {
            if runtime.identity.job == job && cursor.contains_active_instance(runtime.id) {
                protected.insert(runtime.id);
            }
        }
    }

    for (key, resource) in &state.resource_bindings {
        let has_active_owner = state.instances.0.values().any(|runtime| {
            matches!(
                runtime.status,
                InstanceStatus::Queued | InstanceStatus::Running
            ) && state.runtime_owns_sticky_binding(
                runtime,
                state.instance_bindings.get(&runtime.id).copied(),
                key,
                *resource,
            )
        });
        if has_active_owner {
            continue;
        }
        if let Some(witness) = state.instances.0.values().find(|runtime| {
            runtime.status == InstanceStatus::Completed
                && state.runtime_owns_sticky_binding(runtime, None, key, *resource)
        }) {
            protected.insert(witness.id);
        }
    }

    for runtime in state.instances.0.values() {
        if runtime.identity.job == job
            && runtime.status.is_terminal()
            && !protected.contains(&runtime.id)
        {
            edits.push(InstanceEdit {
                instance: runtime.id,
                before: Some(runtime.clone()),
                after: None,
            });
        }
    }
    Ok(())
}

fn append_cursor_checkpoint(
    delta: &mut TransitionDelta,
    cursor_id: CursorId,
    checkpoint: &mut Option<CursorState>,
    cursor: &CursorState,
) {
    if checkpoint.as_ref() == Some(cursor) {
        return;
    }
    let next_checkpoint = clone_cursor_snapshot(cursor);
    delta.cursors.push(CursorEdit {
        cursor: cursor_id,
        before: checkpoint.take(),
        after: Some(clone_cursor_snapshot(&next_checkpoint)),
    });
    *checkpoint = Some(next_checkpoint);
}

fn append_final_cursor_checkpoint(
    delta: &mut TransitionDelta,
    cursor_id: CursorId,
    checkpoint: Option<CursorState>,
    cursor: CursorState,
) {
    if checkpoint.as_ref() == Some(&cursor) {
        return;
    }
    delta.cursors.push(CursorEdit {
        cursor: cursor_id,
        before: checkpoint,
        after: Some(cursor),
    });
}

fn next_unreserved_instance(state: &SchedulerState) -> Result<u64, EngineV2Error> {
    let mut next = state.next_instance.0;
    if let Some(instance) = state.instances.0.keys().next_back() {
        next = next.max(
            instance
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("instance"))?,
        );
    }
    for frontier in [
        state.structural_families.reserved_instance_frontier(),
        state.structural_fallbacks.reserved_instance_frontier(),
    ]
    .into_iter()
    .flatten()
    {
        next = next.max(frontier.0);
    }
    Ok(next)
}

#[allow(clippy::too_many_arguments)]
fn plan_scalar_materialization(
    state: &SchedulerState,
    cursor: &CursorState,
    runtime: RuntimeInstance,
    delta: &mut TransitionDelta,
    sequence: &mut SequenceId,
    public_sequence: &mut SequenceId,
    planned_queue: &mut BTreeMap<ResourceId, u64>,
    planned_sticky: &mut BTreeMap<ResourceBindingKey, ResourceId>,
) -> Result<(), EngineV2Error> {
    let public_queue = if issues_public_queue_identity(state, &runtime)? {
        let source = public_source_template(state, &runtime)?;
        let identity = Some((source, *public_sequence));
        *public_sequence = SequenceId(
            public_sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("public queue sequence"))?,
        );
        identity
    } else {
        None
    };
    let binding_hint = cursor.binding_hint_for_instance(runtime.id, runtime.template);
    plan_queued_runtime(
        state,
        runtime,
        binding_hint,
        state.now,
        false,
        *sequence,
        public_queue,
        delta,
        planned_queue,
        planned_sticky,
    )?;
    *sequence = SequenceId(
        sequence
            .0
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("queue sequence"))?,
    );
    Ok(())
}
