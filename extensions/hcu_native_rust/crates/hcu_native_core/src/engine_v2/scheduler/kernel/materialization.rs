use crate::engine_v2::ir::MaterializationAction;
use std::collections::BTreeMap;

use super::super::completion_locus::{
    CompletionLocusBand, CompletionLocusTable, ContinuationShapeFormula, ResolvedCompletionOutcome,
};
use super::super::structural_family::StructuralSourceEnvelope;
use super::super::structural_formula::{BindingEligibilityFormula, StructuralFamilyDescriptor};
use super::super::structural_recurrence::{
    plan_same_base_ready_projection_runs, StructuralCompletionLocus, StructuralReadyExposure,
    StructuralReadyProjectionRun, StructuralReadyResourceProjection, StructuralRecurrenceKey,
    StructuralRecurrencePreflight, StructuralRecurrenceState,
};
use super::super::{
    resident_structural_authority, AdaptivePredicate, BoundaryReason, BranchChoice, BranchResolver,
    ConstructionContext, CursorEdit, CursorId, CursorState, EngineV2Error, ExecutionScope,
    InstanceBindingEdit, InstanceEdit, InstanceId, InstanceIdAllocator, InstanceRange,
    InstanceStatus, JobId, MaterializationBlock, MaterializationChunk, MaterializationLimits,
    NodeTemplate, QualityLoadSheddingDecision, RandomAlgorithm, RandomKey, RandomOracle, ReadyEdit,
    ReadyEntry, ResourceBindingEdit, ResourceBindingKey, ResourceClass, ResourceEligibility,
    ResourceId, RuntimeInstance, SchedulerState, SequenceId, SequenceRange, SpawnFamilyPlan,
    StructuralAuthoritySource, StructuralCompletionTableEdit, StructuralContinuationEdit,
    StructuralFallbackEdit, StructuralFamilyEdit, StructuralFamilyKey, StructuralLifecycleEdit,
    StructuralLifecycleWitness, StructuralRecurrenceEdit, StructuralSourceWitness, TemplateId,
    Tick, TransitionDelta, ValueChange,
};
use super::{action_delta, action_delta_into};

mod binding;
mod branch;
mod scalar;
mod structural;

use binding::{enqueue, issues_public_queue_identity, plan_queued_runtime, public_source_template};
#[cfg(test)]
use binding::{
    plan_instance_binding, project_eligible_resource, project_operation, ProjectedBindings,
    ResourceProjection,
};
use branch::resolve_current_branch;
#[cfg(test)]
use branch::time_advantage_allows;
use scalar::{
    cursor_id, materialize_cursor, materialize_cursor_into, materialize_cursor_into_reusing,
    resume_cursor,
};
#[cfg(test)]
pub(super) use structural::promote_structural_member;
pub(super) use structural::promote_structural_ready_head;
use structural::{
    materialize_terminal_structural_handoff, plan_spawn_family_registration,
    plan_structural_continuation_handoff, plan_structural_issue_window,
    plan_structural_ready_exposure,
};

pub(super) fn arrival(
    state: &SchedulerState,
    job: JobId,
) -> Result<TransitionDelta, EngineV2Error> {
    state
        .planning_authority
        .validate_materialization(job, &state.program)?;
    let instances = state.materialized_ready_instances(job)?;
    if instances.is_empty() {
        materialize_cursor(state, job, None, BoundaryReason::ExternalArrival)
    } else {
        enqueue(state, &instances, BoundaryReason::ExternalArrival)
    }
}

pub(super) fn instance(
    state: &SchedulerState,
    instance: InstanceId,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut delta = TransitionDelta::default();
    instance_into(state, instance, &mut delta)?;
    Ok(delta)
}

pub(super) fn instance_into(
    state: &SchedulerState,
    instance: InstanceId,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    instance_into_with_cursor_scratch(state, instance, None, None, delta)
}

pub(super) fn instance_into_reusing_cursor(
    state: &SchedulerState,
    instance: InstanceId,
    cursor_scratch: &mut Option<CursorState>,
    action_scratch: Option<&mut MaterializationAction>,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    instance_into_with_cursor_scratch(state, instance, Some(cursor_scratch), action_scratch, delta)
}

fn instance_into_with_cursor_scratch(
    state: &SchedulerState,
    instance: InstanceId,
    cursor_scratch: Option<&mut Option<CursorState>>,
    action_scratch: Option<&mut MaterializationAction>,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    let runtime = state
        .instances
        .0
        .get(&instance)
        .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
    if runtime.status == InstanceStatus::Completed {
        let terminal_handoff = state
            .structural_recurrence
            .continuation(instance)
            .is_some_and(|witness| {
                matches!(witness.outcome(), ResolvedCompletionOutcome::Terminal)
            });
        let cursor = cursor_id(runtime.identity.job);
        let cursor_owns_instance = state
            .cursors
            .0
            .get(&cursor)
            .is_some_and(|cursor| cursor.structural_family_for_instance(instance).is_some());
        if terminal_handoff && !cursor_owns_instance {
            *delta = materialize_terminal_structural_handoff(state, instance)?;
            return Ok(());
        }
        if let Some(cursor_scratch) = cursor_scratch {
            materialize_cursor_into_reusing(
                state,
                runtime.identity.job,
                Some(instance),
                BoundaryReason::Materialization,
                cursor_scratch,
                action_scratch,
                delta,
            )
        } else {
            materialize_cursor_into(
                state,
                runtime.identity.job,
                Some(instance),
                BoundaryReason::Materialization,
                delta,
            )
        }
    } else {
        *delta = enqueue(state, &[instance], BoundaryReason::Materialization)?;
        Ok(())
    }
}

pub(super) fn retry(state: &SchedulerState, job: JobId) -> Result<TransitionDelta, EngineV2Error> {
    state
        .planning_authority
        .validate_materialization(job, &state.program)?;
    if !state.materialized_ready_instances(job)?.is_empty() {
        return Err(EngineV2Error::KernelInvariant {
            phase: "retry-materialization",
            message: format!("job {} retry has stale ready instances", job.0),
        });
    }
    if !state.cursors.0.contains_key(&cursor_id(job)) {
        return Err(EngineV2Error::KernelInvariant {
            phase: "retry-materialization",
            message: format!("job {} retry has no reset cursor", job.0),
        });
    }
    resume_cursor(state, job, BoundaryReason::Materialization)
}

struct CanonicalInstanceIds {
    next: u64,
}

impl InstanceIdAllocator for CanonicalInstanceIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        let id = InstanceId(self.next);
        self.next = self
            .next
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("instance"))?;
        Ok(id)
    }
}

#[cfg(test)]
#[path = "../../tests/scheduler/kernel/materialization.rs"]
mod binding_hint_tests;
