//! Atomic runtime projection and observation-continuation support.
//!
//! This module translates one already-applied canonical scheduler transition
//! into session-owned accounting, diagnostics, completion, and observation
//! metadata. Projection is side-effect free; `commit` is the only function
//! that publishes the projected runtime state.

use std::collections::BTreeMap;

use smallvec::SmallVec;

use crate::engine_v2::accounting::ResourceSummaryMetadata;
use crate::engine_v2::foundation::error::EngineV2Error;
use crate::engine_v2::foundation::ids::{CursorId, JobId, ResourceId};
use crate::engine_v2::foundation::time::Tick;
use crate::engine_v2::scheduler::delta::{CursorEdit, TransitionDelta};
use crate::engine_v2::scheduler::event::{EventKey, EventPhase};
use crate::engine_v2::scheduler::kernel::Kernel;
use crate::engine_v2::scheduler::state::SchedulerState;

use super::{PartialBoundaryContinuation, RuntimeEventKeys, SessionStep, StepState};
use crate::engine_v2::runtime::executor::{resident_scheduler_objects, ExecutionMode};
use crate::engine_v2::runtime::observation::{ObservationPosition, ObservationTarget};

pub(super) fn commit<I>(
    step: &mut StepState<'_>,
    projection: RuntimeStepProjection<'_>,
    mode: ExecutionMode,
    consumed_events: I,
    continuation: Option<PartialBoundaryContinuation>,
) -> SessionStep
where
    I: IntoIterator<Item = EventKey>,
{
    step.state.diagnostics.explicit_kernel_steps = projection.explicit_kernel_steps;
    step.state.diagnostics.max_resident_scheduler_objects =
        projection.max_resident_scheduler_objects;
    for (base, busy_wall) in projection.base_busy_wall {
        match step.base_busy_wall.get_mut(base) {
            Some(existing) => *existing = busy_wall,
            None => {
                step.base_busy_wall.insert(base.to_owned(), busy_wall);
            }
        }
    }
    for (job, completed_at) in projection.completed_jobs {
        step.job_end.entry(job).or_insert(completed_at);
    }
    *step.boundary_ordinal = projection.boundary_ordinal;
    record_processed_events(
        step.state.now,
        consumed_events,
        step.processed_event_tick,
        step.processed_events_at_tick,
        step.processed_phase_counts,
    );
    *step.partial_boundary = continuation;
    let terminal =
        step.partial_boundary.is_none() && Kernel::peek_next_boundary(step.state).is_none();
    step.progress.observe(
        mode.name(),
        projection.cumulative_logical_boundaries,
        step.job_end.len(),
        step.jobs_submitted,
        step.state.now.to_seconds(),
    );
    step.state.seal_committed_transition();
    SessionStep::new(
        projection.logical_boundaries,
        projection.boundary_ordinal,
        step.state.now,
        terminal,
    )
}

pub(super) fn consumed_event_keys(segments: &[TransitionDelta]) -> RuntimeEventKeys {
    segments
        .iter()
        .flat_map(|segment| segment.consumed.iter().map(|event| event.key))
        .collect()
}

pub(super) fn event_segment_index(
    segments: &[TransitionDelta],
    target: EventKey,
) -> Result<Option<usize>, EngineV2Error> {
    let mut matched = None;
    for (index, segment) in segments.iter().enumerate() {
        if segment.consumed.iter().any(|event| event.key == target)
            && matched.replace(index).is_some()
        {
            return Err(EngineV2Error::ObservationTargetAmbiguous(format!(
                "event key at tick {}, phase {:?}, sequence {} was consumed by multiple canonical subtransactions",
                target.at.raw(),
                target.phase,
                target.sequence.0
            )));
        }
    }
    Ok(matched)
}

pub(super) fn apply_exact_continuation_segments(
    state: &mut SchedulerState,
    segments: &[TransitionDelta],
) -> Result<TransitionDelta, EngineV2Error> {
    let mut applied: Option<TransitionDelta> = None;
    for segment in segments {
        let merged = match applied.as_ref() {
            Some(existing) => {
                if let Err(error) = existing.preflight_known_sequential_merge(segment) {
                    return Err(rollback_optional_applied_delta(
                        state,
                        applied.as_ref(),
                        error,
                    ));
                }
                let mut merged = existing.clone();
                merged.merge_preflighted(segment.clone());
                merged
            }
            None => segment.clone(),
        };
        if let Err(error) = state.apply_kernel_planned_delta(segment) {
            return Err(rollback_optional_applied_delta(
                state,
                applied.as_ref(),
                error,
            ));
        }
        applied = Some(merged);
    }
    Ok(applied.unwrap_or_default())
}

fn rollback_optional_applied_delta(
    state: &mut SchedulerState,
    applied: Option<&TransitionDelta>,
    error: EngineV2Error,
) -> EngineV2Error {
    match applied {
        Some(applied) => rollback_applied_delta(state, applied, error),
        None => error,
    }
}

pub(super) fn select_event_key(
    target: &ObservationTarget,
    consumed: &[EventKey],
    processed_event_tick: Option<Tick>,
    processed_phase_counts: &[u64; 7],
) -> Result<EventKey, EngineV2Error> {
    match target {
        ObservationTarget::Event { key, .. } => {
            let mut matches = consumed
                .iter()
                .copied()
                .filter(|candidate| candidate == key);
            let selected = matches.next().ok_or_else(|| {
                EngineV2Error::ObservationTargetNotFound(format!(
                    "event at tick {}, phase {:?}, sequence {} was not consumed",
                    key.at.raw(),
                    key.phase,
                    key.sequence.0
                ))
            })?;
            if matches.next().is_some() {
                return Err(EngineV2Error::ObservationTargetAmbiguous(format!(
                    "event at tick {}, phase {:?}, sequence {} was consumed more than once",
                    key.at.raw(),
                    key.phase,
                    key.sequence.0
                )));
            }
            Ok(selected)
        }
        ObservationTarget::TimePhase {
            tick,
            phase,
            occurrence,
            ..
        } => {
            let already_processed = if processed_event_tick == Some(*tick) {
                processed_phase_counts[phase_index(*phase)]
            } else {
                0
            };
            let local_occurrence = occurrence.checked_sub(already_processed).ok_or_else(|| {
                EngineV2Error::ObservationTargetPassed(format!(
                    "event occurrence {occurrence} at tick {} phase {:?} was already consumed",
                    tick.raw(),
                    phase
                ))
            })?;
            let local_occurrence = usize::try_from(local_occurrence).map_err(|_| {
                EngineV2Error::ObservationTargetNotFound(format!(
                    "event occurrence {occurrence} exceeds the addressable event population"
                ))
            })?;
            consumed
                .iter()
                .copied()
                .filter(|key| key.at == *tick && key.phase == *phase)
                .nth(local_occurrence)
                .ok_or_else(|| {
                    EngineV2Error::ObservationTargetNotFound(format!(
                        "event occurrence {occurrence} at tick {} phase {:?} was not found",
                        tick.raw(),
                        phase
                    ))
                })
        }
        ObservationTarget::BoundaryOrdinal(ordinal) => {
            Err(EngineV2Error::ObservationTargetUnreachable(format!(
                "boundary ordinal {ordinal} is not an event selector"
            )))
        }
    }
}

pub(super) const fn observation_position(target: &ObservationTarget) -> ObservationPosition {
    match target {
        ObservationTarget::Event { position, .. }
        | ObservationTarget::TimePhase { position, .. } => *position,
        ObservationTarget::BoundaryOrdinal(_) => ObservationPosition::After,
    }
}

fn record_processed_events<I>(
    now: Tick,
    consumed: I,
    processed_event_tick: &mut Option<Tick>,
    processed_events_at_tick: &mut RuntimeEventKeys,
    processed_phase_counts: &mut [u64; 7],
) where
    I: IntoIterator<Item = EventKey>,
{
    if *processed_event_tick != Some(now) {
        *processed_event_tick = Some(now);
        processed_events_at_tick.clear();
        *processed_phase_counts = [0; 7];
    }
    for key in consumed.into_iter().filter(|key| key.at == now) {
        if let Err(index) = processed_events_at_tick.binary_search(&key) {
            processed_events_at_tick.insert(index, key);
            let count = &mut processed_phase_counts[phase_index(key.phase)];
            *count = count.saturating_add(1);
        }
    }
}

pub(super) const fn phase_index(phase: EventPhase) -> usize {
    phase as usize
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StepDiagnosticContribution {
    Partial,
    Explicit,
}

pub(super) struct RuntimeStepProjection<'resources> {
    base_busy_wall: SmallVec<[(&'resources str, i128); 8]>,
    completed_jobs: SmallVec<[(JobId, Tick); 8]>,
    explicit_kernel_steps: u64,
    max_resident_scheduler_objects: u64,
    logical_boundaries: u64,
    cumulative_logical_boundaries: u64,
    boundary_ordinal: u64,
}

impl RuntimeStepProjection<'_> {
    pub(super) fn retain_resident_objects(&mut self, resident: u64) {
        self.max_resident_scheduler_objects = self.max_resident_scheduler_objects.max(resident);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn project_runtime_step<'resources, 'delta, Wall, Cursors>(
    state: &SchedulerState,
    resources: &'resources BTreeMap<ResourceId, ResourceSummaryMetadata>,
    cursor_jobs: &BTreeMap<CursorId, JobId>,
    job_end: &BTreeMap<JobId, Tick>,
    base_busy_wall: &BTreeMap<String, i128>,
    boundary_ordinal: u64,
    active_resource_wall: Wall,
    cursor_edits: Cursors,
    diagnostics: StepDiagnosticContribution,
) -> Result<RuntimeStepProjection<'resources>, EngineV2Error>
where
    Wall: IntoIterator<Item = (&'delta [ResourceId], i128)>,
    Cursors: IntoIterator<Item = &'delta CursorEdit>,
{
    let mut base_busy_updates = SmallVec::<[(&str, i128); 8]>::new();
    for (active_resources, elapsed) in active_resource_wall {
        let mut active_bases = SmallVec::<[&str; 8]>::new();
        for resource in active_resources {
            let metadata = resources.get(resource).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "summary metadata is missing resource {}",
                    resource.0
                ))
            })?;
            if metadata.public {
                let base = metadata.base.as_str();
                if let Err(index) = active_bases.binary_search(&base) {
                    active_bases.insert(index, base);
                }
            }
        }
        for base in active_bases {
            match base_busy_updates.binary_search_by_key(&base, |(candidate, _)| *candidate) {
                Ok(index) => {
                    base_busy_updates[index].1 = base_busy_updates[index]
                        .1
                        .checked_add(elapsed)
                        .ok_or(EngineV2Error::TickOverflow)?;
                }
                Err(index) => base_busy_updates.insert(index, (base, elapsed)),
            }
        }
    }
    for (base, increment) in &mut base_busy_updates {
        *increment = base_busy_wall
            .get(*base)
            .copied()
            .unwrap_or_default()
            .checked_add(*increment)
            .ok_or(EngineV2Error::TickOverflow)?;
    }

    let mut completed_jobs = SmallVec::<[(JobId, Tick); 8]>::new();
    for edit in cursor_edits {
        if edit
            .after
            .as_ref()
            .is_some_and(|cursor| cursor.is_complete())
        {
            if let Some(job) = cursor_jobs.get(&edit.cursor) {
                if !job_end.contains_key(job) {
                    if let Err(index) =
                        completed_jobs.binary_search_by_key(job, |(candidate, _)| *candidate)
                    {
                        completed_jobs.insert(index, (*job, state.now));
                    }
                }
            }
        }
    }
    let (explicit_increment, logical_boundaries) = match diagnostics {
        StepDiagnosticContribution::Partial => (0, 0),
        StepDiagnosticContribution::Explicit => (1, 1),
    };
    let explicit_kernel_steps = state
        .diagnostics
        .explicit_kernel_steps
        .checked_add(explicit_increment)
        .ok_or(EngineV2Error::IdentityOverflow("explicit kernel step"))?;
    let cumulative_logical_boundaries = explicit_kernel_steps;
    let boundary_ordinal = boundary_ordinal
        .checked_add(logical_boundaries)
        .ok_or(EngineV2Error::IdentityOverflow("session boundary ordinal"))?;
    let max_resident_scheduler_objects = match diagnostics {
        StepDiagnosticContribution::Partial => state.diagnostics.max_resident_scheduler_objects,
        StepDiagnosticContribution::Explicit => state
            .diagnostics
            .max_resident_scheduler_objects
            .max(resident_scheduler_objects(state)?),
    };
    Ok(RuntimeStepProjection {
        base_busy_wall: base_busy_updates,
        completed_jobs,
        explicit_kernel_steps,
        max_resident_scheduler_objects,
        logical_boundaries,
        cumulative_logical_boundaries,
        boundary_ordinal,
    })
}

pub(super) fn maybe_inject_runtime_failure(inject: bool) -> Result<(), EngineV2Error> {
    if inject {
        Err(invariant(
            "injected failure after kernel apply and before runtime commit",
        ))
    } else {
        Ok(())
    }
}

pub(super) fn rollback_applied_delta(
    state: &mut SchedulerState,
    delta: &TransitionDelta,
    error: EngineV2Error,
) -> EngineV2Error {
    match state.revert_known_applied_delta(delta) {
        Ok(()) => error,
        Err(rollback_error) => invariant(format!(
            "transition failed ({error}); runtime rollback also failed ({rollback_error})"
        )),
    }
}

pub(super) fn invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "runtime-session",
        message: message.into(),
    }
}
