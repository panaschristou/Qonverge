use super::{
    apply_exact_continuation_segments, commit, consumed_event_keys, event_segment_index, invariant,
    maybe_inject_runtime_failure, observation_position, project_runtime_step,
    rollback_applied_delta, select_event_key, Boundary, EngineV2Error, ExecutionMode,
    ObservationPosition, ObservationTarget, PartialBoundaryContinuation, RuntimeEventKeys,
    SessionStep, StepDiagnosticContribution, StepState,
};

impl StepState<'_> {
    pub(super) fn apply_partial_boundary_until_event(
        &mut self,
        mode: ExecutionMode,
        boundary: Boundary,
        target: &ObservationTarget,
        inject_runtime_failure: bool,
    ) -> Result<SessionStep, EngineV2Error> {
        let continuation = self
            .partial_boundary
            .as_ref()
            .ok_or_else(|| invariant("missing partial-boundary continuation"))?;
        if !matches!(mode, ExecutionMode::Microstep) || continuation.at != boundary.at {
            return Err(EngineV2Error::KernelInvariant {
                phase: "runtime-observation",
                message: "only an observation-aware scalar mode may select inside its exact partial boundary"
                    .to_string(),
            });
        }
        let all_consumed = consumed_event_keys(&continuation.remaining);
        let selected = select_event_key(
            target,
            &all_consumed,
            *self.processed_event_tick,
            self.processed_phase_counts,
        )?;
        let segment = event_segment_index(&continuation.remaining, selected)?.ok_or_else(|| {
            EngineV2Error::ObservationTargetNotFound(format!(
                "{target:?} was not consumed by the canonical continuation"
            ))
        })?;
        let apply_segments = match observation_position(target) {
            ObservationPosition::Before => segment,
            ObservationPosition::After => {
                segment
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "observation continuation segment",
                    ))?
            }
        };
        let applied = apply_exact_continuation_segments(
            self.state,
            &continuation.remaining[..apply_segments],
        )?;
        let next_continuation =
            (apply_segments < continuation.remaining.len()).then(|| PartialBoundaryContinuation {
                at: boundary.at,
                canonical_resident_objects: continuation.canonical_resident_objects,
                remaining: continuation.remaining[apply_segments..].to_vec(),
            });
        let diagnostics = if next_continuation.is_none() {
            StepDiagnosticContribution::Explicit
        } else {
            StepDiagnosticContribution::Partial
        };
        let consumed_events = applied
            .consumed
            .iter()
            .map(|event| event.key)
            .collect::<RuntimeEventKeys>();
        let projection = (|| {
            maybe_inject_runtime_failure(inject_runtime_failure)?;
            project_runtime_step(
                self.state,
                self.resources,
                self.cursor_jobs,
                self.job_end,
                self.base_busy_wall,
                *self.boundary_ordinal,
                applied
                    .accounting
                    .active_resource_wall
                    .iter()
                    .map(|(resources, elapsed)| (resources.as_slice(), *elapsed)),
                applied.cursors.iter(),
                diagnostics,
            )
        })();
        match projection {
            Ok(mut projection) => {
                if next_continuation.is_none() {
                    projection.retain_resident_objects(continuation.canonical_resident_objects);
                }
                Ok(commit(
                    self,
                    projection,
                    mode,
                    consumed_events,
                    next_continuation,
                ))
            }
            Err(error) if apply_segments == 0 => Err(error),
            Err(error) => Err(rollback_applied_delta(self.state, &applied, error)),
        }
    }

    pub(super) fn apply_partial_boundary(
        &mut self,
        mode: ExecutionMode,
        boundary: Boundary,
        inject_runtime_failure: bool,
    ) -> Result<SessionStep, EngineV2Error> {
        let continuation = self
            .partial_boundary
            .as_ref()
            .ok_or_else(|| invariant("missing partial-boundary continuation"))?;
        if !matches!(mode, ExecutionMode::Microstep) || continuation.at != boundary.at {
            return Err(EngineV2Error::KernelInvariant {
                phase: "runtime-observation",
                message:
                    "only an observation-aware scalar mode may resume its exact partial boundary"
                        .to_string(),
            });
        }
        let applied =
            apply_exact_continuation_segments(self.state, continuation.remaining.as_slice())?;
        let consumed_events = applied
            .consumed
            .iter()
            .map(|event| event.key)
            .collect::<RuntimeEventKeys>();
        let projection = (|| {
            maybe_inject_runtime_failure(inject_runtime_failure)?;
            project_runtime_step(
                self.state,
                self.resources,
                self.cursor_jobs,
                self.job_end,
                self.base_busy_wall,
                *self.boundary_ordinal,
                applied
                    .accounting
                    .active_resource_wall
                    .iter()
                    .map(|(resources, elapsed)| (resources.as_slice(), *elapsed)),
                applied.cursors.iter(),
                StepDiagnosticContribution::Explicit,
            )
        })();
        match projection {
            Ok(mut projection) => {
                projection.retain_resident_objects(continuation.canonical_resident_objects);
                Ok(commit(self, projection, mode, consumed_events, None))
            }
            Err(error) => Err(rollback_applied_delta(self.state, &applied, error)),
        }
    }
}
