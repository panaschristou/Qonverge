use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use smallvec::SmallVec;

use crate::api::{NativeConfig, NativeJobSpec, NativeObservationSnapshot, NativeSummary};
use crate::engine_v2::accounting::{
    build_native_summary, AccountingDelta, ResourceSummaryMetadata, TraceSink,
};
use crate::engine_v2::foundation::error::EngineV2Error;
use crate::engine_v2::foundation::ids::{CursorId, JobId, ResourceId};
use crate::engine_v2::foundation::parallel::ParallelDomainExecutor;
use crate::engine_v2::foundation::time::Tick;
use crate::engine_v2::ir::lower_native_jobs;
use crate::engine_v2::scheduler::event::EventKey;
use crate::engine_v2::scheduler::kernel::{
    Boundary, Kernel, ReusableKernelExecution, SegmentedBoundaryJournal,
};
use crate::engine_v2::scheduler::state::SchedulerState;

use super::executor::{
    assert_terminal_state, base_summary, cursor_id, native_diagnostics, prepare_scheduler_state,
    resident_scheduler_objects, summary_metadata, ExecutionMode,
};
use super::native_diagnostics::build_native_debug_counters;
use super::observation::{ObservationPosition, ObservationTarget, SessionStop, StateView};
use super::progress::ExecutionProgressReporter;

type RuntimeEventKeys = SmallVec<[EventKey; 8]>;

mod archive;
mod continuation;
mod model;
mod projection;
#[cfg(test)]
mod testing;

pub use model::SessionStep;

use model::PartialBoundaryContinuation;
use projection::{
    apply_exact_continuation_segments, commit, consumed_event_keys, event_segment_index, invariant,
    maybe_inject_runtime_failure, observation_position, phase_index, project_runtime_step,
    rollback_applied_delta, select_event_key, StepDiagnosticContribution,
};

pub struct SimulationSession {
    config: NativeConfig,
    source_jobs: Option<Arc<[NativeJobSpec]>>,
    mode: ExecutionMode,
    state: SchedulerState,
    parallel: ParallelDomainExecutor,
    progress: ExecutionProgressReporter,
    reusable_kernel_execution: ReusableKernelExecution,
    segmented_boundary_journal: SegmentedBoundaryJournal,
    cursor_jobs: BTreeMap<CursorId, JobId>,
    jobs_submitted: usize,
    resources: BTreeMap<ResourceId, ResourceSummaryMetadata>,
    arrivals: BTreeMap<JobId, Tick>,
    job_end: BTreeMap<JobId, Tick>,
    base_busy_wall: BTreeMap<String, i128>,
    boundary_ordinal: u64,
    partial_boundary: Option<PartialBoundaryContinuation>,
    processed_event_tick: Option<Tick>,
    processed_events_at_tick: RuntimeEventKeys,
    processed_phase_counts: [u64; 7],
    #[cfg(test)]
    fail_after_kernel_before_runtime_commit: bool,
}

impl SimulationSession {
    pub fn new(config: NativeConfig, jobs: Vec<NativeJobSpec>) -> Result<Self, EngineV2Error> {
        Self::new_with_archive_inputs(config, jobs, true)
    }

    pub(super) fn new_without_archive_inputs(
        config: NativeConfig,
        jobs: Vec<NativeJobSpec>,
    ) -> Result<Self, EngineV2Error> {
        Self::new_with_archive_inputs(config, jobs, false)
    }

    fn new_with_archive_inputs(
        config: NativeConfig,
        jobs: Vec<NativeJobSpec>,
        retain_archive_inputs: bool,
    ) -> Result<Self, EngineV2Error> {
        let source_jobs = retain_archive_inputs.then(|| Arc::<[NativeJobSpec]>::from(jobs.clone()));
        let execution = config
            .runtime
            .scheduler
            .execution
            .trim()
            .to_ascii_lowercase();
        let mode = ExecutionMode::parse(&execution)?;
        let original_jobs = jobs
            .iter()
            .map(|job| JobId(job.job_id))
            .collect::<BTreeSet<_>>();
        let cursor_jobs = original_jobs
            .iter()
            .map(|job| (cursor_id(*job), *job))
            .collect::<BTreeMap<_, _>>();
        let jobs_submitted = original_jobs.len();
        let lowered = lower_native_jobs(&config, jobs)?;
        let resources = summary_metadata(&lowered)?;
        let arrivals = original_jobs
            .iter()
            .map(|job| {
                lowered
                    .source_catalog
                    .jobs
                    .get(job)
                    .map(|source| (*job, source.arrival))
                    .ok_or_else(|| {
                        EngineV2Error::ModelValidation(format!(
                            "lowered source catalog is missing submitted job {}",
                            job.0
                        ))
                    })
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        let state = prepare_scheduler_state(&config, lowered)?;
        let parallel = ParallelDomainExecutor::new(config.runtime.scheduler.parallel_domains)?;
        Ok(Self {
            config,
            source_jobs,
            mode,
            state,
            parallel,
            progress: ExecutionProgressReporter::from_env(),
            reusable_kernel_execution: ReusableKernelExecution::default(),
            segmented_boundary_journal: SegmentedBoundaryJournal::default(),
            cursor_jobs,
            jobs_submitted,
            resources,
            arrivals,
            job_end: BTreeMap::new(),
            base_busy_wall: BTreeMap::new(),
            boundary_ordinal: 0,
            partial_boundary: None,
            processed_event_tick: None,
            processed_events_at_tick: RuntimeEventKeys::new(),
            processed_phase_counts: [0; 7],
            #[cfg(test)]
            fail_after_kernel_before_runtime_commit: false,
        })
    }

    pub fn peek_next_boundary(&self) -> Option<Boundary> {
        self.partial_boundary
            .as_ref()
            .map(|continuation| Boundary {
                at: continuation.at,
            })
            .or_else(|| Kernel::peek_next_boundary(&self.state))
    }

    pub const fn boundary_ordinal(&self) -> u64 {
        self.boundary_ordinal
    }

    pub fn step(&mut self) -> Result<SessionStep, EngineV2Error> {
        let boundary = self.peek_next_boundary().ok_or(EngineV2Error::NoBoundary)?;
        let mode = self.mode;
        let parallel = &self.parallel;
        let mut step_state = StepState {
            state: &mut self.state,
            progress: &mut self.progress,
            reusable_kernel_execution: &mut self.reusable_kernel_execution,
            segmented_boundary_journal: &mut self.segmented_boundary_journal,
            cursor_jobs: &self.cursor_jobs,
            jobs_submitted: self.jobs_submitted,
            resources: &self.resources,
            job_end: &mut self.job_end,
            base_busy_wall: &mut self.base_busy_wall,
            boundary_ordinal: &mut self.boundary_ordinal,
            partial_boundary: &mut self.partial_boundary,
            processed_event_tick: &mut self.processed_event_tick,
            processed_events_at_tick: &mut self.processed_events_at_tick,
            processed_phase_counts: &mut self.processed_phase_counts,
            #[cfg(test)]
            fail_after_kernel_before_runtime_commit: &mut self
                .fail_after_kernel_before_runtime_commit,
        };
        parallel.install(move |parallel_domains| step_state.apply(mode, boundary, parallel_domains))
    }

    pub fn resume(&mut self) -> Result<SessionStep, EngineV2Error> {
        self.step()
    }

    pub fn run_to_completion(&mut self) -> Result<(), EngineV2Error> {
        while self.peek_next_boundary().is_some() {
            self.step()?;
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Result<NativeObservationSnapshot, EngineV2Error> {
        StateView::new(
            &self.state,
            &self.resources,
            &self.cursor_jobs,
            &self.job_end,
            &self.base_busy_wall,
            self.jobs_submitted,
            self.boundary_ordinal,
            self.partial_boundary
                .as_ref()
                .map(|continuation| continuation.at),
            self.mode,
        )
        .snapshot()
    }

    pub fn advance_until(
        &mut self,
        target: &ObservationTarget,
    ) -> Result<SessionStop, EngineV2Error> {
        let emit_progress = self.progress.emission_enabled();
        let mut transaction = self.observation_probe_fork()?;
        let stop = transaction.advance_until_unchecked(target)?;
        transaction.progress.set_emission_enabled(emit_progress);
        *self = transaction;
        Ok(stop)
    }

    pub(super) fn observation_probe_fork(&self) -> Result<Self, EngineV2Error> {
        Ok(Self {
            config: self.config.clone(),
            source_jobs: self.source_jobs.as_ref().map(Arc::clone),
            mode: self.mode,
            state: self.state.snapshot_fork(),
            parallel: ParallelDomainExecutor::new(self.config.runtime.scheduler.parallel_domains)?,
            progress: self.progress.silent_fork(),
            reusable_kernel_execution: ReusableKernelExecution::default(),
            segmented_boundary_journal: SegmentedBoundaryJournal::default(),
            cursor_jobs: self.cursor_jobs.clone(),
            jobs_submitted: self.jobs_submitted,
            resources: self.resources.clone(),
            arrivals: self.arrivals.clone(),
            job_end: self.job_end.clone(),
            base_busy_wall: self.base_busy_wall.clone(),
            boundary_ordinal: self.boundary_ordinal,
            partial_boundary: self.partial_boundary.clone(),
            processed_event_tick: self.processed_event_tick,
            processed_events_at_tick: self.processed_events_at_tick.clone(),
            processed_phase_counts: self.processed_phase_counts,
            #[cfg(test)]
            fail_after_kernel_before_runtime_commit: self.fail_after_kernel_before_runtime_commit,
        })
    }

    fn advance_until_unchecked(
        &mut self,
        target: &ObservationTarget,
    ) -> Result<SessionStop, EngineV2Error> {
        match target {
            ObservationTarget::BoundaryOrdinal(target_ordinal) => {
                if *target_ordinal < self.boundary_ordinal
                    || (*target_ordinal == self.boundary_ordinal && self.partial_boundary.is_some())
                {
                    return Err(EngineV2Error::ObservationTargetPassed(format!(
                        "boundary ordinal {target_ordinal} is behind the current committed position"
                    )));
                }
                while self.boundary_ordinal < *target_ordinal {
                    if self.peek_next_boundary().is_none() {
                        return Err(EngineV2Error::ObservationTargetUnreachable(format!(
                            "boundary ordinal {target_ordinal} exceeds the terminal boundary"
                        )));
                    }
                    self.step()?;
                }
            }
            ObservationTarget::Event { key, .. } => {
                self.advance_to_event_target(target, key.at)?;
            }
            ObservationTarget::TimePhase { tick, .. } => {
                self.advance_to_event_target(target, *tick)?;
            }
        }
        Ok(SessionStop {
            target: target.clone(),
            boundary_ordinal: self.boundary_ordinal,
            now: self.state.now,
            terminal: self.peek_next_boundary().is_none(),
        })
    }

    fn advance_to_event_target(
        &mut self,
        target: &ObservationTarget,
        target_tick: Tick,
    ) -> Result<(), EngineV2Error> {
        self.reject_passed_event_target(target, target_tick)?;
        loop {
            let boundary = self.peek_next_boundary().ok_or_else(|| {
                EngineV2Error::ObservationTargetNotFound(format!(
                    "{target:?} has no matching canonical event"
                ))
            })?;
            if boundary.at < target_tick {
                self.step()?;
                continue;
            }
            if boundary.at > target_tick {
                return Err(EngineV2Error::ObservationTargetNotFound(format!(
                    "{target:?} has no matching canonical event at tick {}",
                    target_tick.raw()
                )));
            }
            return self.step_until_event_target(boundary, target);
        }
    }

    fn reject_passed_event_target(
        &self,
        target: &ObservationTarget,
        target_tick: Tick,
    ) -> Result<(), EngineV2Error> {
        if target_tick < self.state.now {
            return Err(EngineV2Error::ObservationTargetPassed(format!(
                "{target:?} is before current tick {}",
                self.state.now.raw()
            )));
        }
        if self.processed_event_tick != Some(target_tick) {
            return Ok(());
        }
        let passed = match target {
            ObservationTarget::Event { key, .. } => self.processed_events_at_tick.contains(key),
            ObservationTarget::TimePhase {
                phase, occurrence, ..
            } => self.processed_phase_counts[phase_index(*phase)] > *occurrence,
            ObservationTarget::BoundaryOrdinal(_) => false,
        };
        if passed {
            return Err(EngineV2Error::ObservationTargetPassed(format!(
                "{target:?} was already consumed at tick {}",
                target_tick.raw()
            )));
        }
        Ok(())
    }

    fn step_until_event_target(
        &mut self,
        boundary: Boundary,
        target: &ObservationTarget,
    ) -> Result<(), EngineV2Error> {
        let mode = self.mode;
        let mut step_state = StepState {
            state: &mut self.state,
            progress: &mut self.progress,
            reusable_kernel_execution: &mut self.reusable_kernel_execution,
            segmented_boundary_journal: &mut self.segmented_boundary_journal,
            cursor_jobs: &self.cursor_jobs,
            jobs_submitted: self.jobs_submitted,
            resources: &self.resources,
            job_end: &mut self.job_end,
            base_busy_wall: &mut self.base_busy_wall,
            boundary_ordinal: &mut self.boundary_ordinal,
            partial_boundary: &mut self.partial_boundary,
            processed_event_tick: &mut self.processed_event_tick,
            processed_events_at_tick: &mut self.processed_events_at_tick,
            processed_phase_counts: &mut self.processed_phase_counts,
            #[cfg(test)]
            fail_after_kernel_before_runtime_commit: &mut self
                .fail_after_kernel_before_runtime_commit,
        };
        step_state
            .apply_until_event(mode, boundary, target)
            .map(|_| ())
    }

    pub fn is_terminal(&self) -> bool {
        self.peek_next_boundary().is_none()
    }

    pub fn finish(&self) -> Result<NativeSummary, EngineV2Error> {
        self.observation_probe_fork()?.into_summary()
    }

    pub(in crate::engine_v2) fn into_summary(mut self) -> Result<NativeSummary, EngineV2Error> {
        self.state.accounting.apply(&AccountingDelta {
            base_busy_wall: self.base_busy_wall,
            ..AccountingDelta::default()
        })?;
        assert_terminal_state(&self.state)?;
        self.state.trace.flush_committed()?;

        let diagnostics = native_diagnostics(&self.state, self.mode);
        let summary = base_summary(
            &self.config,
            self.jobs_submitted,
            &self.arrivals,
            &self.job_end,
            self.mode,
        )?;
        let mut summary = build_native_summary(&self.state, &self.resources, diagnostics, summary)?;
        summary.qec_debug_counters = build_native_debug_counters(&self.state, &summary)?;
        Ok(summary)
    }

    #[cfg(test)]
    pub(super) fn fail_after_kernel_before_runtime_commit_for_test(&mut self) {
        self.fail_after_kernel_before_runtime_commit = true;
    }

    #[cfg(test)]
    pub(super) fn replace_scheduler_state_for_test(&mut self, state: SchedulerState) {
        for resource in state.resources.resource_ids() {
            self.resources.entry(resource).or_insert_with(|| {
                ResourceSummaryMetadata::internal(
                    format!("internal_{}", resource.0),
                    format!("internal_{}", resource.0),
                    1,
                )
                .expect("test resource metadata is valid")
            });
        }
        self.state = state;
        self.reusable_kernel_execution = ReusableKernelExecution::default();
        self.segmented_boundary_journal = SegmentedBoundaryJournal::default();
        self.job_end.clear();
        self.base_busy_wall.clear();
        self.boundary_ordinal = 0;
        self.partial_boundary = None;
        self.processed_event_tick = None;
        self.processed_events_at_tick.clear();
        self.processed_phase_counts = [0; 7];
    }
}

struct StepState<'a> {
    state: &'a mut SchedulerState,
    progress: &'a mut ExecutionProgressReporter,
    reusable_kernel_execution: &'a mut ReusableKernelExecution,
    segmented_boundary_journal: &'a mut SegmentedBoundaryJournal,
    cursor_jobs: &'a BTreeMap<CursorId, JobId>,
    jobs_submitted: usize,
    resources: &'a BTreeMap<ResourceId, ResourceSummaryMetadata>,
    job_end: &'a mut BTreeMap<JobId, Tick>,
    base_busy_wall: &'a mut BTreeMap<String, i128>,
    boundary_ordinal: &'a mut u64,
    partial_boundary: &'a mut Option<PartialBoundaryContinuation>,
    processed_event_tick: &'a mut Option<Tick>,
    processed_events_at_tick: &'a mut RuntimeEventKeys,
    processed_phase_counts: &'a mut [u64; 7],
    #[cfg(test)]
    fail_after_kernel_before_runtime_commit: &'a mut bool,
}

impl StepState<'_> {
    fn apply(
        &mut self,
        mode: ExecutionMode,
        boundary: Boundary,
        parallel_domains: bool,
    ) -> Result<SessionStep, EngineV2Error> {
        #[cfg(test)]
        let inject_runtime_failure = std::mem::take(self.fail_after_kernel_before_runtime_commit);
        #[cfg(not(test))]
        let inject_runtime_failure = false;

        if self.partial_boundary.is_some() {
            return self.apply_partial_boundary(mode, boundary, inject_runtime_failure);
        }

        // Batch timeouts require a complete event journal for the current boundary.
        let batch = self.state.policy.kind == crate::engine_v2::PolicyKind::TimeoutBatch;
        let (projection, consumed_events) = if !parallel_domains && !batch {
            let (projection, consumed_events) = {
                let applied = Kernel::apply_boundary_segmented_reusing(
                    self.state,
                    boundary,
                    self.reusable_kernel_execution,
                    self.segmented_boundary_journal,
                )?;
                let consumed_events = applied
                    .consumed_event_keys(self.state)?
                    .into_iter()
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
                        applied.active_resource_wall(),
                        applied.cursor_edits(),
                        StepDiagnosticContribution::Explicit,
                    )
                })();
                (projection, consumed_events)
            };
            match projection {
                Ok(projection) => (projection, consumed_events),
                Err(error) => {
                    return Err(self.segmented_boundary_journal.rollback_error(
                        self.state,
                        error,
                        "runtime-session",
                    ));
                }
            }
        } else {
            let owned_delta = if parallel_domains {
                Kernel::apply_boundary_with_parallel_domains(self.state, boundary)?
            } else {
                Kernel::apply_boundary(self.state, boundary)?
            };
            let consumed_events = owned_delta
                .consumed
                .iter()
                .map(|event| event.key)
                .collect::<RuntimeEventKeys>();
            let projection = (|| {
                maybe_inject_runtime_failure(inject_runtime_failure)?;
                let diagnostics = StepDiagnosticContribution::Explicit;
                project_runtime_step(
                    self.state,
                    self.resources,
                    self.cursor_jobs,
                    self.job_end,
                    self.base_busy_wall,
                    *self.boundary_ordinal,
                    owned_delta
                        .accounting
                        .active_resource_wall
                        .iter()
                        .map(|(resources, elapsed)| (resources.as_slice(), *elapsed)),
                    owned_delta.cursors.iter(),
                    diagnostics,
                )
            })();
            match projection {
                Ok(projection) => (projection, consumed_events),
                Err(error) => {
                    return Err(rollback_applied_delta(self.state, &owned_delta, error));
                }
            }
        };
        Ok(commit(self, projection, mode, consumed_events, None))
    }

    fn apply_until_event(
        &mut self,
        mode: ExecutionMode,
        boundary: Boundary,
        target: &ObservationTarget,
    ) -> Result<SessionStep, EngineV2Error> {
        #[cfg(test)]
        let inject_runtime_failure = std::mem::take(self.fail_after_kernel_before_runtime_commit);
        #[cfg(not(test))]
        let inject_runtime_failure = false;

        if self.partial_boundary.is_some() {
            return self.apply_partial_boundary_until_event(
                mode,
                boundary,
                target,
                inject_runtime_failure,
            );
        }
        Kernel::apply_boundary_segmented_reusing(
            self.state,
            boundary,
            self.reusable_kernel_execution,
            self.segmented_boundary_journal,
        )?;
        let materialized_segments = match self
            .segmented_boundary_journal
            .materialized_segments(self.state)
        {
            Ok(segments) => segments,
            Err(error) => {
                return Err(self.segmented_boundary_journal.rollback_error(
                    self.state,
                    error,
                    "observation-target-materialization",
                ));
            }
        };
        let all_consumed = consumed_event_keys(&materialized_segments);
        let selected = match select_event_key(
            target,
            &all_consumed,
            *self.processed_event_tick,
            self.processed_phase_counts,
        ) {
            Ok(selected) => selected,
            Err(error) => {
                return Err(self.segmented_boundary_journal.rollback_error(
                    self.state,
                    error,
                    "observation-target",
                ));
            }
        };
        let segment = match event_segment_index(&materialized_segments, selected) {
            Ok(Some(segment)) => segment,
            Ok(None) => {
                return Err(self.segmented_boundary_journal.rollback_error(
                    self.state,
                    EngineV2Error::ObservationTargetNotFound(format!(
                        "{target:?} was not consumed by the canonical boundary"
                    )),
                    "observation-target",
                ));
            }
            Err(error) => {
                return Err(self.segmented_boundary_journal.rollback_error(
                    self.state,
                    error,
                    "observation-target",
                ));
            }
        };
        let keep_segments = match observation_position(target) {
            ObservationPosition::Before => segment,
            ObservationPosition::After => {
                segment
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "observation boundary segment",
                    ))?
            }
        };
        let full_segment_count = materialized_segments.len();
        let canonical_resident_objects = match resident_scheduler_objects(self.state) {
            Ok(resident) => resident,
            Err(error) => {
                return Err(self.segmented_boundary_journal.rollback_error(
                    self.state,
                    error,
                    "observation-target-resident",
                ));
            }
        };
        let continuation =
            (keep_segments < full_segment_count).then(|| PartialBoundaryContinuation {
                at: boundary.at,
                canonical_resident_objects,
                remaining: materialized_segments[keep_segments..].to_vec(),
            });
        if let Err(error) = self
            .segmented_boundary_journal
            .rollback_suffix(self.state, keep_segments)
        {
            return Err(self.segmented_boundary_journal.rollback_error(
                self.state,
                error,
                "observation-target",
            ));
        }
        let retained_events = self
            .segmented_boundary_journal
            .consumed_event_keys(self.state)?;
        let diagnostics = if continuation.is_none() {
            StepDiagnosticContribution::Explicit
        } else {
            StepDiagnosticContribution::Partial
        };
        let projection = {
            let applied = self.segmented_boundary_journal.applied();
            (|| {
                maybe_inject_runtime_failure(inject_runtime_failure)?;
                project_runtime_step(
                    self.state,
                    self.resources,
                    self.cursor_jobs,
                    self.job_end,
                    self.base_busy_wall,
                    *self.boundary_ordinal,
                    applied.active_resource_wall(),
                    applied.cursor_edits(),
                    diagnostics,
                )
            })()
        };
        match projection {
            Ok(projection) => Ok(commit(
                self,
                projection,
                mode,
                retained_events,
                continuation,
            )),
            Err(error) => Err(self.segmented_boundary_journal.rollback_error(
                self.state,
                error,
                "runtime-observation",
            )),
        }
    }
}
