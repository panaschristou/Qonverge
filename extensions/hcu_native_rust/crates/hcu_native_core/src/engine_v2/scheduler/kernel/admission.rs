use std::collections::{BTreeMap, BTreeSet};

use crate::engine_v2::ir::OperationTemplate;

use super::super::resource_behavior::{
    AdmissionFeasibilitySignature, BehaviorGuardStatus, BlockedResourceBehaviorCell,
    ResourceBehaviorCellKey, ResourceBehaviorDomainProof, ResourceDependencySet,
};
use super::super::{
    AdmissionGuard, BatchDemand, BatchDiscipline, Candidate, CandidateClass, CandidateEligibility,
    CandidateRank, CapacityVector, CompactResourceAdmission, ConstructionContext, DurationTick,
    EngineV2Error, InstanceId, InstanceStatus, JobId, MaterializationLimits, NodeTemplate,
    OperationScheduling, OwnershipGuard, OwnershipKey, OwnershipTemplate, PlanningAuthority,
    PolicyPopulation, PolicyRankRegime, PolicyState, PreparedCompactResourceAdmission,
    PreparedResourceDependencyAuthority, Program, QecPhase, ReadyEntry, ResourceBindingGuard,
    ResourceBindingKey, ResourceClass, ResourceDemand, ResourceEligibility, ResourceId,
    ResourceTransaction, RouteDemand, RouteEndpointId, RuntimeInstance, SchedulerState, SequenceId,
    TokenId,
};
use super::PreparedAdmissionReceipt;

#[cfg(test)]
mod cache_telemetry;
mod candidate;
mod continuation;
mod liveness;
mod planning;
mod qec_ready;
#[cfg(test)]
mod telemetry;

#[cfg(test)]
pub(super) use cache_telemetry::set_compact_admission_liveness_control_for_test;
#[cfg(test)]
use cache_telemetry::{
    admission_intent_cache_footprint_for_test, candidate_projection_tracking_enabled_for_test,
    legacy_admission_behavior_cache_control_enabled,
    legacy_admission_candidate_reprojection_control_enabled,
    legacy_admission_intent_cache_control_enabled, record_admission_intent_cache_footprint,
    ADMISSION_INTENT_PREPARATION_COUNT, CANDIDATE_PROJECTION_COUNT,
};
#[cfg(test)]
pub(in crate::engine_v2) use cache_telemetry::{
    admission_intent_preparation_count_for_test, candidate_projection_count_for_test,
    reset_admission_intent_preparation_count_for_test, reset_candidate_projection_count_for_test,
    set_legacy_admission_behavior_cache_control_for_test,
    set_legacy_admission_candidate_reprojection_control_for_test,
};
use qec_ready::QecReadyByJob;

#[cfg(test)]
pub(super) use continuation::admission_order_continuation_control_enabled;
#[cfg(test)]
pub(in crate::engine_v2) use continuation::{
    admission_epoch_continuation_accepts_for_test, admission_epoch_survivor_validations_for_test,
    reset_admission_epoch_survivor_validations_for_test,
    set_admission_order_continuation_control_for_test,
};
#[cfg(test)]
pub(in crate::engine_v2) use telemetry::{
    admission_order_rebuild_footprint_for_test, reset_admission_order_rebuild_footprint_for_test,
    set_admission_order_transition_profile_tracking_for_test,
};
#[cfg(test)]
pub(super) use telemetry::{
    admission_order_transition_profile_tracking_enabled,
    record_admission_order_continuation_for_test, record_admission_order_rebuild_for_test,
};

#[cfg(test)]
use candidate::candidate_from_ready;
use candidate::{candidate, resolve_resource_eligibility};
use liveness::AdmissionLiveness;
#[cfg(test)]
use liveness::INLINE_ADMISSION_LIVENESS;
use planning::{
    admission_behavior_probe, collect_candidates_into, is_reversible_cell_fallback,
    operation_scheduling_scalars, parallel_domain_guard, plan_direct_admit_at_frontier,
    plan_intent, prepare_intent, refresh_parallel_plan,
};

#[derive(Clone, Debug)]
pub(super) struct AdmissionCandidate {
    pub candidate: Candidate,
    pub ready: ReadyEntry,
    job: JobId,
}

pub(super) struct AdmissionPlan {
    pub operation: AdmissionResourcePlan,
    pub receipt: Option<PreparedAdmissionReceipt>,
    pub action: AdmissionAction,
    pub guard: AdmissionGuard,
    pub duration: DurationTick,
    pub internally_timed: bool,
    pub lifecycle: AdmissionLifecycle,
    pub defer_internal_boundary: bool,
}

pub(super) enum AdmissionResourcePlan {
    Rich(ResourceTransaction),
    Compact(PreparedCompactResourceAdmission),
}

impl AdmissionResourcePlan {
    pub(super) fn allocations(&self) -> &[super::super::Allocation] {
        match self {
            Self::Rich(operation) => operation.allocations(),
            Self::Compact(operation) => operation.allocations(),
        }
    }

    pub(super) fn allocation_frontier(&self) -> (u64, u64) {
        match self {
            Self::Rich(operation) => operation.allocation_frontier(),
            Self::Compact(operation) => operation.allocation_frontier(),
        }
    }

    pub(super) fn as_rich(&self) -> Option<&ResourceTransaction> {
        match self {
            Self::Rich(operation) => Some(operation),
            Self::Compact(_) => None,
        }
    }

    pub(super) fn into_rich(self) -> Result<ResourceTransaction, EngineV2Error> {
        match self {
            Self::Rich(operation) => Ok(operation),
            Self::Compact(_) => Err(admission_order_invariant(
                "compact resource admission escaped its authoritative commit path",
            )),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum AdmissionAction {
    Admit,
    Preempt { victims: Vec<InstanceId> },
    Resume,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum AdmissionLifecycle {
    Service,
    Acquire(OwnershipTemplate),
    Release,
}

#[derive(Clone, Copy)]
struct OperationSchedulingScalars {
    duration: DurationTick,
    resource: ResourceClass,
    class: CandidateClass,
    task_device_workload: DurationTick,
    next_node_workload: DurationTick,
    feeds_qa: bool,
    feeds_dqc: bool,
    qec_drain_overage: u64,
}

impl OperationSchedulingScalars {
    fn from_scheduling(scheduling: &OperationScheduling) -> Self {
        Self {
            duration: scheduling.duration,
            resource: scheduling.resource,
            class: scheduling.class,
            task_device_workload: scheduling.task_device_workload,
            next_node_workload: scheduling.next_node_workload,
            feeds_qa: scheduling.feeds_qa,
            feeds_dqc: scheduling.feeds_dqc,
            qec_drain_overage: scheduling.qec_drain_overage,
        }
    }
}

pub(super) struct AdmissionOrder {
    planned_at: super::super::Tick,
    program: Program,
    policy: PolicyState,
    scheduler_choice_authority: super::PreparedSchedulerChoiceAuthority,
    ready_population_len: usize,
    storage: AdmissionOrderStorage,
    live: AdmissionLiveness,
    population: PolicyPopulationTracker,
    rank_regime: PolicyRankRegime,
    blocked_cells: BTreeMap<ResourceBehaviorCellKey, BlockedResourceBehaviorCell>,
}

#[derive(Clone, Copy, Debug)]
struct RankedAdmissionHandle {
    candidate_index: usize,
    rank: CandidateRank,
}

#[derive(Debug, Default)]
pub(super) struct AdmissionOrderStorage {
    candidates: Vec<AdmissionCandidate>,
    ranked: Vec<RankedAdmissionHandle>,
    qec_ready_by_job: QecReadyByJob,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AdmissionIntent {
    scheduling: OperationScheduling,
    lifecycle: AdmissionLifecycle,
    guard: AdmissionGuard,
    internally_timed: bool,
    has_batch: bool,
}

struct AdmissionBehaviorProbe {
    domain: ResourceBehaviorDomainProof,
    feasibility: AdmissionFeasibilitySignature,
    key: ResourceBehaviorCellKey,
    demand_count: usize,
}

struct ParallelAdmissionInput {
    candidate: AdmissionCandidate,
    runtime: RuntimeInstance,
    intent: AdmissionIntent,
    domain: Option<ResourceBehaviorDomainProof>,
    dependencies: ResourceDependencySet,
    allocation_frontier: u64,
}

struct ParallelAdmissionOutput {
    runtime: RuntimeInstance,
    intent: AdmissionIntent,
    domain: Option<ResourceBehaviorDomainProof>,
    dependencies: ResourceDependencySet,
    planned: AdmissionPlan,
}

#[derive(Debug)]
struct AdmissionIntentEpochAuthority {
    program: Program,
    planning_authority: PlanningAuthority,
    topology_epoch: u64,
}

#[derive(Debug)]
struct CachedAdmissionIntent {
    runtime: RuntimeInstance,
    ready: ReadyEntry,
    intent: AdmissionIntent,
    kind: CachedAdmissionIntentKind,
}

#[derive(Debug)]
struct CachedBlockedAdmission {
    instance: InstanceId,
    dependencies: PreparedResourceDependencyAuthority,
    demand_count: usize,
}

#[derive(Debug)]
enum CachedAdmissionIntentKind {
    StaticOperation,
    Acquire {
        exclusive_capacity: Option<CapacityVector>,
        cohort: Option<(ResourceId, BatchDiscipline)>,
    },
}

#[derive(Debug, Default)]
pub(super) struct AdmissionIntentCache {
    authority: Option<AdmissionIntentEpochAuthority>,
    entries: Vec<CachedAdmissionIntent>,
    blocked: Vec<CachedBlockedAdmission>,
}

enum AdmissionIntentOperand {
    Owned(AdmissionIntent),
    Cached(CachedAdmissionIntent),
}

impl AsRef<AdmissionIntent> for AdmissionIntentOperand {
    fn as_ref(&self) -> &AdmissionIntent {
        match self {
            Self::Owned(intent) => intent,
            Self::Cached(entry) => &entry.intent,
        }
    }
}

#[derive(Default)]
pub(super) struct ParallelAdmissionCache {
    authority: Option<AdmissionIntentEpochAuthority>,
    entries: BTreeMap<InstanceId, ParallelAdmissionOutput>,
}

#[derive(Clone, Debug, Default)]
struct PolicyPopulationTracker {
    qa_backlog: u64,
    dqc_backlog: u64,
    dqc_control_stage_count: u64,
    control_waits: BTreeMap<DurationTick, u64>,
}

impl AdmissionOrder {
    pub(super) fn new(state: &SchedulerState) -> Result<Self, EngineV2Error> {
        Self::new_reusing(state, AdmissionOrderStorage::default())
    }

    pub(super) fn new_reusing(
        state: &SchedulerState,
        mut storage: AdmissionOrderStorage,
    ) -> Result<Self, EngineV2Error> {
        let ready_population_len = state.ready.0.len();
        #[cfg(test)]
        let candidates_timer = super::phases::begin_boundary_execution_phase(
            super::phases::BoundaryExecutionPhase::DispatchSetupCandidates,
        );
        collect_candidates_into(
            state,
            &mut storage.candidates,
            &mut storage.qec_ready_by_job,
        )?;
        #[cfg(test)]
        super::phases::finish_boundary_execution_phase(candidates_timer);
        #[cfg(test)]
        let population_rank_timer = super::phases::begin_boundary_execution_phase(
            super::phases::BoundaryExecutionPhase::DispatchSetupPopulationRank,
        );
        let population = PolicyPopulationTracker::from_candidates(state, &storage.candidates)?;
        let context = state
            .policy
            .context_with_population(state.now, population.snapshot());
        let rank_regime = context.rank_regime();
        #[cfg(test)]
        super::phases::finish_boundary_execution_phase(population_rank_timer);
        #[cfg(test)]
        let liveness_timer = super::phases::begin_boundary_execution_phase(
            super::phases::BoundaryExecutionPhase::DispatchSetupLiveness,
        );
        let live = AdmissionLiveness::new(&storage.candidates)?;
        #[cfg(test)]
        super::phases::finish_boundary_execution_phase(liveness_timer);
        #[cfg(test)]
        let population_rank_timer = super::phases::begin_boundary_execution_phase(
            super::phases::BoundaryExecutionPhase::DispatchSetupPopulationRank,
        );
        storage.ranked.clear();
        storage.ranked.reserve(storage.candidates.len());
        for (candidate_index, candidate) in storage.candidates.iter().enumerate() {
            let rank = state.policy.rank(&candidate.candidate, &context);
            storage.ranked.push(RankedAdmissionHandle {
                candidate_index,
                rank,
            });
        }
        storage
            .ranked
            .sort_unstable_by_key(|handle| std::cmp::Reverse(handle.rank));
        #[cfg(test)]
        super::phases::finish_boundary_execution_phase(population_rank_timer);
        #[cfg(test)]
        let authority_timer = super::phases::begin_boundary_execution_phase(
            super::phases::BoundaryExecutionPhase::DispatchSetupAuthority,
        );
        let program = state.program.clone();
        let policy = state.policy.clone();
        let scheduler_choice_authority = super::PreparedSchedulerChoiceAuthority::new(state);
        #[cfg(test)]
        super::phases::finish_boundary_execution_phase(authority_timer);
        Ok(Self {
            planned_at: state.now,
            program,
            policy,
            scheduler_choice_authority,
            ready_population_len,
            storage,
            live,
            population,
            rank_regime,
            blocked_cells: BTreeMap::new(),
        })
    }

    pub(super) fn rebuild(&mut self, state: &SchedulerState) -> Result<(), EngineV2Error> {
        let storage = std::mem::take(&mut self.storage);
        let rebuilt = Self::new_reusing(state, storage)?;
        *self = rebuilt;
        Ok(())
    }

    pub(super) fn into_storage(self) -> AdmissionOrderStorage {
        self.storage
    }

    fn ranked_entries(&self) -> impl Iterator<Item = (&AdmissionCandidate, CandidateRank)> + '_ {
        self.storage.ranked.iter().map(|handle| {
            (
                &self.storage.candidates[handle.candidate_index],
                handle.rank,
            )
        })
    }

    #[cfg(test)]
    fn ordered_instances_for_test(&self) -> Vec<InstanceId> {
        self.ranked_entries()
            .map(|(candidate, _)| candidate.candidate.instance)
            .collect()
    }

    #[cfg(test)]
    fn ranking_storage_identity_for_test(&self) -> [(usize, usize); 2] {
        [
            (
                self.storage.candidates.as_ptr() as usize,
                self.storage.candidates.capacity(),
            ),
            (
                self.storage.ranked.as_ptr() as usize,
                self.storage.ranked.capacity(),
            ),
        ]
    }

    pub(super) fn select(
        &mut self,
        state: &SchedulerState,
        parallel: Option<&mut ParallelAdmissionCache>,
        intent_cache: Option<&mut AdmissionIntentCache>,
    ) -> Result<Option<(AdmissionCandidate, AdmissionPlan)>, EngineV2Error> {
        self.select_with_compact_storage(state, parallel, intent_cache, None)
    }

    pub(super) fn select_reusing_compact_resource_storage(
        &mut self,
        state: &SchedulerState,
        parallel: Option<&mut ParallelAdmissionCache>,
        intent_cache: Option<&mut AdmissionIntentCache>,
        compact_storage: &mut Vec<CompactResourceAdmission>,
    ) -> Result<Option<(AdmissionCandidate, AdmissionPlan)>, EngineV2Error> {
        self.select_with_compact_storage(state, parallel, intent_cache, Some(compact_storage))
    }

    fn select_with_compact_storage(
        &mut self,
        state: &SchedulerState,
        mut parallel: Option<&mut ParallelAdmissionCache>,
        mut intent_cache: Option<&mut AdmissionIntentCache>,
        mut compact_storage: Option<&mut Vec<CompactResourceAdmission>>,
    ) -> Result<Option<(AdmissionCandidate, AdmissionPlan)>, EngineV2Error> {
        self.validate_shared_state(state)?;
        let context = state
            .policy
            .context_with_population(state.now, self.population.snapshot());
        if context.rank_regime() != self.rank_regime {
            return Err(admission_order_invariant(
                "policy rank regime changed without rebuilding admission order",
            ));
        }
        for index in 0..self.storage.ranked.len() {
            let handle = self.storage.ranked[index];
            let candidate = self
                .storage
                .candidates
                .get(handle.candidate_index)
                .ok_or_else(|| {
                    admission_order_invariant(
                        "ranked admission handle is outside candidate storage",
                    )
                })?
                .clone();
            let certified_rank = handle.rank;
            if !self.live.contains(&candidate.candidate.instance) {
                continue;
            }
            #[cfg(test)]
            if legacy_admission_candidate_reprojection_control_enabled() {
                let current_ready = state
                    .ready
                    .0
                    .get(&candidate.candidate.instance)
                    .ok_or_else(|| {
                        admission_order_invariant(
                            "live admission candidate disappeared outside the admission epoch",
                        )
                    })?;
                if current_ready != &candidate.ready
                    || candidate_from_ready(state, current_ready)? != candidate.candidate
                {
                    return Err(admission_order_invariant(
                        "live admission candidate changed outside the admission epoch",
                    ));
                }
            }
            if state.policy.rank(&candidate.candidate, &context) != certified_rank {
                return Err(admission_order_invariant(
                    "candidate rank changed inside a certified policy regime",
                ));
            }
            match state.policy.eligibility(&candidate.candidate, &context) {
                CandidateEligibility::PolicyMismatch => {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: "policy context does not match signed policy".to_string(),
                    });
                }
                CandidateEligibility::Gated => {
                    if !state
                        .policy
                        .permits_backfill_for(candidate.candidate.resource)
                    {
                        break;
                    }
                }
                CandidateEligibility::Eligible => {
                    let evaluated = parallel
                        .as_deref_mut()
                        .map(|cache| cache.remove_current(state, &candidate))
                        .transpose()?
                        .flatten();
                    let (intent_operand, evaluated_plan) = match evaluated {
                        Some((intent, planned)) => {
                            (AdmissionIntentOperand::Owned(intent), Some(planned))
                        }
                        None => match intent_cache
                            .as_deref_mut()
                            .and_then(|cache| cache.current(state, &candidate))
                        {
                            Some(intent) => (AdmissionIntentOperand::Cached(intent), None),
                            None => (
                                AdmissionIntentOperand::Owned(prepare_intent(state, &candidate)?),
                                None,
                            ),
                        },
                    };
                    let cached_intent =
                        matches!(&intent_operand, AdmissionIntentOperand::Cached(_));
                    let intent = intent_operand.as_ref();
                    let mut blocked_current = if cached_intent {
                        intent_cache
                            .as_deref_mut()
                            .map(|cache| {
                                cache.blocked_current(state, &candidate, &intent.scheduling.demands)
                            })
                            .transpose()?
                            .unwrap_or(false)
                    } else {
                        false
                    };
                    #[cfg(test)]
                    let behavior_probe_timer = super::phases::begin_boundary_execution_phase(
                        super::phases::BoundaryExecutionPhase::DispatchBehaviorProbe,
                    );
                    let probe = admission_behavior_probe(state, &candidate, &intent)?;
                    #[cfg(test)]
                    super::phases::finish_boundary_execution_phase(behavior_probe_timer);
                    if !blocked_current {
                        if let Some(probe) = probe.as_ref() {
                            let status = self
                                .blocked_cells
                                .get(&probe.key)
                                .map(|cell| cell.validate(&state.resources, probe.demand_count))
                                .transpose()?;
                            match status {
                                Some(BehaviorGuardStatus::Current) => {
                                    blocked_current = true;
                                }
                                Some(BehaviorGuardStatus::Stale) => {
                                    self.blocked_cells.remove(&probe.key);
                                }
                                None => {}
                            }
                        }
                    }
                    if blocked_current {
                        if let Some(cache) = intent_cache.as_deref_mut() {
                            cache.retain_rejected(state, &candidate, intent_operand);
                        }
                        if !state
                            .policy
                            .permits_backfill_for(candidate.candidate.resource)
                        {
                            break;
                        }
                        continue;
                    }
                    let persist_blocked = intent_cache.is_some()
                        && matches!(intent.lifecycle, AdmissionLifecycle::Acquire(_));
                    #[cfg(test)]
                    let resource_plan_timer = super::phases::begin_boundary_execution_phase(
                        super::phases::BoundaryExecutionPhase::DispatchResourcePlan,
                    );
                    let planned = match evaluated_plan {
                        Some(planned) => refresh_parallel_plan(state, &candidate, &intent, planned)
                            .or_else(|_| {
                                plan_intent(
                                    state,
                                    &candidate,
                                    &intent,
                                    compact_storage.as_deref_mut(),
                                )
                            }),
                        None => {
                            plan_intent(state, &candidate, &intent, compact_storage.as_deref_mut())
                        }
                    };
                    #[cfg(test)]
                    super::phases::finish_boundary_execution_phase(resource_plan_timer);
                    match planned {
                        Ok(plan) => {
                            if let Some(cache) = intent_cache.as_deref_mut() {
                                cache.remove(candidate.candidate.instance);
                            }
                            return Ok(Some((candidate, plan)));
                        }
                        Err(EngineV2Error::AdmissionRejected(rejection)) => {
                            if persist_blocked {
                                intent_cache
                                    .as_deref_mut()
                                    .expect("persistent behavior cache is present")
                                    .retain_blocked(
                                        state,
                                        candidate.candidate.instance,
                                        &intent.scheduling.demands,
                                        &rejection,
                                    )?;
                            }
                            if let Some(probe) = probe {
                                self.record_blocked_cell(
                                    state,
                                    probe,
                                    &intent.scheduling.demands,
                                    rejection,
                                )?;
                            }
                            if let Some(cache) = intent_cache.as_deref_mut() {
                                cache.retain_rejected(state, &candidate, intent_operand);
                            }
                            if !state
                                .policy
                                .permits_backfill_for(candidate.candidate.resource)
                            {
                                break;
                            }
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        Ok(None)
    }

    pub(super) fn evaluate_disjoint_admissions(
        &self,
        state: &SchedulerState,
    ) -> ParallelAdmissionCache {
        if self.validate_shared_state(state).is_err() {
            return ParallelAdmissionCache::default();
        }
        let context = state
            .policy
            .context_with_population(state.now, self.population.snapshot());
        let mut claimed = BTreeSet::new();
        let mut inputs = Vec::new();
        for (candidate, certified_rank) in self.ranked_entries() {
            let instance = candidate.candidate.instance;
            if !self.live.contains(&instance) {
                continue;
            }
            #[cfg(test)]
            if legacy_admission_candidate_reprojection_control_enabled() {
                let Some(current_ready) = state.ready.0.get(&instance) else {
                    continue;
                };
                if current_ready != &candidate.ready
                    || candidate_from_ready(state, current_ready).ok().as_ref()
                        != Some(&candidate.candidate)
                {
                    continue;
                }
            }
            if state.policy.rank(&candidate.candidate, &context) != certified_rank {
                continue;
            }
            match state.policy.eligibility(&candidate.candidate, &context) {
                CandidateEligibility::PolicyMismatch | CandidateEligibility::Gated => continue,
                CandidateEligibility::Eligible => {
                    let Ok(intent) = prepare_intent(state, candidate) else {
                        continue;
                    };
                    let Some((domain, dependencies)) =
                        parallel_domain_guard(state, candidate, &intent)
                    else {
                        continue;
                    };
                    let Some(runtime) = state
                        .instances
                        .0
                        .get(&candidate.candidate.instance)
                        .cloned()
                    else {
                        continue;
                    };
                    if dependencies
                        .resources()
                        .iter()
                        .any(|resource| claimed.contains(resource))
                    {
                        continue;
                    }
                    claimed.extend(dependencies.resources().iter().copied());
                    inputs.push(ParallelAdmissionInput {
                        candidate: candidate.clone(),
                        runtime,
                        intent,
                        domain,
                        dependencies,
                        allocation_frontier: 0,
                    });
                }
            }
        }
        if inputs.len() < 2 {
            return ParallelAdmissionCache::default();
        }
        let mut allocation_frontier = state.resources.next_allocation_frontier();
        for input in &mut inputs {
            input.allocation_frontier = allocation_frontier;
            let Ok(allocation_count) = u64::try_from(input.intent.scheduling.demands.len()) else {
                return ParallelAdmissionCache::default();
            };
            let Some(next) = allocation_frontier.checked_add(allocation_count) else {
                return ParallelAdmissionCache::default();
            };
            allocation_frontier = next;
        }
        let evaluated =
            crate::engine_v2::foundation::parallel::evaluate_ordered(&inputs, |input| {
                (
                    input.candidate.candidate.instance,
                    input.runtime.clone(),
                    input.intent.clone(),
                    input.domain.clone(),
                    input.dependencies.clone(),
                    plan_direct_admit_at_frontier(
                        state,
                        &input.candidate,
                        &input.intent,
                        input.allocation_frontier,
                    ),
                )
            });
        let mut entries = BTreeMap::new();
        for (instance, runtime, intent, domain, dependencies, planned) in evaluated {
            let Ok(planned) = planned else {
                break;
            };
            entries.insert(
                instance,
                ParallelAdmissionOutput {
                    runtime,
                    intent,
                    domain,
                    dependencies,
                    planned,
                },
            );
        }
        ParallelAdmissionCache {
            authority: Some(AdmissionIntentEpochAuthority {
                program: state.program.clone(),
                planning_authority: state.planning_authority().clone(),
                topology_epoch: state.topology_epoch,
            }),
            entries,
        }
    }

    pub(super) fn record_committed_start(
        &mut self,
        state: &SchedulerState,
        candidate: &AdmissionCandidate,
    ) -> Result<bool, EngineV2Error> {
        self.validate_static_shared_state(state)?;
        let expected_frontier_generation = self
            .scheduler_choice_authority
            .frontier_generation
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow(
                "admission-order scheduler choice generation",
            ))?;
        let expected_next_sequence = SequenceId(
            self.scheduler_choice_authority
                .next_sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "admission-order event sequence",
                ))?,
        );
        let expected_ready_population_len =
            self.ready_population_len.checked_sub(1).ok_or_else(|| {
                admission_order_invariant(
                    "committed start underflowed the certified ready population",
                )
            })?;
        if !state.scheduler_choice_frontier_matches(
            &self.scheduler_choice_authority.frontier,
            expected_frontier_generation,
        ) || state.next_sequence != expected_next_sequence
            || state.next_queue_sequence != self.scheduler_choice_authority.next_queue_sequence
            || state.ready.0.len() != expected_ready_population_len
        {
            return Err(admission_order_invariant(
                "committed start diverged from the certified scheduler choice transition",
            ));
        }
        let instance = candidate.candidate.instance;
        if state.ready.0.contains_key(&instance) || !self.live.remove(&instance) {
            return Err(admission_order_invariant(
                "committed start disagrees with its admission-order frontier",
            ));
        }
        self.population
            .remove_candidate(state.now, &candidate.candidate)?;
        self.ready_population_len = expected_ready_population_len;
        self.scheduler_choice_authority = super::PreparedSchedulerChoiceAuthority::new(state);
        let context = state
            .policy
            .context_with_population(state.now, self.population.snapshot());
        Ok(context.rank_regime() == self.rank_regime)
    }

    fn validate_shared_state(&self, state: &SchedulerState) -> Result<(), EngineV2Error> {
        self.validate_static_shared_state(state)?;
        if !state.scheduler_choice_frontier_matches(
            &self.scheduler_choice_authority.frontier,
            self.scheduler_choice_authority.frontier_generation,
        ) || state.next_sequence != self.scheduler_choice_authority.next_sequence
            || state.next_queue_sequence != self.scheduler_choice_authority.next_queue_sequence
            || state.ready.0.len() != self.scheduler_choice_authority.ready_len
        {
            return Err(admission_order_invariant(
                "scheduler choice authority is stale",
            ));
        }
        Ok(())
    }

    fn validate_static_shared_state(&self, state: &SchedulerState) -> Result<(), EngineV2Error> {
        if state.now != self.planned_at || state.policy != self.policy {
            return Err(admission_order_invariant(
                "admission-order time or policy authority is stale",
            ));
        }
        Ok(())
    }

    fn record_blocked_cell(
        &mut self,
        state: &SchedulerState,
        probe: AdmissionBehaviorProbe,
        demands: &[ResourceDemand],
        rejection: super::super::AdmissionRejection,
    ) -> Result<(), EngineV2Error> {
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        match BlockedResourceBehaviorCell::capture(
            &state.resources,
            &probe.domain,
            &probe.feasibility,
            demands,
            rejection,
            &context,
        ) {
            Ok(cell) => {
                if cell.key() != &probe.key {
                    return Err(admission_order_invariant(
                        "blocked resource cell key changed during canonical capture",
                    ));
                }
                self.blocked_cells.insert(probe.key, cell);
            }
            Err(error) if is_reversible_cell_fallback(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

impl ParallelAdmissionCache {
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.authority = None;
        self.entries.clear();
    }

    pub(super) fn retain_live(&mut self, order: &AdmissionOrder) {
        self.entries
            .retain(|instance, _| order.live.contains(instance));
    }

    fn remove_current(
        &mut self,
        state: &SchedulerState,
        candidate: &AdmissionCandidate,
    ) -> Result<Option<(AdmissionIntent, AdmissionPlan)>, EngineV2Error> {
        let Some(output) = self.entries.remove(&candidate.candidate.instance) else {
            return Ok(None);
        };
        if output.validate(state, candidate, self.authority.as_ref())?
            != BehaviorGuardStatus::Current
        {
            return Ok(None);
        }
        Ok(Some((output.intent, output.planned)))
    }
}

impl ParallelAdmissionOutput {
    fn validate(
        &self,
        state: &SchedulerState,
        candidate: &AdmissionCandidate,
        authority: Option<&AdmissionIntentEpochAuthority>,
    ) -> Result<BehaviorGuardStatus, EngineV2Error> {
        let Some(authority) = authority else {
            return Ok(BehaviorGuardStatus::Stale);
        };
        if state.topology_epoch != authority.topology_epoch
            || state.planning_authority() != &authority.planning_authority
            || !state
                .program
                .shares_canonical_storage_with(&authority.program)
            || state.instances.0.get(&candidate.candidate.instance) != Some(&self.runtime)
            || state.ready.0.get(&candidate.candidate.instance) != Some(&candidate.ready)
            || state.bound_instance_resource(candidate.candidate.instance)
                != self.intent.guard.instance_binding
            || !matches!(self.intent.lifecycle, AdmissionLifecycle::Service)
            || self.runtime.status != InstanceStatus::Queued
            || self.intent.has_batch
            || self.intent.scheduling.demands.is_empty()
            || self.intent.guard.sticky_binding.is_some()
            || self.intent.guard.ownership.is_some()
        {
            return Ok(BehaviorGuardStatus::Stale);
        }
        if self.dependencies.validate(&state.resources)? == BehaviorGuardStatus::Stale {
            return Ok(BehaviorGuardStatus::Stale);
        }
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let current =
            ResourceBehaviorDomainProof::capture(state, candidate.candidate.instance, &context)?;
        if current != self.domain {
            return Ok(BehaviorGuardStatus::Stale);
        }
        Ok(BehaviorGuardStatus::Current)
    }
}

impl AdmissionIntentCache {
    fn synchronize_authority(&mut self, state: &SchedulerState) {
        if self
            .authority
            .as_ref()
            .is_some_and(|authority| authority.is_current(state))
        {
            return;
        }
        self.entries.clear();
        self.blocked.clear();
        self.authority = Some(AdmissionIntentEpochAuthority::capture(state));
    }

    fn current(
        &mut self,
        state: &SchedulerState,
        candidate: &AdmissionCandidate,
    ) -> Option<CachedAdmissionIntent> {
        #[cfg(test)]
        if legacy_admission_intent_cache_control_enabled() {
            self.entries.clear();
            self.blocked.clear();
            return None;
        }
        self.synchronize_authority(state);
        let position = self
            .entries
            .iter()
            .position(|entry| entry.runtime.id == candidate.candidate.instance)?;
        let entry = self.entries.swap_remove(position);
        let current = state.instances.0.get(&candidate.candidate.instance) == Some(&entry.runtime)
            && state.ready.0.get(&candidate.candidate.instance) == Some(&entry.ready)
            && state.bound_instance_resource(candidate.candidate.instance)
                == entry.intent.guard.instance_binding
            && entry.runtime.status == InstanceStatus::Queued
            && entry.guards_are_current(state)
            && entry.kind.is_current(state, &entry.intent);
        #[cfg(test)]
        record_admission_intent_cache_footprint(|footprint| {
            if current {
                footprint.hits += 1;
            } else {
                footprint.stale_entries += 1;
            }
        });
        if !current {
            self.remove_blocked(candidate.candidate.instance);
        }
        current.then_some(entry)
    }

    fn retain_rejected(
        &mut self,
        state: &SchedulerState,
        candidate: &AdmissionCandidate,
        operand: AdmissionIntentOperand,
    ) {
        #[cfg(test)]
        if legacy_admission_intent_cache_control_enabled() {
            self.entries.clear();
            self.blocked.clear();
            return;
        }
        self.synchronize_authority(state);
        #[cfg(test)]
        record_admission_intent_cache_footprint(|footprint| footprint.attempts += 1);
        let entry = match operand {
            AdmissionIntentOperand::Cached(entry) => {
                #[cfg(test)]
                record_admission_intent_cache_footprint(|footprint| footprint.restores += 1);
                entry
            }
            AdmissionIntentOperand::Owned(intent) => {
                let Some(runtime) = state
                    .instances
                    .0
                    .get(&candidate.candidate.instance)
                    .filter(|runtime| runtime.status == InstanceStatus::Queued)
                else {
                    #[cfg(test)]
                    record_admission_intent_cache_footprint(|footprint| {
                        footprint.missing_runtime += 1;
                    });
                    return;
                };
                let Some(ready) = state.ready.0.get(&candidate.candidate.instance) else {
                    #[cfg(test)]
                    record_admission_intent_cache_footprint(|footprint| {
                        footprint.missing_ready += 1;
                    });
                    return;
                };
                let kind = match state.program.template(runtime.template) {
                    Ok(NodeTemplate::Operation(operation)) => {
                        if !matches!(
                            &operation.scheduling.eligibility,
                            ResourceEligibility::StaticDemands
                        ) {
                            #[cfg(test)]
                            record_admission_intent_cache_footprint(|footprint| {
                                footprint.dynamic_eligibility += 1;
                            });
                            return;
                        }
                        if !matches!(intent.lifecycle, AdmissionLifecycle::Service) {
                            #[cfg(test)]
                            record_admission_intent_cache_footprint(|footprint| {
                                footprint.non_service += 1;
                            });
                            return;
                        }
                        if intent.has_batch {
                            #[cfg(test)]
                            record_admission_intent_cache_footprint(|footprint| {
                                footprint.batch += 1;
                            });
                            return;
                        }
                        if intent.scheduling.demands.is_empty() {
                            #[cfg(test)]
                            record_admission_intent_cache_footprint(|footprint| {
                                footprint.empty_demands += 1;
                            });
                            return;
                        }
                        if intent.guard.sticky_binding.is_some() || intent.guard.ownership.is_some()
                        {
                            #[cfg(test)]
                            record_admission_intent_cache_footprint(|footprint| {
                                footprint.guarded += 1;
                            });
                            return;
                        }
                        CachedAdmissionIntentKind::StaticOperation
                    }
                    Ok(NodeTemplate::Acquire(_)) => {
                        #[cfg(test)]
                        record_admission_intent_cache_footprint(|footprint| {
                            footprint.acquire += 1;
                        });
                        let Some(kind) = CachedAdmissionIntentKind::capture_acquire(state, &intent)
                        else {
                            return;
                        };
                        kind
                    }
                    Ok(template) => {
                        #[cfg(not(test))]
                        let _ = template;
                        #[cfg(test)]
                        record_admission_intent_cache_footprint(|footprint| {
                            footprint.non_operation += 1;
                            match template {
                                NodeTemplate::Transfer(_) => footprint.transfer += 1,
                                NodeTemplate::Release(_) => footprint.release += 1,
                                _ => footprint.other_template += 1,
                            }
                        });
                        return;
                    }
                    Err(_) => {
                        #[cfg(test)]
                        record_admission_intent_cache_footprint(|footprint| {
                            footprint.non_operation += 1;
                            footprint.other_template += 1;
                        });
                        return;
                    }
                };
                if state.bound_instance_resource(runtime.id) != intent.guard.instance_binding {
                    #[cfg(test)]
                    record_admission_intent_cache_footprint(|footprint| {
                        footprint.binding_mismatch += 1;
                    });
                    return;
                }
                CachedAdmissionIntent {
                    runtime: runtime.clone(),
                    ready: ready.clone(),
                    intent,
                    kind,
                }
            }
        };
        self.remove_intent(entry.runtime.id);
        self.entries.push(entry);
        #[cfg(test)]
        record_admission_intent_cache_footprint(|footprint| footprint.stores += 1);
    }

    fn remove(&mut self, instance: InstanceId) {
        self.remove_intent(instance);
        if let Some(position) = self
            .blocked
            .iter()
            .position(|blocked| blocked.instance == instance)
        {
            self.blocked.swap_remove(position);
        }
    }

    fn remove_intent(&mut self, instance: InstanceId) {
        if let Some(position) = self
            .entries
            .iter()
            .position(|entry| entry.runtime.id == instance)
        {
            self.entries.swap_remove(position);
        }
    }

    fn blocked_current(
        &mut self,
        state: &SchedulerState,
        candidate: &AdmissionCandidate,
        demands: &[ResourceDemand],
    ) -> Result<bool, EngineV2Error> {
        #[cfg(test)]
        if legacy_admission_intent_cache_control_enabled()
            || legacy_admission_behavior_cache_control_enabled()
        {
            self.blocked.clear();
            return Ok(false);
        }
        self.synchronize_authority(state);
        let Some(position) = self
            .blocked
            .iter()
            .position(|blocked| blocked.instance == candidate.candidate.instance)
        else {
            return Ok(false);
        };
        let status = if self.blocked[position].demand_count != demands.len() {
            BehaviorGuardStatus::Stale
        } else if !state
            .resources
            .resource_dependency_authority_is_current(&self.blocked[position].dependencies)
        {
            BehaviorGuardStatus::Stale
        } else {
            state.resources.validate_admission_headroom(demands.len())?;
            BehaviorGuardStatus::Current
        };
        match status {
            BehaviorGuardStatus::Current => {
                #[cfg(test)]
                record_admission_intent_cache_footprint(|footprint| {
                    footprint.behavior_hits += 1;
                });
                Ok(true)
            }
            BehaviorGuardStatus::Stale => {
                self.blocked.swap_remove(position);
                #[cfg(test)]
                record_admission_intent_cache_footprint(|footprint| {
                    footprint.behavior_stale += 1;
                });
                Ok(false)
            }
        }
    }

    fn retain_blocked(
        &mut self,
        state: &SchedulerState,
        instance: InstanceId,
        demands: &[ResourceDemand],
        rejection: &super::super::AdmissionRejection,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        if legacy_admission_behavior_cache_control_enabled() {
            self.blocked.clear();
            return Ok(());
        }
        let resources = demands
            .iter()
            .map(|demand| demand.resource)
            .collect::<Vec<_>>();
        if !resources.contains(&rejection.resource()) {
            return Err(EngineV2Error::CertificateConstruction(
                "cached blocked admission rejection is outside its dependency set".to_string(),
            ));
        }
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let bounded_dependencies =
            match ResourceDependencySet::capture(&state.resources, &resources, &context) {
                Ok(dependencies) => dependencies,
                Err(error) if is_reversible_cell_fallback(&error) => return Ok(()),
                Err(error) => return Err(error),
            };
        let dependencies = state
            .resources
            .prepare_resource_dependency_authority(bounded_dependencies.resources())?;
        if let Some(position) = self
            .blocked
            .iter()
            .position(|blocked| blocked.instance == instance)
        {
            self.blocked.swap_remove(position);
        }
        self.blocked.push(CachedBlockedAdmission {
            instance,
            dependencies,
            demand_count: demands.len(),
        });
        #[cfg(test)]
        record_admission_intent_cache_footprint(|footprint| {
            footprint.behavior_stores += 1;
        });
        Ok(())
    }

    fn remove_blocked(&mut self, instance: InstanceId) {
        if let Some(position) = self
            .blocked
            .iter()
            .position(|blocked| blocked.instance == instance)
        {
            self.blocked.swap_remove(position);
        }
    }

    pub(super) fn retain_ready(&mut self, state: &SchedulerState) {
        self.entries
            .retain(|entry| state.ready.0.contains_key(&entry.runtime.id));
        self.blocked
            .retain(|blocked| state.ready.0.contains_key(&blocked.instance));
    }
}

impl CachedAdmissionIntent {
    fn guards_are_current(&self, state: &SchedulerState) -> bool {
        let sticky_current = self
            .intent
            .guard
            .sticky_binding
            .as_ref()
            .is_none_or(|binding| {
                state
                    .try_bound_resource_in_scope(
                        binding.key.job,
                        &binding.key.scope,
                        &binding.key.base,
                    )
                    .ok()
                    == Some(binding.expected)
            });
        let ownership_current = self
            .intent
            .guard
            .ownership
            .as_ref()
            .is_none_or(|ownership| {
                state.ownerships.0.get(&ownership.key) == ownership.expected.as_ref()
            });
        sticky_current && ownership_current
    }
}

impl CachedAdmissionIntentKind {
    fn capture_acquire(state: &SchedulerState, intent: &AdmissionIntent) -> Option<Self> {
        let AdmissionLifecycle::Acquire(ownership) = &intent.lifecycle else {
            return None;
        };
        let device = ownership.device();
        let principal = intent.scheduling.demands.first()?;
        let ownership_guard = intent.guard.ownership.as_ref()?;
        if principal.resource != device
            || ownership_guard.key.device != device
            || ownership_guard.expected.is_some()
        {
            return None;
        }
        let exclusive_capacity = match ownership {
            OwnershipTemplate::DqcExclusive { .. } => {
                let capacity = state.resources.capacity(device).ok().flatten()?;
                if principal.capacity != capacity {
                    return None;
                }
                Some(capacity)
            }
            _ => None,
        };
        let cohort = match ownership {
            OwnershipTemplate::DqcCohort {
                cohort: compatibility,
                ..
            } => {
                let resource = state.resources.cohort_resource(device).ok()?;
                let discipline = state.resources.batch_discipline(resource).ok()?;
                let mut batches = intent
                    .scheduling
                    .demands
                    .iter()
                    .filter(|demand| demand.batch.is_some());
                let demand = batches.next()?;
                if batches.next().is_some()
                    || demand.resource != resource
                    || demand.batch.as_ref()?.compatibility != *compatibility
                    || !intent.has_batch
                {
                    return None;
                }
                Some((resource, discipline))
            }
            _ if intent.has_batch => return None,
            _ => None,
        };
        Some(Self::Acquire {
            exclusive_capacity,
            cohort,
        })
    }

    fn is_current(&self, state: &SchedulerState, intent: &AdmissionIntent) -> bool {
        match self {
            Self::StaticOperation => {
                matches!(intent.lifecycle, AdmissionLifecycle::Service)
                    && !intent.has_batch
                    && !intent.scheduling.demands.is_empty()
                    && intent.guard.sticky_binding.is_none()
                    && intent.guard.ownership.is_none()
            }
            Self::Acquire {
                exclusive_capacity,
                cohort,
            } => {
                let AdmissionLifecycle::Acquire(ownership) = &intent.lifecycle else {
                    return false;
                };
                let device = ownership.device();
                let Some(principal) = intent.scheduling.demands.first() else {
                    return false;
                };
                if principal.resource != device
                    || intent
                        .guard
                        .ownership
                        .as_ref()
                        .is_none_or(|guard| guard.key.device != device)
                {
                    return false;
                }
                let exclusive_current = match ownership {
                    OwnershipTemplate::DqcExclusive { .. } => {
                        exclusive_capacity.is_some_and(|capacity| {
                            principal.capacity == capacity
                                && state.resources.capacity(device).ok().flatten() == Some(capacity)
                        })
                    }
                    _ => exclusive_capacity.is_none(),
                };
                let cohort_current = match ownership {
                    OwnershipTemplate::DqcCohort {
                        cohort: compatibility,
                        ..
                    } => {
                        let Some((resource, discipline)) = cohort else {
                            return false;
                        };
                        state.resources.cohort_resource(device).ok() == Some(*resource)
                            && state.resources.batch_discipline(*resource).ok() == Some(*discipline)
                            && intent.scheduling.demands.iter().any(|demand| {
                                demand.resource == *resource
                                    && demand
                                        .batch
                                        .as_ref()
                                        .is_some_and(|batch| batch.compatibility == *compatibility)
                            })
                            && intent.has_batch
                    }
                    _ => cohort.is_none() && !intent.has_batch,
                };
                exclusive_current && cohort_current
            }
        }
    }
}

pub(super) fn instance(candidate: &AdmissionCandidate) -> InstanceId {
    candidate.candidate.instance
}

fn admission_order_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "admission-order",
        message: message.into(),
    }
}

#[cfg(test)]
#[path = "../../tests/scheduler/kernel/admission.rs"]
mod tests;
