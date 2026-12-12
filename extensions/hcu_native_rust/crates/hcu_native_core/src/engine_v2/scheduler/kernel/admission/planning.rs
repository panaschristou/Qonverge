use super::super::super::{AdmissionRejection, AllocationId, CohortId, Tick};
#[cfg(test)]
use super::ADMISSION_INTENT_PREPARATION_COUNT;

mod scheduling;

use super::{
    admission_order_invariant, candidate, resolve_resource_eligibility, AdmissionAction,
    AdmissionBehaviorProbe, AdmissionCandidate, AdmissionFeasibilitySignature, AdmissionGuard,
    AdmissionIntent, AdmissionIntentEpochAuthority, AdmissionLifecycle, AdmissionPlan,
    AdmissionResourcePlan, BTreeSet, BatchDemand, Candidate, CandidateClass, CapacityVector,
    CompactResourceAdmission, ConstructionContext, DurationTick, EngineV2Error, InstanceId,
    InstanceStatus, MaterializationLimits, NodeTemplate, OperationScheduling,
    OperationSchedulingScalars, OperationTemplate, OwnershipGuard, OwnershipKey, OwnershipTemplate,
    PolicyPopulation, PolicyPopulationTracker, PreparedAdmissionReceipt, QecPhase, QecReadyByJob,
    ResourceBehaviorCellKey, ResourceBehaviorDomainProof, ResourceBindingGuard, ResourceBindingKey,
    ResourceClass, ResourceDemand, ResourceDependencySet, ResourceEligibility, RouteDemand,
    RouteEndpointId, RuntimeInstance, SchedulerState, TokenId,
};
pub(super) use scheduling::{operation_scheduling_scalars, scheduling};

#[cfg(test)]
thread_local! {
    static FLAT_RESOURCE_ADMISSION_CONTROL: std::cell::Cell<bool> =
        std::cell::Cell::new(
            std::env::var_os("HYBRIDQC_TEST_FLAT_RESOURCE_ADMISSION_CONTROL")
                .is_some_and(|value| value == "1"),
        );
}

#[cfg(test)]
fn flat_resource_admission_enabled() -> bool {
    !FLAT_RESOURCE_ADMISSION_CONTROL.get()
}

#[cfg(not(test))]
const fn flat_resource_admission_enabled() -> bool {
    true
}

impl AdmissionIntentEpochAuthority {
    pub(super) fn capture(state: &SchedulerState) -> Self {
        Self {
            program: state.program.clone(),
            planning_authority: state.planning_authority().clone(),
            topology_epoch: state.topology_epoch,
        }
    }

    pub(super) fn is_current(&self, state: &SchedulerState) -> bool {
        state.topology_epoch == self.topology_epoch
            && state.planning_authority() == &self.planning_authority
            && state.program.shares_canonical_storage_with(&self.program)
    }
}

pub(super) fn parallel_domain_guard(
    state: &SchedulerState,
    candidate: &AdmissionCandidate,
    intent: &AdmissionIntent,
) -> Option<(Option<ResourceBehaviorDomainProof>, ResourceDependencySet)> {
    if !matches!(intent.lifecycle, AdmissionLifecycle::Service)
        || state
            .instances
            .0
            .get(&candidate.candidate.instance)
            .is_none_or(|instance| instance.status != InstanceStatus::Queued)
        || intent.has_batch
        || intent.scheduling.demands.is_empty()
        || intent.guard.sticky_binding.is_some()
        || intent.guard.ownership.is_some()
    {
        return None;
    }
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).ok()?;
    let domain =
        ResourceBehaviorDomainProof::capture(state, candidate.candidate.instance, &context).ok()?;
    if domain.is_none()
        && state
            .structural_recurrence
            .lifecycle(candidate.candidate.instance)
            .is_some()
    {
        return None;
    }
    let resources = intent
        .scheduling
        .demands
        .iter()
        .map(|demand| demand.resource)
        .collect::<Vec<_>>();
    let dependencies =
        ResourceDependencySet::capture(&state.resources, &resources, &context).ok()?;
    Some((domain, dependencies))
}

pub(super) fn refresh_parallel_plan(
    state: &SchedulerState,
    candidate: &AdmissionCandidate,
    intent: &AdmissionIntent,
    plan: AdmissionPlan,
) -> Result<AdmissionPlan, EngineV2Error> {
    if plan.operation.allocation_frontier().0 != state.resources.next_allocation_frontier() {
        return Err(admission_order_invariant(
            "parallel admission allocation frontier is stale",
        ));
    }
    let instance = state.instances.0.get(&candidate.candidate.instance).ok_or(
        EngineV2Error::UnknownInstance(candidate.candidate.instance.0),
    )?;
    let duration = if matches!(plan.action, AdmissionAction::Admit) {
        resolved_service_duration(
            state,
            instance,
            plan.operation.allocations(),
            intent.scheduling.duration,
        )?
    } else {
        intent.scheduling.duration
    };
    let receipt = if matches!(plan.action, AdmissionAction::Admit) {
        Some(
            PreparedAdmissionReceipt::new(
                state,
                instance,
                plan.operation.as_rich().ok_or_else(|| {
                    admission_order_invariant(
                        "parallel admission unexpectedly carried compact resource storage",
                    )
                })?,
                intent.guard.clone(),
                duration,
                intent.internally_timed,
            )?
            .with_scheduler_choice_authority(
                super::super::PreparedSchedulerChoiceAuthority::new(state),
            )?,
        )
    } else {
        None
    };
    Ok(AdmissionPlan {
        operation: plan.operation,
        receipt,
        action: plan.action,
        guard: intent.guard.clone(),
        duration,
        internally_timed: intent.internally_timed,
        lifecycle: intent.lifecycle.clone(),
        defer_internal_boundary: intent.has_batch,
    })
}

pub(super) fn plan_direct_admit_at_frontier(
    state: &SchedulerState,
    candidate: &AdmissionCandidate,
    intent: &AdmissionIntent,
    allocation_frontier: u64,
) -> Result<AdmissionPlan, EngineV2Error> {
    let instance = state.instances.0.get(&candidate.candidate.instance).ok_or(
        EngineV2Error::UnknownInstance(candidate.candidate.instance.0),
    )?;
    if instance.status != InstanceStatus::Queued
        || !matches!(intent.lifecycle, AdmissionLifecycle::Service)
    {
        return Err(admission_order_invariant(
            "parallel admission is not a queued service",
        ));
    }
    let operation = state.resources.plan_admit_atomic_at_frontier(
        candidate.candidate.instance,
        &intent.scheduling.demands,
        state.now,
        allocation_frontier,
    )?;
    let duration = resolved_service_duration(
        state,
        instance,
        operation.allocations(),
        intent.scheduling.duration,
    )?;
    Ok(AdmissionPlan {
        operation: AdmissionResourcePlan::Rich(operation),
        receipt: None,
        action: AdmissionAction::Admit,
        guard: intent.guard.clone(),
        duration,
        internally_timed: intent.internally_timed,
        lifecycle: intent.lifecycle.clone(),
        defer_internal_boundary: false,
    })
}

impl PolicyPopulationTracker {
    pub(super) fn from_candidates(
        state: &SchedulerState,
        candidates: &[AdmissionCandidate],
    ) -> Result<Self, EngineV2Error> {
        let mut tracker = Self::default();
        for candidate in candidates {
            let multiplicity = state
                .structural_recurrence
                .ready_multiplicity(candidate.candidate.instance)?;
            tracker.add_candidate_count(state.now, &candidate.candidate, multiplicity)?;
        }
        Ok(tracker)
    }

    pub(super) fn snapshot(&self) -> PolicyPopulation {
        PolicyPopulation {
            qa_backlog: self.qa_backlog,
            dqc_backlog: self.dqc_backlog,
            dqc_control_stage_count: self.dqc_control_stage_count,
            oldest_wait: self
                .control_waits
                .last_key_value()
                .map(|(wait, _)| *wait)
                .unwrap_or(DurationTick::ZERO),
        }
    }

    fn add_candidate_count(
        &mut self,
        now: Tick,
        candidate: &Candidate,
        count: u64,
    ) -> Result<(), EngineV2Error> {
        if count == 0 {
            return Err(admission_order_invariant(
                "policy population multiplicity must be positive",
            ));
        }
        if matches!(
            candidate.resource,
            ResourceClass::Qa | ResourceClass::QaCtrl
        ) {
            self.qa_backlog = self
                .qa_backlog
                .checked_add(count)
                .ok_or(EngineV2Error::IdentityOverflow("QA policy population"))?;
        }
        if matches!(
            candidate.resource,
            ResourceClass::Dqc | ResourceClass::DqcCtrl
        ) {
            self.dqc_backlog = self
                .dqc_backlog
                .checked_add(count)
                .ok_or(EngineV2Error::IdentityOverflow("DQC policy population"))?;
        }
        if candidate.class == CandidateClass::DqcControlStage {
            self.dqc_control_stage_count = self.dqc_control_stage_count.checked_add(count).ok_or(
                EngineV2Error::IdentityOverflow("DQC control policy population"),
            )?;
            let wait = now.checked_duration_since(candidate.enqueued_at)?;
            let resident = self.control_waits.entry(wait).or_default();
            *resident = resident
                .checked_add(count)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "DQC control policy population",
                ))?;
        }
        Ok(())
    }

    pub(super) fn remove_candidate(
        &mut self,
        now: Tick,
        candidate: &Candidate,
    ) -> Result<(), EngineV2Error> {
        if matches!(
            candidate.resource,
            ResourceClass::Qa | ResourceClass::QaCtrl
        ) {
            self.qa_backlog = self
                .qa_backlog
                .checked_sub(1)
                .ok_or_else(|| admission_order_invariant("QA policy population underflowed"))?;
        }
        if matches!(
            candidate.resource,
            ResourceClass::Dqc | ResourceClass::DqcCtrl
        ) {
            self.dqc_backlog = self
                .dqc_backlog
                .checked_sub(1)
                .ok_or_else(|| admission_order_invariant("DQC policy population underflowed"))?;
        }
        if candidate.class == CandidateClass::DqcControlStage {
            self.dqc_control_stage_count =
                self.dqc_control_stage_count.checked_sub(1).ok_or_else(|| {
                    admission_order_invariant("DQC control policy population underflowed")
                })?;
            let wait = now.checked_duration_since(candidate.enqueued_at)?;
            let count = self.control_waits.get_mut(&wait).ok_or_else(|| {
                admission_order_invariant("DQC control wait population is missing")
            })?;
            *count = count.checked_sub(1).ok_or_else(|| {
                admission_order_invariant("DQC control wait population underflowed")
            })?;
            if *count == 0 {
                self.control_waits.remove(&wait);
            }
        }
        Ok(())
    }
}

pub(super) fn collect_candidates_into(
    state: &SchedulerState,
    candidates: &mut Vec<AdmissionCandidate>,
    qec_ready_by_job: &mut QecReadyByJob,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    super::super::super::state::record_policy_ready_visits(state.ready.0.len());
    candidates.clear();
    candidates.reserve(state.ready.0.len());
    qec_ready_by_job.begin_rebuild();
    for ready in state.ready.0.values() {
        let instance = state
            .instances
            .0
            .get(&ready.instance)
            .ok_or(EngineV2Error::UnknownInstance(ready.instance.0))?;
        if state.program.qec_phase(instance.template).is_some() {
            #[cfg(test)]
            let qec_index_timer = super::super::phases::begin_boundary_execution_phase(
                super::super::phases::BoundaryExecutionPhase::DispatchSetupQecIndex,
            );
            qec_ready_by_job.push(instance.identity.job, instance.id);
            #[cfg(test)]
            super::super::phases::finish_boundary_execution_phase(qec_index_timer);
        }
        if state.qec.phase_ready(&state.program, &instance.identity)? {
            #[cfg(test)]
            let candidate_timer = super::super::phases::begin_boundary_execution_phase(
                super::super::phases::BoundaryExecutionPhase::DispatchCandidateProjection,
            );
            #[cfg(test)]
            let candidate_kind_timer = {
                use super::super::phases::BoundaryExecutionPhase;

                let phase = match state.program.template(instance.template)? {
                    NodeTemplate::Operation(_) => {
                        BoundaryExecutionPhase::DispatchCandidateOperation
                    }
                    NodeTemplate::Transfer(_) => BoundaryExecutionPhase::DispatchCandidateTransfer,
                    NodeTemplate::Acquire(_) => BoundaryExecutionPhase::DispatchCandidateAcquire,
                    NodeTemplate::Release(_) => BoundaryExecutionPhase::DispatchCandidateRelease,
                    _ => BoundaryExecutionPhase::DispatchCandidateOther,
                };
                super::super::phases::begin_boundary_execution_phase(phase)
            };
            candidates.push(candidate(state, ready)?);
            #[cfg(test)]
            super::super::phases::finish_boundary_execution_phase(candidate_kind_timer);
            #[cfg(test)]
            super::super::phases::finish_boundary_execution_phase(candidate_timer);
        }
    }
    qec_ready_by_job.finish_rebuild();
    Ok(())
}

pub(super) fn prepare_intent(
    state: &SchedulerState,
    candidate: &AdmissionCandidate,
) -> Result<AdmissionIntent, EngineV2Error> {
    #[cfg(test)]
    ADMISSION_INTENT_PREPARATION_COUNT.with(|count| {
        count.set(
            count
                .get()
                .checked_add(1)
                .expect("admission intent preparation count overflowed"),
        );
    });
    let instance = state.instances.0.get(&candidate.candidate.instance).ok_or(
        EngineV2Error::UnknownInstance(candidate.candidate.instance.0),
    )?;
    let (mut scheduling, lifecycle) = scheduling(state, instance)?;
    resolve_resource_eligibility(state, instance, &mut scheduling)?;
    let ownership_guard = validate_protected_lifecycle(state, instance, &scheduling, &lifecycle)?;
    let guard = AdmissionGuard {
        instance_binding: state.bound_instance_resource(instance.id),
        sticky_binding: sticky_binding_guard(state, instance)?,
        ownership: ownership_guard,
    };
    if scheduling.resource == ResourceClass::DqcCtrl {
        let selected = scheduling.demands.first().map(|demand| demand.resource);
        if let Some(selected) = selected {
            for demand in &mut scheduling.demands {
                if let Some(batch) = demand.batch.as_mut() {
                    batch.compatibility = CohortId(u64::from(selected.0));
                }
            }
        }
    }
    for demand in &mut scheduling.demands {
        if let Some(service) = demand.service.as_mut() {
            service.identity = instance.identity.clone();
        }
    }
    let has_batch = scheduling
        .demands
        .iter()
        .any(|demand| demand.batch.is_some());
    let mut has_only_event_driven_batches = has_batch;
    for demand in scheduling
        .demands
        .iter()
        .filter(|demand| demand.batch.is_some())
    {
        has_only_event_driven_batches &= state
            .resources
            .batch_discipline(demand.resource)?
            .is_event_driven();
    }
    if has_batch
        && scheduling.resource == ResourceClass::DqcCtrl
        && (scheduling.class != CandidateClass::Batch || has_only_event_driven_batches)
    {
        scheduling.demands.retain(|demand| demand.batch.is_some());
    }
    let internally_timed = scheduling
        .demands
        .iter()
        .any(|demand| demand.service.is_some() || demand.route.is_some() || demand.batch.is_some());
    Ok(AdmissionIntent {
        scheduling,
        lifecycle,
        guard,
        internally_timed,
        has_batch,
    })
}

pub(super) fn plan_intent(
    state: &SchedulerState,
    candidate: &AdmissionCandidate,
    intent: &AdmissionIntent,
    compact_storage: Option<&mut Vec<CompactResourceAdmission>>,
) -> Result<AdmissionPlan, EngineV2Error> {
    let instance = state.instances.0.get(&candidate.candidate.instance).ok_or(
        EngineV2Error::UnknownInstance(candidate.candidate.instance.0),
    )?;
    if instance.status == InstanceStatus::Queued
        && matches!(intent.lifecycle, AdmissionLifecycle::Service)
    {
        if let Some(record) = intent
            .guard
            .ownership
            .as_ref()
            .and_then(|guard| guard.expected.as_ref())
        {
            if record
                .service_queues
                .values()
                .copied()
                .any(|queue| state.public_queue_is_running(queue))
            {
                return Err(EngineV2Error::AdmissionRejected(
                    AdmissionRejection::OwnershipUnavailable {
                        resource: record.key.device,
                    },
                ));
            }
        }
    }
    let (operation, action) = match instance.status {
        InstanceStatus::Queued => {
            if flat_resource_admission_enabled()
                && matches!(intent.lifecycle, AdmissionLifecycle::Service)
                && !intent.has_batch
                && state
                    .structural_recurrence
                    .lifecycle(candidate.candidate.instance)
                    .is_none()
            {
                if let Some(pool) = compact_storage {
                    if pool.is_empty() {
                        pool.push(CompactResourceAdmission::default());
                    }
                    let compact = state.resources.plan_compact_admit_atomic_reusing(
                        candidate.candidate.instance,
                        &intent.scheduling.demands,
                        state.now,
                        pool.last_mut()
                            .expect("compact resource admission pool has one scratch slot"),
                    );
                    match compact {
                        Ok(Some(operation)) => {
                            let empty = pool
                                .pop()
                                .expect("compact planner consumed the last scratch slot");
                            debug_assert!(empty.allocations().is_empty());
                            let duration = resolved_service_duration(
                                state,
                                instance,
                                operation.allocations(),
                                intent.scheduling.duration,
                            )?;
                            let receipt = PreparedAdmissionReceipt::new_compact_scalar(
                                state,
                                instance,
                                intent.guard.clone(),
                                duration,
                                intent.internally_timed,
                            )?
                            .with_scheduler_choice_authority(
                                super::super::PreparedSchedulerChoiceAuthority::new(state),
                            )?;
                            return Ok(AdmissionPlan {
                                operation: AdmissionResourcePlan::Compact(operation),
                                receipt: Some(receipt),
                                action: AdmissionAction::Admit,
                                guard: intent.guard.clone(),
                                duration,
                                internally_timed: intent.internally_timed,
                                lifecycle: intent.lifecycle.clone(),
                                defer_internal_boundary: false,
                            });
                        }
                        Ok(None) => {}
                        Err(EngineV2Error::AdmissionRejected(_)) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            #[cfg(test)]
            let resource_operation_timer = super::super::phases::begin_boundary_execution_phase(
                super::super::phases::BoundaryExecutionPhase::DispatchResourceOperation,
            );
            let planned_operation = state.resources.plan_admit_atomic(
                candidate.candidate.instance,
                &intent.scheduling.demands,
                state.now,
            );
            #[cfg(test)]
            super::super::phases::finish_boundary_execution_phase(resource_operation_timer);
            match planned_operation {
                Ok(operation) => (
                    AdmissionResourcePlan::Rich(operation),
                    AdmissionAction::Admit,
                ),
                Err(EngineV2Error::AdmissionRejected(rejection)) => {
                    let preempted = state
                        .resources
                        .preemption_victims(&intent.scheduling.demands, state.now)?;
                    if preempted.is_empty() {
                        return Err(EngineV2Error::AdmissionRejected(rejection));
                    }
                    let Some(victims) = validate_complete_preemption_victims(
                        state,
                        candidate.candidate.instance,
                        &preempted,
                    )?
                    else {
                        return Err(EngineV2Error::AdmissionRejected(rejection));
                    };
                    let operation = state.resources.plan_preempt_and_admit_atomic(
                        &preempted,
                        candidate.candidate.instance,
                        &intent.scheduling.demands,
                        state.now,
                    )?;
                    (
                        AdmissionResourcePlan::Rich(operation),
                        AdmissionAction::Preempt { victims },
                    )
                }
                Err(error) => return Err(error),
            }
        }
        InstanceStatus::Running => {
            let running = state.running.0.get(&instance.id).ok_or_else(|| {
                admission_order_invariant("resume candidate has no running ownership")
            })?;
            let allocations = running
                .allocations
                .iter()
                .map(|allocation| allocation.id)
                .collect::<Vec<_>>();
            let operation = state.resources.plan_resume_preempted_atomic(
                instance.id,
                &allocations,
                state.now,
            )?;
            (
                AdmissionResourcePlan::Rich(operation),
                AdmissionAction::Resume,
            )
        }
        _ => {
            return Err(admission_order_invariant(
                "ready candidate is neither queued nor paused-running",
            ))
        }
    };
    let duration = if matches!(action, AdmissionAction::Admit) {
        resolved_service_duration(
            state,
            instance,
            operation.allocations(),
            intent.scheduling.duration,
        )?
    } else {
        intent.scheduling.duration
    };
    #[cfg(test)]
    let admission_receipt_timer = super::super::phases::begin_boundary_execution_phase(
        super::super::phases::BoundaryExecutionPhase::DispatchAdmissionReceipt,
    );
    let receipt = if action != AdmissionAction::Admit {
        None
    } else {
        Some(
            PreparedAdmissionReceipt::new(
                state,
                instance,
                operation.as_rich().ok_or_else(|| {
                    admission_order_invariant(
                        "rich admission receipt cannot seal compact resource storage",
                    )
                })?,
                intent.guard.clone(),
                duration,
                intent.internally_timed,
            )?
            .with_scheduler_choice_authority(
                super::super::PreparedSchedulerChoiceAuthority::new(state),
            )?,
        )
    };
    #[cfg(test)]
    super::super::phases::finish_boundary_execution_phase(admission_receipt_timer);
    #[cfg(test)]
    let plan_assembly_timer = super::super::phases::begin_boundary_execution_phase(
        super::super::phases::BoundaryExecutionPhase::DispatchPlanAssembly,
    );
    let plan = AdmissionPlan {
        operation,
        receipt,
        action,
        guard: intent.guard.clone(),
        duration,
        internally_timed: intent.internally_timed,
        lifecycle: intent.lifecycle.clone(),
        defer_internal_boundary: intent.has_batch,
    };
    #[cfg(test)]
    super::super::phases::finish_boundary_execution_phase(plan_assembly_timer);
    Ok(plan)
}

fn resolved_service_duration(
    state: &SchedulerState,
    instance: &RuntimeInstance,
    allocations: &[super::super::Allocation],
    fallback: DurationTick,
) -> Result<DurationTick, EngineV2Error> {
    let Some((_, QecPhase::Decode)) = state.program.qec_phase(instance.template) else {
        return Ok(fallback);
    };
    let lane = super::super::dispatch::qec_decoder_lane(state, &instance.identity, allocations)?
        .ok_or_else(|| admission_order_invariant("QEC decoder lane authority disappeared"))?;
    state
        .qec
        .decode_duration_for_lane(&state.program, &instance.identity, lane)?
        .ok_or_else(|| admission_order_invariant("QEC decode duration authority disappeared"))
}

pub(super) fn admission_behavior_probe(
    state: &SchedulerState,
    candidate: &AdmissionCandidate,
    intent: &AdmissionIntent,
) -> Result<Option<AdmissionBehaviorProbe>, EngineV2Error> {
    if state
        .instances
        .0
        .get(&candidate.candidate.instance)
        .is_some_and(|instance| instance.status == InstanceStatus::Running)
    {
        return Ok(None);
    }
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits)?;
    let domain =
        match ResourceBehaviorDomainProof::capture(state, candidate.candidate.instance, &context) {
            Ok(Some(domain)) => domain,
            Ok(None) => return Ok(None),
            Err(error) if is_reversible_cell_fallback(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
    let feasibility =
        match AdmissionFeasibilitySignature::capture(&intent.scheduling.demands, &context) {
            Ok(feasibility) => feasibility,
            Err(error) if is_reversible_cell_fallback(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
    let key = ResourceBehaviorCellKey::new(&domain, &feasibility);
    Ok(Some(AdmissionBehaviorProbe {
        domain,
        feasibility,
        key,
        demand_count: intent.scheduling.demands.len(),
    }))
}

fn validate_complete_preemption_victims(
    state: &SchedulerState,
    replacement: InstanceId,
    preempted: &[AllocationId],
) -> Result<Option<Vec<InstanceId>>, EngineV2Error> {
    let selected = preempted.iter().copied().collect::<BTreeSet<_>>();
    if selected.len() != preempted.len() {
        return Err(admission_order_invariant(
            "preemption planner selected a duplicate victim allocation",
        ));
    }
    let mut victims = BTreeSet::new();
    for allocation in preempted {
        let record = state
            .resources
            .allocation_record(*allocation)
            .ok_or_else(|| {
                admission_order_invariant("preemption victim is missing from the resource catalog")
            })?;
        if record.instance == replacement {
            return Err(admission_order_invariant(
                "preemption candidate selected its own allocation",
            ));
        }
        if state.resources.allocation_pause_state(*allocation)? != Some(false) {
            return Err(admission_order_invariant(
                "preemption victim is not an active preemptive allocation",
            ));
        }
        victims.insert(record.instance);
    }
    for victim in &victims {
        let runtime = state.instances.0.get(victim).ok_or_else(|| {
            admission_order_invariant("preemption victim has no runtime instance")
        })?;
        let running = state.running.0.get(victim).ok_or_else(|| {
            admission_order_invariant("preemption victim has no running ownership")
        })?;
        let owned = running
            .allocations
            .iter()
            .map(|allocation| allocation.id)
            .collect::<BTreeSet<_>>();
        if runtime.status != InstanceStatus::Running
            || state.ready.0.contains_key(victim)
            || owned.is_empty()
        {
            return Err(admission_order_invariant(
                "preemption victim is not a canonical active running instance",
            ));
        }
        if !owned.iter().all(|allocation| selected.contains(allocation)) {
            return Ok(None);
        }
    }
    Ok(Some(victims.into_iter().collect()))
}

pub(super) fn is_reversible_cell_fallback(error: &EngineV2Error) -> bool {
    matches!(
        error,
        EngineV2Error::ConstructionLimit { .. } | EngineV2Error::CertificateConstruction(_)
    )
}

fn validate_protected_lifecycle(
    state: &SchedulerState,
    instance: &RuntimeInstance,
    scheduling: &OperationScheduling,
    lifecycle: &AdmissionLifecycle,
) -> Result<Option<OwnershipGuard>, EngineV2Error> {
    if let AdmissionLifecycle::Acquire(ownership) = lifecycle {
        let key = OwnershipKey::in_scope(
            instance.identity.job,
            instance.identity.scope.clone(),
            ownership.device(),
        );
        if state.ownerships.0.contains_key(&key) {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: key.device,
                },
            ));
        }
        return Ok(Some(OwnershipGuard {
            key,
            expected: None,
        }));
    }
    let protected_endpoint = match lifecycle {
        AdmissionLifecycle::Service
            if scheduling.resource == ResourceClass::Dqc && scheduling.demands.is_empty() =>
        {
            Some(false)
        }
        AdmissionLifecycle::Release => Some(true),
        _ => None,
    };
    let Some(is_release) = protected_endpoint else {
        return Ok(None);
    };
    let contract = state.program.dqc_lifecycle(instance.template)?;
    let expected = if is_release {
        instance.template == contract.release
    } else {
        contract.services.contains(&instance.template)
    };
    if !expected {
        return Err(EngineV2Error::KernelInvariant {
            phase: "admission",
            message: "protected DQC endpoint disagrees with its lifecycle template".to_string(),
        });
    }
    let records = if is_release {
        state.ownership_records_for_identity(&instance.identity)?
    } else {
        state.ownership_records_for_service(&instance.identity, instance.template)?
    }
    .into_iter()
    .filter(|record| {
        (if is_release {
            record.key.matches_identity(&instance.identity)
        } else {
            record.key.authorizes_service_identity(&instance.identity)
        }) && record.acquire_template == contract.acquire
            && record.service_templates == contract.services
            && record.release_template == contract.release
    })
    .collect::<Vec<_>>();
    let [record] = records.as_slice() else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "admission",
            message: format!(
                "protected DQC endpoint has {} exact active ownership records",
                records.len()
            ),
        });
    };
    if record.template.device() != record.key.device
        || record.allocations.is_empty()
        || record.allocations[0].resource != record.key.device
        || state
            .bound_resource_in_scope(instance.identity.job, &instance.identity.scope, "DQC")
            .is_some_and(|resource| resource != record.key.device)
    {
        return Err(EngineV2Error::KernelInvariant {
            phase: "admission",
            message: "protected DQC endpoint would migrate from its acquired resource".to_string(),
        });
    }
    Ok(Some(OwnershipGuard {
        key: record.key.clone(),
        expected: Some((*record).clone()),
    }))
}

fn sticky_binding_guard(
    state: &SchedulerState,
    instance: &RuntimeInstance,
) -> Result<Option<ResourceBindingGuard>, EngineV2Error> {
    let eligibility = match state.program.template(instance.template)? {
        NodeTemplate::Operation(operation) => &operation.scheduling.eligibility,
        NodeTemplate::Acquire(_) => {
            let Some(eligibility) = state
                .program
                .configured_acquire_eligibility(instance.template)?
            else {
                return Ok(None);
            };
            eligibility
        }
        _ => return Ok(None),
    };
    sticky_binding_guard_for_eligibility(state, instance, eligibility)
}

fn sticky_binding_guard_for_eligibility(
    state: &SchedulerState,
    instance: &RuntimeInstance,
    eligibility: &ResourceEligibility,
) -> Result<Option<ResourceBindingGuard>, EngineV2Error> {
    let ResourceEligibility::SameBase {
        base, sticky: true, ..
    } = eligibility
    else {
        return Ok(None);
    };
    let key =
        ResourceBindingKey::in_scope(instance.identity.job, instance.identity.scope.clone(), base);
    Ok(Some(ResourceBindingGuard {
        expected: state.bound_resource_in_scope(
            instance.identity.job,
            &instance.identity.scope,
            &key.base,
        ),
        key,
    }))
}
