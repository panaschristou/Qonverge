use super::{
    action_delta, issues_public_queue_identity, plan_queued_runtime,
    plan_same_base_ready_projection_runs, public_source_template, resident_structural_authority,
    BTreeMap, BindingEligibilityFormula, BoundaryReason, CompletionLocusBand, CompletionLocusTable,
    ConstructionContext, ContinuationShapeFormula, CursorId, CursorState, EngineV2Error,
    InstanceId, InstanceRange, InstanceStatus, MaterializationLimits, NodeTemplate,
    ResolvedCompletionOutcome, ResourceBindingKey, ResourceClass, ResourceId, RuntimeInstance,
    SchedulerState, SequenceId, SequenceRange, SpawnFamilyPlan, StructuralAuthoritySource,
    StructuralCompletionLocus, StructuralCompletionTableEdit, StructuralContinuationEdit,
    StructuralFallbackEdit, StructuralFamilyDescriptor, StructuralFamilyEdit, StructuralFamilyKey,
    StructuralLifecycleEdit, StructuralLifecycleWitness, StructuralReadyExposure,
    StructuralReadyProjectionRun, StructuralReadyResourceProjection, StructuralRecurrenceEdit,
    StructuralRecurrenceKey, StructuralRecurrencePreflight, StructuralRecurrenceState,
    StructuralSourceEnvelope, StructuralSourceWitness, TransitionDelta,
};

pub(super) struct StructuralContinuationHandoff {
    pub(super) family: StructuralFamilyKey,
    pub(super) terminal: bool,
    continuation: StructuralContinuationEdit,
    recurrence_retirements: Vec<StructuralRecurrenceEdit>,
    completion_retirement: Option<StructuralCompletionTableEdit>,
    family_retirements: Vec<StructuralFamilyEdit>,
    fallback_retirements: Vec<StructuralFallbackEdit>,
}

impl StructuralContinuationHandoff {
    pub(super) fn append_to(self, delta: &mut TransitionDelta) {
        delta.structural_continuations.push(self.continuation);
        delta
            .structural_recurrences
            .extend(self.recurrence_retirements);
        delta
            .structural_completion_tables
            .extend(self.completion_retirement);
        delta.structural_families.extend(self.family_retirements);
        delta.structural_fallbacks.extend(self.fallback_retirements);
    }
}

pub(super) fn plan_structural_continuation_handoff(
    state: &SchedulerState,
    cursor: CursorId,
    instance: InstanceId,
) -> Result<Option<StructuralContinuationHandoff>, EngineV2Error> {
    let Some(continuation) = state.structural_recurrence.continuation(instance).cloned() else {
        return Ok(None);
    };
    let recurrence = continuation.source().recurrence();
    if recurrence.cursor() != cursor {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "structural continuation handoff is sealed to a different cursor".to_string(),
        });
    }
    let family = *continuation.source().family();
    let (_, authority) = resident_structural_authority(
        &state.structural_families,
        &state.structural_fallbacks,
        &family,
    )?
    .ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "materialization",
        message: "structural continuation handoff has no retained source authority".to_string(),
    })?;
    let source = match authority {
        StructuralAuthoritySource::Certified => state.structural_families.get(&family),
        StructuralAuthoritySource::Fallback => state.structural_fallbacks.get(&family),
    }
    .ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "materialization",
        message: "structural continuation handoff source authority disappeared".to_string(),
    })?;
    if source.cursor().id() != cursor {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "structural continuation handoff diverges from its source cursor".to_string(),
        });
    }
    let band_index = usize::try_from(recurrence.band_index())
        .map_err(|_| EngineV2Error::IdentityOverflow("continuation band index"))?;
    let band = source.completion().bands().get(band_index).ok_or_else(|| {
        EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "structural continuation handoff names an unknown completion band".to_string(),
        }
    })?;
    if !band
        .domain()
        .contains(continuation.source().structural_ordinal())
    {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "structural continuation handoff is sealed to the wrong completion band"
                .to_string(),
        });
    }

    let continuation_edit = StructuralContinuationEdit::remove(continuation);
    let mut recurrence_retirements = Vec::with_capacity(source.completion().bands().len());
    let mut all_exhausted = true;
    for band_index in 0..source.completion().bands().len() {
        let band_index = u32::try_from(band_index)
            .map_err(|_| EngineV2Error::IdentityOverflow("completion-locus band index"))?;
        let key = StructuralRecurrenceKey::new(family, cursor, band_index);
        let state = state.structural_recurrence.get(&key).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "structural continuation handoff has no matching recurrence band"
                    .to_string(),
            }
        })?;
        all_exhausted &= state.is_exhausted();
        recurrence_retirements.push(StructuralRecurrenceEdit::remove(state.clone()));
    }

    if all_exhausted {
        let completion_retirement =
            StructuralCompletionTableEdit::remove(family, source.completion().clone());
        let (family_retirements, fallback_retirements) = match authority {
            StructuralAuthoritySource::Certified => (
                vec![StructuralFamilyEdit::remove(source.clone())],
                Vec::new(),
            ),
            StructuralAuthoritySource::Fallback => (
                Vec::new(),
                vec![StructuralFallbackEdit::remove(source.clone())],
            ),
        };
        if state
            .structural_recurrence
            .preflight_edits(StructuralRecurrencePreflight::new(
                (
                    std::slice::from_ref(&completion_retirement),
                    &recurrence_retirements,
                    &[],
                    std::slice::from_ref(&continuation_edit),
                ),
                (&family_retirements, &fallback_retirements),
                true,
                (
                    &state.structural_families,
                    &state.structural_fallbacks,
                    &state.program,
                ),
            ))
            .is_ok()
        {
            return Ok(Some(StructuralContinuationHandoff {
                family,
                terminal: true,
                continuation: continuation_edit,
                recurrence_retirements,
                completion_retirement: Some(completion_retirement),
                family_retirements,
                fallback_retirements,
            }));
        }
    }

    state
        .structural_recurrence
        .preflight_edits(StructuralRecurrencePreflight::new(
            (&[], &[], &[], std::slice::from_ref(&continuation_edit)),
            (&[], &[]),
            true,
            (
                &state.structural_families,
                &state.structural_fallbacks,
                &state.program,
            ),
        ))?;
    Ok(Some(StructuralContinuationHandoff {
        family,
        terminal: false,
        continuation: continuation_edit,
        recurrence_retirements: Vec::new(),
        completion_retirement: None,
        family_retirements: Vec::new(),
        fallback_retirements: Vec::new(),
    }))
}

pub(super) fn materialize_terminal_structural_handoff(
    state: &SchedulerState,
    instance: InstanceId,
) -> Result<TransitionDelta, EngineV2Error> {
    let handoff = state
        .structural_recurrence
        .continuation(instance)
        .cloned()
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "terminal structural handoff has no continuation authority".to_string(),
        })?;
    if !matches!(handoff.outcome(), ResolvedCompletionOutcome::Terminal) {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "terminal structural handoff has a nonterminal outcome".to_string(),
        });
    }
    let family = *handoff.source().family();
    let descriptor = resident_structural_authority(
        &state.structural_families,
        &state.structural_fallbacks,
        &family,
    )?
    .map(|(descriptor, _)| descriptor.clone())
    .ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "materialization",
        message: "terminal structural handoff has no family authority".to_string(),
    })?;
    let mut planned_queue = BTreeMap::<ResourceId, u64>::new();
    let mut planned_sticky = BTreeMap::<ResourceBindingKey, ResourceId>::new();
    let refill = state.structural_recurrence.plan_refill(
        &family,
        handoff.source().recurrence().cursor(),
        handoff.refill_bound(),
        state.now,
        |count| plan_structural_ready_exposure(state, &descriptor, count, &mut planned_queue),
    )?;
    let mut delta = action_delta(BoundaryReason::Materialization);
    delta
        .structural_continuations
        .push(StructuralContinuationEdit::remove(handoff));
    delta.structural_recurrences.extend(refill.exposure_edits);
    plan_structural_issue_window(
        state,
        &descriptor,
        refill.issues,
        &mut delta,
        &mut planned_queue,
        &mut planned_sticky,
    )?;
    Ok(delta)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_structural_issue_window(
    state: &SchedulerState,
    descriptor: &StructuralFamilyDescriptor,
    issues: Vec<(StructuralRecurrenceEdit, StructuralSourceWitness)>,
    delta: &mut TransitionDelta,
    planned_queue: &mut BTreeMap<ResourceId, u64>,
    planned_sticky: &mut BTreeMap<ResourceBindingKey, ResourceId>,
) -> Result<(), EngineV2Error> {
    if issues.is_empty() {
        return Ok(());
    }
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits)?;
    let validated = descriptor.validated(&state.program, &context)?;
    let template = descriptor.leaf().template();
    for (issue, source) in issues {
        let member = validated.resolve(source.structural_ordinal(), &context)?;
        let work = state.program.executable_work_for_job_at(
            member.logical().job,
            template,
            member.logical().iteration,
        )?;
        let runtime = RuntimeInstance {
            id: member.instance(),
            identity: member.logical().clone(),
            template,
            status: InstanceStatus::Ready,
            remaining_work: work,
        };
        let expected_public_source = if issues_public_queue_identity(state, &runtime)? {
            Some(public_source_template(state, &runtime)?)
        } else {
            None
        };
        if expected_public_source != member.public_sequence().map(|(source, _)| source) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "compact family public queue recipe disagrees with scalar semantics"
                    .to_string(),
            });
        }
        let enqueued_at = source.enqueued_at();
        let binding_hint = source.binding_hint();
        let lifecycle = StructuralLifecycleWitness::queued(source, descriptor, enqueued_at)?;
        delta.structural_recurrences.push(issue);
        delta
            .structural_lifecycles
            .push(StructuralLifecycleEdit::insert(lifecycle));
        plan_queued_runtime(
            state,
            runtime,
            binding_hint,
            enqueued_at,
            true,
            member.scheduler_sequence(),
            member.public_sequence(),
            delta,
            planned_queue,
            planned_sticky,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_spawn_family_registration(
    state: &SchedulerState,
    cursor_id: CursorId,
    cursor: &mut CursorState,
    plan: SpawnFamilyPlan,
    delta: &mut TransitionDelta,
    next_instance: &mut u64,
    sequence: &mut SequenceId,
    public_sequence: &mut SequenceId,
    planned_queue: &mut BTreeMap<ResourceId, u64>,
    planned_sticky: &mut BTreeMap<ResourceBindingKey, ResourceId>,
) -> Result<(), EngineV2Error> {
    let len = plan.len();
    let instances = InstanceRange::new(InstanceId(*next_instance), len)?;
    let scheduler_sequences = SequenceRange::new(*sequence, len)?;
    let public_sequences = plan
        .public_source()
        .map(|source| SequenceRange::new(*public_sequence, len).map(|range| (source, range)))
        .transpose()?;

    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits)?;
    let descriptor = plan.bind(
        &state.program,
        instances,
        scheduler_sequences,
        public_sequences,
        &context,
    )?;
    let key = StructuralFamilyKey::from_descriptor(&descriptor);
    cursor.bind_structural_family(plan.spawn(), key, instances)?;

    let bands = descriptor
        .behavior_partition()
        .bands()
        .iter()
        .map(|band| {
            CompletionLocusBand::new(
                band.domain().clone(),
                ContinuationShapeFormula::Terminal,
                &context,
            )
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    let table = CompletionLocusTable::new(&state.program, &descriptor, bands, &context)?;
    let source = StructuralSourceEnvelope::new(
        &state.program,
        descriptor.clone(),
        table.clone(),
        cursor_id,
        cursor,
        &context,
    )?;
    let validated = descriptor.validated(&state.program, &context)?;
    let template = descriptor.leaf().template();
    delta
        .structural_families
        .push(StructuralFamilyEdit::insert(source.clone()));
    let exposed_count = len.min(u64::from(plan.max_in_flight()));
    if exposed_count == 0 {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "compact family cannot register with an empty exposed window".to_string(),
        });
    }
    let mut remaining = exposed_count;
    for (band_index, band) in table.bands().iter().enumerate() {
        let band_index = u32::try_from(band_index)
            .map_err(|_| EngineV2Error::IdentityOverflow("completion-locus band index"))?;
        let locus = StructuralCompletionLocus::new(&source, band_index, &context)?;
        let mut recurrence = StructuralRecurrenceState::new(locus)?;
        let expose = remaining.min(band.domain().len());
        if expose > 0 {
            let exposure =
                plan_structural_ready_exposure(state, &descriptor, expose, planned_queue)?;
            recurrence = recurrence.expose_with_projection(exposure, state.now)?;
            remaining -= expose;
        }
        delta
            .structural_recurrences
            .push(StructuralRecurrenceEdit::insert(recurrence.clone()));
        if expose == 0 {
            continue;
        }
        let (issue, source) = recurrence.plan_issue_with_table(&table)?;
        let member = validated.resolve(source.structural_ordinal(), &context)?;
        let work = state.program.executable_work_for_job_at(
            member.logical().job,
            template,
            member.logical().iteration,
        )?;
        let runtime = RuntimeInstance {
            id: member.instance(),
            identity: member.logical().clone(),
            template,
            status: InstanceStatus::Ready,
            remaining_work: work,
        };
        let expected_public_source = if issues_public_queue_identity(state, &runtime)? {
            Some(public_source_template(state, &runtime)?)
        } else {
            None
        };
        if expected_public_source != member.public_sequence().map(|(source, _)| source) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "compact family public queue recipe disagrees with scalar semantics"
                    .to_string(),
            });
        }
        let enqueued_at = source.enqueued_at();
        let binding_hint = source.binding_hint();
        let lifecycle = StructuralLifecycleWitness::queued(source, &descriptor, enqueued_at)?;
        delta.structural_recurrences.push(issue);
        delta
            .structural_lifecycles
            .push(StructuralLifecycleEdit::insert(lifecycle));
        plan_queued_runtime(
            state,
            runtime,
            binding_hint,
            enqueued_at,
            true,
            member.scheduler_sequence(),
            member.public_sequence(),
            delta,
            planned_queue,
            planned_sticky,
        )?;
    }
    if remaining != 0 {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "compact exposed window exceeds its completion-band coverage".to_string(),
        });
    }
    delta
        .structural_completion_tables
        .push(StructuralCompletionTableEdit::insert(key, table));

    *next_instance = instances.end_exclusive().0;
    *sequence = scheduler_sequences.end_exclusive();
    if let Some((_, sequences)) = public_sequences {
        *public_sequence = sequences.end_exclusive();
    }
    Ok(())
}

pub(in crate::engine_v2::scheduler::kernel) fn promote_structural_ready_head(
    state: &SchedulerState,
    running_instance: InstanceId,
) -> Result<Option<TransitionDelta>, EngineV2Error> {
    let Some((issue, source)) = state
        .structural_recurrence
        .plan_promote_ready_head(running_instance)?
    else {
        return Ok(None);
    };
    let family = source.family();
    let descriptor = resident_structural_authority(
        &state.structural_families,
        &state.structural_fallbacks,
        family,
    )?
    .map(|(descriptor, _)| descriptor)
    .ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "materialization",
        message: "structural successor has no family authority".to_string(),
    })?;
    let mut delta = action_delta(BoundaryReason::Materialization);
    let mut planned_queue = BTreeMap::<ResourceId, u64>::new();
    let mut planned_sticky = BTreeMap::<ResourceBindingKey, ResourceId>::new();
    plan_structural_issue_window(
        state,
        descriptor,
        vec![(issue, source)],
        &mut delta,
        &mut planned_queue,
        &mut planned_sticky,
    )?;
    Ok(Some(delta))
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) fn promote_structural_member(
    state: &SchedulerState,
    recurrence: StructuralRecurrenceKey,
    structural_ordinal: u64,
) -> Result<TransitionDelta, EngineV2Error> {
    let (issue, source) = state
        .structural_recurrence
        .plan_issue_at(&recurrence, structural_ordinal)?;
    let descriptor = resident_structural_authority(
        &state.structural_families,
        &state.structural_fallbacks,
        source.family(),
    )?
    .map(|(descriptor, _)| descriptor)
    .ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "materialization",
        message: "structural promotion has no family authority".to_string(),
    })?;
    let mut delta = action_delta(BoundaryReason::Materialization);
    let mut planned_queue = BTreeMap::<ResourceId, u64>::new();
    let mut planned_sticky = BTreeMap::<ResourceBindingKey, ResourceId>::new();
    plan_structural_issue_window(
        state,
        descriptor,
        vec![(issue, source)],
        &mut delta,
        &mut planned_queue,
        &mut planned_sticky,
    )?;
    Ok(delta)
}

pub(super) fn plan_structural_ready_exposure(
    state: &SchedulerState,
    descriptor: &StructuralFamilyDescriptor,
    count: u64,
    planned_queue: &mut BTreeMap<ResourceId, u64>,
) -> Result<StructuralReadyExposure, EngineV2Error> {
    let template = descriptor.leaf().template();
    let runs = match descriptor.binding().eligibility() {
        BindingEligibilityFormula::StaticDemands => {
            let resources = match state.program.template(template)? {
                NodeTemplate::Operation(operation) => operation
                    .scheduling
                    .demands
                    .iter()
                    .map(|demand| demand.resource)
                    .collect::<Vec<_>>(),
                _ => Vec::new(),
            };
            vec![StructuralReadyProjectionRun::new(
                count,
                StructuralReadyResourceProjection::all(resources)?,
            )?]
        }
        BindingEligibilityFormula::Exact(resource) => {
            vec![StructuralReadyProjectionRun::new(
                count,
                StructuralReadyResourceProjection::all(vec![*resource])?,
            )?]
        }
        BindingEligibilityFormula::SameBase {
            candidates, sticky, ..
        } => {
            if *sticky && !descriptor.proves_member_distinct_scopes()? {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message:
                        "compact sticky same-base projection lacks member-distinct scope authority"
                            .to_string(),
                });
            }
            let class = match state.program.template(template)? {
                NodeTemplate::Operation(operation) => operation.scheduling.resource,
                NodeTemplate::Acquire(_) => ResourceClass::Dqc,
                _ => {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "structural same-base binding has no executable endpoint"
                            .to_string(),
                    });
                }
            };
            plan_same_base_projection_runs(state, class, candidates, count, planned_queue)?
        }
    };
    let exposure = StructuralReadyExposure::new(runs)?;
    exposure.add_queue_counts(planned_queue)?;
    Ok(exposure)
}

fn plan_same_base_projection_runs(
    state: &SchedulerState,
    class: ResourceClass,
    candidates: &[ResourceId],
    count: u64,
    planned_queue: &BTreeMap<ResourceId, u64>,
) -> Result<Vec<StructuralReadyProjectionRun>, EngineV2Error> {
    let levels = candidates
        .iter()
        .copied()
        .map(|resource| {
            let used = state.resources.used(resource)?;
            let load = if matches!(class, ResourceClass::Qa | ResourceClass::Dqc) {
                u64::from(used.qubits)
            } else {
                u64::from(used.lanes)
            };
            let queue = state
                .ready_len_checked(resource)?
                .checked_add(planned_queue.get(&resource).copied().unwrap_or(0))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "projected resource queue length",
                ))?;
            Ok((resource, load, queue))
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    plan_same_base_ready_projection_runs(levels, count)
}
