use super::{
    action_delta, cursor_id, BTreeMap, BoundaryReason, EngineV2Error, ExecutionScope,
    InstanceBindingEdit, InstanceEdit, InstanceId, InstanceStatus, JobId, NodeTemplate, ReadyEdit,
    ReadyEntry, ResourceBindingEdit, ResourceBindingKey, ResourceClass, ResourceEligibility,
    ResourceId, RuntimeInstance, SchedulerState, SequenceId, TemplateId, Tick, TransitionDelta,
    ValueChange,
};
use crate::engine_v2::scheduler::QueueIdentity;

#[derive(Default)]
pub(super) struct ProjectedBindings {
    hints: BTreeMap<TemplateId, ResourceId>,
    sticky: BTreeMap<ResourceBindingKey, ResourceId>,
}

pub(super) struct ResourceProjection<'a> {
    pub(super) job: JobId,
    pub(super) scope: &'a ExecutionScope,
    pub(super) template: TemplateId,
    pub(super) class: ResourceClass,
    pub(super) static_resource: Option<ResourceId>,
    pub(super) eligibility: &'a ResourceEligibility,
}

impl ProjectedBindings {
    pub(super) fn into_hints(self) -> BTreeMap<TemplateId, ResourceId> {
        self.hints
    }
}

pub(super) fn project_operation(
    state: &SchedulerState,
    job: JobId,
    scope: &ExecutionScope,
    iteration: u64,
    template: TemplateId,
    bindings: &mut ProjectedBindings,
) -> Result<(ResourceId, u128), EngineV2Error> {
    let NodeTemplate::Operation(operation) = state.program.template(template)? else {
        return Err(EngineV2Error::ModelValidation(format!(
            "quality projection template {} is not an operation",
            template.0
        )));
    };
    let resource = project_eligible_resource(
        state,
        ResourceProjection {
            job,
            scope,
            template,
            class: operation.scheduling.resource,
            static_resource: operation
                .scheduling
                .demands
                .first()
                .map(|demand| demand.resource),
            eligibility: &operation.scheduling.eligibility,
        },
        bindings,
    )?;
    let effective_iteration = if operation.iteration_partition.is_some() {
        scope
            .coordinates()
            .last()
            .map_or(iteration, |coordinate| coordinate.generation)
    } else {
        iteration
    };
    Ok((
        resource,
        u128::try_from(operation.effective_scalars_at(effective_iteration)?.1.raw())
            .map_err(|_| EngineV2Error::TickOverflow)?,
    ))
}

pub(super) fn project_acquire(
    state: &SchedulerState,
    job: JobId,
    scope: &ExecutionScope,
    template: TemplateId,
    bindings: &mut ProjectedBindings,
) -> Result<ResourceId, EngineV2Error> {
    project_eligible_resource(
        state,
        ResourceProjection {
            job,
            scope,
            template,
            class: ResourceClass::Dqc,
            static_resource: None,
            eligibility: &state.program.acquire_eligibility(template)?,
        },
        bindings,
    )
}

pub(super) fn project_eligible_resource(
    state: &SchedulerState,
    projection: ResourceProjection<'_>,
    bindings: &mut ProjectedBindings,
) -> Result<ResourceId, EngineV2Error> {
    let ResourceProjection {
        job,
        scope,
        template,
        class,
        static_resource,
        eligibility,
    } = projection;
    let resource = match eligibility {
        ResourceEligibility::StaticDemands => static_resource.ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "quality projection template {} has no principal resource demand",
                template.0
            ))
        })?,
        ResourceEligibility::Exact(resource) => *resource,
        ResourceEligibility::SameBase {
            base,
            candidates,
            sticky,
        } => {
            let key = ResourceBindingKey::in_scope(job, scope.clone(), base);
            let resource = state
                .bound_resource_in_scope(job, scope, base)
                .or_else(|| bindings.sticky.get(&key).copied())
                .map_or_else(
                    || select_candidate(state, class, candidates, &BTreeMap::new()),
                    Ok,
                )?;
            if !candidates.contains(&resource) {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: format!(
                        "quality projection binding for template {} is outside its candidates",
                        template.0
                    ),
                });
            }
            if *sticky
                && bindings
                    .sticky
                    .insert(key, resource)
                    .is_some_and(|existing| existing != resource)
            {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: format!(
                        "quality projection found conflicting sticky bindings for template {}",
                        template.0
                    ),
                });
            }
            bindings.hints.insert(template, resource);
            resource
        }
    };
    state.resources.used(resource)?;
    Ok(resource)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_queued_runtime(
    state: &SchedulerState,
    runtime: RuntimeInstance,
    binding_hint: Option<ResourceId>,
    enqueued_at: Tick,
    logical_queue_already_counted: bool,
    scheduler_sequence: SequenceId,
    public_queue: Option<(TemplateId, SequenceId)>,
    delta: &mut TransitionDelta,
    planned_queue: &mut BTreeMap<ResourceId, u64>,
    planned_sticky: &mut BTreeMap<ResourceBindingKey, ResourceId>,
) -> Result<(), EngineV2Error> {
    let runtime_id = runtime.id;
    plan_instance_binding(
        state,
        &runtime,
        binding_hint,
        logical_queue_already_counted,
        delta,
        planned_queue,
        planned_sticky,
    )?;
    let mut queued = runtime.clone();
    queued.status = InstanceStatus::Queued;
    delta.instances.push(InstanceEdit {
        instance: runtime_id,
        before: None,
        after: Some(runtime.clone()),
    });
    delta.instances.push(InstanceEdit {
        instance: runtime_id,
        before: Some(runtime),
        after: Some(queued.clone()),
    });
    let mut ready = ReadyEntry::new(runtime_id, enqueued_at, scheduler_sequence);
    if let Some((source, public_sequence)) = public_queue {
        ready = ready.with_public_queue(QueueIdentity::source(
            &queued,
            source,
            enqueued_at,
            public_sequence,
        ));
    }
    delta.ready.push(ReadyEdit {
        instance: runtime_id,
        before: None,
        after: Some(ready),
    });
    Ok(())
}

pub(super) fn enqueue(
    state: &SchedulerState,
    instances: &[InstanceId],
    reason: BoundaryReason,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut delta = action_delta(reason);
    let mut sequence = state.next_sequence;
    let mut public_sequence = state.next_queue_sequence;
    let mut planned_queue = BTreeMap::<ResourceId, u64>::new();
    let mut planned_sticky = BTreeMap::<ResourceBindingKey, ResourceId>::new();
    for id in instances {
        let before = state
            .instances
            .0
            .get(id)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(id.0))?;
        if before.status != InstanceStatus::Ready {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: format!("instance {} is not ready for enqueue", id.0),
            });
        }
        if state.ready.0.contains_key(id) || state.running.0.contains_key(id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: format!("instance {} already owns queue membership", id.0),
            });
        }
        if !state.program.is_executable(before.template)? {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: format!("instance {} is not executable", id.0),
            });
        }
        plan_instance_binding(
            state,
            &before,
            state
                .cursors
                .0
                .get(&cursor_id(before.identity.job))
                .and_then(|cursor| cursor.binding_hint_for_instance(before.id, before.template)),
            false,
            &mut delta,
            &mut planned_queue,
            &mut planned_sticky,
        )?;
        let mut after = before.clone();
        after.status = InstanceStatus::Queued;
        delta.instances.push(InstanceEdit {
            instance: *id,
            before: Some(before),
            after: Some(after.clone()),
        });
        let mut ready = ReadyEntry::new(*id, state.now, sequence);
        if issues_public_queue_identity(state, &after)? {
            let source_template = public_source_template(state, &after)?;
            ready = ready.with_public_queue(QueueIdentity::source(
                &after,
                source_template,
                state.now,
                public_sequence,
            ));
            public_sequence = SequenceId(
                public_sequence
                    .0
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("public queue sequence"))?,
            );
        }
        delta.ready.push(ReadyEdit {
            instance: *id,
            before: None,
            after: Some(ready),
        });
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("queue sequence"))?,
        );
    }
    if sequence != state.next_sequence {
        delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    }
    if public_sequence != state.next_queue_sequence {
        delta.queue_sequence = Some(ValueChange::new(state.next_queue_sequence, public_sequence));
    }
    Ok(delta)
}

pub(super) fn issues_public_queue_identity(
    state: &SchedulerState,
    runtime: &RuntimeInstance,
) -> Result<bool, EngineV2Error> {
    match state.program.template(runtime.template)? {
        NodeTemplate::Acquire(_) | NodeTemplate::Transfer(_) => Ok(true),
        NodeTemplate::Release(_) => Ok(false),
        NodeTemplate::Operation(operation)
            if operation.scheduling.resource == ResourceClass::Dqc
                && operation.scheduling.demands.is_empty() =>
        {
            let lifecycle = state.program.dqc_lifecycle(runtime.template)?;
            Ok(!state
                .ownership_records_for_service(&runtime.identity, runtime.template)?
                .into_iter()
                .any(|record| {
                    record.key.authorizes_service_identity(&runtime.identity)
                        && record.acquire_template == lifecycle.acquire
                        && record.service_templates == lifecycle.services
                        && record.release_template == lifecycle.release
                        && record.service_queues.contains_key(&runtime.template)
                }))
        }
        NodeTemplate::Operation(_) => Ok(true),
        _ => Ok(false),
    }
}

pub(super) fn public_source_template(
    state: &SchedulerState,
    runtime: &RuntimeInstance,
) -> Result<TemplateId, EngineV2Error> {
    match state.program.template(runtime.template)? {
        NodeTemplate::Acquire(_) => Ok(state.program.dqc_lifecycle(runtime.template)?.services[0]),
        _ => Ok(runtime.template),
    }
}

pub(super) fn plan_instance_binding(
    state: &SchedulerState,
    runtime: &RuntimeInstance,
    binding_hint: Option<ResourceId>,
    logical_queue_already_counted: bool,
    delta: &mut TransitionDelta,
    planned_queue: &mut BTreeMap<ResourceId, u64>,
    planned_sticky: &mut BTreeMap<ResourceBindingKey, ResourceId>,
) -> Result<(), EngineV2Error> {
    let (class, eligibility) = match state.program.template(runtime.template)? {
        NodeTemplate::Operation(operation) => (
            operation.scheduling.resource,
            operation.scheduling.eligibility.clone(),
        ),
        NodeTemplate::Acquire(_) => (
            ResourceClass::Dqc,
            state.program.acquire_eligibility(runtime.template)?,
        ),
        _ => return Ok(()),
    };
    let ResourceEligibility::SameBase {
        base,
        candidates,
        sticky,
    } = eligibility
    else {
        return Ok(());
    };
    if state.bound_instance_resource(runtime.id).is_some() {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: format!("instance {} is already concretely bound", runtime.id.0),
        });
    }
    if binding_hint.is_some_and(|resource| !candidates.contains(&resource)) {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: format!(
                "binding hint for template {} is outside the executable candidate set",
                runtime.template.0
            ),
        });
    }
    let key =
        ResourceBindingKey::in_scope(runtime.identity.job, runtime.identity.scope.clone(), &base);
    let resource = if sticky {
        let existing = state
            .bound_resource_in_scope(runtime.identity.job, &runtime.identity.scope, &base)
            .or_else(|| planned_sticky.get(&key).copied());
        match (existing, binding_hint) {
            (Some(bound), Some(hint)) if bound != hint => {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: format!(
                        "binding hint for template {} conflicts with sticky resource {}",
                        runtime.template.0, bound.0
                    ),
                });
            }
            (Some(bound), _) => bound,
            (None, Some(hint)) => hint,
            (None, None) => select_candidate(state, class, &candidates, planned_queue)?,
        }
    } else if let Some(hint) = binding_hint {
        hint
    } else {
        select_candidate(state, class, &candidates, planned_queue)?
    };
    if !candidates.contains(&resource) {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: "sticky binding is outside the executable candidate set".to_string(),
        });
    }
    state.resources.used(resource)?;
    if sticky
        && state
            .bound_resource_in_scope(runtime.identity.job, &runtime.identity.scope, &base)
            .is_none()
        && !planned_sticky.contains_key(&key)
    {
        delta.resource_bindings.push(ResourceBindingEdit {
            key: key.clone(),
            before: None,
            after: Some(resource),
        });
        planned_sticky.insert(key, resource);
    }
    delta.instance_bindings.push(InstanceBindingEdit {
        instance: runtime.id,
        before: None,
        after: Some(resource),
    });
    if !logical_queue_already_counted {
        let queued = planned_queue.entry(resource).or_default();
        *queued = queued
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("projected resource queue"))?;
    }
    Ok(())
}

fn select_candidate(
    state: &SchedulerState,
    class: ResourceClass,
    candidates: &[ResourceId],
    planned_queue: &BTreeMap<ResourceId, u64>,
) -> Result<ResourceId, EngineV2Error> {
    candidates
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
                .ok_or(EngineV2Error::IdentityOverflow("resource queue length"))?;
            Ok(((load, queue, resource), resource))
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?
        .into_iter()
        .min_by_key(|(score, _)| *score)
        .map(|(_, resource)| resource)
        .ok_or_else(|| {
            EngineV2Error::ModelValidation("resource candidate set is empty".to_string())
        })
}
