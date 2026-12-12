use super::{
    apply_map_edits, apply_set_edits, endpoint, invariant, map_endpoint_matches,
    set_endpoint_matches, Allocation, AllocationId, DivisibleEffect, DivisibleTransition,
    EngineV2Error, InstanceId, MapEdit, PreemptiveEffect, PreemptiveReplacementIds,
    PreemptiveTransition, ReservedDivisibleEffect, ReservedProgressEdit, ResourceArbiter,
    ResourceDelta, ResourceDemand, ResourceEffect, ResourceId, ResourceJournal, ServiceModel,
    SetEdit, SpecializedAdmissionPlan, SpecializedCompletionPlan, SpecializedResumePlan, Tick,
};

impl ResourceEffect {
    pub(in crate::engine_v2::resource) fn prepare_service_admission(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Option<SpecializedAdmissionPlan> {
        match before {
            ResourceArbiter::Divisible(arbiter) => Some(
                arbiter
                    .plan_admission(id, instance, demand, now)
                    .and_then(|plan| {
                        let next_boundary = plan.transition.next_boundary_after;
                        Ok((
                            plan.allocation,
                            Self {
                                resource,
                                before_revision,
                                journal: divisible_journal(&arbiter.model, plan.transition)?,
                            },
                            next_boundary,
                        ))
                    }),
            ),
            ResourceArbiter::Preemptive(arbiter) => Some(
                arbiter
                    .plan_admission(id, instance, demand, now)
                    .and_then(|plan| {
                        let next_boundary = plan.transition.next_boundary_after;
                        Ok((
                            plan.allocation,
                            Self {
                                resource,
                                before_revision,
                                journal: preemptive_journal(resource, plan.transition)?,
                            },
                            next_boundary,
                        ))
                    }),
            ),
            _ => None,
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_service_completion(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        allocation: &Allocation,
        now: Tick,
    ) -> Option<SpecializedCompletionPlan> {
        match before {
            ResourceArbiter::Divisible(arbiter) => Some(
                arbiter
                    .plan_completion(allocation.id, now)
                    .and_then(|plan| {
                        let next_boundary = plan.next_boundary;
                        Ok((
                            ResourceDelta {
                                released: vec![plan.released],
                                next_boundary,
                                ..ResourceDelta::default()
                            },
                            Self {
                                resource,
                                before_revision,
                                journal: divisible_journal(&arbiter.model, plan.transition)?,
                            },
                            next_boundary,
                        ))
                    }),
            ),
            ResourceArbiter::Preemptive(arbiter) => Some(
                arbiter
                    .plan_completion(allocation.id, now)
                    .and_then(|plan| {
                        let next_boundary = plan.next_boundary;
                        Ok((
                            ResourceDelta {
                                released: vec![plan.released],
                                next_boundary,
                                ..ResourceDelta::default()
                            },
                            Self {
                                resource,
                                before_revision,
                                journal: preemptive_journal(resource, plan.transition)?,
                            },
                            next_boundary,
                        ))
                    }),
            ),
            _ => None,
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_service_advance(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        target: Tick,
    ) -> Option<Result<(ResourceDelta, Option<Self>), EngineV2Error>> {
        match before {
            ResourceArbiter::Divisible(arbiter) => {
                Some(arbiter.plan_advance_to(target).and_then(|plan| {
                    let next_boundary = plan.transition.next_boundary_after;
                    let effect = Self {
                        resource,
                        before_revision,
                        journal: divisible_journal(&arbiter.model, plan.transition)?,
                    };
                    Ok((
                        ResourceDelta {
                            completed: plan.completed,
                            next_boundary,
                            ..ResourceDelta::default()
                        },
                        Some(effect),
                    ))
                }))
            }
            ResourceArbiter::Preemptive(arbiter) => {
                Some(arbiter.plan_advance_to(target).and_then(|plan| {
                    let next_boundary = plan.next_boundary;
                    let effect = Self {
                        resource,
                        before_revision,
                        journal: preemptive_journal(resource, plan.transition)?,
                    };
                    Ok((
                        ResourceDelta {
                            completed: plan.completed,
                            next_boundary,
                            ..ResourceDelta::default()
                        },
                        Some(effect),
                    ))
                }))
            }
            _ => None,
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_preemptive_replacement(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        replacement: PreemptiveReplacementIds,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Option<SpecializedAdmissionPlan> {
        let ResourceArbiter::Preemptive(arbiter) = before else {
            return None;
        };
        Some(
            arbiter
                .plan_preempt_and_admit(
                    replacement.preempted,
                    replacement.started,
                    instance,
                    demand,
                    now,
                )
                .and_then(|plan| {
                    if plan.preempted != replacement.preempted {
                        return Err(invariant(
                            "preemptive replacement changed the selected victim",
                        ));
                    }
                    let next_boundary = plan.transition.next_boundary_after;
                    Ok((
                        plan.started,
                        Self {
                            resource,
                            before_revision,
                            journal: preemptive_journal(resource, plan.transition)?,
                        },
                        next_boundary,
                    ))
                }),
        )
    }

    pub(in crate::engine_v2::resource) fn prepare_preemptive_resume(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        allocation: AllocationId,
        now: Tick,
    ) -> Option<SpecializedResumePlan> {
        let ResourceArbiter::Preemptive(arbiter) = before else {
            return None;
        };
        Some(
            arbiter
                .plan_resume_preempted(allocation, now)
                .and_then(|plan| {
                    let next_boundary = plan.next_boundary;
                    Ok((
                        plan.resumed,
                        Self {
                            resource,
                            before_revision,
                            journal: preemptive_journal(resource, plan.transition)?,
                        },
                        next_boundary,
                    ))
                }),
        )
    }
}

pub(super) fn preflight_preemptive(
    arbiter: &super::super::preemptive::PreemptiveServer,
    effect: &PreemptiveEffect,
    applied: bool,
) -> bool {
    arbiter.now == endpoint(effect.now_before, effect.now_after, applied)
        && arbiter.running == endpoint(effect.running_before, effect.running_after, applied)
        && arbiter.next_boundary
            == endpoint(
                effect.next_boundary_before,
                effect.next_boundary_after,
                applied,
            )
        && map_endpoint_matches(&arbiter.allocations, &effect.allocations, applied)
        && set_endpoint_matches(
            &arbiter.pending_completions,
            &effect.pending_completions,
            applied,
        )
        && map_endpoint_matches(&arbiter.records, &effect.records, applied)
}

pub(super) fn apply_preemptive(
    arbiter: &mut super::super::preemptive::PreemptiveServer,
    effect: &PreemptiveEffect,
    forward: bool,
) {
    apply_map_edits(&mut arbiter.allocations, &effect.allocations, forward);
    apply_set_edits(
        &mut arbiter.pending_completions,
        &effect.pending_completions,
        forward,
    );
    apply_map_edits(&mut arbiter.records, &effect.records, forward);
    arbiter.running = endpoint(effect.running_before, effect.running_after, forward);
    arbiter.next_boundary = endpoint(
        effect.next_boundary_before,
        effect.next_boundary_after,
        forward,
    );
    arbiter.now = endpoint(effect.now_before, effect.now_after, forward);
}

pub(super) fn preflight_reserved_divisible(
    arbiter: &super::super::divisible::DivisibleServer,
    effect: &ReservedDivisibleEffect,
    applied: bool,
) -> bool {
    arbiter.now == endpoint(effect.now_before, effect.now_after, applied)
        && arbiter.next_boundary
            == endpoint(
                effect.next_boundary_before,
                effect.next_boundary_after,
                applied,
            )
        && map_endpoint_matches(&arbiter.allocations, &effect.allocations, applied)
        && set_endpoint_matches(
            &arbiter.pending_completions,
            &effect.pending_completions,
            applied,
        )
        && map_endpoint_matches(&arbiter.records, &effect.entries, applied)
        && effect.progress.iter().all(|edit| {
            let Some(record) = arbiter.records.get(&edit.instance) else {
                return false;
            };
            if applied {
                record.allocation == edit.allocation
                    && record.request == edit.request
                    && record.rate == edit.rate
                    && record.status == edit.after_status
                    && record.remaining == edit.after_remaining
                    && record.remaining.checked_add(edit.consumed).is_ok()
            } else {
                record.allocation == edit.allocation
                    && record.request == edit.request
                    && record.rate == edit.rate
                    && record.status == edit.before_status
                    && record.remaining.checked_sub(edit.consumed).ok()
                        == Some(edit.after_remaining)
            }
        })
}

pub(super) fn apply_reserved_divisible(
    arbiter: &mut super::super::divisible::DivisibleServer,
    effect: &ReservedDivisibleEffect,
    forward: bool,
) {
    apply_map_edits(&mut arbiter.allocations, &effect.allocations, forward);
    apply_set_edits(
        &mut arbiter.pending_completions,
        &effect.pending_completions,
        forward,
    );
    apply_map_edits(&mut arbiter.records, &effect.entries, forward);
    for edit in &effect.progress {
        if let Some(record) = arbiter.records.get_mut(&edit.instance) {
            if forward {
                record.remaining = edit.after_remaining;
                record.status = edit.after_status;
            } else if let Ok(before_remaining) = edit.after_remaining.checked_add(edit.consumed) {
                record.remaining = before_remaining;
                record.status = edit.before_status;
            }
        }
    }
    arbiter.next_boundary = endpoint(
        effect.next_boundary_before,
        effect.next_boundary_after,
        forward,
    );
    arbiter.now = endpoint(effect.now_before, effect.now_after, forward);
}

pub(super) fn preflight_divisible(
    arbiter: &super::super::divisible::DivisibleServer,
    effect: &DivisibleEffect,
    applied: bool,
) -> bool {
    arbiter.now == endpoint(effect.now_before, effect.now_after, applied)
        && arbiter.next_boundary
            == endpoint(
                effect.next_boundary_before,
                effect.next_boundary_after,
                applied,
            )
        && map_endpoint_matches(&arbiter.allocations, &effect.allocations, applied)
        && set_endpoint_matches(
            &arbiter.pending_completions,
            &effect.pending_completions,
            applied,
        )
        && map_endpoint_matches(&arbiter.records, &effect.records, applied)
}

pub(super) fn apply_divisible(
    arbiter: &mut super::super::divisible::DivisibleServer,
    effect: &DivisibleEffect,
    forward: bool,
) {
    apply_map_edits(&mut arbiter.allocations, &effect.allocations, forward);
    apply_set_edits(
        &mut arbiter.pending_completions,
        &effect.pending_completions,
        forward,
    );
    apply_map_edits(&mut arbiter.records, &effect.records, forward);
    arbiter.next_boundary = endpoint(
        effect.next_boundary_before,
        effect.next_boundary_after,
        forward,
    );
    arbiter.now = endpoint(effect.now_before, effect.now_after, forward);
}

pub(super) fn divisible_journal(
    model: &ServiceModel,
    transition: DivisibleTransition,
) -> Result<ResourceJournal, EngineV2Error> {
    let allocations = transition
        .allocations
        .into_iter()
        .map(|edit| MapEdit {
            key: edit.allocation,
            before: edit.before,
            after: edit.after,
        })
        .collect();
    let pending_completions = transition
        .pending_completions
        .into_iter()
        .map(|edit| SetEdit {
            value: edit.allocation,
            before: edit.before,
            after: edit.after,
        })
        .collect();
    match model {
        ServiceModel::ReservedCapacity(_) => {
            let mut entries = Vec::new();
            let mut progress = Vec::new();
            for edit in transition.records {
                match (edit.before, edit.after) {
                    (None, Some(after)) => entries.push(MapEdit {
                        key: edit.instance,
                        before: None,
                        after: Some(after),
                    }),
                    (Some(before), None) => entries.push(MapEdit {
                        key: edit.instance,
                        before: Some(before),
                        after: None,
                    }),
                    (Some(before), Some(after)) if before != after => {
                        if before.request != after.request || before.rate != after.rate {
                            return Err(invariant(
                                "reserved progress changed service identity or rate",
                            ));
                        }
                        progress.push(ReservedProgressEdit {
                            instance: edit.instance,
                            allocation: before.allocation,
                            request: before.request.clone(),
                            rate: before.rate,
                            consumed: before.remaining.checked_sub(after.remaining)?,
                            after_remaining: after.remaining,
                            before_status: before.status,
                            after_status: after.status,
                        });
                    }
                    _ => {}
                }
            }
            Ok(ResourceJournal::DivisibleReserved(
                ReservedDivisibleEffect {
                    now_before: transition.now_before,
                    now_after: transition.now_after,
                    allocations,
                    pending_completions,
                    entries,
                    progress,
                    next_boundary_before: transition.next_boundary_before,
                    next_boundary_after: transition.next_boundary_after,
                },
            ))
        }
        ServiceModel::RateShared(_) => Ok(ResourceJournal::DivisibleShared(DivisibleEffect {
            now_before: transition.now_before,
            now_after: transition.now_after,
            allocations,
            pending_completions,
            records: transition
                .records
                .into_iter()
                .map(|edit| MapEdit {
                    key: edit.instance,
                    before: edit.before,
                    after: edit.after,
                })
                .collect(),
            next_boundary_before: transition.next_boundary_before,
            next_boundary_after: transition.next_boundary_after,
        })),
    }
}

pub(super) fn preemptive_journal(
    resource: ResourceId,
    transition: PreemptiveTransition,
) -> Result<ResourceJournal, EngineV2Error> {
    if transition.resource != resource || transition.rate_before != transition.rate_after {
        return Err(invariant(
            "preemptive transition changed immutable resource configuration",
        ));
    }
    Ok(ResourceJournal::Preemptive(PreemptiveEffect {
        now_before: transition.now_before,
        now_after: transition.now_after,
        allocations: transition
            .allocations
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.allocation,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        pending_completions: transition
            .pending_completions
            .into_iter()
            .map(|edit| SetEdit {
                value: edit.allocation,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        records: transition
            .records
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.instance,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        running_before: transition.running_before,
        running_after: transition.running_after,
        next_boundary_before: transition.next_boundary_before,
        next_boundary_after: transition.next_boundary_after,
    }))
}
