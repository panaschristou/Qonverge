use super::{
    invariant, Allocation, AllocationId, Arbiter, BatchDiscipline, BatchEffect, BatchTransition,
    BufferEffect, BufferTransitionPlan, EngineV2Error, InstanceId, MapEdit, ResourceArbiter,
    ResourceDelta, ResourceDemand, ResourceEffect, ResourceId, ResourceJournal, RouteEffect,
    SequenceEdit, SetEdit, SpecializedAdmissionPlan, SpecializedCompletionPlan, Tick, WindowId,
};

impl ResourceEffect {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine_v2::resource) fn from_flat_route_admission(
        resource: ResourceId,
        before_revision: u64,
        topology_version: u64,
        path_links: Vec<super::RouteLink>,
        now: Tick,
        used: Vec<(
            super::RouteLinkId,
            super::CapacityVector,
            super::CapacityVector,
        )>,
        id: AllocationId,
        record: super::RouteAllocation,
    ) -> Self {
        Self {
            resource,
            before_revision,
            journal: ResourceJournal::Route(RouteEffect {
                topology_version,
                path_links,
                now_before: now,
                now_after: now,
                used: used
                    .into_iter()
                    .map(|(key, before, after)| MapEdit {
                        key,
                        before: Some(before),
                        after: Some(after),
                    })
                    .collect(),
                allocations: vec![MapEdit {
                    key: id,
                    before: None,
                    after: Some(record),
                }],
            }),
        }
    }

    pub(in crate::engine_v2::resource) fn from_flat_buffer_admission(
        resource: ResourceId,
        before_revision: u64,
        transition: BufferTransitionPlan,
    ) -> Self {
        Self {
            resource,
            before_revision,
            journal: ResourceJournal::Buffer(buffer_effect(transition)),
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_buffer_claim(
        resource: ResourceId,
        before_revision: u64,
        transition: BufferTransitionPlan,
    ) -> Self {
        Self {
            resource,
            before_revision,
            journal: ResourceJournal::Buffer(buffer_effect(transition)),
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_routed_or_queued_admission(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Option<SpecializedAdmissionPlan> {
        match before {
            ResourceArbiter::Route(arbiter) => Some(
                arbiter
                    .plan_admission(id, instance, demand, now)
                    .into_result()
                    .and_then(|record| {
                        let path_links = record
                            .path
                            .iter()
                            .map(|link| {
                                arbiter.links.get(link).copied().ok_or_else(|| {
                                    invariant("route admission selected a missing topology link")
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        let used = record
                            .path
                            .iter()
                            .zip(&record.reservations)
                            .map(|(link, reservation)| {
                                let before = arbiter.used.get(link).copied().ok_or_else(|| {
                                    invariant("route admission selected a missing usage endpoint")
                                })?;
                                Ok(MapEdit {
                                    key: *link,
                                    before: Some(before),
                                    after: Some(before.checked_add(*reservation)?),
                                })
                            })
                            .collect::<Result<Vec<_>, EngineV2Error>>()?;
                        let next_boundary = arbiter
                            .next_internal_boundary(now)
                            .map_or(record.completion_at, |current| {
                                current.min(record.completion_at)
                            });
                        let allocation = record.allocation.clone();
                        Ok((
                            allocation,
                            Self {
                                resource,
                                before_revision,
                                journal: ResourceJournal::Route(RouteEffect {
                                    topology_version: arbiter.topology_version,
                                    path_links,
                                    now_before: arbiter.now,
                                    now_after: arbiter.now,
                                    used,
                                    allocations: vec![MapEdit {
                                        key: id,
                                        before: None,
                                        after: Some(record),
                                    }],
                                }),
                            },
                            Some(next_boundary),
                        ))
                    }),
            ),
            ResourceArbiter::Buffer(arbiter) => Some(
                arbiter
                    .plan_admission(id, instance, demand, now)
                    .map(|plan| {
                        let next_boundary = plan.transition.next_boundary;
                        (
                            plan.allocation,
                            Self {
                                resource,
                                before_revision,
                                journal: ResourceJournal::Buffer(buffer_effect(plan.transition)),
                            },
                            next_boundary,
                        )
                    }),
            ),
            ResourceArbiter::Batch(arbiter) => Some(
                arbiter
                    .plan_admission(id, instance, demand, now)
                    .map(|plan| {
                        let next_boundary = batch_global_boundary(
                            arbiter.discipline,
                            plan.transition.next_boundary_after,
                        );
                        (
                            plan.allocation,
                            Self {
                                resource,
                                before_revision,
                                journal: ResourceJournal::Batch(batch_effect(plan.transition)),
                            },
                            next_boundary,
                        )
                    }),
            ),
            _ => None,
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_routed_or_queued_completion(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        allocation: &Allocation,
        batch_authority: Option<WindowId>,
        now: Tick,
    ) -> Option<SpecializedCompletionPlan> {
        match before {
            ResourceArbiter::Route(arbiter) => {
                Some(arbiter.plan_completion(allocation, now).and_then(|plan| {
                    let path_links = plan
                        .allocation
                        .path
                        .iter()
                        .map(|link| {
                            arbiter.links.get(link).copied().ok_or_else(|| {
                                invariant("route completion references a missing topology link")
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let used = plan
                        .allocation
                        .path
                        .iter()
                        .zip(&plan.allocation.reservations)
                        .map(|(link, reservation)| {
                            let before = arbiter.used.get(link).copied().ok_or_else(|| {
                                invariant("route completion references a missing usage endpoint")
                            })?;
                            Ok(MapEdit {
                                key: *link,
                                before: Some(before),
                                after: Some(before.checked_sub(*reservation)?),
                            })
                        })
                        .collect::<Result<Vec<_>, EngineV2Error>>()?;
                    Ok((
                        ResourceDelta {
                            released: vec![allocation.clone()],
                            next_boundary: plan.next_boundary,
                            ..ResourceDelta::default()
                        },
                        Self {
                            resource,
                            before_revision,
                            journal: ResourceJournal::Route(RouteEffect {
                                topology_version: arbiter.topology_version,
                                path_links,
                                now_before: arbiter.now,
                                now_after: arbiter.now,
                                used,
                                allocations: vec![MapEdit {
                                    key: allocation.id,
                                    before: Some(plan.allocation),
                                    after: None,
                                }],
                            }),
                        },
                        plan.next_boundary,
                    ))
                }))
            }
            ResourceArbiter::Buffer(arbiter) => {
                Some(arbiter.plan_completion(allocation.id, now).map(|plan| {
                    let next_boundary = plan.transition.next_boundary;
                    (
                        ResourceDelta {
                            released: vec![plan.released],
                            next_boundary,
                            ..ResourceDelta::default()
                        },
                        Self {
                            resource,
                            before_revision,
                            journal: ResourceJournal::Buffer(buffer_effect(plan.transition)),
                        },
                        next_boundary,
                    )
                }))
            }
            ResourceArbiter::Batch(arbiter) => {
                let plan = match batch_authority {
                    Some(batch) => {
                        arbiter.plan_active_batch_member_completion(allocation.id, batch, now)
                    }
                    None => arbiter.plan_completion(allocation.id, now),
                };
                Some(plan.map(|plan| {
                    let next_boundary = plan.next_boundary;
                    let global_next_boundary =
                        batch_global_boundary(arbiter.discipline, next_boundary);
                    (
                        ResourceDelta {
                            released: vec![plan.released],
                            next_boundary,
                            ..ResourceDelta::default()
                        },
                        Self {
                            resource,
                            before_revision,
                            journal: ResourceJournal::Batch(batch_effect(plan.transition)),
                        },
                        global_next_boundary,
                    )
                }))
            }
            _ => None,
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_routed_or_queued_advance(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        target: Tick,
    ) -> Option<Result<(ResourceDelta, Option<Self>), EngineV2Error>> {
        match before {
            ResourceArbiter::Route(arbiter) => Some(arbiter.plan_advance_to(target).map(|delta| {
                let effect = Self {
                    resource,
                    before_revision,
                    journal: ResourceJournal::Route(RouteEffect {
                        topology_version: arbiter.topology_version,
                        path_links: Vec::new(),
                        now_before: arbiter.now,
                        now_after: target,
                        used: Vec::new(),
                        allocations: Vec::new(),
                    }),
                };
                (delta, Some(effect))
            })),
            ResourceArbiter::Buffer(arbiter) => Some(arbiter.plan_advance_to(target).map(|plan| {
                let next_boundary = plan.transition.next_boundary;
                let effect = Self {
                    resource,
                    before_revision,
                    journal: ResourceJournal::Buffer(buffer_effect(plan.transition)),
                };
                (
                    ResourceDelta {
                        completed: plan.completed,
                        dropped: plan.dropped,
                        next_boundary,
                        ..ResourceDelta::default()
                    },
                    Some(effect),
                )
            })),
            ResourceArbiter::Batch(arbiter) => Some(arbiter.plan_advance_to(target).map(|plan| {
                let next_boundary =
                    batch_global_boundary(arbiter.discipline, plan.transition.next_boundary_after);
                let effect = Self {
                    resource,
                    before_revision,
                    journal: ResourceJournal::Batch(batch_effect(plan.transition)),
                };
                (
                    ResourceDelta {
                        formed_batches: plan.formed_batches,
                        next_boundary,
                        ..ResourceDelta::default()
                    },
                    Some(effect),
                )
            })),
            _ => None,
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_batch_transition(
        resource: ResourceId,
        before_revision: u64,
        transition: BatchTransition,
    ) -> Option<Self> {
        batch_transition_changed(&transition).then(|| Self {
            resource,
            before_revision,
            journal: ResourceJournal::Batch(batch_effect(transition)),
        })
    }

    pub(in crate::engine_v2::resource) fn append_batch_receipt_transition(
        &mut self,
        transition: BatchTransition,
    ) -> Result<(), EngineV2Error> {
        let ResourceJournal::Batch(effect) = &mut self.journal else {
            return Err(invariant(
                "batch receipt transition targets a non-batch journal",
            ));
        };
        if effect.discipline != transition.discipline
            || effect.now_before != transition.now_before
            || effect.next_boundary_before != transition.next_boundary_before
            || effect.next_batch_before != transition.next_batch_before
            || transition.now_before != transition.now_after
            || transition.next_boundary_before != transition.next_boundary_after
            || transition.next_batch_before != transition.next_batch_after
            || !transition.queue.is_empty()
            || !transition.records.is_empty()
            || !transition.issued_timeouts.is_empty()
        {
            return Err(invariant(
                "batch receipt transition changes non-lifecycle endpoints",
            ));
        }
        let extension = batch_effect(transition);
        if batch_map_edits_overlap(&effect.active_receipts, &extension.active_receipts)
            || batch_map_edits_overlap(&effect.formation_witnesses, &extension.formation_witnesses)
            || batch_map_edits_overlap(&effect.completion_anchors, &extension.completion_anchors)
        {
            return Err(invariant(
                "batch receipt transition repeats a lifecycle endpoint",
            ));
        }
        effect.active_receipts.extend(extension.active_receipts);
        effect
            .formation_witnesses
            .extend(extension.formation_witnesses);
        effect
            .completion_anchors
            .extend(extension.completion_anchors);
        Ok(())
    }
}

pub(super) fn buffer_effect(transition: BufferTransitionPlan) -> BufferEffect {
    BufferEffect {
        now_before: transition.now_before,
        now_after: transition.now_after,
        queue: transition
            .queue
            .into_iter()
            .map(|edit| SequenceEdit {
                value: edit.allocation,
                before_position: edit.before_position,
                after_position: edit.after_position,
            })
            .collect(),
        records: transition
            .records
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.allocation,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        pending_drops: transition
            .pending_drops
            .into_iter()
            .map(|edit| SetEdit {
                value: edit.allocation,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
    }
}

fn batch_transition_changed(transition: &BatchTransition) -> bool {
    transition.now_before != transition.now_after
        || !transition.queue.is_empty()
        || !transition.records.is_empty()
        || transition.next_boundary_before != transition.next_boundary_after
        || transition.next_batch_before != transition.next_batch_after
        || !transition.issued_timeouts.is_empty()
        || !transition.active_receipts.is_empty()
        || !transition.formation_witnesses.is_empty()
        || !transition.completion_anchors.is_empty()
}

pub(super) fn batch_global_boundary(
    discipline: BatchDiscipline,
    local: Option<Tick>,
) -> Option<Tick> {
    if matches!(discipline, BatchDiscipline::EventDrivenIndependent) {
        None
    } else {
        local
    }
}

fn batch_map_edits_overlap<K: Eq, V>(first: &[MapEdit<K, V>], second: &[MapEdit<K, V>]) -> bool {
    first
        .iter()
        .any(|left| second.iter().any(|right| left.key == right.key))
}

pub(super) fn batch_effect(transition: BatchTransition) -> BatchEffect {
    BatchEffect {
        discipline: transition.discipline,
        now_before: transition.now_before,
        now_after: transition.now_after,
        queue: transition
            .queue
            .into_iter()
            .map(|edit| SequenceEdit {
                value: edit.allocation,
                before_position: edit.before_position,
                after_position: edit.after_position,
            })
            .collect(),
        records: transition
            .records
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.allocation,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        next_boundary_before: transition.next_boundary_before,
        next_boundary_after: transition.next_boundary_after,
        next_batch_before: transition.next_batch_before,
        next_batch_after: transition.next_batch_after,
        issued_timeouts: transition
            .issued_timeouts
            .into_iter()
            .map(|edit| SetEdit {
                value: edit.timeout,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        active_receipts: transition
            .active_receipts
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.batch,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        formation_witnesses: transition
            .formation_witnesses
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.batch,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
        completion_anchors: transition
            .completion_anchors
            .into_iter()
            .map(|edit| MapEdit {
                key: edit.batch,
                before: edit.before,
                after: edit.after,
            })
            .collect(),
    }
}
