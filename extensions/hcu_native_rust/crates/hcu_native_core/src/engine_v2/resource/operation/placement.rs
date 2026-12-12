use super::{
    apply_map_edits, invariant, map_endpoint_matches, Allocation, AllocationId, Arbiter, BTreeMap,
    CapacityEffect, CapacityVector, EngineV2Error, IndexedEdit, InstanceId, LaneId, LogicalOpId,
    MapEdit, PartitionedEffect, ReplicatedEffect, ReplicatedServer, ResourceArbiter, ResourceDelta,
    ResourceDemand, ResourceEffect, ResourceId, ResourceJournal, Tick,
};

impl ResourceEffect {
    pub(in crate::engine_v2::resource) fn from_flat_capacity_admission(
        resource: ResourceId,
        before_revision: u64,
        used_before: CapacityVector,
        used_after: CapacityVector,
        allocation: Allocation,
    ) -> Self {
        Self {
            resource,
            before_revision,
            journal: ResourceJournal::Capacity(CapacityEffect {
                used_before,
                used_after,
                allocations: vec![MapEdit {
                    key: allocation.id,
                    before: None,
                    after: Some(allocation),
                }],
            }),
        }
    }

    pub(in crate::engine_v2::resource) fn prepare_placement_admission(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Option<Result<(Allocation, Self), EngineV2Error>> {
        let prepared = match before {
            ResourceArbiter::Capacity(arbiter) => arbiter
                .plan_admission(id, instance, demand, now)
                .and_then(|allocation| {
                    let used_after = arbiter.used.checked_add(allocation.capacity)?;
                    let journal = ResourceJournal::Capacity(CapacityEffect {
                        used_before: arbiter.used,
                        used_after,
                        allocations: vec![MapEdit {
                            key: allocation.id,
                            before: None,
                            after: Some(allocation.clone()),
                        }],
                    });
                    Ok((allocation, journal))
                }),
            ResourceArbiter::Exclusive(arbiter) => arbiter
                .plan_admission(id, instance, demand, now)
                .and_then(|allocation| {
                    direct_replicated_admission(&arbiter.inner, &allocation)
                        .map(|effect| (allocation, ResourceJournal::Exclusive(effect)))
                }),
            ResourceArbiter::Replicated(arbiter) => arbiter
                .plan_admission(id, instance, demand, now)
                .and_then(|allocation| {
                    direct_replicated_admission(arbiter, &allocation)
                        .map(|effect| (allocation, ResourceJournal::Replicated(effect)))
                }),
            ResourceArbiter::Partitioned(arbiter) => arbiter
                .plan_admission(id, instance, demand, now)
                .and_then(|allocation| {
                    let lane = allocation.lane.ok_or_else(|| {
                        invariant("partition placement omitted its selected lane")
                    })?;
                    if arbiter.allocations.contains_key(&lane) {
                        return Err(invariant(
                            "partition placement selected an occupied endpoint",
                        ));
                    }
                    let affinity =
                        direct_affinity_edit(&arbiter.affinity, allocation.affinity.as_ref(), lane);
                    Ok((
                        allocation.clone(),
                        ResourceJournal::Partitioned(PartitionedEffect {
                            topology_version: arbiter.topology_version,
                            allocations: vec![MapEdit {
                                key: lane,
                                before: None,
                                after: Some(allocation),
                            }],
                            affinity,
                        }),
                    ))
                }),
            ResourceArbiter::Lock(arbiter) => arbiter
                .plan_admission(id, instance, demand, now)
                .map(|(lock, allocation)| {
                    (
                        allocation.clone(),
                        ResourceJournal::Lock(vec![MapEdit {
                            key: lock,
                            before: None,
                            after: Some(allocation),
                        }]),
                    )
                }),
            _ => return None,
        };
        Some(prepared.and_then(|(allocation, journal)| {
            if allocation.resource != resource || before.resource_id() != resource {
                return Err(invariant(
                    "placement journal resource identity diverged from its endpoint",
                ));
            }
            Ok((
                allocation,
                Self {
                    resource,
                    before_revision,
                    journal,
                },
            ))
        }))
    }

    pub(in crate::engine_v2::resource) fn prepare_placement_completion(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        allocation: &Allocation,
    ) -> Option<Result<(ResourceDelta, Self), EngineV2Error>> {
        let journal = match before {
            ResourceArbiter::Capacity(arbiter) => {
                if arbiter.allocations.get(&allocation.id) != Some(allocation) {
                    return Some(Err(invariant(
                        "capacity completion allocation diverged from its endpoint",
                    )));
                }
                let used_after = match arbiter.used.checked_sub(allocation.capacity) {
                    Ok(used) => used,
                    Err(error) => return Some(Err(error)),
                };
                ResourceJournal::Capacity(CapacityEffect {
                    used_before: arbiter.used,
                    used_after,
                    allocations: vec![MapEdit {
                        key: allocation.id,
                        before: Some(allocation.clone()),
                        after: None,
                    }],
                })
            }
            ResourceArbiter::Exclusive(arbiter) => {
                match direct_replicated_completion(&arbiter.inner, allocation) {
                    Ok(effect) => ResourceJournal::Exclusive(effect),
                    Err(error) => return Some(Err(error)),
                }
            }
            ResourceArbiter::Replicated(arbiter) => {
                match direct_replicated_completion(arbiter, allocation) {
                    Ok(effect) => ResourceJournal::Replicated(effect),
                    Err(error) => return Some(Err(error)),
                }
            }
            ResourceArbiter::Partitioned(arbiter) => {
                let lane = match allocation.lane {
                    Some(lane) => lane,
                    None => {
                        return Some(Err(invariant(
                            "partition completion allocation omitted its selected lane",
                        )))
                    }
                };
                if arbiter.allocations.get(&lane) != Some(allocation) {
                    return Some(Err(invariant(
                        "partition completion allocation diverged from its endpoint",
                    )));
                }
                ResourceJournal::Partitioned(PartitionedEffect {
                    topology_version: arbiter.topology_version,
                    allocations: vec![MapEdit {
                        key: lane,
                        before: Some(allocation.clone()),
                        after: None,
                    }],
                    affinity: Vec::new(),
                })
            }
            ResourceArbiter::Lock(arbiter) => {
                let Some(lock) = allocation.lock else {
                    return Some(Err(invariant(
                        "lock completion allocation omitted its selected endpoint",
                    )));
                };
                if arbiter.owners.get(&lock) != Some(allocation) {
                    return Some(Err(invariant(
                        "lock completion allocation diverged from its selected endpoint",
                    )));
                }
                ResourceJournal::Lock(vec![MapEdit {
                    key: lock,
                    before: Some(allocation.clone()),
                    after: None,
                }])
            }
            _ => return None,
        };
        if allocation.resource != resource || before.resource_id() != resource {
            return Some(Err(invariant(
                "placement completion resource identity diverged from its endpoint",
            )));
        }
        Some(Ok((
            ResourceDelta {
                released: vec![allocation.clone()],
                ..ResourceDelta::default()
            },
            Self {
                resource,
                before_revision,
                journal,
            },
        )))
    }
}

pub(super) fn direct_replicated_admission(
    arbiter: &ReplicatedServer,
    allocation: &Allocation,
) -> Result<ReplicatedEffect, EngineV2Error> {
    let lane = allocation
        .lane
        .ok_or_else(|| invariant("replicated placement omitted its selected lane"))?;
    let index = usize::from(lane.0);
    let before = arbiter
        .lanes
        .get(index)
        .cloned()
        .ok_or_else(|| invariant("replicated placement selected an unknown lane"))?;
    if before.is_some() {
        return Err(invariant(
            "replicated placement selected an occupied endpoint",
        ));
    }
    Ok(ReplicatedEffect {
        lanes: vec![IndexedEdit {
            index,
            before,
            after: Some(allocation.clone()),
        }],
        affinity: direct_affinity_edit(&arbiter.affinity, allocation.affinity.as_ref(), lane),
    })
}

pub(super) fn direct_replicated_completion(
    arbiter: &ReplicatedServer,
    allocation: &Allocation,
) -> Result<ReplicatedEffect, EngineV2Error> {
    let lane = allocation
        .lane
        .ok_or_else(|| invariant("replicated completion omitted its selected lane"))?;
    let index = usize::from(lane.0);
    if arbiter.lanes.get(index).and_then(Option::as_ref) != Some(allocation) {
        return Err(invariant(
            "replicated completion allocation diverged from its endpoint",
        ));
    }
    Ok(ReplicatedEffect {
        lanes: vec![IndexedEdit {
            index,
            before: Some(allocation.clone()),
            after: None,
        }],
        affinity: Vec::new(),
    })
}

pub(super) fn direct_affinity_edit(
    affinity: &BTreeMap<LogicalOpId, LaneId>,
    identity: Option<&LogicalOpId>,
    lane: LaneId,
) -> Vec<MapEdit<LogicalOpId, LaneId>> {
    let Some(identity) = identity else {
        return Vec::new();
    };
    let before = affinity.get(identity).copied();
    let after = Some(lane);
    if before == after {
        Vec::new()
    } else {
        vec![MapEdit {
            key: identity.clone(),
            before,
            after,
        }]
    }
}

pub(super) fn preflight_replicated(
    arbiter: &ReplicatedServer,
    effect: &ReplicatedEffect,
    applied: bool,
) -> Result<(), EngineV2Error> {
    if effect.lanes.iter().any(|edit| {
        arbiter.lanes.get(edit.index) != Some(if applied { &edit.after } else { &edit.before })
    }) || !map_endpoint_matches(&arbiter.affinity, &effect.affinity, applied)
    {
        return Err(invariant("replicated journal endpoint diverged"));
    }
    Ok(())
}

pub(super) fn apply_replicated(
    arbiter: &mut ReplicatedServer,
    effect: &ReplicatedEffect,
    forward: bool,
) {
    for edit in &effect.lanes {
        arbiter.lanes[edit.index] = if forward {
            edit.after.clone()
        } else {
            edit.before.clone()
        };
    }
    apply_map_edits(&mut arbiter.affinity, &effect.affinity, forward);
}

pub(super) fn endpoint<T: Copy>(before: T, after: T, applied: bool) -> T {
    if applied {
        after
    } else {
        before
    }
}
