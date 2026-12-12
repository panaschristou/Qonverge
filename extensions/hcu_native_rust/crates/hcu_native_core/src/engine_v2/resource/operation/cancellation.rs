use super::{
    batch_effect, batch_global_boundary, buffer_effect, divisible_journal, invariant,
    preemptive_journal, Allocation, BTreeMap, BatchEffect, BufferEffect, CapacityEffect,
    DivisibleEffect, EngineV2Error, IndexedEdit, MapEdit, PartitionedEffect, PreemptiveEffect,
    ReplicatedEffect, ReservedDivisibleEffect, ReservedProgressEdit, ResourceArbiter,
    ResourceEffect, ResourceId, ResourceJournal, RouteEffect, RouteLink, SequenceEdit, SetEdit,
    Tick,
};

impl ResourceEffect {
    pub(in crate::engine_v2::resource) fn prepare_cancellation(
        resource: ResourceId,
        before_revision: u64,
        before: &ResourceArbiter,
        allocation: &Allocation,
        now: Tick,
    ) -> Result<(Self, Option<Tick>), EngineV2Error> {
        if let Some(planned) =
            Self::prepare_placement_completion(resource, before_revision, before, allocation)
        {
            let (_, effect) = planned?;
            return Ok((effect, None));
        }
        match before {
            ResourceArbiter::Route(arbiter) => {
                if arbiter.now != now {
                    return Err(invariant(
                        "route cancellation requested a stale resource clock",
                    ));
                }
                let record = arbiter
                    .allocations
                    .get(&allocation.id)
                    .cloned()
                    .ok_or_else(|| invariant("cancellation allocation has no active route"))?;
                if record.allocation != *allocation {
                    return Err(invariant(
                        "route cancellation allocation diverged from its endpoint",
                    ));
                }
                let path_links = record
                    .path
                    .iter()
                    .map(|link| {
                        arbiter
                            .links
                            .get(link)
                            .copied()
                            .ok_or_else(|| invariant("route cancellation lost a topology link"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let used = record
                    .path
                    .iter()
                    .zip(&record.reservations)
                    .map(|(link, reservation)| {
                        let before =
                            arbiter.used.get(link).copied().ok_or_else(|| {
                                invariant("route cancellation lost a usage endpoint")
                            })?;
                        Ok(MapEdit {
                            key: *link,
                            before: Some(before),
                            after: Some(before.checked_sub(*reservation)?),
                        })
                    })
                    .collect::<Result<Vec<_>, EngineV2Error>>()?;
                let next_boundary = arbiter
                    .completion_index
                    .iter()
                    .find_map(|(at, id)| (*id != allocation.id).then_some(*at));
                Ok((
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
                                before: Some(record),
                                after: None,
                            }],
                        }),
                    },
                    next_boundary,
                ))
            }
            ResourceArbiter::Buffer(arbiter) => {
                let plan = arbiter.plan_cancellation(allocation.id, now)?;
                if plan.released != *allocation {
                    return Err(invariant(
                        "buffer cancellation allocation diverged from its endpoint",
                    ));
                }
                let next_boundary = plan.transition.next_boundary;
                Ok((
                    Self {
                        resource,
                        before_revision,
                        journal: ResourceJournal::Buffer(buffer_effect(plan.transition)),
                    },
                    next_boundary,
                ))
            }
            ResourceArbiter::Batch(arbiter) => {
                let plan = arbiter.plan_cancellation(allocation.id, now)?;
                if plan.released != *allocation {
                    return Err(invariant(
                        "batch cancellation allocation diverged from its endpoint",
                    ));
                }
                let next_boundary = batch_global_boundary(arbiter.discipline, plan.next_boundary);
                Ok((
                    Self {
                        resource,
                        before_revision,
                        journal: ResourceJournal::Batch(batch_effect(plan.transition)),
                    },
                    next_boundary,
                ))
            }
            ResourceArbiter::Divisible(arbiter) => {
                let plan = arbiter.plan_cancellation(allocation.id, now)?;
                if plan.released != *allocation {
                    return Err(invariant(
                        "divisible cancellation allocation diverged from its endpoint",
                    ));
                }
                let next_boundary = plan.next_boundary;
                Ok((
                    Self {
                        resource,
                        before_revision,
                        journal: divisible_journal(&arbiter.model, plan.transition)?,
                    },
                    next_boundary,
                ))
            }
            ResourceArbiter::Preemptive(arbiter) => {
                let plan = arbiter.plan_cancellation(allocation.id, now)?;
                if plan.released != *allocation {
                    return Err(invariant(
                        "preemptive cancellation allocation diverged from its endpoint",
                    ));
                }
                let next_boundary = plan.next_boundary;
                Ok((
                    Self {
                        resource,
                        before_revision,
                        journal: preemptive_journal(resource, plan.transition)?,
                    },
                    next_boundary,
                ))
            }
            ResourceArbiter::Capacity(_)
            | ResourceArbiter::Exclusive(_)
            | ResourceArbiter::Replicated(_)
            | ResourceArbiter::Partitioned(_)
            | ResourceArbiter::Lock(_) => unreachable!("placement cancellation returned above"),
        }
    }

    pub(in crate::engine_v2::resource) fn coalesce_cancellations(
        effects: Vec<Self>,
    ) -> Result<Self, EngineV2Error> {
        let mut effects = effects.into_iter();
        let first = effects
            .next()
            .ok_or_else(|| invariant("cancellation effect group is empty"))?;
        let resource = first.resource;
        let before_revision = first.before_revision;
        let mut expected_revision = first.after_revision()?;
        let mut journal = first.journal;
        for effect in effects {
            if effect.resource != resource || effect.before_revision != expected_revision {
                return Err(invariant(
                    "cancellation effects do not form one contiguous resource endpoint",
                ));
            }
            expected_revision = effect.after_revision()?;
            journal = coalesce_cancellation_journals(journal, effect.journal)?;
        }
        Ok(Self {
            resource,
            before_revision,
            journal,
        })
    }
}

fn coalesce_cancellation_journals(
    before: ResourceJournal,
    after: ResourceJournal,
) -> Result<ResourceJournal, EngineV2Error> {
    Ok(match (before, after) {
        (ResourceJournal::Capacity(before), ResourceJournal::Capacity(after)) => {
            require_contiguous(before.used_after, after.used_before)?;
            ResourceJournal::Capacity(CapacityEffect {
                used_before: before.used_before,
                used_after: after.used_after,
                allocations: coalesce_map_edits(before.allocations, after.allocations)?,
            })
        }
        (ResourceJournal::Exclusive(before), ResourceJournal::Exclusive(after)) => {
            ResourceJournal::Exclusive(coalesce_replicated(before, after)?)
        }
        (ResourceJournal::Replicated(before), ResourceJournal::Replicated(after)) => {
            ResourceJournal::Replicated(coalesce_replicated(before, after)?)
        }
        (ResourceJournal::Partitioned(before), ResourceJournal::Partitioned(after)) => {
            require_contiguous(before.topology_version, after.topology_version)?;
            ResourceJournal::Partitioned(PartitionedEffect {
                topology_version: before.topology_version,
                allocations: coalesce_map_edits(before.allocations, after.allocations)?,
                affinity: coalesce_map_edits(before.affinity, after.affinity)?,
            })
        }
        (ResourceJournal::Route(before), ResourceJournal::Route(after)) => {
            require_contiguous(before.topology_version, after.topology_version)?;
            require_contiguous(before.now_after, after.now_before)?;
            ResourceJournal::Route(RouteEffect {
                topology_version: before.topology_version,
                path_links: coalesce_route_links(before.path_links, after.path_links)?,
                now_before: before.now_before,
                now_after: after.now_after,
                used: coalesce_map_edits(before.used, after.used)?,
                allocations: coalesce_map_edits(before.allocations, after.allocations)?,
            })
        }
        (ResourceJournal::Buffer(before), ResourceJournal::Buffer(after)) => {
            require_contiguous(before.now_after, after.now_before)?;
            ResourceJournal::Buffer(BufferEffect {
                now_before: before.now_before,
                now_after: after.now_after,
                queue: coalesce_removals(before.queue, after.queue)?,
                records: coalesce_map_edits(before.records, after.records)?,
                pending_drops: coalesce_set_edits(before.pending_drops, after.pending_drops)?,
            })
        }
        (ResourceJournal::Batch(before), ResourceJournal::Batch(after)) => {
            require_contiguous(before.discipline, after.discipline)?;
            require_contiguous(before.now_after, after.now_before)?;
            require_contiguous(before.next_boundary_after, after.next_boundary_before)?;
            require_contiguous(before.next_batch_after, after.next_batch_before)?;
            ResourceJournal::Batch(BatchEffect {
                discipline: before.discipline,
                now_before: before.now_before,
                now_after: after.now_after,
                queue: coalesce_removals(before.queue, after.queue)?,
                records: coalesce_map_edits(before.records, after.records)?,
                next_boundary_before: before.next_boundary_before,
                next_boundary_after: after.next_boundary_after,
                next_batch_before: before.next_batch_before,
                next_batch_after: after.next_batch_after,
                issued_timeouts: coalesce_set_edits(before.issued_timeouts, after.issued_timeouts)?,
                active_receipts: coalesce_map_edits(before.active_receipts, after.active_receipts)?,
                formation_witnesses: coalesce_map_edits(
                    before.formation_witnesses,
                    after.formation_witnesses,
                )?,
                completion_anchors: coalesce_map_edits(
                    before.completion_anchors,
                    after.completion_anchors,
                )?,
            })
        }
        (ResourceJournal::Lock(before), ResourceJournal::Lock(after)) => {
            ResourceJournal::Lock(coalesce_map_edits(before, after)?)
        }
        (ResourceJournal::Preemptive(before), ResourceJournal::Preemptive(after)) => {
            require_contiguous(before.now_after, after.now_before)?;
            require_contiguous(before.running_after, after.running_before)?;
            require_contiguous(before.next_boundary_after, after.next_boundary_before)?;
            ResourceJournal::Preemptive(PreemptiveEffect {
                now_before: before.now_before,
                now_after: after.now_after,
                allocations: coalesce_map_edits(before.allocations, after.allocations)?,
                pending_completions: coalesce_set_edits(
                    before.pending_completions,
                    after.pending_completions,
                )?,
                records: coalesce_map_edits(before.records, after.records)?,
                running_before: before.running_before,
                running_after: after.running_after,
                next_boundary_before: before.next_boundary_before,
                next_boundary_after: after.next_boundary_after,
            })
        }
        (ResourceJournal::DivisibleReserved(before), ResourceJournal::DivisibleReserved(after)) => {
            require_contiguous(before.now_after, after.now_before)?;
            require_contiguous(before.next_boundary_after, after.next_boundary_before)?;
            ResourceJournal::DivisibleReserved(ReservedDivisibleEffect {
                now_before: before.now_before,
                now_after: after.now_after,
                allocations: coalesce_map_edits(before.allocations, after.allocations)?,
                pending_completions: coalesce_set_edits(
                    before.pending_completions,
                    after.pending_completions,
                )?,
                entries: coalesce_map_edits(before.entries, after.entries)?,
                progress: coalesce_reserved_progress(before.progress, after.progress)?,
                next_boundary_before: before.next_boundary_before,
                next_boundary_after: after.next_boundary_after,
            })
        }
        (ResourceJournal::DivisibleShared(before), ResourceJournal::DivisibleShared(after)) => {
            require_contiguous(before.now_after, after.now_before)?;
            require_contiguous(before.next_boundary_after, after.next_boundary_before)?;
            ResourceJournal::DivisibleShared(DivisibleEffect {
                now_before: before.now_before,
                now_after: after.now_after,
                allocations: coalesce_map_edits(before.allocations, after.allocations)?,
                pending_completions: coalesce_set_edits(
                    before.pending_completions,
                    after.pending_completions,
                )?,
                records: coalesce_map_edits(before.records, after.records)?,
                next_boundary_before: before.next_boundary_before,
                next_boundary_after: after.next_boundary_after,
            })
        }
        _ => {
            return Err(invariant(
                "cancellation effects for one resource changed journal kind",
            ))
        }
    })
}

fn coalesce_replicated(
    before: ReplicatedEffect,
    after: ReplicatedEffect,
) -> Result<ReplicatedEffect, EngineV2Error> {
    Ok(ReplicatedEffect {
        lanes: coalesce_indexed_edits(before.lanes, after.lanes)?,
        affinity: coalesce_map_edits(before.affinity, after.affinity)?,
    })
}

fn require_contiguous<T: Eq>(before: T, after: T) -> Result<(), EngineV2Error> {
    if before == after {
        Ok(())
    } else {
        Err(invariant(
            "cancellation journal endpoints are not contiguous",
        ))
    }
}

fn coalesce_map_edits<K, V>(
    before: Vec<MapEdit<K, V>>,
    after: Vec<MapEdit<K, V>>,
) -> Result<Vec<MapEdit<K, V>>, EngineV2Error>
where
    K: Ord,
    V: Eq,
{
    let mut endpoints = BTreeMap::<K, (Option<V>, Option<V>)>::new();
    for edit in before.into_iter().chain(after) {
        match endpoints.entry(edit.key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((edit.before, edit.after));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if entry.get().1 != edit.before {
                    return Err(invariant("cancellation map edits overlap noncontiguously"));
                }
                entry.get_mut().1 = edit.after;
            }
        }
    }
    Ok(endpoints
        .into_iter()
        .filter_map(|(key, (before, after))| {
            (before != after).then_some(MapEdit { key, before, after })
        })
        .collect())
}

fn coalesce_indexed_edits<T: Eq>(
    before: Vec<IndexedEdit<T>>,
    after: Vec<IndexedEdit<T>>,
) -> Result<Vec<IndexedEdit<T>>, EngineV2Error> {
    let mut endpoints = BTreeMap::<usize, (T, T)>::new();
    for edit in before.into_iter().chain(after) {
        match endpoints.entry(edit.index) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((edit.before, edit.after));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if entry.get().1 != edit.before {
                    return Err(invariant(
                        "cancellation indexed edits overlap noncontiguously",
                    ));
                }
                entry.get_mut().1 = edit.after;
            }
        }
    }
    Ok(endpoints
        .into_iter()
        .filter_map(|(index, (before, after))| {
            (before != after).then_some(IndexedEdit {
                index,
                before,
                after,
            })
        })
        .collect())
}

fn coalesce_set_edits<T: Ord>(
    before: Vec<SetEdit<T>>,
    after: Vec<SetEdit<T>>,
) -> Result<Vec<SetEdit<T>>, EngineV2Error> {
    let mut endpoints = BTreeMap::<T, (bool, bool)>::new();
    for edit in before.into_iter().chain(after) {
        match endpoints.entry(edit.value) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((edit.before, edit.after));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if entry.get().1 != edit.before {
                    return Err(invariant("cancellation set edits overlap noncontiguously"));
                }
                entry.get_mut().1 = edit.after;
            }
        }
    }
    Ok(endpoints
        .into_iter()
        .filter_map(|(value, (before, after))| {
            (before != after).then_some(SetEdit {
                value,
                before,
                after,
            })
        })
        .collect())
}

fn coalesce_removals<T: Copy + Ord>(
    before: Vec<SequenceEdit<T>>,
    after: Vec<SequenceEdit<T>>,
) -> Result<Vec<SequenceEdit<T>>, EngineV2Error> {
    let mut original_positions = BTreeMap::<T, usize>::new();
    for edit in before {
        let position = cancellation_removal_position(&edit)?;
        if original_positions.insert(edit.value, position).is_some() {
            return Err(invariant("cancellation queue removes one member twice"));
        }
    }
    let mut prior_removed = original_positions.values().copied().collect::<Vec<_>>();
    prior_removed.sort_unstable();
    for edit in after {
        let mut position = cancellation_removal_position(&edit)?;
        for removed_position in &prior_removed {
            if *removed_position <= position {
                position = position
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("queue position"))?;
            }
        }
        if original_positions.insert(edit.value, position).is_some() {
            return Err(invariant("cancellation queue removes one member twice"));
        }
    }
    Ok(original_positions
        .into_iter()
        .map(|(value, before_position)| SequenceEdit {
            value,
            before_position: Some(before_position),
            after_position: None,
        })
        .collect())
}

fn cancellation_removal_position<T>(edit: &SequenceEdit<T>) -> Result<usize, EngineV2Error> {
    match (edit.before_position, edit.after_position) {
        (Some(position), None) => Ok(position),
        _ => Err(invariant(
            "cancellation queue journal contains a non-removal edit",
        )),
    }
}

fn coalesce_route_links(
    before: Vec<RouteLink>,
    after: Vec<RouteLink>,
) -> Result<Vec<RouteLink>, EngineV2Error> {
    let mut links = BTreeMap::new();
    for link in before.into_iter().chain(after) {
        match links.entry(link.id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(link);
            }
            std::collections::btree_map::Entry::Occupied(entry) if entry.get() == &link => {}
            std::collections::btree_map::Entry::Occupied(_) => {
                return Err(invariant(
                    "cancellation route journals disagree on topology",
                ))
            }
        }
    }
    Ok(links.into_values().collect())
}

fn coalesce_reserved_progress(
    before: Vec<ReservedProgressEdit>,
    after: Vec<ReservedProgressEdit>,
) -> Result<Vec<ReservedProgressEdit>, EngineV2Error> {
    let mut progress = BTreeMap::new();
    for edit in before.into_iter().chain(after) {
        if progress.insert(edit.allocation, edit).is_some() {
            return Err(invariant(
                "cancellation reserved progress overlaps one allocation",
            ));
        }
    }
    Ok(progress.into_values().collect())
}
