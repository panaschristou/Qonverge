use super::{
    endpoint, invariant, map_endpoint_matches, preflight_divisible, preflight_preemptive,
    preflight_replicated, preflight_reserved_divisible, AllocationId, BTreeMap, BTreeSet,
    BatchEffect, BatchMemberRecord, BatchMemberStatus, BatchServer, BatchTimeoutEvent,
    EngineV2Error, MapEdit, ResourceArbiter, ResourceEffect, ResourceEntry, ResourceJournal,
    SequenceEdit, SetEdit, Tick, VecDeque,
};

impl ResourceEffect {
    pub(super) fn reconcile_batch_timeout_authority(
        &mut self,
        server: &BatchServer,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<(), EngineV2Error> {
        let ResourceJournal::Batch(effect) = &mut self.journal else {
            return Err(invariant(
                "batch timeout reconciliation targets a non-batch journal",
            ));
        };
        let required = required_batch_timeout_tokens_after(server, effect, frontier)?;
        reconcile_batch_timeout_set_edits(server, effect, &required)
    }

    pub(in crate::engine_v2::resource) fn preflight(
        &self,
        entry: &ResourceEntry,
        applied: bool,
    ) -> Result<(), EngineV2Error> {
        let after_revision = self.after_revision()?;
        let expected_revision = if applied {
            after_revision
        } else {
            self.before_revision
        };
        if entry.revision != expected_revision {
            return Err(invariant(
                "resource revision does not match operation endpoint",
            ));
        }
        match (self.endpoint_journal(), &entry.arbiter) {
            (ResourceJournal::Availability(effect), _) => {
                let availability = if applied { effect.after } else { effect.before };
                if entry.availability != availability {
                    return Err(invariant("resource availability journal endpoint diverged"));
                }
            }
            (ResourceJournal::Capacity(effect), ResourceArbiter::Capacity(arbiter)) => {
                let used = if applied {
                    effect.used_after
                } else {
                    effect.used_before
                };
                if arbiter.used != used
                    || !map_endpoint_matches(&arbiter.allocations, &effect.allocations, applied)
                {
                    return Err(invariant("capacity journal endpoint diverged"));
                }
            }
            (ResourceJournal::Exclusive(effect), ResourceArbiter::Exclusive(arbiter)) => {
                preflight_replicated(&arbiter.inner, effect, applied)?;
            }
            (ResourceJournal::Replicated(effect), ResourceArbiter::Replicated(arbiter)) => {
                preflight_replicated(arbiter, effect, applied)?;
            }
            (ResourceJournal::Partitioned(effect), ResourceArbiter::Partitioned(arbiter)) => {
                if arbiter.topology_version != effect.topology_version
                    || !map_endpoint_matches(&arbiter.allocations, &effect.allocations, applied)
                    || !map_endpoint_matches(&arbiter.affinity, &effect.affinity, applied)
                {
                    return Err(invariant("partition journal endpoint diverged"));
                }
            }
            (ResourceJournal::Route(effect), ResourceArbiter::Route(arbiter)) => {
                if arbiter.topology_version != effect.topology_version
                    || effect
                        .path_links
                        .iter()
                        .any(|link| arbiter.links.get(&link.id) != Some(link))
                    || effect.allocations.iter().any(|edit| {
                        [edit.before.as_ref(), edit.after.as_ref()]
                            .into_iter()
                            .flatten()
                            .any(|record| {
                                record.topology_version != effect.topology_version
                                    || !arbiter.endpoints.contains(&record.source)
                                    || !arbiter.endpoints.contains(&record.destination)
                            })
                    })
                    || arbiter.now != endpoint(effect.now_before, effect.now_after, applied)
                    || !map_endpoint_matches(&arbiter.used, &effect.used, applied)
                    || !map_endpoint_matches(&arbiter.allocations, &effect.allocations, applied)
                {
                    return Err(invariant("route journal endpoint diverged"));
                }
            }
            (ResourceJournal::Lock(effect), ResourceArbiter::Lock(arbiter)) => {
                if !map_endpoint_matches(&arbiter.owners, effect, applied) {
                    return Err(invariant("lock journal endpoint diverged"));
                }
            }
            (ResourceJournal::Buffer(effect), ResourceArbiter::Buffer(arbiter)) => {
                if arbiter.now != endpoint(effect.now_before, effect.now_after, applied)
                    || !sequence_transition_is_in_bounds(
                        arbiter.queue.len(),
                        &effect.queue,
                        !applied,
                    )
                    || !sequence_endpoint_matches(&arbiter.queue, &effect.queue, applied)
                    || !map_endpoint_matches(&arbiter.records, &effect.records, applied)
                    || !set_endpoint_matches(&arbiter.pending_drops, &effect.pending_drops, applied)
                {
                    return Err(invariant("buffer journal endpoint diverged"));
                }
            }
            (ResourceJournal::Batch(effect), ResourceArbiter::Batch(arbiter)) => {
                if arbiter.discipline != effect.discipline
                    || arbiter.now != endpoint(effect.now_before, effect.now_after, applied)
                    || arbiter.next_boundary
                        != endpoint(
                            effect.next_boundary_before,
                            effect.next_boundary_after,
                            applied,
                        )
                    || arbiter.next_batch
                        != endpoint(effect.next_batch_before, effect.next_batch_after, applied)
                    || !sequence_transition_is_in_bounds(
                        arbiter.queue.len(),
                        &effect.queue,
                        !applied,
                    )
                    || !sequence_endpoint_matches(&arbiter.queue, &effect.queue, applied)
                    || !map_endpoint_matches(&arbiter.records, &effect.records, applied)
                    || !set_endpoint_matches(
                        &arbiter.issued_timeouts,
                        &effect.issued_timeouts,
                        applied,
                    )
                    || !map_endpoint_matches(
                        &arbiter.active_receipts,
                        &effect.active_receipts,
                        applied,
                    )
                    || !map_endpoint_matches(
                        &arbiter.formation_witnesses,
                        &effect.formation_witnesses,
                        applied,
                    )
                    || !map_endpoint_matches(
                        &arbiter.completion_anchors,
                        &effect.completion_anchors,
                        applied,
                    )
                {
                    return Err(invariant("batch journal endpoint diverged"));
                }
            }
            (ResourceJournal::Preemptive(effect), ResourceArbiter::Preemptive(arbiter)) => {
                if !preflight_preemptive(arbiter, effect, applied) {
                    return Err(invariant("preemptive journal endpoint diverged"));
                }
            }
            (ResourceJournal::DivisibleReserved(effect), ResourceArbiter::Divisible(arbiter)) => {
                if !preflight_reserved_divisible(arbiter, effect, applied) {
                    return Err(invariant("reserved divisible journal endpoint diverged"));
                }
            }
            (ResourceJournal::DivisibleShared(effect), ResourceArbiter::Divisible(arbiter)) => {
                if !preflight_divisible(arbiter, effect, applied) {
                    return Err(invariant("shared divisible journal endpoint diverged"));
                }
            }
            _ => {
                return Err(invariant(
                    "resource operation targets the wrong arbiter kind",
                ))
            }
        }
        Ok(())
    }
}

fn sequence_endpoint_matches<T>(
    sequence: &VecDeque<T>,
    edits: &[SequenceEdit<T>],
    applied: bool,
) -> bool
where
    T: Copy + Eq,
{
    edits.iter().all(|edit| {
        let position = if applied {
            edit.after_position
        } else {
            edit.before_position
        };
        match position {
            Some(position) => sequence.get(position) == Some(&edit.value),
            None => !sequence.contains(&edit.value),
        }
    })
}

fn sequence_transition_is_in_bounds<T>(
    current_len: usize,
    edits: &[SequenceEdit<T>],
    forward: bool,
) -> bool
where
    T: Copy + Ord,
{
    let source_positions = edits
        .iter()
        .filter_map(|edit| {
            if forward {
                edit.before_position
            } else {
                edit.after_position
            }
        })
        .collect::<BTreeSet<_>>();
    let source_count = edits
        .iter()
        .filter(|edit| {
            if forward {
                edit.before_position.is_some()
            } else {
                edit.after_position.is_some()
            }
        })
        .count();
    if source_positions.len() != source_count
        || source_positions
            .iter()
            .any(|position| *position >= current_len)
    {
        return false;
    }
    let Some(remaining) = current_len.checked_sub(source_count) else {
        return false;
    };
    let mut target_positions = edits
        .iter()
        .filter_map(|edit| {
            if forward {
                edit.after_position
            } else {
                edit.before_position
            }
        })
        .collect::<Vec<_>>();
    target_positions.sort_unstable();
    if target_positions.windows(2).any(|pair| pair[0] == pair[1]) {
        return false;
    }
    target_positions
        .into_iter()
        .enumerate()
        .all(|(inserted, position)| {
            remaining
                .checked_add(inserted)
                .is_some_and(|limit| position <= limit)
        })
}

fn required_batch_timeout_tokens_after(
    server: &BatchServer,
    effect: &BatchEffect,
    frontier: &BTreeSet<BatchTimeoutEvent>,
) -> Result<BTreeSet<BatchTimeoutEvent>, EngineV2Error> {
    if effect.discipline != server.discipline
        || effect.now_before != server.now
        || effect.next_boundary_before != server.next_boundary
        || effect.next_batch_before != server.next_batch
        || frontier
            .iter()
            .any(|timeout| timeout.resource != server.resource)
    {
        return Err(invariant(
            "local batch timeout authority has a stale resource endpoint",
        ));
    }
    let record_edits = effect
        .records
        .iter()
        .map(|edit| (edit.key, edit.after.as_ref()))
        .collect::<BTreeMap<_, _>>();
    let boundary = batch_timeout_event_after(server, effect, &record_edits)?;
    if effect.next_boundary_after != boundary.map(|timeout| timeout.at) {
        return Err(invariant(
            "batch timeout journal carries a noncanonical next boundary",
        ));
    }
    if !server.discipline.is_event_driven() {
        if !frontier.is_empty() {
            return Err(invariant(
                "non-event-driven batch resource has a timeout frontier",
            ));
        }
        return Ok(BTreeSet::new());
    }

    let mut required = frontier.iter().copied().collect::<BTreeSet<_>>();
    required.extend(boundary);
    for_each_map_value_after(
        &server.active_receipts,
        &effect.active_receipts,
        |receipt| {
            if let super::super::batch::BatchFormationEvidence::Timeout(timeout) = receipt.evidence
            {
                required.insert(timeout);
            }
        },
    );
    for_each_map_value_after(
        &server.formation_witnesses,
        &effect.formation_witnesses,
        |witness| {
            if let super::super::batch::BatchFormationEvidence::Timeout(timeout) = witness.evidence
            {
                required.insert(timeout);
            }
        },
    );
    Ok(required)
}

#[derive(Clone, Copy)]
struct BatchCompatibilitySummary {
    compatibility: crate::engine_v2::CohortId,
    head: AllocationId,
    enqueued_at: Tick,
    count: usize,
}

fn batch_timeout_event_after(
    server: &BatchServer,
    effect: &BatchEffect,
    record_edits: &BTreeMap<AllocationId, Option<&BatchMemberRecord>>,
) -> Result<Option<BatchTimeoutEvent>, EngineV2Error> {
    if server.discipline.is_cohort() && projected_batch_has_ready_member(server, record_edits) {
        return Ok(None);
    }

    let removed_positions = effect
        .queue
        .iter()
        .filter_map(|edit| edit.before_position)
        .collect::<BTreeSet<_>>();
    let insertions = effect
        .queue
        .iter()
        .filter_map(|edit| edit.after_position.map(|position| (position, edit.value)))
        .collect::<BTreeMap<_, _>>();
    if removed_positions.len()
        != effect
            .queue
            .iter()
            .filter(|edit| edit.before_position.is_some())
            .count()
        || insertions.len()
            != effect
                .queue
                .iter()
                .filter(|edit| edit.after_position.is_some())
                .count()
    {
        return Err(invariant(
            "batch queue journal repeats a projected position",
        ));
    }
    let projected_len = server
        .queue
        .len()
        .checked_sub(removed_positions.len())
        .and_then(|remaining| remaining.checked_add(insertions.len()))
        .ok_or_else(|| invariant("batch queue journal has an invalid projected length"))?;
    let mut base_position = 0usize;
    let mut summaries = Vec::<BatchCompatibilitySummary>::new();
    let mut summary_indexes = BTreeMap::<crate::engine_v2::CohortId, usize>::new();
    for projected_position in 0..projected_len {
        let allocation = if let Some(allocation) = insertions.get(&projected_position) {
            *allocation
        } else {
            while removed_positions.contains(&base_position) {
                base_position = base_position
                    .checked_add(1)
                    .ok_or_else(|| invariant("batch queue position overflow"))?;
            }
            let allocation = server
                .queue
                .get(base_position)
                .copied()
                .ok_or_else(|| invariant("batch queue journal has a missing base endpoint"))?;
            base_position = base_position
                .checked_add(1)
                .ok_or_else(|| invariant("batch queue position overflow"))?;
            allocation
        };
        let record = projected_batch_record(server, record_edits, allocation)
            .ok_or_else(|| invariant("batch queue member has no projected member record"))?;
        if let Some(index) = summary_indexes.get(&record.compatibility).copied() {
            summaries[index].count = summaries[index]
                .count
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("batch compatibility count"))?;
        } else {
            summary_indexes.insert(record.compatibility, summaries.len());
            summaries.push(BatchCompatibilitySummary {
                compatibility: record.compatibility,
                head: allocation,
                enqueued_at: record.enqueued_at,
                count: 1,
            });
        }
    }

    let mut boundary = None;
    for summary in summaries {
        let at = if summary.count >= server.max_size {
            effect.now_after
        } else {
            summary
                .enqueued_at
                .checked_add(server.timeout)?
                .max(effect.now_after)
        };
        let timeout = BatchTimeoutEvent {
            resource: server.resource,
            compatibility: summary.compatibility,
            head: summary.head,
            at,
        };
        if boundary
            .as_ref()
            .is_none_or(|current: &BatchTimeoutEvent| timeout.at < current.at)
        {
            boundary = Some(timeout);
        }
    }
    Ok(boundary)
}

fn projected_batch_record<'a>(
    server: &'a BatchServer,
    record_edits: &BTreeMap<AllocationId, Option<&'a BatchMemberRecord>>,
    allocation: AllocationId,
) -> Option<&'a BatchMemberRecord> {
    match record_edits.get(&allocation) {
        Some(Some(record)) => Some(*record),
        Some(None) => None,
        None => server.records.get(&allocation),
    }
}

fn projected_batch_has_ready_member(
    server: &BatchServer,
    record_edits: &BTreeMap<AllocationId, Option<&BatchMemberRecord>>,
) -> bool {
    server
        .records
        .iter()
        .any(|(allocation, record)| match record_edits.get(allocation) {
            Some(Some(after)) => after.status == BatchMemberStatus::Ready,
            Some(None) => false,
            None => record.status == BatchMemberStatus::Ready,
        })
        || record_edits.iter().any(|(allocation, after)| {
            !server.records.contains_key(allocation)
                && after.is_some_and(|record| record.status == BatchMemberStatus::Ready)
        })
}

fn for_each_map_value_after<K, V>(
    base: &BTreeMap<K, V>,
    edits: &[MapEdit<K, V>],
    mut visit: impl FnMut(&V),
) where
    K: Copy + Ord,
{
    let overlay = edits
        .iter()
        .map(|edit| (edit.key, edit.after.as_ref()))
        .collect::<BTreeMap<_, _>>();
    for (key, value) in base {
        match overlay.get(key) {
            Some(Some(after)) => visit(after),
            Some(None) => {}
            None => visit(value),
        }
    }
    for (key, value) in overlay {
        if !base.contains_key(&key) {
            if let Some(value) = value {
                visit(value);
            }
        }
    }
}

fn reconcile_batch_timeout_set_edits(
    server: &BatchServer,
    effect: &mut BatchEffect,
    required: &BTreeSet<BatchTimeoutEvent>,
) -> Result<(), EngineV2Error> {
    let mut seen = BTreeSet::new();
    let journal_tokens = effect
        .issued_timeouts
        .iter()
        .map(|edit| {
            if edit.before == edit.after || !seen.insert(edit.value) {
                return Err(invariant(
                    "batch timeout journal contains a duplicate or unchanged endpoint",
                ));
            }
            Ok(edit.value)
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    for timeout in journal_tokens {
        set_batch_timeout_endpoint(server, effect, timeout, required.contains(&timeout));
    }
    for timeout in server.issued_timeouts.iter().copied() {
        set_batch_timeout_endpoint(server, effect, timeout, required.contains(&timeout));
    }
    for timeout in required.iter().copied() {
        set_batch_timeout_endpoint(server, effect, timeout, true);
    }
    effect.issued_timeouts.sort_by_key(|edit| edit.value);

    let endpoint_matches = |timeout: BatchTimeoutEvent| {
        effect
            .issued_timeouts
            .iter()
            .find(|edit| edit.value == timeout)
            .map_or_else(
                || server.issued_timeouts.contains(&timeout),
                |edit| edit.after,
            )
            == required.contains(&timeout)
    };
    if server
        .issued_timeouts
        .iter()
        .copied()
        .chain(required.iter().copied())
        .chain(effect.issued_timeouts.iter().map(|edit| edit.value))
        .any(|timeout| !endpoint_matches(timeout))
    {
        return Err(invariant(
            "batch timeout journal diverges from local exact authority",
        ));
    }
    Ok(())
}

fn set_batch_timeout_endpoint(
    server: &BatchServer,
    effect: &mut BatchEffect,
    timeout: BatchTimeoutEvent,
    desired: bool,
) {
    let before = server.issued_timeouts.contains(&timeout);
    match effect
        .issued_timeouts
        .iter()
        .position(|edit| edit.value == timeout)
    {
        Some(index) if before == desired => {
            effect.issued_timeouts.remove(index);
        }
        Some(index) => {
            effect.issued_timeouts[index] = SetEdit {
                value: timeout,
                before,
                after: desired,
            };
        }
        None if before != desired => effect.issued_timeouts.push(SetEdit {
            value: timeout,
            before,
            after: desired,
        }),
        None => {}
    }
}

pub(super) fn set_endpoint_matches<T>(
    set: &BTreeSet<T>,
    edits: &[SetEdit<T>],
    applied: bool,
) -> bool
where
    T: Ord,
{
    edits
        .iter()
        .all(|edit| set.contains(&edit.value) == endpoint(edit.before, edit.after, applied))
}
