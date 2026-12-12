use super::{
    apply_divisible, apply_map_edits, apply_preemptive, apply_replicated, apply_reserved_divisible,
    endpoint, BTreeSet, BatchEffect, BufferEffect, EngineV2Error, ResourceArbiter, ResourceEffect,
    ResourceEntry, ResourceJournal, RouteEffect, SequenceEdit, SetEdit, VecDeque,
};
use smallvec::SmallVec;

impl ResourceEffect {
    pub(in crate::engine_v2::resource) fn commit(&self, entry: &mut ResourceEntry) {
        match (self.endpoint_journal(), &mut entry.arbiter) {
            (ResourceJournal::Availability(effect), _) => {
                entry.availability = effect.after;
            }
            (ResourceJournal::Capacity(effect), ResourceArbiter::Capacity(arbiter)) => {
                arbiter.used = effect.used_after;
                apply_map_edits(&mut arbiter.allocations, &effect.allocations, true);
            }
            (ResourceJournal::Exclusive(effect), ResourceArbiter::Exclusive(arbiter)) => {
                apply_replicated(&mut arbiter.inner, effect, true);
            }
            (ResourceJournal::Replicated(effect), ResourceArbiter::Replicated(arbiter)) => {
                apply_replicated(arbiter, effect, true);
            }
            (ResourceJournal::Partitioned(effect), ResourceArbiter::Partitioned(arbiter)) => {
                apply_map_edits(&mut arbiter.allocations, &effect.allocations, true);
                apply_map_edits(&mut arbiter.affinity, &effect.affinity, true);
            }
            (ResourceJournal::Route(effect), ResourceArbiter::Route(arbiter)) => {
                arbiter.now = effect.now_after;
                apply_map_edits(&mut arbiter.used, &effect.used, true);
                apply_route_completion_index(arbiter, effect, true);
                apply_map_edits(&mut arbiter.allocations, &effect.allocations, true);
            }
            (ResourceJournal::Lock(effect), ResourceArbiter::Lock(arbiter)) => {
                apply_map_edits(&mut arbiter.owners, effect, true);
            }
            (ResourceJournal::Buffer(effect), ResourceArbiter::Buffer(arbiter)) => {
                apply_buffer(arbiter, effect, true);
            }
            (ResourceJournal::Batch(effect), ResourceArbiter::Batch(arbiter)) => {
                apply_batch(arbiter, effect, true);
            }
            (ResourceJournal::Preemptive(effect), ResourceArbiter::Preemptive(arbiter)) => {
                apply_preemptive(arbiter, effect, true);
            }
            (ResourceJournal::DivisibleReserved(effect), ResourceArbiter::Divisible(arbiter)) => {
                apply_reserved_divisible(arbiter, effect, true);
            }
            (ResourceJournal::DivisibleShared(effect), ResourceArbiter::Divisible(arbiter)) => {
                apply_divisible(arbiter, effect, true);
            }
            _ => unreachable!("preflight enforces arbiter compatibility"),
        }
        entry.revision = self
            .after_revision()
            .expect("preflight rejects resource revision overflow");
    }

    pub(in crate::engine_v2::resource) fn revert(&self, entry: &mut ResourceEntry) {
        match (self.endpoint_journal(), &mut entry.arbiter) {
            (ResourceJournal::Availability(effect), _) => {
                entry.availability = effect.before;
            }
            (ResourceJournal::Capacity(effect), ResourceArbiter::Capacity(arbiter)) => {
                apply_map_edits(&mut arbiter.allocations, &effect.allocations, false);
                arbiter.used = effect.used_before;
            }
            (ResourceJournal::Exclusive(effect), ResourceArbiter::Exclusive(arbiter)) => {
                apply_replicated(&mut arbiter.inner, effect, false);
            }
            (ResourceJournal::Replicated(effect), ResourceArbiter::Replicated(arbiter)) => {
                apply_replicated(arbiter, effect, false);
            }
            (ResourceJournal::Partitioned(effect), ResourceArbiter::Partitioned(arbiter)) => {
                apply_map_edits(&mut arbiter.affinity, &effect.affinity, false);
                apply_map_edits(&mut arbiter.allocations, &effect.allocations, false);
            }
            (ResourceJournal::Route(effect), ResourceArbiter::Route(arbiter)) => {
                apply_map_edits(&mut arbiter.allocations, &effect.allocations, false);
                apply_route_completion_index(arbiter, effect, false);
                apply_map_edits(&mut arbiter.used, &effect.used, false);
                arbiter.now = effect.now_before;
            }
            (ResourceJournal::Lock(effect), ResourceArbiter::Lock(arbiter)) => {
                apply_map_edits(&mut arbiter.owners, effect, false);
            }
            (ResourceJournal::Buffer(effect), ResourceArbiter::Buffer(arbiter)) => {
                apply_buffer(arbiter, effect, false);
            }
            (ResourceJournal::Batch(effect), ResourceArbiter::Batch(arbiter)) => {
                apply_batch(arbiter, effect, false);
            }
            (ResourceJournal::Preemptive(effect), ResourceArbiter::Preemptive(arbiter)) => {
                apply_preemptive(arbiter, effect, false);
            }
            (ResourceJournal::DivisibleReserved(effect), ResourceArbiter::Divisible(arbiter)) => {
                apply_reserved_divisible(arbiter, effect, false);
            }
            (ResourceJournal::DivisibleShared(effect), ResourceArbiter::Divisible(arbiter)) => {
                apply_divisible(arbiter, effect, false);
            }
            _ => unreachable!("preflight enforces arbiter compatibility"),
        }
        entry.revision = self.before_revision;
    }

    pub(super) fn journal_units(&self) -> usize {
        match self.endpoint_journal() {
            ResourceJournal::Availability(_) => 1,
            ResourceJournal::Capacity(effect) => 1 + effect.allocations.len(),
            ResourceJournal::Exclusive(effect) | ResourceJournal::Replicated(effect) => {
                effect.lanes.len() + effect.affinity.len()
            }
            ResourceJournal::Partitioned(effect) => {
                effect.allocations.len() + effect.affinity.len()
            }
            ResourceJournal::Route(effect) => 1 + effect.used.len() + effect.allocations.len(),
            ResourceJournal::Lock(effect) => effect.len(),
            ResourceJournal::Buffer(effect) => {
                usize::from(effect.now_before != effect.now_after)
                    + effect.queue.len()
                    + effect.records.len()
                    + effect.pending_drops.len()
            }
            ResourceJournal::Batch(effect) => {
                usize::from(effect.now_before != effect.now_after)
                    + effect.queue.len()
                    + effect.records.len()
                    + usize::from(effect.next_boundary_before != effect.next_boundary_after)
                    + usize::from(effect.next_batch_before != effect.next_batch_after)
                    + effect.issued_timeouts.len()
                    + effect.active_receipts.len()
                    + effect.formation_witnesses.len()
                    + effect.completion_anchors.len()
            }
            ResourceJournal::Preemptive(effect) => {
                usize::from(effect.now_before != effect.now_after)
                    + effect.allocations.len()
                    + effect.pending_completions.len()
                    + effect.records.len()
                    + usize::from(effect.running_before != effect.running_after)
                    + usize::from(effect.next_boundary_before != effect.next_boundary_after)
            }
            ResourceJournal::DivisibleReserved(effect) => {
                usize::from(effect.now_before != effect.now_after)
                    + effect.allocations.len()
                    + effect.pending_completions.len()
                    + effect.entries.len()
                    + effect.progress.len()
                    + usize::from(effect.next_boundary_before != effect.next_boundary_after)
            }
            ResourceJournal::DivisibleShared(effect) => {
                usize::from(effect.now_before != effect.now_after)
                    + effect.allocations.len()
                    + effect.pending_completions.len()
                    + effect.records.len()
                    + usize::from(effect.next_boundary_before != effect.next_boundary_after)
            }
        }
    }

    pub(super) fn arithmetic_progress_effects(&self) -> usize {
        match self.endpoint_journal() {
            ResourceJournal::DivisibleReserved(effect) => effect.progress.len(),
            _ => 0,
        }
    }

    pub(super) fn mutates_state(&self) -> bool {
        match self.endpoint_journal() {
            ResourceJournal::Route(effect) => {
                effect.now_before != effect.now_after
                    || !effect.used.is_empty()
                    || !effect.allocations.is_empty()
            }
            _ => self.journal_units() != 0,
        }
    }

    pub(super) fn after_revision(&self) -> Result<u64, EngineV2Error> {
        let advance = u64::from(self.mutates_state());
        self.before_revision
            .checked_add(advance)
            .ok_or(EngineV2Error::IdentityOverflow("resource revision"))
    }
}

fn apply_buffer(
    arbiter: &mut super::super::buffer::BufferArbiter,
    effect: &BufferEffect,
    forward: bool,
) {
    apply_sequence_edits(&mut arbiter.queue, &effect.queue, forward);
    apply_map_edits(&mut arbiter.records, &effect.records, forward);
    apply_set_edits(&mut arbiter.pending_drops, &effect.pending_drops, forward);
    arbiter.now = endpoint(effect.now_before, effect.now_after, forward);
}

fn apply_batch(
    arbiter: &mut super::super::batch::BatchServer,
    effect: &BatchEffect,
    forward: bool,
) {
    apply_sequence_edits(&mut arbiter.queue, &effect.queue, forward);
    for edit in &effect.records {
        arbiter.records.set(
            edit.key,
            if forward {
                edit.after.clone()
            } else {
                edit.before.clone()
            },
        );
    }
    arbiter.next_boundary = endpoint(
        effect.next_boundary_before,
        effect.next_boundary_after,
        forward,
    );
    arbiter.next_batch = endpoint(effect.next_batch_before, effect.next_batch_after, forward);
    apply_set_edits(
        &mut arbiter.issued_timeouts,
        &effect.issued_timeouts,
        forward,
    );
    for edit in &effect.active_receipts {
        let source = if forward { &edit.before } else { &edit.after };
        let target = if forward { &edit.after } else { &edit.before };
        if let Some(receipt) = source {
            for member in &receipt.members {
                arbiter.active_member_batches.remove(&member.allocation);
            }
        }
        if let Some(receipt) = target {
            for member in &receipt.members {
                arbiter
                    .active_member_batches
                    .insert(member.allocation, edit.key);
            }
        }
    }
    apply_map_edits(
        &mut arbiter.active_receipts,
        &effect.active_receipts,
        forward,
    );
    apply_map_edits(
        &mut arbiter.formation_witnesses,
        &effect.formation_witnesses,
        forward,
    );
    apply_map_edits(
        &mut arbiter.completion_anchors,
        &effect.completion_anchors,
        forward,
    );
    arbiter.now = endpoint(effect.now_before, effect.now_after, forward);
}

fn apply_route_completion_index(
    arbiter: &mut super::super::route::RouteArbiter,
    effect: &RouteEffect,
    forward: bool,
) {
    for edit in &effect.allocations {
        let source = if forward { &edit.before } else { &edit.after };
        let target = if forward { &edit.after } else { &edit.before };
        if let Some(record) = source {
            arbiter
                .completion_index
                .remove(&(record.completion_at, edit.key));
        }
        if let Some(record) = target {
            arbiter
                .completion_index
                .insert((record.completion_at, edit.key));
        }
    }
}

pub(super) fn apply_set_edits<T>(set: &mut BTreeSet<T>, edits: &[SetEdit<T>], forward: bool)
where
    T: Copy + Ord,
{
    for edit in edits {
        if endpoint(edit.before, edit.after, forward) {
            set.insert(edit.value);
        } else {
            set.remove(&edit.value);
        }
    }
}

fn apply_sequence_edits<T>(sequence: &mut VecDeque<T>, edits: &[SequenceEdit<T>], forward: bool)
where
    T: Copy + Eq,
{
    let mut removals = edits
        .iter()
        .filter_map(|edit| {
            let position = if forward {
                edit.before_position
            } else {
                edit.after_position
            };
            position.map(|position| (position, edit.value))
        })
        .collect::<SmallVec<[(usize, T); 8]>>();
    removals.sort_by_key(|(position, _)| std::cmp::Reverse(*position));
    for (position, _) in removals {
        sequence.remove(position);
    }

    let mut insertions = edits
        .iter()
        .filter_map(|edit| {
            let position = if forward {
                edit.after_position
            } else {
                edit.before_position
            };
            position.map(|position| (position, edit.value))
        })
        .collect::<SmallVec<[(usize, T); 8]>>();
    insertions.sort_by_key(|(position, _)| *position);
    for (position, value) in insertions {
        sequence.insert(position, value);
    }
}

#[cfg(test)]
#[path = "../../tests/resource/operation_commit.rs"]
mod tests;
