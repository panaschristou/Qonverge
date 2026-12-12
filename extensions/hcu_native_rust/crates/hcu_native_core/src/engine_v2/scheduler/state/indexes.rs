#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    delta_invariant, executable_index_invariant, BTreeMap, BTreeSet, BatchCompletionDependency,
    BatchCompletionIssuance, BatchFormationProvenance, EngineV2Error, ExecutionScope, InstanceId,
    InstanceStatus, JobId, OwnershipKey, OwnershipRecord, QueueIdentity, ReadyEntry, ResourceId,
    RunningEntry, RuntimeInstance, SequenceId, SequenceRange, TemplateId, ValueChange,
};
use smallvec::SmallVec;
use std::sync::Arc;

use crate::engine_v2::foundation::ordered::{InlineOrderedMap, InlineOrderedSet};

const INLINE_SEQUENCE_CLAIMS: usize = 8;
const LINEAR_SEQUENCE_CLAIM_LIMIT: usize = 16;

type SequenceClaimCounts = SmallVec<[(SequenceId, u64); INLINE_SEQUENCE_CLAIMS]>;
pub(super) type SequenceClaimProjection = (SequenceClaimCounts, SequenceClaimCounts);

#[derive(Clone, Debug)]
pub(crate) struct SchedulerChoiceFrontierAuthority(Arc<()>);

impl PartialEq for SchedulerChoiceFrontierAuthority {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SchedulerChoiceFrontierAuthority {}

#[derive(Debug)]
pub(crate) struct SchedulerChoiceFrontier {
    pub(super) authority: Arc<()>,
    pub(super) generation: u128,
}

impl Default for SchedulerChoiceFrontier {
    fn default() -> Self {
        Self {
            authority: Arc::new(()),
            generation: 0,
        }
    }
}

impl SchedulerChoiceFrontier {
    pub(super) fn authority(&self) -> SchedulerChoiceFrontierAuthority {
        SchedulerChoiceFrontierAuthority(Arc::clone(&self.authority))
    }

    pub(super) const fn generation(&self) -> u128 {
        self.generation
    }

    pub(super) fn matches(
        &self,
        authority: &SchedulerChoiceFrontierAuthority,
        generation: u128,
    ) -> bool {
        Arc::ptr_eq(&self.authority, &authority.0) && self.generation == generation
    }

    pub(super) fn advance(&mut self) {
        self.generation = self
            .generation
            .checked_add(1)
            .expect("scheduler-choice frontier exhausted its u128 generation domain");
    }

    pub(super) fn edit(
        &self,
        steps: u128,
        applying: bool,
    ) -> Result<ValueChange<u128>, EngineV2Error> {
        if applying {
            Ok(ValueChange::new(
                self.generation,
                self.generation
                    .checked_add(steps)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "scheduler-choice authority generation",
                    ))?,
            ))
        } else {
            Ok(ValueChange::new(
                self.generation.checked_sub(steps).ok_or_else(|| {
                    delta_invariant("scheduler-choice authority edit precedes the current frontier")
                })?,
                self.generation,
            ))
        }
    }

    pub(super) fn commit_preflighted(&mut self, edit: &ValueChange<u128>, applying: bool) {
        let expected = if applying { edit.before } else { edit.after };
        assert_eq!(
            self.generation, expected,
            "scheduler-choice authority edit endpoint was not preflighted"
        );
        self.generation = if applying { edit.after } else { edit.before };
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct InstanceFrontierIndex {
    pub(super) live_by_job: BTreeMap<JobId, InlineOrderedSet<InstanceId, 16>>,
    pub(super) materialized_ready_by_job: BTreeMap<JobId, InlineOrderedSet<InstanceId, 16>>,
}

impl InstanceFrontierIndex {
    pub(super) fn transition(
        &mut self,
        before: Option<&RuntimeInstance>,
        after: Option<&RuntimeInstance>,
    ) {
        if let Some(instance) = before {
            set_inline_value_index_membership(
                &mut self.live_by_job,
                instance.identity.job,
                instance.id,
                false,
            );
            set_inline_value_index_membership(
                &mut self.materialized_ready_by_job,
                instance.identity.job,
                instance.id,
                false,
            );
        }
        if let Some(instance) = after {
            set_inline_value_index_membership(
                &mut self.live_by_job,
                instance.identity.job,
                instance.id,
                !instance.status.is_terminal(),
            );
            set_inline_value_index_membership(
                &mut self.materialized_ready_by_job,
                instance.identity.job,
                instance.id,
                instance.status == InstanceStatus::Ready,
            );
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReadyResourceIndex {
    pub(super) by_resource: BTreeMap<ResourceId, InlineOrderedSet<InstanceId, 16>>,
}

impl ReadyResourceIndex {
    pub(super) fn transition(
        &mut self,
        instance: InstanceId,
        before: &BTreeSet<ResourceId>,
        after: &BTreeSet<ResourceId>,
    ) {
        for resource in before.difference(after).copied() {
            set_inline_value_index_membership(&mut self.by_resource, resource, instance, false);
        }
        for resource in after.difference(before).copied() {
            set_inline_value_index_membership(&mut self.by_resource, resource, instance, true);
        }
    }

    pub(super) fn transition_membership(
        &mut self,
        instance: InstanceId,
        resource: ResourceId,
        present: bool,
    ) {
        set_inline_value_index_membership(&mut self.by_resource, resource, instance, present);
    }

    pub(super) fn len(&self, resource: ResourceId) -> usize {
        self.by_resource.get(&resource).map_or(0, |set| set.len())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RunningPublicQueueIndex {
    pub(super) by_queue: InlineOrderedMap<QueueIdentity, InlineOrderedSet<InstanceId, 8>, 16>,
}

impl RunningPublicQueueIndex {
    pub(super) fn transition(
        &mut self,
        instance: InstanceId,
        before: Option<&RunningEntry>,
        after: Option<&RunningEntry>,
    ) {
        if let Some(queue) = before.and_then(|running| running.public_queue) {
            set_inline_index_membership(&mut self.by_queue, queue, instance, false);
        }
        if let Some(queue) = after.and_then(|running| running.public_queue) {
            set_inline_index_membership(&mut self.by_queue, queue, instance, true);
        }
    }

    pub(super) fn is_occupied(&self, queue: QueueIdentity) -> bool {
        self.by_queue
            .get(&queue)
            .is_some_and(|instances| !instances.is_empty())
    }
}

pub(super) type OwnershipScopeKey = (JobId, ExecutionScope);
pub(super) type OwnershipServiceKey = (JobId, TemplateId);

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct OwnershipServiceTrieNode {
    pub(super) keys: BTreeSet<OwnershipKey>,
    pub(super) children: BTreeMap<crate::engine_v2::SpawnCoordinate, OwnershipServiceTrieNode>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct OwnershipLookupIndex {
    pub(super) by_scope: BTreeMap<OwnershipScopeKey, BTreeSet<OwnershipKey>>,
    pub(super) by_service: BTreeMap<OwnershipServiceKey, OwnershipServiceTrieNode>,
    pub(super) public_lanes_by_device: BTreeMap<ResourceId, BTreeSet<crate::engine_v2::LaneId>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ScalarSequenceOccupancyIndex {
    pub(super) scheduler: BTreeMap<SequenceId, u64>,
    pub(super) public: BTreeMap<SequenceId, u64>,
}

impl ScalarSequenceOccupancyIndex {
    #[cfg(test)]
    pub(super) fn preflight_transition_claims(
        &self,
        outgoing_scheduler: &[SequenceId],
        incoming_scheduler: &[SequenceId],
        outgoing_public: &[SequenceId],
        incoming_public: &[SequenceId],
    ) -> Result<(), EngineV2Error> {
        self.projected_transition_claims(
            outgoing_scheduler,
            incoming_scheduler,
            outgoing_public,
            incoming_public,
        )?;
        Ok(())
    }

    pub(super) fn transition_claims(
        &mut self,
        outgoing_scheduler: &[SequenceId],
        incoming_scheduler: &[SequenceId],
        outgoing_public: &[SequenceId],
        incoming_public: &[SequenceId],
    ) -> Result<(), EngineV2Error> {
        let (scheduler, public) = self.projected_transition_claims(
            outgoing_scheduler,
            incoming_scheduler,
            outgoing_public,
            incoming_public,
        )?;
        commit_claim_counts(&mut self.scheduler, scheduler);
        commit_claim_counts(&mut self.public, public);
        Ok(())
    }

    pub(super) fn projected_transition_claims(
        &self,
        outgoing_scheduler: &[SequenceId],
        incoming_scheduler: &[SequenceId],
        outgoing_public: &[SequenceId],
        incoming_public: &[SequenceId],
    ) -> Result<SequenceClaimProjection, EngineV2Error> {
        #[cfg(test)]
        super::record_scalar_claim_projection();
        let scheduler = projected_claim_counts(
            &self.scheduler,
            outgoing_scheduler,
            incoming_scheduler,
            "scheduler sequence occupancy",
        )?;
        let public = projected_claim_counts(
            &self.public,
            outgoing_public,
            incoming_public,
            "public sequence occupancy",
        )?;
        Ok((scheduler, public))
    }

    pub(super) fn scheduler_range_occupied(&self, range: SequenceRange) -> bool {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.scheduler_sequence_range_probes += 1;
        });
        self.scheduler
            .range(range.first()..range.end_exclusive())
            .next()
            .is_some()
    }

    pub(super) fn public_range_occupied(&self, range: SequenceRange) -> bool {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.public_sequence_range_probes += 1;
        });
        self.public
            .range(range.first()..range.end_exclusive())
            .next()
            .is_some()
    }
}

pub(super) fn projected_claim_counts(
    resident: &BTreeMap<SequenceId, u64>,
    outgoing: &[SequenceId],
    incoming: &[SequenceId],
    authority: &'static str,
) -> Result<SequenceClaimCounts, EngineV2Error> {
    if outgoing.len().saturating_add(incoming.len()) <= LINEAR_SEQUENCE_CLAIM_LIMIT {
        let mut touched = SmallVec::<[(SequenceId, u64, u64); INLINE_SEQUENCE_CLAIMS]>::new();
        for sequence in outgoing {
            if let Some((_, count, _)) = touched
                .iter_mut()
                .find(|(candidate, _, _)| candidate == sequence)
            {
                *count = count
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow(authority))?;
            } else {
                touched.push((*sequence, 1, 0));
            }
        }
        for sequence in incoming {
            if let Some((_, _, count)) = touched
                .iter_mut()
                .find(|(candidate, _, _)| candidate == sequence)
            {
                *count = count
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow(authority))?;
            } else {
                touched.push((*sequence, 0, 1));
            }
        }
        touched.sort_unstable_by_key(|(sequence, _, _)| *sequence);
        let mut projected = SequenceClaimCounts::new();
        for (sequence, outgoing_count, incoming_count) in &touched {
            let resident_count = resident.get(sequence).copied().unwrap_or(0);
            let remaining = resident_count.checked_sub(*outgoing_count).ok_or_else(|| {
                executable_index_invariant(&format!(
                    "{authority} underflow at sequence {}: resident {resident_count}, outgoing {outgoing_count}, incoming {incoming_count}",
                    sequence.0
                ))
            })?;
            projected.push((
                *sequence,
                remaining
                    .checked_add(*incoming_count)
                    .ok_or(EngineV2Error::IdentityOverflow(authority))?,
            ));
        }
        #[cfg(test)]
        if touched.spilled() || projected.spilled() {
            record_scheduler_preflight_footprint(|footprint| {
                footprint.scalar_claim_heap_projections += 1;
            });
        }
        return Ok(projected);
    }

    #[cfg(test)]
    record_scheduler_preflight_footprint(|footprint| {
        footprint.scalar_claim_heap_projections += 1;
    });
    let mut outgoing_counts = BTreeMap::<SequenceId, u64>::new();
    let mut incoming_counts = BTreeMap::<SequenceId, u64>::new();
    for sequence in outgoing {
        let count = outgoing_counts.entry(*sequence).or_default();
        *count = count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow(authority))?;
    }
    for sequence in incoming {
        let count = incoming_counts.entry(*sequence).or_default();
        *count = count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow(authority))?;
    }

    let touched = outgoing_counts
        .keys()
        .chain(incoming_counts.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    touched
        .into_iter()
        .map(|sequence| {
            let resident_count = resident.get(&sequence).copied().unwrap_or(0);
            let outgoing_count = outgoing_counts.get(&sequence).copied().unwrap_or(0);
            let incoming_count = incoming_counts.get(&sequence).copied().unwrap_or(0);
            let remaining = resident_count.checked_sub(outgoing_count).ok_or_else(|| {
                    executable_index_invariant(&format!(
                        "{authority} underflow at sequence {}: resident {resident_count}, outgoing {outgoing_count}, incoming {incoming_count}",
                        sequence.0
                    ))
                })?;
            let projected = remaining
                .checked_add(incoming_count)
                .ok_or(EngineV2Error::IdentityOverflow(authority))?;
            Ok((sequence, projected))
        })
        .collect()
}

pub(super) fn commit_claim_counts(
    resident: &mut BTreeMap<SequenceId, u64>,
    projected: SequenceClaimCounts,
) {
    commit_claim_counts_ref(resident, &projected);
}

pub(super) fn commit_claim_counts_ref(
    resident: &mut BTreeMap<SequenceId, u64>,
    projected: &SequenceClaimCounts,
) {
    for &(sequence, count) in projected {
        if count == 0 {
            resident.remove(&sequence);
        } else {
            resident.insert(sequence, count);
        }
    }
}

#[derive(Default)]
pub(super) struct ScalarSequenceClaims {
    pub(super) scheduler: SmallVec<[SequenceId; INLINE_SEQUENCE_CLAIMS]>,
    pub(super) public: SmallVec<[SequenceId; INLINE_SEQUENCE_CLAIMS]>,
}

impl ScalarSequenceClaims {
    pub(super) fn ready(&mut self, ready: &ReadyEntry) {
        self.scheduler.push(ready.queue_sequence);
        self.optional_queue(ready.public_queue);
    }

    pub(super) fn running(&mut self, running: &RunningEntry) {
        self.optional_queue(running.public_queue);
        if let Some(trace) = &running.batch_trace {
            self.public.push(trace.queue.sequence);
        }
    }

    pub(super) fn ownership(&mut self, ownership: &OwnershipRecord) {
        self.public.extend(
            ownership
                .service_queues
                .values()
                .map(|queue| queue.sequence),
        );
    }

    pub(super) fn batch_formation(&mut self, formation: &BatchFormationProvenance) {
        self.scheduler
            .extend(formation.completion_sequences.values().copied());
        self.public.push(formation.queue.sequence);
    }

    pub(super) fn batch_completion_anchor(
        &mut self,
        anchor: &crate::engine_v2::BatchCompletionAnchor,
    ) {
        self.scheduler
            .extend(anchor.events.iter().map(|event| event.key.sequence));
    }

    pub(super) fn batch_completion_issuance(&mut self, issuance: &BatchCompletionIssuance) {
        self.scheduler.extend(
            issuance
                .members
                .iter()
                .map(|member| member.event.key.sequence),
        );
    }

    pub(super) fn batch_completion_dependency(&mut self, dependency: &BatchCompletionDependency) {
        self.scheduler.push(dependency.event.key.sequence);
    }

    pub(super) fn optional_queue(&mut self, queue: Option<QueueIdentity>) {
        if let Some(queue) = queue {
            self.public.push(queue.sequence);
        }
    }
}

pub(super) fn append_scalar_claim_transition<T>(
    outgoing: &mut ScalarSequenceClaims,
    incoming: &mut ScalarSequenceClaims,
    before: Option<&T>,
    after: Option<&T>,
    applying: bool,
    append: fn(&mut ScalarSequenceClaims, &T),
) {
    let (outgoing_endpoint, incoming_endpoint) = if applying {
        (before, after)
    } else {
        (after, before)
    };
    if let Some(endpoint) = outgoing_endpoint {
        append(outgoing, endpoint);
    }
    if let Some(endpoint) = incoming_endpoint {
        append(incoming, endpoint);
    }
}

impl OwnershipLookupIndex {
    pub(super) fn transition(
        &mut self,
        before: Option<&OwnershipRecord>,
        after: Option<&OwnershipRecord>,
    ) {
        if let Some(record) = before {
            self.set_record(record, false);
        }
        if let Some(record) = after {
            self.set_record(record, true);
        }
    }

    pub(super) fn set_record(&mut self, record: &OwnershipRecord, present: bool) {
        let scope = (record.key.job, record.key.scope.clone());
        set_index_membership(&mut self.by_scope, scope, record.key.clone(), present);
        for service in &record.service_templates {
            let service_key = (record.key.job, *service);
            if present {
                set_ownership_service_trie_membership(
                    self.by_service.entry(service_key).or_default(),
                    record.key.scope.coordinates(),
                    &record.key,
                    true,
                );
            } else if self.by_service.get_mut(&service_key).is_some_and(|root| {
                set_ownership_service_trie_membership(
                    root,
                    record.key.scope.coordinates(),
                    &record.key,
                    false,
                )
            }) {
                self.by_service.remove(&service_key);
            }
        }
        set_index_membership(
            &mut self.public_lanes_by_device,
            record.key.device,
            record.public_lane,
            present,
        );
    }
}

pub(super) fn set_ownership_service_trie_membership(
    node: &mut OwnershipServiceTrieNode,
    coordinates: &[crate::engine_v2::SpawnCoordinate],
    key: &OwnershipKey,
    present: bool,
) -> bool {
    if let Some((coordinate, remaining)) = coordinates.split_first() {
        if present {
            set_ownership_service_trie_membership(
                node.children.entry(*coordinate).or_default(),
                remaining,
                key,
                true,
            );
        } else if node.children.get_mut(coordinate).is_some_and(|child| {
            set_ownership_service_trie_membership(child, remaining, key, false)
        }) {
            node.children.remove(coordinate);
        }
    } else if present {
        node.keys.insert(key.clone());
    } else {
        node.keys.remove(key);
    }
    node.keys.is_empty() && node.children.is_empty()
}

pub(super) fn set_index_membership<K, V>(
    index: &mut BTreeMap<K, BTreeSet<V>>,
    key: K,
    value: V,
    present: bool,
) where
    K: Ord + Clone,
    V: Ord,
{
    if present {
        index.entry(key).or_default().insert(value);
        return;
    }
    let remove_key = index.get_mut(&key).is_some_and(|values| {
        values.remove(&value);
        values.is_empty()
    });
    if remove_key {
        index.remove(&key);
    }
}

fn set_inline_value_index_membership<K, V, const INLINE: usize>(
    index: &mut BTreeMap<K, InlineOrderedSet<V, INLINE>>,
    key: K,
    value: V,
    present: bool,
) where
    K: Ord + Clone,
    V: Ord,
{
    if present {
        index.entry(key).or_default().insert(value);
        return;
    }
    let remove_key = index.get_mut(&key).is_some_and(|values| {
        values.remove(&value);
        values.is_empty()
    });
    if remove_key {
        index.remove(&key);
    }
}

fn set_inline_index_membership<K, V, const OUTER: usize, const INNER: usize>(
    index: &mut InlineOrderedMap<K, InlineOrderedSet<V, INNER>, OUTER>,
    key: K,
    value: V,
    present: bool,
) where
    K: Ord + Clone,
    V: Ord,
{
    if present {
        index.get_or_insert_default(key).insert(value);
        return;
    }
    let remove_key = index.get_mut(&key).is_some_and(|values| {
        values.remove(&value);
        values.is_empty()
    });
    if remove_key {
        index.remove(&key);
    }
}
