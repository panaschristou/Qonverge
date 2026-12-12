use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::engine_v2::foundation::ordered::{InlineOrderedMap, InlineOrderedSet};

use super::{EngineV2Error, InstanceId, ResourceId, SequenceId};

pub use crate::engine_v2::foundation::timeline::{
    BatchTimeoutEvent, EventKey, EventPayload, EventPhase, ScheduledEvent, TopologyChange,
    TopologyEvent, TopologyTransition,
};

const INLINE_EVENT_FRONTIER: usize = 16;
const INLINE_EVENT_RESOURCE_INDEX: usize = 8;

#[derive(Clone, Debug)]
pub(crate) struct EventFrontierAuthority(Arc<()>);

impl PartialEq for EventFrontierAuthority {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for EventFrontierAuthority {}

#[derive(Debug, Default)]
pub struct EventFrontier {
    authority: Arc<()>,
    events: InlineOrderedSet<ScheduledEvent, INLINE_EVENT_FRONTIER>,
    sequence_counts: InlineOrderedMap<SequenceId, u64, INLINE_EVENT_FRONTIER>,
    completion_keys: InlineOrderedMap<
        InstanceId,
        InlineOrderedSet<EventKey, INLINE_EVENT_RESOURCE_INDEX>,
        INLINE_EVENT_FRONTIER,
    >,
    batch_timeout_events: BTreeMap<ResourceId, BTreeSet<ScheduledEvent>>,
    batch_timeouts: BTreeMap<ResourceId, BTreeSet<BatchTimeoutEvent>>,
    batch_timeout_counts: BTreeMap<BatchTimeoutEvent, usize>,
    batch_timeout_generations: BTreeMap<ResourceId, u128>,
}

impl Clone for EventFrontier {
    fn clone(&self) -> Self {
        Self {
            // A clone is an independent state fork; prepared authority cannot cross it.
            authority: Arc::new(()),
            events: self.events.clone(),
            sequence_counts: self.sequence_counts.clone(),
            completion_keys: self.completion_keys.clone(),
            batch_timeout_events: self.batch_timeout_events.clone(),
            batch_timeouts: self.batch_timeouts.clone(),
            batch_timeout_counts: self.batch_timeout_counts.clone(),
            batch_timeout_generations: self.batch_timeout_generations.clone(),
        }
    }
}

impl EventFrontier {
    pub(crate) fn authority(&self) -> EventFrontierAuthority {
        EventFrontierAuthority(Arc::clone(&self.authority))
    }

    pub(crate) fn has_authority(&self, authority: &EventFrontierAuthority) -> bool {
        Arc::ptr_eq(&self.authority, &authority.0)
    }

    pub fn push(&mut self, event: ScheduledEvent) {
        if self.events.contains(&event) {
            return;
        }
        self.preflight_index_insert(&event);
        let inserted = self.events.insert(event.clone());
        debug_assert!(inserted);
        self.insert_sequence(event.key.sequence);
        self.insert_completion_key(&event);
        self.insert_batch_timeout(&event);
    }

    pub fn peek(&self) -> Option<&ScheduledEvent> {
        self.events.first()
    }

    pub fn pop(&mut self) -> Option<ScheduledEvent> {
        let event = self.events.first()?.clone();
        self.preflight_index_remove(&event);
        let removed = self.events.pop_first();
        debug_assert_eq!(removed.as_ref(), Some(&event));
        self.remove_sequence(event.key.sequence);
        self.remove_completion_key(&event);
        self.remove_batch_timeout(&event);
        Some(event)
    }

    pub fn len(&self) -> usize {
        self.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &ScheduledEvent> {
        self.events.iter()
    }

    pub(crate) fn contains(&self, event: &ScheduledEvent) -> bool {
        self.events.contains(event)
    }

    #[cfg(test)]
    pub(crate) fn sequence_count(&self, sequence: SequenceId) -> u64 {
        self.sequence_counts.get(&sequence).copied().unwrap_or(0)
    }

    pub(crate) fn sequence_range_occupied(
        &self,
        first: SequenceId,
        end_exclusive: SequenceId,
    ) -> bool {
        self.sequence_counts.range_occupied(&first, &end_exclusive)
    }

    pub(in crate::engine_v2) fn completion_keys(
        &self,
        instance: InstanceId,
    ) -> Option<&InlineOrderedSet<EventKey, INLINE_EVENT_RESOURCE_INDEX>> {
        self.completion_keys.get(&instance)
    }

    pub(crate) fn batch_timeouts(
        &self,
        resource: ResourceId,
    ) -> Option<&BTreeSet<BatchTimeoutEvent>> {
        self.batch_timeouts.get(&resource)
    }

    #[cfg(test)]
    pub(crate) fn batch_timeout_events(
        &self,
        resource: ResourceId,
    ) -> Option<&BTreeSet<ScheduledEvent>> {
        self.batch_timeout_events.get(&resource)
    }

    pub(crate) fn batch_timeout_generation(&self, resource: ResourceId) -> u128 {
        self.batch_timeout_generations
            .get(&resource)
            .copied()
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn set_batch_timeout_generation_for_test(
        &mut self,
        resource: ResourceId,
        generation: u128,
    ) {
        self.batch_timeout_generations.insert(resource, generation);
    }

    pub(crate) fn projected_batch_timeout_frontier(
        &self,
        resource: ResourceId,
        scheduled: &[ScheduledEvent],
        consumed: &[ScheduledEvent],
        applying: bool,
    ) -> Result<BTreeSet<BatchTimeoutEvent>, EngineV2Error> {
        let mut projected = self
            .batch_timeout_events
            .get(&resource)
            .cloned()
            .unwrap_or_default();
        let mut transition = |event: &ScheduledEvent,
                              expected: bool,
                              replacement: bool|
         -> Result<(), EngineV2Error> {
            let EventPayload::BatchTimeout(timeout) = event.payload else {
                return Ok(());
            };
            if timeout.resource != resource {
                return Ok(());
            }
            if projected.contains(event) != expected {
                return Err(event_frontier_index_invariant(if expected {
                    "consumed batch timeout event endpoint is absent"
                } else {
                    "batch timeout event endpoint is already present"
                }));
            }
            if replacement {
                projected.insert(event.clone());
            } else {
                projected.remove(event);
            }
            Ok(())
        };
        if applying {
            for event in scheduled {
                transition(event, false, true)?;
            }
            for event in consumed {
                transition(event, true, false)?;
            }
        } else {
            for event in consumed.iter().rev() {
                transition(event, false, true)?;
            }
            for event in scheduled.iter().rev() {
                transition(event, true, false)?;
            }
        }
        projected
            .into_iter()
            .map(|event| match event.payload {
                EventPayload::BatchTimeout(timeout) if timeout.resource == resource => Ok(timeout),
                _ => Err(event_frontier_index_invariant(
                    "resource timeout event index contains an unrelated event",
                )),
            })
            .collect()
    }

    pub(crate) fn preflight_transition(
        &self,
        scheduled: &[ScheduledEvent],
        consumed: &[ScheduledEvent],
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let mut event_presence = BTreeMap::<ScheduledEvent, bool>::new();
        let mut sequence_counts = BTreeMap::<SequenceId, u64>::new();
        let mut completion_presence = BTreeMap::<(InstanceId, EventKey), bool>::new();
        let mut timeout_event_presence = BTreeMap::<ScheduledEvent, bool>::new();
        let mut timeout_counts = BTreeMap::<BatchTimeoutEvent, usize>::new();
        let mut timeout_presence = BTreeMap::<BatchTimeoutEvent, bool>::new();
        let mut timeout_generations = BTreeMap::<ResourceId, u128>::new();

        let mut transition = |event: &ScheduledEvent,
                              inserting: bool|
         -> Result<(), EngineV2Error> {
            let present = event_presence
                .get(event)
                .copied()
                .unwrap_or_else(|| self.events.contains(event));
            if present == inserting {
                return Err(event_frontier_index_invariant(if inserting {
                    "transition inserts an event that is already present"
                } else {
                    "transition removes an event that is absent"
                }));
            }

            let sequence = event.key.sequence;
            let count = sequence_counts
                .get(&sequence)
                .copied()
                .unwrap_or_else(|| self.sequence_counts.get(&sequence).copied().unwrap_or(0));
            let projected_count = if inserting {
                count.checked_add(1).ok_or_else(|| {
                    event_frontier_index_invariant("event sequence occupancy overflow")
                })?
            } else {
                count.checked_sub(1).ok_or_else(|| {
                    event_frontier_index_invariant("event sequence occupancy underflow")
                })?
            };
            sequence_counts.insert(sequence, projected_count);

            match event.payload {
                EventPayload::Complete(instance) => {
                    let key = (instance, event.key);
                    let indexed = completion_presence.get(&key).copied().unwrap_or_else(|| {
                        self.completion_keys
                            .get(&instance)
                            .is_some_and(|keys| keys.contains(&event.key))
                    });
                    if indexed == inserting {
                        return Err(event_frontier_index_invariant(if inserting {
                            "completion-key index already contains an absent canonical event"
                        } else {
                            "canonical completion event is missing from the completion-key index"
                        }));
                    }
                    completion_presence.insert(key, inserting);
                }
                EventPayload::BatchTimeout(timeout) => {
                    let generation = timeout_generations
                        .get(&timeout.resource)
                        .copied()
                        .unwrap_or_else(|| self.batch_timeout_generation(timeout.resource));
                    timeout_generations.insert(
                        timeout.resource,
                        generation.checked_add(1).ok_or_else(|| {
                            event_frontier_index_invariant(
                                "batch-timeout generation overflow during transition",
                            )
                        })?,
                    );

                    let exact_indexed =
                        timeout_event_presence
                            .get(event)
                            .copied()
                            .unwrap_or_else(|| {
                                self.batch_timeout_events
                                    .get(&timeout.resource)
                                    .is_some_and(|events| events.contains(event))
                            });
                    if exact_indexed == inserting {
                        return Err(event_frontier_index_invariant(if inserting {
                            "batch-timeout event index already contains an absent canonical event"
                        } else {
                            "canonical batch-timeout event is missing from its exact event index"
                        }));
                    }

                    let count = timeout_counts.get(&timeout).copied().unwrap_or_else(|| {
                        self.batch_timeout_counts
                            .get(&timeout)
                            .copied()
                            .unwrap_or(0)
                    });
                    let indexed = timeout_presence.get(&timeout).copied().unwrap_or_else(|| {
                        self.batch_timeouts
                            .get(&timeout.resource)
                            .is_some_and(|timeouts| timeouts.contains(&timeout))
                    });
                    if indexed != (count > 0) {
                        return Err(event_frontier_index_invariant(
                            "batch-timeout payload index and count diverge",
                        ));
                    }
                    let projected_count = if inserting {
                        count.checked_add(1).ok_or_else(|| {
                            event_frontier_index_invariant(
                                "batch-timeout payload occupancy overflow",
                            )
                        })?
                    } else {
                        count.checked_sub(1).ok_or_else(|| {
                            event_frontier_index_invariant(
                                "batch-timeout payload occupancy underflow",
                            )
                        })?
                    };
                    timeout_event_presence.insert(event.clone(), inserting);
                    timeout_counts.insert(timeout, projected_count);
                    timeout_presence.insert(timeout, projected_count > 0);
                }
                _ => {}
            }
            event_presence.insert(event.clone(), inserting);
            Ok(())
        };

        if applying {
            for event in scheduled {
                transition(event, true)?;
            }
            for event in consumed {
                transition(event, false)?;
            }
        } else {
            for event in consumed.iter().rev() {
                transition(event, true)?;
            }
            for event in scheduled.iter().rev() {
                transition(event, false)?;
            }
        }
        Ok(())
    }

    /// Proves the bounded event mutation owned by a sealed completion receipt.
    ///
    /// The receipt guard admits at most one new materialization and at most one consumed
    /// completion. Keeping this proof scalar avoids reconstructing the generic projected-event
    /// maps while preserving the same canonical and secondary-index checks.
    pub(crate) fn preflight_sealed_completion_transition(
        &self,
        scheduled: Option<&ScheduledEvent>,
        scheduled_materialization: Option<InstanceId>,
        consumed: Option<&ScheduledEvent>,
        completion: InstanceId,
    ) -> Result<(), EngineV2Error> {
        match (scheduled, scheduled_materialization) {
            (None, None) => {}
            (Some(event), Some(instance))
                if matches!(
                    event.payload,
                    EventPayload::Materialize(materialized) if materialized == instance
                ) =>
            {
                if self.events.contains(event) {
                    return Err(event_frontier_index_invariant(
                        "sealed completion inserts an event that is already present",
                    ));
                }
                self.sequence_counts
                    .get(&event.key.sequence)
                    .copied()
                    .unwrap_or_default()
                    .checked_add(1)
                    .ok_or_else(|| {
                        event_frontier_index_invariant(
                            "sealed completion event sequence occupancy overflow",
                        )
                    })?;
            }
            _ => {
                return Err(event_frontier_index_invariant(
                    "sealed completion materialization receipt diverged",
                ));
            }
        }

        let Some(event) = consumed else {
            return Ok(());
        };
        if !matches!(
            event.payload,
            EventPayload::Complete(instance) if instance == completion
        ) {
            return Err(event_frontier_index_invariant(
                "sealed completion consumed payload diverged",
            ));
        }
        if !self.events.contains(event) {
            return Err(event_frontier_index_invariant(
                "sealed completion consumed event is absent",
            ));
        }
        self.sequence_counts
            .get(&event.key.sequence)
            .copied()
            .and_then(|count| count.checked_sub(1))
            .ok_or_else(|| {
                event_frontier_index_invariant(
                    "sealed completion event sequence occupancy underflow",
                )
            })?;
        if !self
            .completion_keys
            .get(&completion)
            .is_some_and(|keys| keys.contains(&event.key))
        {
            return Err(event_frontier_index_invariant(
                "sealed completion event is missing from the completion-key index",
            ));
        }
        Ok(())
    }

    /// Proves the single consumed event owned by an exhaustive materialization
    /// receipt without allocating the generic projected-event maps.
    pub(crate) fn preflight_sealed_materialization_transition(
        &self,
        consumed: &ScheduledEvent,
        completion: InstanceId,
    ) -> Result<(), EngineV2Error> {
        if !matches!(
            consumed.payload,
            EventPayload::Materialize(instance) if instance == completion
        ) {
            return Err(event_frontier_index_invariant(
                "sealed materialization consumed payload diverged",
            ));
        }
        if !self.events.contains(consumed) {
            return Err(event_frontier_index_invariant(
                "sealed materialization consumed event is absent",
            ));
        }
        self.sequence_counts
            .get(&consumed.key.sequence)
            .copied()
            .and_then(|count| count.checked_sub(1))
            .ok_or_else(|| {
                event_frontier_index_invariant(
                    "sealed materialization event sequence occupancy underflow",
                )
            })?;
        Ok(())
    }

    pub(crate) fn validate_indexes(&self) -> Result<(), EngineV2Error> {
        let mut completion_keys = BTreeMap::<InstanceId, BTreeSet<EventKey>>::new();
        let mut sequence_counts = BTreeMap::<SequenceId, u64>::new();
        let mut batch_timeout_events = BTreeMap::<ResourceId, BTreeSet<ScheduledEvent>>::new();
        let mut batch_timeouts = BTreeMap::<ResourceId, BTreeSet<BatchTimeoutEvent>>::new();
        let mut batch_timeout_counts = BTreeMap::<BatchTimeoutEvent, usize>::new();
        for event in &self.events {
            let count = sequence_counts.entry(event.key.sequence).or_default();
            *count = count.checked_add(1).ok_or_else(|| {
                event_frontier_index_invariant("event sequence occupancy overflow")
            })?;
            match event.payload {
                EventPayload::Complete(instance) => {
                    completion_keys
                        .entry(instance)
                        .or_default()
                        .insert(event.key);
                }
                EventPayload::BatchTimeout(timeout) => {
                    batch_timeout_events
                        .entry(timeout.resource)
                        .or_default()
                        .insert(event.clone());
                    batch_timeouts
                        .entry(timeout.resource)
                        .or_default()
                        .insert(timeout);
                    *batch_timeout_counts.entry(timeout).or_default() += 1;
                }
                _ => {}
            }
        }
        if self.sequence_counts != sequence_counts {
            return Err(event_frontier_index_invariant(
                "sequence-count index diverges from canonical events",
            ));
        }
        if self.completion_keys != completion_keys {
            return Err(event_frontier_index_invariant(
                "completion-key index diverges from canonical events",
            ));
        }
        if self.batch_timeout_events != batch_timeout_events {
            return Err(event_frontier_index_invariant(
                "exact batch-timeout event index diverges from canonical events",
            ));
        }
        if self.batch_timeouts != batch_timeouts {
            return Err(event_frontier_index_invariant(
                "batch-timeout payload index diverges from canonical events",
            ));
        }
        if self.batch_timeout_counts != batch_timeout_counts {
            return Err(event_frontier_index_invariant(
                "batch-timeout payload counts diverge from canonical events",
            ));
        }
        Ok(())
    }

    pub fn remove_exact(&mut self, event: &ScheduledEvent) -> bool {
        if !self.events.contains(event) {
            return false;
        }
        self.preflight_index_remove(event);
        let removed = self.events.remove(event);
        debug_assert!(removed);
        self.remove_sequence(event.key.sequence);
        self.remove_completion_key(event);
        self.remove_batch_timeout(event);
        true
    }

    pub(in crate::engine_v2::scheduler) fn commit_preflighted_transient_pair(
        &mut self,
        event: &ScheduledEvent,
    ) {
        debug_assert!(
            !self.events.contains(event),
            "certified transient event must be absent at both transaction endpoints"
        );
        let EventPayload::BatchTimeout(timeout) = event.payload else {
            return;
        };
        // Generic insertion followed by exact removal advances the resource-local generation
        // twice even though the canonical event and every secondary index have no net edit.
        self.advance_batch_timeout_generation(timeout.resource);
        self.advance_batch_timeout_generation(timeout.resource);
    }

    fn preflight_index_insert(&self, event: &ScheduledEvent) {
        self.sequence_counts
            .get(&event.key.sequence)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .expect("event sequence occupancy exhausted its u64 count domain");
        match event.payload {
            EventPayload::Complete(instance) => {
                assert!(
                    !self
                        .completion_keys
                        .get(&instance)
                        .is_some_and(|keys| keys.contains(&event.key)),
                    "completion-key index already contains an absent canonical event"
                );
            }
            EventPayload::BatchTimeout(timeout) => {
                self.batch_timeout_generations
                    .get(&timeout.resource)
                    .copied()
                    .unwrap_or_default()
                    .checked_add(1)
                    .expect("batch-timeout generation exhausted its u128 domain");
                assert!(
                    !self
                        .batch_timeout_events
                        .get(&timeout.resource)
                        .is_some_and(|events| events.contains(event)),
                    "batch-timeout event index already contains an absent canonical event"
                );
                self.batch_timeout_counts
                    .get(&timeout)
                    .copied()
                    .unwrap_or_default()
                    .checked_add(1)
                    .expect("batch-timeout payload occupancy exhausted its usize count domain");
            }
            _ => {}
        }
    }

    fn preflight_index_remove(&self, event: &ScheduledEvent) {
        let sequence_count = self
            .sequence_counts
            .get(&event.key.sequence)
            .copied()
            .expect("canonical event is missing from the sequence-count index");
        assert!(
            sequence_count > 0,
            "canonical event has a zero sequence-count index entry"
        );
        match event.payload {
            EventPayload::Complete(instance) => {
                assert!(
                    self.completion_keys
                        .get(&instance)
                        .is_some_and(|keys| keys.contains(&event.key)),
                    "canonical completion event is missing from the completion-key index"
                );
            }
            EventPayload::BatchTimeout(timeout) => {
                self.batch_timeout_generations
                    .get(&timeout.resource)
                    .copied()
                    .unwrap_or_default()
                    .checked_add(1)
                    .expect("batch-timeout generation exhausted its u128 domain");
                assert!(
                    self.batch_timeout_events
                        .get(&timeout.resource)
                        .is_some_and(|events| events.contains(event)),
                    "canonical batch-timeout event is missing from its exact event index"
                );
                assert!(
                    self.batch_timeout_counts
                        .get(&timeout)
                        .is_some_and(|count| *count > 0),
                    "canonical batch-timeout event is missing from its payload-count index"
                );
                assert!(
                    self.batch_timeouts
                        .get(&timeout.resource)
                        .is_some_and(|timeouts| timeouts.contains(&timeout)),
                    "canonical batch-timeout event is missing from its payload index"
                );
            }
            _ => {}
        }
    }

    fn insert_sequence(&mut self, sequence: SequenceId) {
        let count = self.sequence_counts.get_or_insert_default(sequence);
        *count = count
            .checked_add(1)
            .expect("event sequence occupancy exhausted its u64 count domain");
    }

    fn remove_sequence(&mut self, sequence: SequenceId) {
        let remove = self
            .sequence_counts
            .get_mut(&sequence)
            .is_some_and(|count| {
                debug_assert!(*count > 0);
                *count -= 1;
                *count == 0
            });
        debug_assert!(remove || self.sequence_counts.contains_key(&sequence));
        if remove {
            self.sequence_counts.remove(&sequence);
        }
    }

    fn insert_completion_key(&mut self, event: &ScheduledEvent) {
        if let EventPayload::Complete(instance) = event.payload {
            self.completion_keys
                .get_or_insert_default(instance)
                .insert(event.key);
        }
    }

    fn remove_completion_key(&mut self, event: &ScheduledEvent) {
        let EventPayload::Complete(instance) = event.payload else {
            return;
        };
        let remove_instance = self.completion_keys.get_mut(&instance).is_some_and(|keys| {
            keys.remove(&event.key);
            keys.is_empty()
        });
        if remove_instance {
            self.completion_keys.remove(&instance);
        }
    }

    fn insert_batch_timeout(&mut self, event: &ScheduledEvent) {
        let EventPayload::BatchTimeout(timeout) = event.payload else {
            return;
        };
        self.advance_batch_timeout_generation(timeout.resource);
        let inserted = self
            .batch_timeout_events
            .entry(timeout.resource)
            .or_default()
            .insert(event.clone());
        debug_assert!(inserted);
        *self.batch_timeout_counts.entry(timeout).or_default() += 1;
        self.batch_timeouts
            .entry(timeout.resource)
            .or_default()
            .insert(timeout);
    }

    fn remove_batch_timeout(&mut self, event: &ScheduledEvent) {
        let EventPayload::BatchTimeout(timeout) = event.payload else {
            return;
        };
        self.advance_batch_timeout_generation(timeout.resource);
        let remove_resource_events = self
            .batch_timeout_events
            .get_mut(&timeout.resource)
            .is_some_and(|events| {
                let removed = events.remove(event);
                debug_assert!(removed);
                events.is_empty()
            });
        if remove_resource_events {
            self.batch_timeout_events.remove(&timeout.resource);
        }
        let remove_timeout = self
            .batch_timeout_counts
            .get_mut(&timeout)
            .is_some_and(|count| {
                debug_assert!(*count > 0);
                *count -= 1;
                *count == 0
            });
        if !remove_timeout {
            return;
        }
        self.batch_timeout_counts.remove(&timeout);
        let remove_resource =
            self.batch_timeouts
                .get_mut(&timeout.resource)
                .is_some_and(|timeouts| {
                    timeouts.remove(&timeout);
                    timeouts.is_empty()
                });
        if remove_resource {
            self.batch_timeouts.remove(&timeout.resource);
        }
    }

    fn advance_batch_timeout_generation(&mut self, resource: ResourceId) {
        let generation = self.batch_timeout_generations.entry(resource).or_default();
        // u128 leaves ample headroom beyond the model's checked u64 event-sequence domain.
        *generation = generation
            .checked_add(1)
            .expect("batch-timeout generation exhausted its u128 domain");
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"EVF1");
        bytes.extend_from_slice(&(self.events.len() as u64).to_le_bytes());
        for event in &self.events {
            event.append_signature(bytes);
        }
    }
}

fn event_frontier_index_invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "event-frontier-index",
        message: message.to_string(),
    }
}

#[cfg(test)]
#[path = "../tests/scheduler/event/mod.rs"]
mod tests;
