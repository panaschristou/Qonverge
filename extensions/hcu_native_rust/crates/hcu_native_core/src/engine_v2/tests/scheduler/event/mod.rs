use super::*;
use crate::engine_v2::{AllocationId, CohortId, InstanceId, JobId, ResourceId, SequenceId, Tick};

mod ordering;
mod sequence_index;

fn event(at: i128, sequence: u64, payload: EventPayload) -> ScheduledEvent {
    ScheduledEvent::new(Tick::new(at).unwrap(), SequenceId(sequence), payload)
}

#[test]
fn bounded_event_frontier_recurrence_churn_is_allocation_free_after_warmup() {
    let mut frontier = EventFrontier::default();
    let anchor = event(1, 1, EventPayload::Dispatch(ResourceId(1)));
    frontier.push(anchor);

    // Exercise every canonical event/index mutation once before measuring. The
    // recurrent keys below change on every boundary, so a node-owning ordered
    // representation will still allocate even though cardinality stays bounded.
    let warm = event(2, 2, EventPayload::Complete(InstanceId(2)));
    frontier.push(warm.clone());
    assert!(frontier.remove_exact(&warm));

    let before = crate::test_allocator::snapshot();
    for ordinal in 0..64_u64 {
        let recurrent = event(
            i128::from(ordinal) + 3,
            ordinal + 3,
            EventPayload::Complete(InstanceId(ordinal + 3)),
        );
        frontier.push(recurrent.clone());
        assert!(frontier.remove_exact(&recurrent));
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(
        allocation.allocation_calls, 0,
        "bounded exact event/index churn rebuilt heap nodes: {allocation:?}"
    );
    frontier.validate_indexes().unwrap();
}

fn batch_timeout(resource: u32) -> EventPayload {
    EventPayload::BatchTimeout(timeout(
        resource,
        u64::from(resource),
        u64::from(resource),
        10,
    ))
}

fn timeout(resource: u32, compatibility: u64, head: u64, at: i128) -> BatchTimeoutEvent {
    BatchTimeoutEvent {
        resource: ResourceId(resource),
        compatibility: CohortId(compatibility),
        head: AllocationId(head),
        at: Tick::new(at).unwrap(),
    }
}

#[test]
fn completion_index_tracks_push_pop_and_exact_removal() {
    let instance = InstanceId(7);
    let first = event(10, 1, EventPayload::Complete(instance));
    let second = event(20, 2, EventPayload::Complete(instance));
    let mut frontier = EventFrontier::default();

    frontier.push(first.clone());
    frontier.push(first.clone());
    frontier.push(second.clone());
    assert_eq!(frontier.completion_keys(instance).unwrap().len(), 2);

    assert!(frontier.remove_exact(&second));
    assert_eq!(
        frontier.completion_keys(instance).unwrap().first(),
        Some(&first.key)
    );
    assert_eq!(frontier.pop(), Some(first));
    assert!(frontier.completion_keys(instance).is_none());
}

#[test]
fn batch_timeout_index_returns_the_exact_resource_local_set() {
    let first = timeout(7, 11, 13, 10);
    let second = timeout(7, 17, 19, 20);
    let unrelated = timeout(8, 23, 29, 30);
    let mut frontier = EventFrontier::default();

    frontier.push(event(10, 1, EventPayload::BatchTimeout(first)));
    frontier.push(event(20, 2, EventPayload::BatchTimeout(second)));
    frontier.push(event(30, 3, EventPayload::BatchTimeout(unrelated)));
    frontier.push(event(40, 4, EventPayload::Dispatch(ResourceId(7))));

    assert_eq!(
        frontier.batch_timeouts(ResourceId(7)),
        Some(&BTreeSet::from([first, second]))
    );
    assert_eq!(
        frontier.batch_timeouts(ResourceId(8)),
        Some(&BTreeSet::from([unrelated]))
    );
    assert!(frontier.batch_timeouts(ResourceId(9)).is_none());
}

#[test]
fn exact_batch_timeout_event_getter_preserves_resource_local_event_identity() {
    let resource = ResourceId(7);
    let duplicate_timeout = timeout(7, 11, 13, 10);
    let first = event(10, 1, EventPayload::BatchTimeout(duplicate_timeout));
    let duplicate = event(10, 2, EventPayload::BatchTimeout(duplicate_timeout));
    let unrelated = event(20, 3, EventPayload::BatchTimeout(timeout(8, 17, 19, 20)));
    let mut frontier = EventFrontier::default();
    frontier.push(first.clone());
    frontier.push(duplicate.clone());
    frontier.push(unrelated.clone());

    assert_eq!(
        frontier.batch_timeout_events(resource),
        Some(&BTreeSet::from([first, duplicate]))
    );
    assert_eq!(
        frontier.batch_timeout_events(ResourceId(8)),
        Some(&BTreeSet::from([unrelated]))
    );
    assert!(frontier.batch_timeout_events(ResourceId(9)).is_none());
}

#[test]
fn batch_timeout_index_retains_a_token_until_its_last_event_is_removed() {
    let timeout = timeout(7, 11, 13, 10);
    let first = event(10, 1, EventPayload::BatchTimeout(timeout));
    let duplicate = event(10, 2, EventPayload::BatchTimeout(timeout));
    let mut frontier = EventFrontier::default();

    frontier.push(first.clone());
    frontier.push(first.clone());
    frontier.push(duplicate.clone());
    assert_eq!(
        frontier.batch_timeouts(ResourceId(7)),
        Some(&BTreeSet::from([timeout]))
    );

    assert!(frontier.remove_exact(&first));
    assert!(!frontier.remove_exact(&first));
    assert_eq!(
        frontier.batch_timeouts(ResourceId(7)),
        Some(&BTreeSet::from([timeout]))
    );

    assert!(frontier.remove_exact(&duplicate));
    assert!(frontier.batch_timeouts(ResourceId(7)).is_none());
}

#[test]
fn popping_batch_timeouts_updates_only_their_resource_index() {
    let first = timeout(7, 11, 13, 10);
    let second = timeout(8, 17, 19, 20);
    let first_event = event(10, 1, EventPayload::BatchTimeout(first));
    let second_event = event(20, 2, EventPayload::BatchTimeout(second));
    let mut frontier = EventFrontier::default();

    frontier.push(first_event.clone());
    frontier.push(second_event.clone());

    assert_eq!(frontier.pop(), Some(first_event));
    assert!(frontier.batch_timeouts(ResourceId(7)).is_none());
    assert_eq!(
        frontier.batch_timeouts(ResourceId(8)),
        Some(&BTreeSet::from([second]))
    );

    assert_eq!(frontier.pop(), Some(second_event));
    assert!(frontier.batch_timeouts(ResourceId(8)).is_none());
}

#[test]
fn batch_timeout_generation_is_resource_local() {
    let first_resource = ResourceId(7);
    let second_resource = ResourceId(8);
    let mut frontier = EventFrontier::default();
    let first_initial = frontier.batch_timeout_generation(first_resource);
    let second_initial = frontier.batch_timeout_generation(second_resource);
    assert_eq!(first_initial, 0);
    assert_eq!(second_initial, 0);

    frontier.push(event(10, 1, batch_timeout(first_resource.0)));
    let first_after_insert = frontier.batch_timeout_generation(first_resource);
    assert_ne!(first_after_insert, first_initial);
    assert_eq!(
        frontier.batch_timeout_generation(second_resource),
        second_initial
    );

    frontier.push(event(20, 2, batch_timeout(second_resource.0)));
    assert_eq!(
        frontier.batch_timeout_generation(first_resource),
        first_after_insert
    );
    assert_ne!(
        frontier.batch_timeout_generation(second_resource),
        second_initial
    );

    frontier.push(event(30, 3, EventPayload::Dispatch(first_resource)));
    assert_eq!(
        frontier.batch_timeout_generation(first_resource),
        first_after_insert
    );
}

#[test]
fn duplicate_batch_timeout_insertion_preserves_generation() {
    let resource = ResourceId(7);
    let scheduled = event(10, 1, batch_timeout(resource.0));
    let mut frontier = EventFrontier::default();

    frontier.push(scheduled.clone());
    let after_insert = frontier.batch_timeout_generation(resource);
    frontier.push(scheduled);

    assert_eq!(frontier.batch_timeout_generation(resource), after_insert);
}

#[test]
fn batch_timeout_generation_tracks_pop_and_exact_removal() {
    let resource = ResourceId(7);
    let first = event(10, 1, batch_timeout(resource.0));
    let second = event(20, 2, batch_timeout(resource.0));
    let absent = event(30, 3, batch_timeout(resource.0));
    let mut frontier = EventFrontier::default();
    frontier.push(first.clone());
    frontier.push(second.clone());
    let after_insertions = frontier.batch_timeout_generation(resource);

    assert!(!frontier.remove_exact(&absent));
    assert_eq!(
        frontier.batch_timeout_generation(resource),
        after_insertions
    );

    assert!(frontier.remove_exact(&second));
    let after_exact_removal = frontier.batch_timeout_generation(resource);
    assert_ne!(after_exact_removal, after_insertions);

    assert_eq!(frontier.pop(), Some(first));
    assert_ne!(
        frontier.batch_timeout_generation(resource),
        after_exact_removal
    );
}

#[test]
fn empty_batch_timeout_set_retains_generation_history() {
    let resource = ResourceId(7);
    let scheduled = event(10, 1, batch_timeout(resource.0));
    let mut frontier = EventFrontier::default();
    let initial = frontier.batch_timeout_generation(resource);

    frontier.push(scheduled.clone());
    assert!(frontier.remove_exact(&scheduled));
    assert!(frontier.batch_timeouts(resource).is_none());
    let first_empty = frontier.batch_timeout_generation(resource);
    assert_ne!(first_empty, initial);

    frontier.push(scheduled.clone());
    assert!(frontier.remove_exact(&scheduled));
    assert!(frontier.batch_timeouts(resource).is_none());
    assert_ne!(frontier.batch_timeout_generation(resource), first_empty);
}

#[test]
fn exact_batch_timeout_rekey_advances_generation_for_each_mutation() {
    let resource = ResourceId(7);
    let payload = timeout(resource.0, 11, 13, 10);
    let stable = event(10, 1, EventPayload::BatchTimeout(payload));
    let original = event(10, 2, EventPayload::BatchTimeout(payload));
    let rekeyed = event(10, 3, EventPayload::BatchTimeout(payload));
    let mut frontier = EventFrontier::default();
    frontier.push(stable);
    frontier.push(original.clone());
    let before_rekey = frontier.batch_timeout_generation(resource);

    assert!(frontier.remove_exact(&original));
    let after_removal = frontier.batch_timeout_generation(resource);
    assert_ne!(after_removal, before_rekey);
    assert_eq!(
        frontier.batch_timeouts(resource),
        Some(&BTreeSet::from([payload]))
    );

    frontier.push(rekeyed);
    assert_ne!(frontier.batch_timeout_generation(resource), after_removal);
    assert_eq!(
        frontier.batch_timeouts(resource),
        Some(&BTreeSet::from([payload]))
    );
}

#[test]
fn batch_timeout_projection_preserves_duplicate_payloads_by_exact_event() {
    let resource = ResourceId(7);
    let timeout = timeout(7, 11, 13, 10);
    let first = event(10, 1, EventPayload::BatchTimeout(timeout));
    let duplicate = event(10, 2, EventPayload::BatchTimeout(timeout));
    let mut frontier = EventFrontier::default();
    frontier.push(first.clone());
    frontier.push(duplicate.clone());

    assert_eq!(
        frontier
            .projected_batch_timeout_frontier(resource, &[], std::slice::from_ref(&first), true,)
            .unwrap(),
        BTreeSet::from([timeout])
    );
    assert_eq!(
        frontier
            .projected_batch_timeout_frontier(resource, &[], &[first, duplicate], true)
            .unwrap(),
        BTreeSet::new()
    );
}

#[test]
fn batch_timeout_projection_rejects_inexact_endpoints() {
    let resource = ResourceId(7);
    let timeout = timeout(7, 11, 13, 10);
    let current = event(10, 1, EventPayload::BatchTimeout(timeout));
    let wrong_sequence = event(10, 2, EventPayload::BatchTimeout(timeout));
    let wrong_payload = event(
        10,
        1,
        EventPayload::BatchTimeout(BatchTimeoutEvent {
            compatibility: CohortId(17),
            ..timeout
        }),
    );
    let mut frontier = EventFrontier::default();
    frontier.push(current.clone());

    for result in [
        frontier.projected_batch_timeout_frontier(
            resource,
            &[],
            std::slice::from_ref(&wrong_sequence),
            true,
        ),
        frontier.projected_batch_timeout_frontier(
            resource,
            &[],
            std::slice::from_ref(&wrong_payload),
            true,
        ),
        frontier.projected_batch_timeout_frontier(
            resource,
            std::slice::from_ref(&current),
            &[],
            true,
        ),
    ] {
        assert!(matches!(
            result,
            Err(crate::engine_v2::EngineV2Error::KernelInvariant {
                phase: "event-frontier-index",
                ..
            })
        ));
    }
}

#[test]
fn batch_timeout_projection_supports_apply_and_revert_views() {
    let resource = ResourceId(7);
    let before_timeout = timeout(7, 11, 13, 10);
    let after_timeout = timeout(7, 17, 19, 20);
    let consumed = event(10, 1, EventPayload::BatchTimeout(before_timeout));
    let scheduled = event(20, 2, EventPayload::BatchTimeout(after_timeout));
    let mut before = EventFrontier::default();
    before.push(consumed.clone());

    assert_eq!(
        before
            .projected_batch_timeout_frontier(
                resource,
                std::slice::from_ref(&scheduled),
                std::slice::from_ref(&consumed),
                true,
            )
            .unwrap(),
        BTreeSet::from([after_timeout])
    );

    let mut after = EventFrontier::default();
    after.push(scheduled.clone());
    assert_eq!(
        after
            .projected_batch_timeout_frontier(
                resource,
                std::slice::from_ref(&scheduled),
                std::slice::from_ref(&consumed),
                false,
            )
            .unwrap(),
        BTreeSet::from([before_timeout])
    );
}

#[test]
fn exact_batch_timeout_index_stays_consistent_through_mutations() {
    let resource = ResourceId(7);
    let duplicate_timeout = timeout(7, 11, 13, 10);
    let first = event(10, 1, EventPayload::BatchTimeout(duplicate_timeout));
    let duplicate = event(10, 2, EventPayload::BatchTimeout(duplicate_timeout));
    let unrelated = event(20, 3, EventPayload::BatchTimeout(timeout(8, 17, 19, 20)));
    let mut frontier = EventFrontier::default();

    frontier.push(first.clone());
    frontier.push(first.clone());
    frontier.push(duplicate.clone());
    frontier.push(unrelated.clone());
    frontier.validate_indexes().unwrap();
    assert_eq!(
        frontier.batch_timeout_events.get(&resource),
        Some(&BTreeSet::from([first.clone(), duplicate.clone()]))
    );

    assert!(frontier.remove_exact(&first));
    frontier.validate_indexes().unwrap();
    assert_eq!(
        frontier.batch_timeout_events.get(&resource),
        Some(&BTreeSet::from([duplicate.clone()]))
    );

    assert_eq!(frontier.pop(), Some(duplicate));
    frontier.validate_indexes().unwrap();
    assert!(!frontier.batch_timeout_events.contains_key(&resource));

    assert!(frontier.remove_exact(&unrelated));
    frontier.validate_indexes().unwrap();
    assert!(frontier.batch_timeout_events.is_empty());
}

#[test]
fn event_frontier_index_validation_rejects_timeout_index_drift() {
    let scheduled = event(10, 1, EventPayload::BatchTimeout(timeout(7, 11, 13, 10)));
    let mut frontier = EventFrontier::default();
    frontier.push(scheduled);
    frontier.batch_timeout_events.clear();

    assert!(matches!(
        frontier.validate_indexes(),
        Err(crate::engine_v2::EngineV2Error::KernelInvariant {
            phase: "event-frontier-index",
            ..
        })
    ));
}

#[test]
fn frontier_signature_serializes_only_canonical_events() {
    let scheduled = event(10, 7, EventPayload::BatchTimeout(timeout(3, 5, 11, 10)));
    let mut frontier = EventFrontier::default();
    frontier.push(scheduled.clone());

    let mut actual = Vec::new();
    frontier.append_signature(&mut actual);
    let mut expected = b"EVF1".to_vec();
    expected.extend_from_slice(&1_u64.to_le_bytes());
    scheduled.append_signature(&mut expected);

    assert_eq!(actual, expected);
}

#[test]
fn tick_precedes_phase_and_sequence_precedes_payload() {
    let mut frontier = EventFrontier::default();
    frontier.push(event(
        20,
        0,
        EventPayload::Topology(TopologyEvent::new(1, 2)),
    ));
    frontier.push(event(10, 5, EventPayload::Dispatch(ResourceId(1))));
    frontier.push(event(10, 2, EventPayload::Dispatch(ResourceId(2))));

    assert_eq!(frontier.pop().unwrap().key.sequence, SequenceId(2));
    assert_eq!(frontier.pop().unwrap().key.sequence, SequenceId(5));
    assert_eq!(frontier.pop().unwrap().key.at, Tick::new(20).unwrap());
}

#[test]
fn peek_is_min_ordered_and_non_consuming() {
    let mut frontier = EventFrontier::default();
    frontier.push(event(2, 1, EventPayload::Arrive(JobId(1))));
    frontier.push(event(1, 2, EventPayload::Arrive(JobId(2))));

    assert_eq!(frontier.len(), 2);
    assert_eq!(frontier.peek().unwrap().key.at, Tick::new(1).unwrap());
    assert_eq!(frontier.len(), 2);
    assert_eq!(
        frontier.pop(),
        Some(event(1, 2, EventPayload::Arrive(JobId(2))))
    );
    assert_eq!(frontier.len(), 1);
    assert!(!frontier.is_empty());
}

#[test]
fn exact_event_removal_is_local_and_preserves_frontier_order() {
    let mut frontier = EventFrontier::default();
    let events: Vec<_> = (0_u64..1_024)
        .map(|sequence| {
            event(
                10,
                sequence,
                EventPayload::Arrive(JobId(i64::try_from(sequence).unwrap())),
            )
        })
        .collect();
    for scheduled in &events {
        frontier.push(scheduled.clone());
    }

    assert!(frontier.remove_exact(&events[511]));
    assert!(!frontier.remove_exact(&events[511]));
    assert_eq!(frontier.len(), events.len() - 1);

    let remaining: Vec<_> = std::iter::from_fn(|| frontier.pop()).collect();
    let expected: Vec<_> = events
        .into_iter()
        .enumerate()
        .filter_map(|(index, scheduled)| (index != 511).then_some(scheduled))
        .collect();
    assert_eq!(remaining, expected);
}

#[test]
fn payload_determines_its_canonical_phase() {
    let cases = [
        (
            EventPayload::Topology(TopologyEvent::new(0, 1)),
            EventPhase::Topology,
        ),
        (
            EventPayload::Complete(InstanceId(1)),
            EventPhase::Completion,
        ),
        (
            EventPayload::Materialize(InstanceId(1)),
            EventPhase::Materialization,
        ),
        (EventPayload::Retry(JobId(1)), EventPhase::Materialization),
        (EventPayload::Arrive(JobId(1)), EventPhase::Arrival),
        (batch_timeout(1), EventPhase::Admission),
        (EventPayload::Dispatch(ResourceId(1)), EventPhase::Dispatch),
        (EventPayload::AccountingCheckpoint, EventPhase::Accounting),
    ];

    for (payload, expected) in cases {
        assert_eq!(payload.phase(), expected);
    }
}

#[test]
fn scheduled_event_signature_has_explicit_binary_tags() {
    let event = event(10, 7, EventPayload::Topology(TopologyEvent::new(3, 4)));
    let mut actual = Vec::new();
    event.append_signature(&mut actual);
    let mut expected = b"EVE3".to_vec();
    expected.extend_from_slice(&10_i128.to_le_bytes());
    expected.push(EventPhase::Topology as u8);
    expected.extend_from_slice(&7_u64.to_le_bytes());
    expected.push(0);
    expected.push(0);
    expected.extend_from_slice(&3_u64.to_le_bytes());
    expected.extend_from_slice(&4_u64.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());

    assert_eq!(actual, expected);
}
