use std::panic::{catch_unwind, AssertUnwindSafe};

use super::{batch_timeout, event};
use crate::engine_v2::{EventFrontier, EventPayload, JobId, ResourceId, SequenceId};

#[test]
fn sequence_index_preserves_multiplicity_and_exact_range_occupancy() {
    let sequence = SequenceId(7);
    let first = event(1, sequence.0, EventPayload::Arrive(JobId(1)));
    let second = event(2, sequence.0, EventPayload::Arrive(JobId(2)));
    let mut frontier = EventFrontier::default();

    frontier.push(first.clone());
    frontier.push(second.clone());
    assert_eq!(frontier.sequence_count(sequence), 2);
    assert!(frontier.sequence_range_occupied(SequenceId(7), SequenceId(8)));
    assert!(!frontier.sequence_range_occupied(SequenceId(8), SequenceId(9)));
    frontier.validate_indexes().unwrap();

    assert!(frontier.remove_exact(&first));
    assert_eq!(frontier.sequence_count(sequence), 1);
    assert_eq!(frontier.pop(), Some(second));
    assert_eq!(frontier.sequence_count(sequence), 0);
    frontier.validate_indexes().unwrap();
}

#[test]
fn sequence_index_corruption_cannot_partially_mutate_canonical_events() {
    let sequence = SequenceId(7);
    let candidate = event(1, sequence.0, EventPayload::Arrive(JobId(1)));
    let mut overflow = EventFrontier::default();
    overflow.sequence_counts.insert(sequence, u64::MAX);

    assert!(catch_unwind(AssertUnwindSafe(|| overflow.push(candidate.clone()))).is_err());
    assert!(!overflow.contains(&candidate));
    assert_eq!(overflow.sequence_count(sequence), u64::MAX);

    let mut missing = EventFrontier::default();
    missing.push(candidate.clone());
    missing.sequence_counts.remove(&sequence);
    assert!(catch_unwind(AssertUnwindSafe(|| missing.remove_exact(&candidate))).is_err());
    assert!(missing.contains(&candidate));
    assert_eq!(missing.sequence_count(sequence), 0);

    assert!(catch_unwind(AssertUnwindSafe(|| missing.pop())).is_err());
    assert!(missing.contains(&candidate));
    assert_eq!(missing.sequence_count(sequence), 0);
}

#[test]
fn transition_preflight_reserves_all_timeout_generation_advances() {
    let resource = ResourceId(3);
    let first = event(1, 7, batch_timeout(resource.0));
    let second = event(2, 8, batch_timeout(resource.0));
    let mut frontier = EventFrontier::default();
    frontier
        .batch_timeout_generations
        .insert(resource, u128::MAX - 1);

    let error = frontier
        .preflight_transition(&[first, second], &[], true)
        .unwrap_err();

    assert!(error.to_string().contains("generation"), "{error}");
    assert!(frontier.is_empty());
    assert_eq!(frontier.batch_timeout_generation(resource), u128::MAX - 1);
}

#[test]
fn transition_preflight_reserves_all_sequence_count_increments() {
    let sequence = SequenceId(7);
    let first = event(1, sequence.0, EventPayload::Arrive(JobId(1)));
    let second = event(2, sequence.0, EventPayload::Arrive(JobId(2)));
    let mut frontier = EventFrontier::default();
    frontier.sequence_counts.insert(sequence, u64::MAX - 1);

    let error = frontier
        .preflight_transition(&[first, second], &[], true)
        .unwrap_err();

    assert!(error.to_string().contains("sequence occupancy"), "{error}");
    assert!(frontier.is_empty());
    assert_eq!(frontier.sequence_count(sequence), u64::MAX - 1);
}
