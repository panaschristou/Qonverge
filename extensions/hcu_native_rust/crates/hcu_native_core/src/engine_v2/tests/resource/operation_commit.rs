use super::*;

#[test]
fn inline_sequence_commit_avoids_heap_scratch() {
    let mut sequence = VecDeque::with_capacity(8);
    sequence.extend([1_u64, 2]);
    let edits = [
        SequenceEdit {
            value: 1,
            before_position: Some(0),
            after_position: Some(1),
        },
        SequenceEdit {
            value: 2,
            before_position: Some(1),
            after_position: Some(0),
        },
    ];

    let allocation_before = crate::test_allocator::snapshot();
    apply_sequence_edits(&mut sequence, &edits, true);
    let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);

    assert_eq!(sequence, VecDeque::from([2, 1]));
    assert_eq!(allocation.allocated_bytes, 0);
    assert_eq!(allocation.allocation_calls, 0);
}
