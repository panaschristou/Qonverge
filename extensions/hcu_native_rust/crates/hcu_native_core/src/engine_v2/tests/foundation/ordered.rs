use crate::engine_v2::foundation::ordered::{InlineOrderedMap, InlineOrderedSet};

#[test]
fn inline_and_spilled_sets_preserve_one_exact_ordered_semantics() {
    let mut set = InlineOrderedSet::<u64, 4>::default();
    for value in [3, 1, 4, 2] {
        assert!(set.insert(value));
    }
    assert!(!set.is_spilled());
    assert_eq!(set.iter().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
    assert!(!set.insert(3));

    assert!(set.insert(5));
    assert!(set.is_spilled());
    assert_eq!(set.first(), Some(&1));
    assert!(set.remove(&3));
    assert_eq!(set.pop_first(), Some(1));
    assert_eq!(set.iter().copied().collect::<Vec<_>>(), vec![2, 4, 5]);
}

#[test]
fn inline_and_spilled_maps_preserve_one_exact_ordered_semantics() {
    let mut map = InlineOrderedMap::<u64, u64, 2>::default();
    assert_eq!(map.insert(2, 20), None);
    assert_eq!(map.insert(1, 10), None);
    assert!(!map.is_spilled());
    assert_eq!(map.insert(1, 11), Some(10));
    assert_eq!(map.insert(3, 30), None);
    assert!(map.is_spilled());
    assert_eq!(map.first_key_value(), Some((&1, &11)));
    assert_eq!(map.remove(&2), Some(20));
    assert!(map.range_occupied(&1, &3));
    assert_eq!(map.values().copied().collect::<Vec<_>>(), vec![11, 30]);
}
