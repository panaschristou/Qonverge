use super::*;

#[test]
fn logical_identity_distinguishes_every_execution_coordinate() {
    let base = LogicalOpId::new(JobId(7), TemplateId(3), 10, 2, 4, 6);

    assert_ne!(base, LogicalOpId::new(JobId(8), TemplateId(3), 10, 2, 4, 6));
    assert_ne!(base, LogicalOpId::new(JobId(7), TemplateId(4), 10, 2, 4, 6));
    assert_ne!(base, LogicalOpId::new(JobId(7), TemplateId(3), 11, 2, 4, 6));
    assert_ne!(base, LogicalOpId::new(JobId(7), TemplateId(3), 10, 3, 4, 6));
    assert_ne!(base, LogicalOpId::new(JobId(7), TemplateId(3), 10, 2, 5, 6));
    assert_ne!(base, LogicalOpId::new(JobId(7), TemplateId(3), 10, 2, 4, 7));
    assert_ne!(
        base,
        LogicalOpId::new(JobId(7), TemplateId(3), 10, 2, 4, 6)
            .with_scope(ExecutionScope::root().child(TemplateId(9), 0),)
    );
}

#[test]
fn execution_scope_preserves_the_full_nested_spawn_lineage() {
    let root = ExecutionScope::root();
    let first = root.child(TemplateId(3), 7);
    let nested = first.child(TemplateId(5), 11);

    assert!(root.coordinates().is_empty());
    assert_eq!(
        first.coordinates(),
        &[SpawnCoordinate {
            spawn: TemplateId(3),
            generation: 7,
        }]
    );
    assert_eq!(
        nested.coordinates(),
        &[
            SpawnCoordinate {
                spawn: TemplateId(3),
                generation: 7,
            },
            SpawnCoordinate {
                spawn: TemplateId(5),
                generation: 11,
            },
        ]
    );
    assert_ne!(
        nested,
        first.child(TemplateId(5), 12),
        "generation is part of structural execution identity"
    );
}

#[test]
fn execution_scope_sink_encoding_matches_legacy_bytes() {
    let scope = ExecutionScope::root()
        .child(TemplateId(0x0403_0201), 0x0c0b_0a09_0807_0605)
        .child(TemplateId(0x100f_0e0d), 0x1817_1615_1413_1211);
    let mut legacy = Vec::new();
    scope.append_signature(&mut legacy);

    let mut encoded = Vec::new();
    scope.encode_signature(&mut encoded).unwrap();

    let mut expected = 2_u64.to_le_bytes().to_vec();
    expected.extend_from_slice(&0x0403_0201_u32.to_le_bytes());
    expected.extend_from_slice(&0x0c0b_0a09_0807_0605_u64.to_le_bytes());
    expected.extend_from_slice(&0x100f_0e0d_u32.to_le_bytes());
    expected.extend_from_slice(&0x1817_1615_1413_1211_u64.to_le_bytes());
    assert_eq!(encoded, expected);
    assert_eq!(encoded, legacy);
}

#[test]
fn bounded_execution_scope_builds_exact_lineage_and_rejects_excess_depth() {
    let limits = MaterializationLimits {
        max_execution_path_depth: 2,
        ..MaterializationLimits::default()
    };
    let context = ConstructionContext::new(&limits).unwrap();
    let coordinates = [
        SpawnCoordinate {
            spawn: TemplateId(3),
            generation: 5,
        },
        SpawnCoordinate {
            spawn: TemplateId(7),
            generation: 11,
        },
    ];

    let scope =
        ExecutionScope::new_bounded(coordinates.len(), coordinates.iter().copied(), &context)
            .unwrap();

    assert_eq!(scope.coordinates(), coordinates);
    assert_eq!(context.metrics().allocation_attempts, 1);

    let error = ExecutionScope::new_bounded(
        3,
        coordinates.iter().copied().chain([SpawnCoordinate {
            spawn: TemplateId(13),
            generation: 17,
        }]),
        &context,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            kind: ConstructionLimitKind::Depth,
            requested: 3,
            limit: 2,
            ..
        }
    ));
    assert_eq!(context.metrics().allocation_attempts, 1);
}

#[test]
fn registered_identity_newtypes_have_stable_total_ordering() {
    assert!(JobId(-1) < JobId(1));
    assert!(TemplateId(1) < TemplateId(2));
    assert!(InstanceId(1) < InstanceId(2));
    assert!(ResourceId(1) < ResourceId(2));
    assert!(LaneId(1) < LaneId(2));
    assert!(SequenceId(1) < SequenceId(2));
    assert!(AllocationId(1) < AllocationId(2));
    assert!(CursorId(1) < CursorId(2));
    assert!(QueueId(1) < QueueId(2));
    assert!(LockId(1) < LockId(2));
    assert!(TokenId(1) < TokenId(2));
    assert!(WindowId(1) < WindowId(2));
    assert!(CohortId(1) < CohortId(2));
    assert!(DomainId(1) < DomainId(2));
}

#[test]
fn billion_member_identity_ranges_resolve_first_interior_and_final_without_expansion() {
    let instances = InstanceRange::new(InstanceId(7), 1_000_000_000).unwrap();
    let sequences = SequenceRange::new(SequenceId(19), 1_000_000_000).unwrap();

    assert_eq!(instances.at(0).unwrap(), InstanceId(7));
    assert_eq!(instances.at(500_000_000).unwrap(), InstanceId(500_000_007));
    assert_eq!(
        instances.at(999_999_999).unwrap(),
        InstanceId(1_000_000_006)
    );
    assert_eq!(sequences.at(0).unwrap(), SequenceId(19));
    assert_eq!(sequences.at(500_000_000).unwrap(), SequenceId(500_000_019));
    assert_eq!(
        sequences.at(999_999_999).unwrap(),
        SequenceId(1_000_000_018)
    );
}

#[test]
fn identity_ranges_reject_empty_overflow_and_out_of_bounds_lookup() {
    assert!(InstanceRange::new(InstanceId(0), 0).is_err());
    assert!(InstanceRange::new(InstanceId(u64::MAX), 1).is_err());
    let range = SequenceRange::new(SequenceId(41), 3).unwrap();
    assert!(range.at(3).is_err());
    assert!(range.split_prefix(0).is_err());
    assert!(range.split_prefix(4).is_err());
}

#[test]
fn identity_range_signatures_are_versioned_fixed_vectors() {
    let instances = InstanceRange::new(InstanceId(0x0807_0605_0403_0201), 3).unwrap();
    let sequences = SequenceRange::new(SequenceId(0x100f_0e0d_0c0b_0a09), 5).unwrap();

    assert_eq!(
        instances.canonical_bytes(),
        [
            b'I', b'R', b'G', b'1', 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x03, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ]
    );
    assert_eq!(
        sequences.canonical_bytes(),
        [
            b'S', b'R', b'G', b'1', 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x05, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ]
    );
}

#[test]
fn bounded_execution_path_rejects_depth_before_allocation() {
    let limits = MaterializationLimits {
        max_execution_path_depth: 1,
        ..MaterializationLimits::default()
    };
    let context = ConstructionContext::new(&limits).unwrap();
    let coordinates = [
        ControlCoordinate::Loop {
            template: TemplateId(2),
            iteration: 3,
        },
        ControlCoordinate::Conditional {
            template: TemplateId(4),
            choice: 1,
        },
    ];

    let error = ExecutionPath::new_bounded(TemplateId(1), coordinates.len(), coordinates, &context)
        .unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            kind: ConstructionLimitKind::Depth,
            requested: 2,
            limit: 1,
            ..
        }
    ));
    assert_eq!(context.metrics(), ConstructionMetrics::default());
}
