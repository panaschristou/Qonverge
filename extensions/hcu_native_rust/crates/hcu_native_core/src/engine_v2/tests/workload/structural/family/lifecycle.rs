use super::*;

#[test]
fn family_ranges_require_reserved_sequence_frontiers_and_audits_detect_regression() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);

    let mut scheduler_unreserved = state_for(program.clone());
    scheduler_unreserved.next_sequence = SequenceId(209);
    assert_rejected_without_mutation(
        &mut scheduler_unreserved,
        &insert_delta(family.clone()),
        "scheduler sequence range exceeds its reserved frontier",
    );

    let mut public_unreserved = state_for(program.clone());
    public_unreserved.next_queue_sequence = SequenceId(309);
    assert_rejected_without_mutation(
        &mut public_unreserved,
        &insert_delta(family.clone()),
        "public sequence range exceeds its reserved frontier",
    );

    let mut state = state_for(program);
    state.apply_delta(&insert_delta(family)).unwrap();
    state.next_sequence = SequenceId(209);
    let error = state
        .assert_invariants("structural-family-frontier-test")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("scheduler sequence range exceeds its reserved frontier"),
        "unexpected invariant failure: {error}"
    );
}

#[test]
fn insert_revert_and_reapply_are_exact_and_standalone_removal_is_rejected() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let insert = insert_delta(family.clone());
    let remove = remove_delta(family);
    let mut state = state_for(program);
    let empty_signature = state.normalized_signature();

    state.apply_delta(&insert).unwrap();
    let loaded_signature = state.normalized_signature();
    assert_ne!(loaded_signature, empty_signature);

    state.revert_delta(&insert).unwrap();
    assert_eq!(state.normalized_signature(), empty_signature);
    state.apply_delta(&insert).unwrap();
    assert_eq!(state.normalized_signature(), loaded_signature);

    assert_rejected_without_mutation(
        &mut state,
        &remove,
        "family removal requires exact fallback demotion or final witnessed retirement",
    );
    assert_eq!(state.normalized_signature(), loaded_signature);
}

#[test]
fn billion_member_exact_fallback_demotion_is_bounded_and_reversible() {
    let program = family_program();
    let family = descriptor(&program, 17, BILLION, 101, 211, 311);
    let sealed_source = family.clone();
    let key = StructuralFamilyKey::from_descriptor(family.descriptor());
    let insert = insert_delta(family.clone());
    let demote = demote_delta(family);
    let mut state = state_for(program);

    state.apply_delta(&insert).unwrap();
    let certified_signature = state.normalized_signature();
    reset_structural_family_preflight_footprint();
    state.apply_delta(&demote).unwrap();
    let footprint = structural_family_preflight_footprint();
    let fallback_signature = state.normalized_signature();

    assert_ne!(fallback_signature, certified_signature);
    assert_eq!(state.structural_families.len(), 0);
    assert_eq!(state.structural_fallbacks.len(), 1);
    assert_eq!(state.structural_fallbacks.resident_cardinality(), 6);
    assert_eq!(state.structural_fallbacks.get(&key), Some(&sealed_source));
    assert_eq!(footprint.complete_store_validations, 0);
    assert_eq!(footprint.projected_store_clones, 0);
    for offset in [0, BILLION / 2, BILLION - 1] {
        assert_eq!(
            state
                .structural_fallbacks
                .owner_of_instance(InstanceId(101 + offset)),
            Some(key)
        );
        assert_eq!(
            state
                .structural_fallbacks
                .owner_of_scheduler_sequence(SequenceId(211 + offset)),
            Some(key)
        );
        assert_eq!(
            state
                .structural_fallbacks
                .owner_of_public_sequence(SequenceId(311 + offset)),
            Some(key)
        );
    }
    assert!(state.instances.0.is_empty());

    state.revert_delta(&demote).unwrap();
    assert_eq!(state.normalized_signature(), certified_signature);
    state.apply_delta(&demote).unwrap();
    assert_eq!(state.normalized_signature(), fallback_signature);
}

#[test]
fn fallback_demotion_requires_the_identical_sealed_source_envelope() {
    let program = family_program();
    let certified = descriptor(&program, 0, 10, 100, 200, 300);
    let key = StructuralFamilyKey::from_descriptor(certified.descriptor());
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let alternate_cursor = CursorId(FAMILY_CURSOR.0 + 1);
    let resealed = StructuralSourceEnvelope::new(
        &program,
        certified.descriptor().clone(),
        certified.completion().clone(),
        alternate_cursor,
        &CursorState::at_root(ROOT),
        &context,
    )
    .unwrap();
    assert_eq!(resealed.descriptor(), certified.descriptor());
    assert_ne!(resealed, certified);

    let mut state = state_for(program);
    state
        .cursors
        .0
        .insert(alternate_cursor, CursorState::at_root(ROOT));
    state.apply_delta(&insert_delta(certified.clone())).unwrap();
    let mismatched_transfer = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::remove(certified)],
        structural_fallbacks: vec![StructuralFallbackEdit::insert(resealed)],
        ..TransitionDelta::default()
    };

    assert_rejected_without_mutation(
        &mut state,
        &mismatched_transfer,
        "fallback insertion requires exact certified-family demotion",
    );
    assert!(state.structural_fallbacks.get(&key).is_none());
}

#[test]
fn fallback_cursor_dependency_index_is_audited_as_derived_authority() {
    let program = family_program();
    let source = descriptor(&program, 0, 10, 100, 200, 300);
    let key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let mut state = state_for(program);
    state.apply_delta(&insert_delta(source.clone())).unwrap();
    state.apply_delta(&demote_delta(source)).unwrap();
    let authoritative_signature = state.normalized_signature();

    state
        .structural_fallbacks
        .drop_cursor_dependency_for_test(FAMILY_CURSOR, &key);

    assert_eq!(state.normalized_signature(), authoritative_signature);
    let error = state
        .assert_invariants("fallback-cursor-dependency-corruption")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fallback cursor dependency index"),
        "unexpected invariant failure: {error}"
    );
}

#[test]
fn fallback_authority_rejects_standalone_and_swapped_descriptor_transfers() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let other = descriptor(&program, 20, 10, 500, 600, 700);
    let mut state = state_for(program.clone());
    state.apply_delta(&insert_delta(family.clone())).unwrap();

    let standalone = TransitionDelta {
        structural_fallbacks: vec![StructuralFallbackEdit::insert(family.clone())],
        ..TransitionDelta::default()
    };
    assert_rejected_without_mutation(
        &mut state,
        &standalone,
        "fallback insertion requires exact certified-family demotion",
    );

    let swapped = TransitionDelta {
        structural_families: vec![StructuralFamilyEdit::remove(family.clone())],
        structural_fallbacks: vec![StructuralFallbackEdit::insert(other.clone())],
        ..TransitionDelta::default()
    };
    assert_rejected_without_mutation(
        &mut state,
        &swapped,
        "fallback insertion requires exact certified-family demotion",
    );

    let mut reverse = state_for(program);
    reverse.apply_delta(&insert_delta(other.clone())).unwrap();
    reverse.apply_delta(&demote_delta(other)).unwrap();
    assert_revert_rejected_without_mutation(
        &mut reverse,
        &swapped,
        "fallback insertion requires exact certified-family demotion",
    );
}

#[test]
fn adjacent_family_intervals_have_exact_exclusive_ownership() {
    let program = family_program();
    let first = descriptor(&program, 0, 10, 100, 200, 300);
    let second = descriptor(&program, 10, 10, 110, 210, 310);
    let first_key = StructuralFamilyKey::from_descriptor(first.descriptor());
    let second_key = StructuralFamilyKey::from_descriptor(second.descriptor());
    let mut state = state_for(program);

    state.apply_delta(&insert_delta(first)).unwrap();
    state.apply_delta(&insert_delta(second)).unwrap();

    let first_final = state
        .structural_families
        .locate_instance(InstanceId(109))
        .unwrap();
    let second_first = state
        .structural_families
        .locate_instance(InstanceId(110))
        .unwrap();
    assert_eq!(first_final.source(), first_key);
    assert_eq!(first_final.descriptor_offset(), 9);
    assert_eq!(second_first.source(), second_key);
    assert_eq!(second_first.descriptor_offset(), 0);
    for (sequence, expected_source, expected_offset) in [(209, first_key, 9), (210, second_key, 0)]
    {
        let locator = state
            .structural_families
            .locate_scheduler_sequence(SequenceId(sequence))
            .unwrap();
        assert_eq!(locator.source(), expected_source);
        assert_eq!(locator.descriptor_offset(), expected_offset);
    }
    for (sequence, expected_source, expected_offset) in [(309, first_key, 9), (310, second_key, 0)]
    {
        let locator = state
            .structural_families
            .locate_public_sequence(SequenceId(sequence))
            .unwrap();
        assert_eq!(locator.source(), expected_source);
        assert_eq!(locator.descriptor_offset(), expected_offset);
    }

    for (value, expected) in [
        (100, Some(first_key)),
        (109, Some(first_key)),
        (110, Some(second_key)),
        (119, Some(second_key)),
        (120, None),
    ] {
        assert_eq!(
            state
                .structural_families
                .owner_of_instance(InstanceId(value)),
            expected
        );
    }
    for (value, expected) in [
        (200, Some(first_key)),
        (209, Some(first_key)),
        (210, Some(second_key)),
        (219, Some(second_key)),
        (220, None),
    ] {
        assert_eq!(
            state
                .structural_families
                .owner_of_scheduler_sequence(SequenceId(value)),
            expected
        );
    }
    for (value, expected) in [
        (300, Some(first_key)),
        (309, Some(first_key)),
        (310, Some(second_key)),
        (319, Some(second_key)),
        (320, None),
    ] {
        assert_eq!(
            state
                .structural_families
                .owner_of_public_sequence(SequenceId(value)),
            expected
        );
    }
}

#[test]
fn independent_family_insert_deltas_merge_and_round_trip_transactionally() {
    let program = family_program();
    let first = descriptor(&program, 0, 10, 100, 200, 300);
    let second = descriptor(&program, 10, 10, 110, 210, 310);
    let duplicate = insert_delta(first.clone());
    let mut merged = insert_delta(first);
    merged.merge(insert_delta(second)).unwrap();
    let before_duplicate = merged.clone();
    let error = merged.merge(duplicate).unwrap_err();
    assert!(error
        .to_string()
        .contains("noncontiguous structural family edit chain"));
    assert_eq!(merged, before_duplicate);

    let mut state = state_for(program);
    let empty = state.normalized_signature();
    state.apply_delta(&merged).unwrap();
    let loaded = state.normalized_signature();
    assert_eq!(state.structural_families.len(), 2);
    state.revert_delta(&merged).unwrap();
    assert_eq!(state.normalized_signature(), empty);
    state.apply_delta(&merged).unwrap();
    assert_eq!(state.normalized_signature(), loaded);
}

#[test]
fn structural_administration_uses_bounded_scalar_range_probes() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut small = state_for(program.clone());
    let small_footprint = apply_family_with_scheduler_footprint(&mut small, family.clone());

    let mut padded = state_for(program);
    let work = padded
        .program
        .executable_work_for_job_at(JOB, LEAF, 0)
        .unwrap();
    for offset in 0..512_u64 {
        let id = InstanceId(10_000 + offset);
        let runtime = RuntimeInstance {
            id,
            identity: LogicalOpId::new(JOB, LEAF, offset, 0, 0, id.0),
            template: LEAF,
            status: InstanceStatus::Queued,
            remaining_work: work,
        };
        padded.instances.0.insert(id, runtime.clone());
        padded.ready.0.insert(
            id,
            ReadyEntry::new(id, Tick::ZERO, SequenceId(20_000 + offset)).with_public_queue(
                QueueIdentity::source(&runtime, LEAF, Tick::ZERO, SequenceId(30_000 + offset)),
            ),
        );
        padded.events.push(ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(40_000 + offset),
            EventPayload::Arrive(JobId(10_000 + i64::try_from(offset).unwrap())),
        ));
    }
    padded.rebuild_executable_indexes_for_setup();
    let padded_footprint = apply_family_with_scheduler_footprint(&mut padded, family);

    assert_eq!(padded_footprint, small_footprint);
    assert_eq!(small_footprint.structural_family_preflights, 1);
    assert_eq!(small_footprint.generic_delta_preflights, 0);
    assert_eq!(small_footprint.full_invariant_entries, 0);
    assert_eq!(small_footprint.projected_invariant_entries, 0);
    assert_eq!(small_footprint.sequence_domain_entries, 0);
    assert_eq!(small_footprint.event_store_visits, 0);
    assert_eq!(small_footprint.instance_store_visits, 0);
    assert_eq!(small_footprint.ready_store_visits, 0);
    assert_eq!(small_footprint.running_store_visits, 0);
    assert_eq!(small_footprint.ownership_store_visits, 0);
    assert_eq!(small_footprint.instance_range_probes, 1);
    assert_eq!(small_footprint.event_sequence_range_probes, 1);
    assert_eq!(small_footprint.scheduler_sequence_range_probes, 1);
    assert_eq!(small_footprint.public_sequence_range_probes, 1);
}
