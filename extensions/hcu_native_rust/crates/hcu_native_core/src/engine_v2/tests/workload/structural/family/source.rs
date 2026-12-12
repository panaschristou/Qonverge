use super::*;

#[test]
fn billion_member_insert_has_constant_resident_authority_and_exact_lookups() {
    let program = family_program();
    let family = descriptor(&program, 17, BILLION, 101, 211, 311);
    let key = StructuralFamilyKey::from_descriptor(family.descriptor());
    let mut state = state_for(program);

    state.apply_delta(&insert_delta(family.clone())).unwrap();

    assert_eq!(state.structural_families.len(), 1);
    assert_eq!(state.structural_families.get(&key), Some(&family));
    assert_eq!(state.structural_families.resident_cardinality(), 6);
    for offset in [0, BILLION / 2, BILLION - 1] {
        assert_eq!(
            state
                .structural_families
                .owner_of_instance(InstanceId(101 + offset)),
            Some(key)
        );
        assert_eq!(
            state
                .structural_families
                .owner_of_scheduler_sequence(SequenceId(211 + offset)),
            Some(key)
        );
        assert_eq!(
            state
                .structural_families
                .owner_of_public_sequence(SequenceId(311 + offset)),
            Some(key)
        );
    }
    assert!(state.instances.0.is_empty());
    assert!(state.ready.0.is_empty());
    assert!(state.running.0.is_empty());
}

#[test]
fn exact_member_locators_cover_boundaries_and_all_reserved_domains() {
    let program = family_program();
    let family = descriptor(&program, 17, 10, 101, 211, 311);
    let key = StructuralFamilyKey::from_descriptor(family.descriptor());
    let mut state = state_for(program);
    state.apply_delta(&insert_delta(family)).unwrap();

    for offset in [0, 4, 9] {
        let instance: StructuralMemberLocator = state
            .structural_families
            .locate_instance(InstanceId(101 + offset))
            .unwrap();
        let scheduler = state
            .structural_families
            .locate_scheduler_sequence(SequenceId(211 + offset))
            .unwrap();
        let public = state
            .structural_families
            .locate_public_sequence(SequenceId(311 + offset))
            .unwrap();

        assert_eq!(instance, scheduler);
        assert_eq!(scheduler, public);
        assert_eq!(instance.source(), key);
        assert_eq!(instance.descriptor_offset(), offset);
        assert_eq!(instance.ordinal().unwrap(), 17 + offset);
        assert_eq!(
            state
                .structural_families
                .owner_of_instance(InstanceId(101 + offset)),
            Some(key)
        );
    }

    for instance in [100, 111, 900] {
        assert_eq!(
            state
                .structural_families
                .locate_instance(InstanceId(instance)),
            None
        );
    }
    for sequence in [210, 221, 900] {
        assert_eq!(
            state
                .structural_families
                .locate_scheduler_sequence(SequenceId(sequence)),
            None
        );
    }
    for sequence in [310, 321, 900] {
        assert_eq!(
            state
                .structural_families
                .locate_public_sequence(SequenceId(sequence)),
            None
        );
    }
}

#[test]
fn source_without_public_range_has_no_public_locator() {
    let program = family_program();
    let family = descriptor_without_public(&program, 23, 4, 501, 601);
    let key = StructuralFamilyKey::from_descriptor(family.descriptor());
    let mut state = state_for(program);
    state.apply_delta(&insert_delta(family)).unwrap();

    let instance = state
        .structural_families
        .locate_instance(InstanceId(503))
        .unwrap();
    let scheduler = state
        .structural_families
        .locate_scheduler_sequence(SequenceId(603))
        .unwrap();
    assert_eq!(instance, scheduler);
    assert_eq!(instance.source(), key);
    assert_eq!(instance.descriptor_offset(), 2);
    assert_eq!(instance.ordinal().unwrap(), 25);
    for sequence in [601, 603, 604] {
        assert_eq!(
            state
                .structural_families
                .locate_public_sequence(SequenceId(sequence)),
            None
        );
        assert_eq!(
            state
                .structural_families
                .owner_of_public_sequence(SequenceId(sequence)),
            None
        );
    }
}

#[test]
fn small_and_billion_member_sources_have_identical_locator_footprints() {
    let program = family_program();
    let small = descriptor(&program, 0, 1, 100, 200, 300);
    let large = descriptor(&program, 17, BILLION, 1_000, 2_000, 3_000);
    let mut small_state = state_for(program.clone());
    let mut large_state = state_for(program);
    small_state.apply_delta(&insert_delta(small)).unwrap();
    large_state.apply_delta(&insert_delta(large)).unwrap();

    assert_eq!(small_state.structural_families.resident_cardinality(), 6);
    assert_eq!(large_state.structural_families.resident_cardinality(), 6);
    let (small_locator, small_queries) = small_state
        .structural_families
        .locate_instance_with_predecessor_queries_for_test(InstanceId(100));
    let (large_locator, large_queries) = large_state
        .structural_families
        .locate_instance_with_predecessor_queries_for_test(InstanceId(1_000 + BILLION - 1));
    assert_eq!(small_locator.unwrap().descriptor_offset(), 0);
    assert_eq!(large_locator.unwrap().descriptor_offset(), BILLION - 1);
    assert_eq!(small_queries, 1);
    assert_eq!(large_queries, 1);
}

#[test]
fn every_interval_domain_rejects_overlap_without_partial_mutation() {
    let program = family_program();
    let resident = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program.clone());
    state.apply_delta(&insert_delta(resident)).unwrap();

    let cases = [
        (
            descriptor(&program, 20, 10, 105, 400, 500),
            "instance interval overlaps",
        ),
        (
            descriptor(&program, 30, 10, 500, 205, 600),
            "scheduler sequence interval overlaps",
        ),
        (
            descriptor(&program, 40, 10, 600, 700, 305),
            "public sequence interval overlaps",
        ),
    ];
    for (family, needle) in cases {
        assert_rejected_without_mutation(&mut state, &insert_delta(family), needle);
    }
    assert_eq!(state.structural_families.len(), 1);
    assert_eq!(state.structural_families.resident_cardinality(), 6);
}

#[test]
fn transaction_local_overlap_and_stale_endpoints_reject_atomically() {
    let program = family_program();
    let first = descriptor(&program, 0, 10, 100, 200, 300);
    let overlapping = descriptor(&program, 20, 10, 105, 400, 500);
    let mut overlapping_delta = insert_delta(first.clone());
    overlapping_delta.merge(insert_delta(overlapping)).unwrap();
    let mut state = state_for(program.clone());
    assert_direct_family_rejected_without_mutation(
        &mut state,
        &overlapping_delta.structural_families,
        true,
        "instance interval overlaps",
    );

    assert_direct_family_rejected_without_mutation(
        &mut state,
        &remove_delta(first.clone()).structural_families,
        true,
        "endpoint",
    );
    state.apply_delta(&insert_delta(first.clone())).unwrap();
    assert_direct_family_rejected_without_mutation(
        &mut state,
        &insert_delta(first).structural_families,
        true,
        "endpoint",
    );
}

#[test]
fn public_structural_apply_rejects_stale_scalar_occupancy_before_alias_admission() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program);
    let scalar = RuntimeInstance {
        id: InstanceId(999),
        identity: LogicalOpId::new(JOB, LEAF, 50, 0, 0, 999),
        template: LEAF,
        status: InstanceStatus::Queued,
        remaining_work: WorkAmount::new(1),
    };
    state.instances.0.insert(scalar.id, scalar.clone());
    state.ready.0.insert(
        scalar.id,
        ReadyEntry::new(scalar.id, Tick::ZERO, SequenceId(1_000)),
    );
    state.rebuild_executable_indexes_for_setup();
    state.ready.0.get_mut(&scalar.id).unwrap().queue_sequence = SequenceId(205);
    let before = state.normalized_signature();

    let error = state.apply_delta(&insert_delta(family)).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("scalar sequence occupancy index diverges"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.structural_families.len(), 0);
}

#[test]
fn family_key_signature_and_range_corruption_are_rejected_atomically() {
    let program = family_program();
    let valid = descriptor(&program, 0, 10, 100, 200, 300);
    let other = descriptor(&program, 20, 10, 500, 600, 700);
    let mut state = state_for(program);

    let wrong_key = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit {
            key: StructuralFamilyKey::from_descriptor(other.descriptor()),
            before: None,
            after: Some(valid.clone()),
        }],
        ..TransitionDelta::default()
    };
    assert_rejected_without_mutation(&mut state, &wrong_key, "key disagrees");

    let mut bad_signature = valid.clone();
    bad_signature.corrupt_descriptor_signature_for_test();
    assert_rejected_without_mutation(&mut state, &insert_delta(bad_signature), "signature");

    let mut bad_range = valid;
    bad_range.replace_instances_for_test(InstanceRange::new(InstanceId(100), 9).unwrap());
    assert_rejected_without_mutation(&mut state, &insert_delta(bad_range), "ranges must match");
}

#[test]
fn derived_interval_index_corruption_is_detected_by_state_invariants() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let loaded_state = || {
        let mut state = state_for(program.clone());
        state.apply_delta(&insert_delta(family.clone())).unwrap();
        state
    };
    let authoritative_signature = loaded_state().normalized_signature();

    let mut instance = loaded_state();
    instance
        .structural_families
        .drop_instance_interval_for_test(family.descriptor().instances().first());
    let mut scheduler = loaded_state();
    scheduler
        .structural_families
        .drop_scheduler_sequence_interval_for_test(
            family.descriptor().scheduler_sequences().first(),
        );
    let mut public = loaded_state();
    public
        .structural_families
        .drop_public_sequence_interval_for_test(
            family.descriptor().public_sequences().unwrap().1.first(),
        );
    let mut instance_start = loaded_state();
    instance_start
        .structural_families
        .replace_instance_interval_start_for_test(
            family.descriptor().instances().first(),
            InstanceId(99),
        );
    let mut scheduler_start = loaded_state();
    scheduler_start
        .structural_families
        .replace_scheduler_sequence_interval_start_for_test(
            family.descriptor().scheduler_sequences().first(),
            SequenceId(199),
        );
    let mut public_start = loaded_state();
    public_start
        .structural_families
        .replace_public_sequence_interval_start_for_test(
            family.descriptor().public_sequences().unwrap().1.first(),
            SequenceId(299),
        );

    for (kind, needle, state) in [
        ("instance", "structural family instance index", instance),
        (
            "scheduler",
            "structural family scheduler sequence index",
            scheduler,
        ),
        ("public", "structural family public sequence index", public),
        (
            "instance-start",
            "structural family instance index",
            instance_start,
        ),
        (
            "scheduler-start",
            "structural family scheduler sequence index",
            scheduler_start,
        ),
        (
            "public-start",
            "structural family public sequence index",
            public_start,
        ),
    ] {
        assert_eq!(
            state.normalized_signature(),
            authoritative_signature,
            "derived {kind} index changed authoritative state"
        );
        let error = state
            .assert_invariants("structural-family-test")
            .unwrap_err();
        assert!(
            error.to_string().contains(needle),
            "unexpected invariant failure for {kind}: {error}"
        );
    }
}

#[test]
fn descriptor_requires_canonical_nonzero_public_source_authority() {
    let program = family_program();

    let wrong_source = try_descriptor(&program, 0, 10, 100, 200, ROOT, 300).unwrap_err();
    assert!(
        wrong_source.to_string().contains("canonical public source"),
        "unexpected descriptor rejection: {wrong_source}"
    );

    let zero_sequence = try_descriptor(&program, 0, 10, 100, 200, LEAF, 0).unwrap_err();
    assert!(
        zero_sequence.to_string().contains("nonzero"),
        "unexpected descriptor rejection: {zero_sequence}"
    );
}

#[test]
fn audits_and_family_removal_reject_direct_scalar_family_alias_corruption() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);

    let mut instance_alias = state_for(program.clone());
    instance_alias
        .apply_delta(&insert_delta(family.clone()))
        .unwrap();
    let family_member_work = instance_alias
        .program
        .executable_work_for_job_at(JOB, LEAF, 5)
        .unwrap();
    let member = RuntimeInstance {
        id: InstanceId(105),
        identity: LogicalOpId::new(JOB, LEAF, 5, 0, 0, 105),
        template: LEAF,
        status: InstanceStatus::Ready,
        remaining_work: family_member_work,
    };
    instance_alias.instances.0.insert(member.id, member);
    instance_alias.rebuild_executable_indexes_for_setup();
    let error = instance_alias
        .assert_invariants("structural-family-instance-alias-test")
        .unwrap_err();
    assert!(
        error.to_string().contains("scalar instance aliases"),
        "unexpected invariant failure: {error}"
    );
    assert_rejected_without_mutation(
        &mut instance_alias,
        &remove_delta(family.clone()),
        "exact fallback demotion or final witnessed retirement",
    );

    let mut scheduler_alias = state_for(program.clone());
    scheduler_alias
        .apply_delta(&insert_delta(family.clone()))
        .unwrap();
    let scalar_work = scheduler_alias
        .program
        .executable_work_for_job_at(JOB, LEAF, 50)
        .unwrap();
    let scalar = RuntimeInstance {
        id: InstanceId(999),
        identity: LogicalOpId::new(JOB, LEAF, 50, 0, 0, 999),
        template: LEAF,
        status: InstanceStatus::Ready,
        remaining_work: scalar_work,
    };
    scheduler_alias
        .instances
        .0
        .insert(scalar.id, scalar.clone());
    scheduler_alias.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(205),
        EventPayload::Complete(scalar.id),
    ));
    scheduler_alias.rebuild_executable_indexes_for_setup();
    let error = scheduler_alias
        .assert_invariants("structural-family-scheduler-alias-test")
        .unwrap_err();
    assert!(
        error.to_string().contains("scheduler sequence aliases"),
        "unexpected invariant failure: {error}"
    );
    assert_rejected_without_mutation(
        &mut scheduler_alias,
        &remove_delta(family.clone()),
        "exact fallback demotion or final witnessed retirement",
    );

    let mut public_alias = state_for(program);
    public_alias
        .apply_delta(&insert_delta(family.clone()))
        .unwrap();
    let scalar_work = public_alias
        .program
        .executable_work_for_job_at(JOB, LEAF, 50)
        .unwrap();
    let scalar = RuntimeInstance {
        id: InstanceId(999),
        identity: LogicalOpId::new(JOB, LEAF, 50, 0, 0, 999),
        template: LEAF,
        status: InstanceStatus::Queued,
        remaining_work: scalar_work,
    };
    public_alias.instances.0.insert(scalar.id, scalar.clone());
    public_alias.ready.0.insert(
        scalar.id,
        ReadyEntry::new(scalar.id, Tick::ZERO, SequenceId(1_000)).with_public_queue(
            QueueIdentity::source(&scalar, LEAF, Tick::ZERO, SequenceId(305)),
        ),
    );
    public_alias.rebuild_executable_indexes_for_setup();
    let error = public_alias
        .assert_invariants("structural-family-public-alias-test")
        .unwrap_err();
    assert!(
        error.to_string().contains("public sequence aliases"),
        "unexpected invariant failure: {error}"
    );
    assert_rejected_without_mutation(
        &mut public_alias,
        &remove_delta(family),
        "exact fallback demotion or final witnessed retirement",
    );
}
