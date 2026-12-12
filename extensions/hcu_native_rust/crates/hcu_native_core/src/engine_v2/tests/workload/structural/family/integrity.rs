use super::*;

#[test]
fn replacement_transaction_removes_all_endpoints_before_inserting() {
    let program = family_program();
    let left = descriptor(&program, 40, 10, 90, 190, 290);
    let before = descriptor(&program, 0, 10, 100, 200, 300);
    let after = descriptor(&program, 20, 10, 100, 200, 300);
    let right = descriptor(&program, 60, 10, 110, 210, 310);
    let left_key = StructuralFamilyKey::from_descriptor(left.descriptor());
    let after_key = StructuralFamilyKey::from_descriptor(after.descriptor());
    let right_key = StructuralFamilyKey::from_descriptor(right.descriptor());
    let mut state = state_for(program);
    let mut initial = insert_delta(left.clone());
    initial.merge(insert_delta(before.clone())).unwrap();
    initial.merge(insert_delta(right.clone())).unwrap();
    state.apply_delta(&initial).unwrap();
    let before_signature = state.normalized_signature();
    let replacement = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![
            StructuralFamilyEdit::insert(after.clone()),
            StructuralFamilyEdit::remove(before.clone()),
        ],
        ..TransitionDelta::default()
    };

    apply_family_edits_direct(&mut state, &replacement.structural_families, true).unwrap();
    let after_signature = state.normalized_signature();
    assert_ne!(after_signature, before_signature);
    assert_eq!(
        state.structural_families.owner_of_instance(InstanceId(105)),
        Some(after_key)
    );
    assert_eq!(
        state.structural_families.owner_of_instance(InstanceId(99)),
        Some(left_key)
    );
    assert_eq!(
        state.structural_families.owner_of_instance(InstanceId(110)),
        Some(right_key)
    );
    assert_eq!(state.structural_families.len(), 3);

    apply_family_edits_direct(&mut state, &replacement.structural_families, false).unwrap();
    assert_eq!(state.normalized_signature(), before_signature);
    apply_family_edits_direct(&mut state, &replacement.structural_families, true).unwrap();
    assert_eq!(state.normalized_signature(), after_signature);
}

#[test]
fn touched_preflight_ignores_unrelated_index_corruption_but_audit_detects_it() {
    let program = family_program();
    let touched = descriptor(&program, 0, 10, 100, 200, 300);
    let unrelated = descriptor(&program, 20, 10, 500, 600, 700);
    let mut initial = insert_delta(touched.clone());
    initial.merge(insert_delta(unrelated.clone())).unwrap();
    let mut state = state_for(program);
    state.apply_delta(&initial).unwrap();
    state
        .structural_families
        .replace_instance_interval_start_for_test(
            unrelated.descriptor().instances().first(),
            InstanceId(499),
        );

    apply_family_edits_direct(&mut state, &remove_delta(touched).structural_families, true)
        .unwrap();

    let error = state
        .assert_invariants("unrelated-structural-index-corruption")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("structural family instance index"),
        "unexpected invariant failure: {error}"
    );
}

#[test]
fn touched_preflight_rejects_touched_interval_corruption_atomically() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program);
    state.apply_delta(&insert_delta(family.clone())).unwrap();
    state
        .structural_families
        .replace_instance_interval_start_for_test(
            family.descriptor().instances().first(),
            InstanceId(99),
        );
    let before = state.normalized_signature();

    let error =
        apply_family_edits_direct(&mut state, &remove_delta(family).structural_families, true)
            .unwrap_err();

    assert!(
        error.to_string().contains("instance index is stale"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn family_fast_path_rejects_diagnostic_overflow_before_mutation() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program);
    state
        .diagnostics
        .boundary_reasons
        .insert(BoundaryReason::Materialization, u64::MAX);
    let before = state.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();

    let error = state.apply_delta(&insert_delta(family)).unwrap_err();

    assert!(
        error.to_string().contains("diagnostics boundary"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.structural_families.len(), 0);
}

#[test]
fn family_fast_path_rejects_missing_revert_diagnostic_before_mutation() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let key = StructuralFamilyKey::from_descriptor(family.descriptor());
    let delta = insert_delta(family.clone());
    let mut state = state_for(program);
    state.apply_delta(&delta).unwrap();
    state
        .diagnostics
        .boundary_reasons
        .remove(&BoundaryReason::Materialization);
    let before = state.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();

    let error = state.revert_delta(&delta).unwrap_err();

    assert!(
        error.to_string().contains("missing boundary diagnostic"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert_eq!(state.structural_families.get(&key), Some(&family));
}

#[test]
fn bounded_family_preflight_footprint_is_independent_of_unrelated_population() {
    let program = family_program();
    let left = descriptor(&program, 0, 10, 100, 200, 300);
    let target = descriptor(&program, 10, 10, 110, 210, 310);
    let right = descriptor(&program, 20, 10, 120, 220, 320);
    let populated_state = |unrelated: u64| {
        let mut state = state_for(program.clone());
        let mut initial = insert_delta(left.clone());
        initial.merge(insert_delta(right.clone())).unwrap();
        for index in 0..unrelated {
            let start = 1_000 + index * 10;
            initial
                .merge(insert_delta(descriptor(
                    &program,
                    start,
                    10,
                    10_000 + index * 10,
                    20_000 + index * 10,
                    30_000 + index * 10,
                )))
                .unwrap();
        }
        state.apply_delta(&initial).unwrap();
        state
    };
    let mut small = populated_state(0);
    let mut crowded = populated_state(64);

    reset_structural_family_preflight_footprint();
    small.apply_delta(&insert_delta(target.clone())).unwrap();
    let small_footprint = structural_family_preflight_footprint();
    reset_structural_family_preflight_footprint();
    crowded.apply_delta(&insert_delta(target)).unwrap();
    let crowded_footprint = structural_family_preflight_footprint();

    assert_eq!(small_footprint, crowded_footprint);
    assert_eq!(small_footprint.complete_store_validations, 0);
    assert_eq!(small_footprint.projected_store_clones, 0);
    assert_eq!(small_footprint.endpoint_checks, 1);
    assert_eq!(small_footprint.source_validations, 1);
    assert_eq!(small_footprint.interval_neighbor_visits, 6);
}

#[test]
fn existing_scalar_instance_alias_is_rejected() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program);
    let family_member_work = state
        .program
        .executable_work_for_job_at(JOB, LEAF, 5)
        .unwrap();
    let instance = RuntimeInstance {
        id: InstanceId(105),
        identity: LogicalOpId::new(JOB, LEAF, 5, 0, 0, 105),
        template: LEAF,
        status: InstanceStatus::Ready,
        remaining_work: family_member_work,
    };
    state.instances.0.insert(instance.id, instance);
    state.rebuild_executable_indexes_for_setup();

    assert_rejected_without_mutation(
        &mut state,
        &insert_delta(family),
        "aliases a scalar instance",
    );
}

#[test]
fn completed_scalar_instance_without_retirement_authority_is_rejected() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program);
    let instance = RuntimeInstance {
        id: InstanceId(105),
        identity: LogicalOpId::new(JOB, LEAF, 5, 0, 0, 105),
        template: LEAF,
        status: InstanceStatus::Completed,
        remaining_work: WorkAmount::ZERO,
    };
    state.instances.0.insert(instance.id, instance);
    state.rebuild_executable_indexes_for_setup();

    assert_rejected_without_mutation(
        &mut state,
        &insert_delta(family),
        "aliases a scalar instance",
    );
}

#[test]
fn resident_family_rejects_later_scalar_instance_and_sequence_aliases() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let mut state = state_for(program);
    state.apply_delta(&insert_delta(family)).unwrap();
    let family_member_work = state
        .program
        .executable_work_for_job_at(JOB, LEAF, 5)
        .unwrap();

    let family_member = RuntimeInstance {
        id: InstanceId(105),
        identity: LogicalOpId::new(JOB, LEAF, 5, 0, 0, 105),
        template: LEAF,
        status: InstanceStatus::Ready,
        remaining_work: family_member_work,
    };
    let scalar_alias = TransitionDelta {
        instances: vec![InstanceEdit {
            instance: family_member.id,
            before: None,
            after: Some(family_member),
        }],
        ..TransitionDelta::default()
    };
    assert_rejected_without_mutation(&mut state, &scalar_alias, "aliases a structural family");

    let scalar_work = state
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
    state.instances.0.insert(scalar.id, scalar.clone());
    state.rebuild_executable_indexes_for_setup();
    let mut queued = scalar.clone();
    queued.status = InstanceStatus::Queued;

    let scheduler_alias = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(205), SequenceId(206))),
        instances: vec![InstanceEdit {
            instance: scalar.id,
            before: Some(scalar.clone()),
            after: Some(queued.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: scalar.id,
            before: None,
            after: Some(ReadyEntry::new(scalar.id, Tick::ZERO, SequenceId(205))),
        }],
        ..TransitionDelta::default()
    };
    assert_rejected_without_mutation(
        &mut state,
        &scheduler_alias,
        "scheduler sequence aliases a structural family",
    );

    let public_alias = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(1_000), SequenceId(1_001))),
        queue_sequence: Some(ValueChange::new(SequenceId(305), SequenceId(306))),
        instances: vec![InstanceEdit {
            instance: scalar.id,
            before: Some(scalar.clone()),
            after: Some(queued),
        }],
        ready: vec![ReadyEdit {
            instance: scalar.id,
            before: None,
            after: Some(
                ReadyEntry::new(scalar.id, Tick::ZERO, SequenceId(1_000)).with_public_queue(
                    QueueIdentity::source(&scalar, LEAF, Tick::ZERO, SequenceId(305)),
                ),
            ),
        }],
        ..TransitionDelta::default()
    };
    assert_rejected_without_mutation(
        &mut state,
        &public_alias,
        "public sequence aliases a structural family",
    );
}

#[test]
fn family_administration_cannot_encode_progress_scalar_fallback_witness_or_cursor_edits() {
    let program = family_program();
    let family = descriptor(&program, 0, 10, 100, 200, 300);
    let edit = StructuralFamilyEdit::insert(family);
    let event = ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Complete(InstanceId(999)),
    );
    let cases = [
        TransitionDelta {
            structural_families: vec![edit.clone()],
            time: Some(ValueChange::new(Tick::ZERO, Tick::ZERO)),
            ..TransitionDelta::default()
        },
        TransitionDelta {
            structural_families: vec![edit.clone()],
            instances: vec![InstanceEdit {
                instance: InstanceId(999),
                before: None,
                after: None,
            }],
            ..TransitionDelta::default()
        },
        TransitionDelta {
            structural_families: vec![edit.clone()],
            scheduled: vec![event.clone()],
            ..TransitionDelta::default()
        },
        TransitionDelta {
            structural_families: vec![edit.clone()],
            consumed: vec![event],
            ..TransitionDelta::default()
        },
        TransitionDelta {
            structural_families: vec![edit],
            cursors: vec![CursorEdit {
                cursor: CursorId(999),
                before: None,
                after: None,
            }],
            ..TransitionDelta::default()
        },
    ];
    let mut state = state_for(program);
    for delta in cases {
        assert_rejected_without_mutation(&mut state, &delta, "administrative-only");
    }
}

#[test]
fn passive_family_module_exposes_no_lifecycle_motion_api() -> Result<(), EngineV2Error> {
    let source = include_str!("../../../../workload/structural/family/mod.rs");
    for forbidden in [
        "fn advance",
        "fn consume",
        "fn promote",
        "fn dispatch",
        "fn retire",
    ] {
        assert!(!source.contains(forbidden), "forbidden API: {forbidden}");
    }
    Ok(())
}
