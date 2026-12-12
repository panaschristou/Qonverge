use super::batch_formation::*;
use super::batch_receipts::assert_loaded_rejected_atomically;
use super::*;

pub(super) fn retained_state_before_older_witness_final_completion(
) -> (SchedulerState, TransitionDelta) {
    let (mut state, earlier, _later) = retained_inactive_issuance_state();
    let receipt = state
        .resources
        .active_batch_receipt(earlier.resource, earlier.batch)
        .unwrap()
        .unwrap()
        .clone();
    let mut partial =
        Kernel::plan_single_completion_for_test(&state, receipt.members[0].instance).unwrap();
    partial.consumed.push(receipt.completion_events[0].clone());
    state.apply_delta(&partial).unwrap();
    let mut final_completion =
        Kernel::plan_single_completion_for_test(&state, receipt.members[1].instance).unwrap();
    final_completion
        .consumed
        .push(receipt.completion_events[1].clone());
    (state, final_completion)
}

pub(super) fn legacy_selected_member_dependency(
    state: &SchedulerState,
    witness: BatchFormationKey,
) -> (BatchCompletionDependencyKey, BatchCompletionDependency) {
    let issued = state.batch_completion_issuances.0[&witness].members[0].clone();
    let key = BatchCompletionDependencyKey::new(witness, 0, issued.member.allocation);
    (
        key,
        BatchCompletionDependency {
            key,
            member: issued.member,
            logical: issued.logical,
            event: issued.event,
        },
    )
}

#[test]
fn malformed_legacy_dependency_cannot_be_laundered_by_projected_removal() {
    let (mut state, mut final_completion) = retained_state_before_older_witness_final_completion();
    let witness = *state.batch_formations.0.keys().next().unwrap();
    let (key, mut dependency) = legacy_selected_member_dependency(&state, witness);
    dependency.member.work = WorkAmount::new(u128::MAX);
    state
        .batch_completion_dependencies
        .0
        .insert(key, dependency.clone());
    final_completion
        .batch_completion_dependencies
        .push(BatchCompletionDependencyEdit {
            key,
            before: Some(dependency),
            after: None,
        });
    let before = state.normalized_signature();
    assert!(state.apply_delta(&final_completion).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn legacy_dependency_authority_rejects_a_live_sequence_collision() {
    let (mut state, earlier, _) = retained_inactive_issuance_state();
    let (key, dependency) = legacy_selected_member_dependency(&state, earlier);
    state
        .batch_completion_dependencies
        .0
        .insert(key, dependency);
    assert_loaded_rejected_atomically(&mut state, "legacy-dependency-live-sequence-collision");
}

#[test]
fn legacy_dependency_rejects_wrong_key_and_member_facts() {
    let (mut wrong_key, earlier, _) = retained_inactive_issuance_state();
    let (key, mut dependency) = legacy_selected_member_dependency(&wrong_key, earlier);
    dependency.key.witness_index = 1;
    wrong_key
        .batch_completion_dependencies
        .0
        .insert(key, dependency);
    assert_loaded_rejected_atomically(&mut wrong_key, "wrong-completion-dependency-key");

    let (mut wrong_member, earlier, _) = retained_inactive_issuance_state();
    let (key, mut dependency) = legacy_selected_member_dependency(&wrong_member, earlier);
    dependency.member.work = WorkAmount::new(u128::MAX);
    wrong_member
        .batch_completion_dependencies
        .0
        .insert(key, dependency);
    assert_loaded_rejected_atomically(&mut wrong_member, "wrong-completion-dependency-member");
}

#[test]
fn formation_and_issuance_removal_round_trip_without_dependencies() {
    let (mut state, final_completion) = retained_state_before_older_witness_final_completion();
    let before = state.normalized_signature();
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert!(final_completion.batch_completion_dependencies.is_empty());
    state.apply_delta(&final_completion).unwrap();
    let after = state.normalized_signature();
    assert!(state.batch_completion_dependencies.0.is_empty());
    state.revert_delta(&final_completion).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&final_completion).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn overlapping_same_group_selected_prefix_batches_round_trip_without_dependencies() {
    let mut state = queued_overlapping_same_group_batch_state();
    let before = state.normalized_signature();
    let formations = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    assert_eq!(state.resources.active_batch_receipt_keys().len(), 2);
    assert!(state.batch_completion_dependencies.0.is_empty());
    state
        .assert_invariants("overlapping-same-group-selected-prefix-lifecycle")
        .unwrap();
    state.revert_delta(&formations).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&formations).unwrap();
    assert_eq!(state.normalized_signature(), after);

    let keys = state.batch_formations.0.keys().copied().collect::<Vec<_>>();
    let earlier = keys[0];
    let later = keys[1];
    let later_receipt = state
        .resources
        .active_batch_receipt(later.resource, later.batch)
        .unwrap()
        .unwrap()
        .clone();
    let completion_at = later_receipt.completion_events[0].key.at;
    let advance = TransitionDelta {
        time: Some(ValueChange::new(state.now, completion_at)),
        resource_operations: vec![state.resources.plan_advance_to(completion_at).unwrap()],
        accounting: AccountingDelta {
            elapsed: completion_at.checked_duration_since(state.now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.apply_delta(&advance).unwrap();

    let mut partial =
        Kernel::plan_single_completion_for_test(&state, later_receipt.members[0].instance).unwrap();
    partial
        .consumed
        .push(later_receipt.completion_events[0].clone());
    state.apply_delta(&partial).unwrap();
    assert!(state.batch_formations.0.contains_key(&earlier));
    assert!(state.batch_formations.0.contains_key(&later));
    state
        .assert_invariants("overlapping-selected-prefix-later-batch-partial")
        .unwrap();

    let before_final = state.normalized_signature();
    let mut final_completion =
        Kernel::plan_single_completion_for_test(&state, later_receipt.members[1].instance).unwrap();
    final_completion
        .consumed
        .push(later_receipt.completion_events[1].clone());
    state.apply_delta(&final_completion).unwrap();
    assert!(state.batch_formations.0.contains_key(&earlier));
    assert!(!state.batch_formations.0.contains_key(&later));
    assert!(!state.batch_completion_issuances.0.contains_key(&later));
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert!(final_completion.batch_completion_dependencies.is_empty());
    state
        .assert_invariants("overlapping-selected-prefix-later-batch-final")
        .unwrap();
    let after_final = state.normalized_signature();
    state.revert_delta(&final_completion).unwrap();
    assert_eq!(state.normalized_signature(), before_final);

    state.apply_delta(&final_completion).unwrap();
    assert_eq!(state.normalized_signature(), after_final);

    let earlier_receipt = state
        .resources
        .active_batch_receipt(earlier.resource, earlier.batch)
        .unwrap()
        .unwrap()
        .clone();
    for (index, member) in earlier_receipt.members.iter().enumerate() {
        let before_completion = state.normalized_signature();
        let mut completion =
            Kernel::plan_single_completion_for_test(&state, member.instance).unwrap();
        completion
            .consumed
            .push(earlier_receipt.completion_events[index].clone());
        state.apply_delta(&completion).unwrap();
        if index + 1 == earlier_receipt.members.len() {
            assert!(state.batch_completion_issuances.0.is_empty());
            assert!(state.batch_completion_dependencies.0.is_empty());
            assert_eq!(completion.batch_completion_issuances.len(), 1);
            assert!(completion.batch_completion_dependencies.is_empty());
            let after_completion = state.normalized_signature();
            state.revert_delta(&completion).unwrap();
            assert_eq!(state.normalized_signature(), before_completion);
            assert_eq!(state.batch_completion_issuances.0.len(), 1);
            state.apply_delta(&completion).unwrap();
            assert_eq!(state.normalized_signature(), after_completion);
        }
    }
}

#[test]
fn selected_prefix_issuances_collect_when_each_formation_closes() {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(3, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            1,
            DurationTick::new(10).unwrap(),
            WorkAmount::new(10),
        )
        .unwrap();
    for id in 1_u32..=3 {
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
                    .with_batch(crate::engine_v2::BatchDemand::new(CohortId(999))),
            ],
            10,
            ResourceClass::DqcCtrl,
            CandidateClass::Batch,
        );
        fixtures::queue(
            &mut state,
            u64::from(id),
            i64::from(id),
            id,
            u64::from(id - 1),
        );
    }
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();
    let keys = state.batch_formations.0.keys().copied().collect::<Vec<_>>();
    assert_eq!(keys.len(), 3);
    assert_eq!(state.batch_completion_issuances.0.len(), 3);
    assert!(state.batch_completion_dependencies.0.is_empty());
    let receipts = keys
        .iter()
        .map(|key| {
            state
                .resources
                .active_batch_receipt(key.resource, key.batch)
                .unwrap()
                .unwrap()
                .clone()
        })
        .collect::<Vec<_>>();
    let completion_at = receipts[0].completion_events[0].key.at;
    state
        .apply_delta(&TransitionDelta {
            time: Some(ValueChange::new(state.now, completion_at)),
            resource_operations: vec![state.resources.plan_advance_to(completion_at).unwrap()],
            accounting: AccountingDelta {
                elapsed: completion_at.checked_duration_since(state.now).unwrap(),
                ..AccountingDelta::default()
            },
            ..TransitionDelta::default()
        })
        .unwrap();

    let complete = |state: &mut SchedulerState, receipt: &ActiveBatchReceipt| {
        let mut delta =
            Kernel::plan_single_completion_for_test(state, receipt.members[0].instance).unwrap();
        delta.consumed.push(receipt.completion_events[0].clone());
        state.apply_delta(&delta).unwrap();
        delta
    };

    let before_latest = state.normalized_signature();
    let latest_completion = complete(&mut state, &receipts[2]);
    assert_eq!(latest_completion.batch_completion_issuances.len(), 1);
    assert_eq!(latest_completion.batch_completion_issuances[0].key, keys[2]);
    assert!(latest_completion.batch_completion_dependencies.is_empty());
    assert_eq!(state.batch_completion_issuances.0.len(), 2);
    assert!(state.batch_completion_dependencies.0.is_empty());
    state.revert_delta(&latest_completion).unwrap();
    assert_eq!(state.normalized_signature(), before_latest);
    state.apply_delta(&latest_completion).unwrap();

    let earliest_completion = complete(&mut state, &receipts[0]);
    assert_eq!(earliest_completion.batch_completion_issuances.len(), 1);
    assert_eq!(
        earliest_completion.batch_completion_issuances[0].key,
        keys[0]
    );
    assert!(earliest_completion.batch_completion_dependencies.is_empty());
    assert_eq!(state.batch_completion_issuances.0.len(), 1);
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert!(state.batch_completion_issuances.0.contains_key(&keys[1]));

    let before_last = state.normalized_signature();
    let last_completion = complete(&mut state, &receipts[1]);
    assert_eq!(last_completion.batch_completion_issuances.len(), 1);
    assert_eq!(last_completion.batch_completion_issuances[0].key, keys[1]);
    assert!(last_completion.batch_completion_dependencies.is_empty());
    assert!(state.batch_completion_issuances.0.is_empty());
    assert!(state.batch_completion_dependencies.0.is_empty());
    let after_last = state.normalized_signature();
    state.revert_delta(&last_completion).unwrap();
    assert_eq!(state.normalized_signature(), before_last);
    assert_eq!(state.batch_completion_issuances.0.len(), 1);
    assert!(state.batch_completion_dependencies.0.is_empty());
    state.apply_delta(&last_completion).unwrap();
    assert_eq!(state.normalized_signature(), after_last);
}

#[test]
fn cross_resource_selected_prefix_issuances_collect_atomically() {
    let mut state = SchedulerState::default();
    for (controller, batch) in [
        (ResourceId(9), ResourceId(20)),
        (ResourceId(10), ResourceId(21)),
    ] {
        state
            .resources
            .insert_capacity(controller, CapacityVector::new(2, 0, 0, 0, 0))
            .unwrap();
        state
            .resources
            .insert_fixed_batch(
                batch,
                1,
                DurationTick::new(10).unwrap(),
                WorkAmount::new(10),
            )
            .unwrap();
    }
    for (id, controller, batch) in [
        (1_u32, ResourceId(9), ResourceId(20)),
        (2_u32, ResourceId(9), ResourceId(20)),
        (3_u32, ResourceId(10), ResourceId(21)),
        (4_u32, ResourceId(10), ResourceId(21)),
    ] {
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(batch, CapacityVector::ZERO)
                    .with_batch(crate::engine_v2::BatchDemand::new(CohortId(999))),
            ],
            10,
            ResourceClass::DqcCtrl,
            CandidateClass::Batch,
        );
        fixtures::queue(
            &mut state,
            u64::from(id),
            i64::from(id),
            id,
            u64::from(id - 1),
        );
    }
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();
    assert_eq!(state.batch_formations.0.len(), 4);
    assert_eq!(state.batch_completion_issuances.0.len(), 4);
    assert!(state.batch_completion_dependencies.0.is_empty());
    let later_keys = state
        .batch_formations
        .0
        .keys()
        .filter(|key| key.batch == crate::engine_v2::WindowId(1))
        .copied()
        .collect::<Vec<_>>();
    let later_receipts = later_keys
        .iter()
        .map(|key| {
            state
                .resources
                .active_batch_receipt(key.resource, key.batch)
                .unwrap()
                .unwrap()
                .clone()
        })
        .collect::<Vec<_>>();
    let completion_at = later_receipts[0].completion_events[0].key.at;
    state
        .apply_delta(&TransitionDelta {
            time: Some(ValueChange::new(state.now, completion_at)),
            resource_operations: vec![state.resources.plan_advance_to(completion_at).unwrap()],
            accounting: AccountingDelta {
                elapsed: completion_at.checked_duration_since(state.now).unwrap(),
                ..AccountingDelta::default()
            },
            ..TransitionDelta::default()
        })
        .unwrap();
    for receipt in later_receipts {
        let mut completion =
            Kernel::plan_single_completion_for_test(&state, receipt.members[0].instance).unwrap();
        completion
            .consumed
            .push(receipt.completion_events[0].clone());
        state.apply_delta(&completion).unwrap();
    }
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert_eq!(state.batch_completion_issuances.0.len(), 2);
    let before = state.normalized_signature();

    let completion = Kernel::step(&mut state).unwrap();
    assert!(state.batch_formations.0.is_empty());
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert!(state.batch_completion_issuances.0.is_empty());
    assert!(completion.batch_completion_dependencies.is_empty());
    assert_eq!(completion.batch_completion_issuances.len(), 2);
    let after = state.normalized_signature();
    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert_eq!(state.batch_completion_issuances.0.len(), 2);
    state.apply_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn zero_duration_overlapping_selected_prefix_issuance_round_trips_in_one_merged_delta() {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_event_driven_additive_batch(ResourceId(20), 1, DurationTick::new(10).unwrap())
        .unwrap();
    for id in 1_u32..=2 {
        let work = if id == 1 {
            WorkAmount::new(10)
        } else {
            WorkAmount::ZERO
        };
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
                    .with_batch(crate::engine_v2::BatchDemand::new(CohortId(999)).with_work(work)),
            ],
            10,
            ResourceClass::DqcCtrl,
            CandidateClass::Batch,
        );
        fixtures::queue(
            &mut state,
            u64::from(id),
            i64::from(id),
            id,
            u64::from(id - 1),
        );
    }
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let before = state.normalized_signature();
    let merged = Kernel::step(&mut state).unwrap();
    assert_eq!(state.batch_formations.0.len(), 1);
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert_eq!(state.batch_completion_issuances.0.len(), 1);
    assert!(merged.batch_completion_dependencies.is_empty());
    assert_eq!(merged.batch_completion_issuances.len(), 3);
    let retained = state.normalized_signature();
    state.revert_delta(&merged).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&merged).unwrap();
    assert_eq!(state.normalized_signature(), retained);

    let completion = Kernel::step(&mut state).unwrap();
    assert!(state.batch_formations.0.is_empty());
    assert!(state.batch_completion_dependencies.0.is_empty());
    assert!(state.batch_completion_issuances.0.is_empty());
    assert!(completion.batch_completion_dependencies.is_empty());
    assert_eq!(completion.batch_completion_issuances.len(), 1);
    let after = state.normalized_signature();
    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), retained);
    state.apply_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn simultaneous_cross_resource_final_completion_garbage_collects_both_issuances() {
    let mut state = SchedulerState::default();
    for (controller, batch) in [
        (ResourceId(9), ResourceId(20)),
        (ResourceId(10), ResourceId(21)),
    ] {
        state
            .resources
            .insert_capacity(controller, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
        state
            .resources
            .insert_fixed_batch(
                batch,
                1,
                DurationTick::new(10).unwrap(),
                WorkAmount::new(10),
            )
            .unwrap();
    }
    for (id, controller, batch) in [
        (1_u32, ResourceId(9), ResourceId(20)),
        (2_u32, ResourceId(10), ResourceId(21)),
    ] {
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(batch, CapacityVector::ZERO)
                    .with_batch(crate::engine_v2::BatchDemand::new(CohortId(999))),
            ],
            10,
            ResourceClass::DqcCtrl,
            CandidateClass::Batch,
        );
        fixtures::queue(
            &mut state,
            u64::from(id),
            i64::from(id),
            id,
            u64::from(id - 1),
        );
    }
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();
    assert_eq!(state.batch_completion_issuances.0.len(), 2);
    let before = state.normalized_signature();

    let completion = Kernel::step(&mut state).unwrap();
    assert!(state.batch_formations.0.is_empty());
    assert!(state.batch_completion_issuances.0.is_empty());
    assert_eq!(completion.batch_completion_issuances.len(), 2);
    let after = state.normalized_signature();
    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.batch_completion_issuances.0.len(), 2);
    state.apply_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn batch_witness_closure_round_trips_selected_prefix_and_exact_aggregate() {
    let mut state = formed_controller_batch(2, 3);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let completion_at = receipt.completion_events[0].key.at;
    let advance = TransitionDelta {
        time: Some(ValueChange::new(state.now, completion_at)),
        resource_operations: vec![state.resources.plan_advance_to(completion_at).unwrap()],
        accounting: AccountingDelta {
            elapsed: completion_at.checked_duration_since(state.now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.apply_delta(&advance).unwrap();

    let before_partial = state.normalized_signature();
    let mut partial =
        Kernel::plan_single_completion_for_test(&state, receipt.members[0].instance).unwrap();
    partial.consumed.push(receipt.completion_events[0].clone());
    state.apply_delta(&partial).unwrap();
    let after_partial = state.normalized_signature();
    assert!(state.batch_formations.0.contains_key(&key));
    state
        .assert_invariants("partial-batch-witness-closure-with-selected-prefix")
        .unwrap();
    state.revert_delta(&partial).unwrap();
    assert_eq!(state.normalized_signature(), before_partial);
    state.apply_delta(&partial).unwrap();
    assert_eq!(state.normalized_signature(), after_partial);

    let mut final_completion =
        Kernel::plan_single_completion_for_test(&state, receipt.members[1].instance).unwrap();
    final_completion
        .consumed
        .push(receipt.completion_events[1].clone());
    state.apply_delta(&final_completion).unwrap();
    let after_final = state.normalized_signature();
    assert!(!state.batch_formations.0.contains_key(&key));
    assert!(state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .is_none());
    state.revert_delta(&final_completion).unwrap();
    assert_eq!(state.normalized_signature(), after_partial);
    state.apply_delta(&final_completion).unwrap();
    assert_eq!(state.normalized_signature(), after_final);
}

#[test]
fn loaded_receipt_rejects_noncanonical_completion_phase() {
    let mut state = formed_controller_batch(4, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[0]
        .key
        .phase = EventPhase::Arrival;

    assert!(state
        .assert_invariants("noncanonical-receipt-completion-phase")
        .is_err());
}

#[test]
fn loaded_receipt_rejects_rewritten_exact_capacity_count() {
    let mut state = formed_controller_batch(2, 3);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap();
    let BatchFormationEvidence::Capacity {
        eligible_count,
        max_size: _,
    } = &mut receipt.evidence
    else {
        panic!("expected capacity formation evidence");
    };
    *eligible_count += 1;
    let BatchFormationEvidence::Capacity {
        eligible_count,
        max_size: _,
    } = &mut state.batch_formations.0.get_mut(&key).unwrap().evidence
    else {
        panic!("expected capacity provenance evidence");
    };
    *eligible_count += 1;

    assert!(state
        .assert_invariants("rewritten-exact-capacity-count")
        .is_err());
}

#[test]
fn loaded_batch_rejects_coordinated_nonleader_reordering() {
    let mut state = formed_controller_batch(4, 3);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap();
    receipt.members.swap(1, 2);
    receipt.completion_events.swap(1, 2);
    let provenance = state.batch_formations.0.get_mut(&key).unwrap();
    provenance.members.swap(1, 2);
    provenance.member_allocations.swap(1, 2);

    assert!(state
        .assert_invariants("coordinated-nonleader-reordering")
        .is_err());
}

#[test]
fn loaded_batch_requires_independent_exact_formation_witness() {
    let mut missing = formed_controller_batch(4, 3);
    let key = *missing.batch_formations.0.keys().next().unwrap();
    missing
        .resources
        .remove_active_batch_witness(key.resource, key.batch)
        .unwrap();
    let signature = missing.normalized_signature();
    assert!(missing.assert_invariants("missing-batch-witness").is_err());
    assert!(missing.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(missing.normalized_signature(), signature);
    assert!(missing.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(missing.normalized_signature(), signature);

    let mut coordinated = formed_controller_batch(2, 3);
    let key = *coordinated.batch_formations.0.keys().next().unwrap();
    let BatchFormationEvidence::Capacity { eligible_count, .. } = &mut coordinated
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .evidence
    else {
        panic!("expected capacity receipt evidence");
    };
    *eligible_count += 1;
    let BatchFormationEvidence::Capacity { eligible_count, .. } = &mut coordinated
        .batch_formations
        .0
        .get_mut(&key)
        .unwrap()
        .evidence
    else {
        panic!("expected capacity provenance evidence");
    };
    *eligible_count += 1;
    let BatchFormationEvidence::Capacity { eligible_count, .. } = &mut coordinated
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap()
        .evidence
    else {
        panic!("expected capacity witness evidence");
    };
    *eligible_count += 1;
    assert!(coordinated
        .assert_invariants("coordinated-inexact-batch-witness")
        .is_err());
}

#[test]
fn projected_apply_rejects_receipt_only_formation_effect() {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let formation = Kernel::step(&mut state).unwrap();
    state.revert_delta(&formation).unwrap();
    let orphan = TransitionDelta {
        boundary: formation.boundary,
        resource_operations: vec![formation
            .resource_operations
            .iter()
            .find(|operation| !operation.active_batch_receipt_edit_keys().is_empty())
            .unwrap()
            .clone()],
        ..TransitionDelta::default()
    };
    let signature = state.normalized_signature();

    assert!(state.apply_delta(&orphan).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

#[test]
fn projected_apply_rejects_orphan_resource_receipt_atomically() {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let formation = Kernel::step(&mut state).unwrap();
    state.revert_delta(&formation).unwrap();

    let mut orphan = formation.clone();
    orphan
        .resource_operations
        .retain(|operation| operation.allocations().is_empty());
    orphan.sequence = None;
    orphan.queue_sequence = None;
    orphan.scheduled.clear();
    orphan.consumed.clear();
    orphan.running.clear();
    orphan.batch_formations.clear();

    let before = state.normalized_signature();
    assert!(state.apply_delta(&orphan).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn loaded_receipt_rejects_noncompletion_event_phase_atomically() {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();
    let key = *state.batch_formations.0.keys().next().unwrap();
    state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[0]
        .key
        .phase = crate::engine_v2::EventPhase::Arrival;

    let before = state.normalized_signature();
    assert!(state
        .assert_invariants("loaded-receipt-event-phase")
        .is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), before);
}
