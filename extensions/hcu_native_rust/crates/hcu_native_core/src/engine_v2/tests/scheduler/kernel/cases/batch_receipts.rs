use super::batch_formation::*;
use super::*;

pub(super) fn controller_batch_formation_delta() -> (SchedulerState, TransitionDelta) {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let formation = Kernel::step(&mut state).unwrap();
    state.revert_delta(&formation).unwrap();
    (state, formation)
}

pub(super) fn controller_batch_completion_delta() -> (SchedulerState, TransitionDelta) {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();
    let completion = Kernel::step(&mut state).unwrap();
    (state, completion)
}

pub(super) fn assert_apply_rejected_exactly(mut state: SchedulerState, delta: &TransitionDelta) {
    let signature = state.normalized_signature();
    assert!(state.apply_delta(delta).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

pub(super) fn assert_revert_rejected_exactly(mut state: SchedulerState, delta: &TransitionDelta) {
    let signature = state.normalized_signature();
    assert!(state.revert_delta(delta).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

#[test]
fn projected_batch_receipt_and_provenance_key_sets_are_exact_and_atomic() {
    let (state, formation) = controller_batch_formation_delta();

    let mut resource_only = formation.clone();
    resource_only
        .resource_operations
        .retain(|operation| operation.allocations().is_empty());
    resource_only.sequence = None;
    resource_only.queue_sequence = None;
    resource_only.scheduled.clear();
    resource_only.consumed.clear();
    resource_only.running.clear();
    resource_only.batch_formations.clear();
    assert_apply_rejected_exactly(controller_batch_formation_delta().0, &resource_only);

    let mut missing_receipt = formation.clone();
    missing_receipt
        .resource_operations
        .retain(|operation| operation.active_batch_receipt_edit_keys().is_empty());
    assert_apply_rejected_exactly(controller_batch_formation_delta().0, &missing_receipt);

    let scheduler_only = TransitionDelta {
        batch_formations: formation.batch_formations.clone(),
        ..TransitionDelta::default()
    };
    assert_apply_rejected_exactly(controller_batch_formation_delta().0, &scheduler_only);

    let mut valid = state;
    let before_formation = valid.normalized_signature();
    valid.apply_delta(&formation).unwrap();
    let formed = valid.normalized_signature();
    valid.revert_delta(&formation).unwrap();
    assert_eq!(valid.normalized_signature(), before_formation);
    valid.apply_delta(&formation).unwrap();
    assert_eq!(valid.normalized_signature(), formed);

    let mut completed = valid;
    let completion = Kernel::step(&mut completed).unwrap();
    let completed_signature = completed.normalized_signature();

    let mut orphan_restoration = completion.clone();
    orphan_restoration.batch_formations.clear();
    assert_revert_rejected_exactly(controller_batch_completion_delta().0, &orphan_restoration);

    let mut missing_restoration = completion.clone();
    missing_restoration
        .resource_operations
        .retain(|operation| operation.active_batch_receipt_edit_keys().is_empty());
    assert_revert_rejected_exactly(controller_batch_completion_delta().0, &missing_restoration);

    let provenance_restoration = TransitionDelta {
        batch_formations: completion.batch_formations.clone(),
        ..TransitionDelta::default()
    };
    assert_revert_rejected_exactly(
        controller_batch_completion_delta().0,
        &provenance_restoration,
    );

    let provenance_removal = TransitionDelta {
        batch_formations: completion.batch_formations.clone(),
        ..TransitionDelta::default()
    };
    let (mut formed_for_removal, removal) = controller_batch_completion_delta();
    formed_for_removal.revert_delta(&removal).unwrap();
    assert_apply_rejected_exactly(formed_for_removal, &provenance_removal);

    let (mut formed_for_receipt_removal, mut receipt_removal) = controller_batch_completion_delta();
    formed_for_receipt_removal
        .revert_delta(&receipt_removal)
        .unwrap();
    receipt_removal.batch_formations.clear();
    assert_apply_rejected_exactly(formed_for_receipt_removal, &receipt_removal);

    completed.revert_delta(&completion).unwrap();
    assert_eq!(completed.normalized_signature(), formed);
    completed.apply_delta(&completion).unwrap();
    assert_eq!(completed.normalized_signature(), completed_signature);
}

#[test]
fn projected_key_union_discovers_receipts_across_multiple_batch_servers() {
    let mut state = SchedulerState::default();
    for (controller, batch, id) in [
        (ResourceId(9), ResourceId(20), 1_u32),
        (ResourceId(10), ResourceId(21), 2_u32),
    ] {
        state
            .resources
            .insert_capacity(controller, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
        state
            .resources
            .insert_fixed_batch(batch, 4, DurationTick::ZERO, WorkAmount::new(1))
            .unwrap();
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(batch, CapacityVector::ZERO).with_batch(
                    crate::engine_v2::BatchDemand::new(CohortId(u64::from(controller.0))),
                ),
            ],
            99,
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
    let formation = Kernel::step(&mut state).unwrap();
    state.revert_delta(&formation).unwrap();
    let receipt_operations = formation
        .resource_operations
        .iter()
        .filter(|operation| !operation.active_batch_receipt_edit_keys().is_empty())
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(receipt_operations.len(), 2);
    let resource_only = TransitionDelta {
        boundary: formation.boundary,
        resource_operations: receipt_operations,
        ..TransitionDelta::default()
    };
    assert_apply_rejected_exactly(state, &resource_only);
}

#[test]
fn receipt_completion_events_reject_every_noncanonical_identity_atomically() {
    type Mutation = fn(&mut Vec<ScheduledEvent>);
    let mutations: [Mutation; 7] = [
        |events| events[0].key.phase = EventPhase::Arrival,
        |events| events[0].key.at = Tick::new(events[0].key.at.raw() + 1).unwrap(),
        |events| events[0].key.sequence = SequenceId(events[0].key.sequence.0 + 100),
        |events| events[0].payload = EventPayload::Complete(InstanceId(999)),
        |events| events[1].key.sequence = events[0].key.sequence,
        |events| events.swap(0, 1),
        |events| events[1] = events[0].clone(),
    ];

    for mutate in mutations {
        let mut loaded = formed_controller_batch(4, 2);
        let key = *loaded.batch_formations.0.keys().next().unwrap();
        mutate(
            &mut loaded
                .resources
                .active_batch_receipt_mut(key.resource, key.batch)
                .unwrap()
                .completion_events,
        );
        let signature = loaded.normalized_signature();
        assert!(loaded
            .assert_invariants("malformed-loaded-receipt-event")
            .is_err());
        assert!(loaded.apply_delta(&TransitionDelta::default()).is_err());
        assert_eq!(loaded.normalized_signature(), signature);

        let (state, mut apply) = controller_batch_formation_delta();
        let receipt = apply
            .resource_operations
            .iter_mut()
            .find_map(|operation| operation.active_batch_receipt_endpoint_mut(true))
            .unwrap();
        mutate(&mut receipt.completion_events);
        assert_apply_rejected_exactly(state, &apply);

        let (state, mut revert) = controller_batch_completion_delta();
        let receipt = revert
            .resource_operations
            .iter_mut()
            .find_map(|operation| operation.active_batch_receipt_endpoint_mut(false))
            .unwrap();
        mutate(&mut receipt.completion_events);
        assert_revert_rejected_exactly(state, &revert);
    }
}

#[test]
fn projected_batch_witness_forgeries_are_atomic() {
    type Mutation = fn(&mut BatchFormationWitness);
    let mutations: [Mutation; 7] = [
        |witness| witness.max_size += 1,
        |witness| {
            witness.evidence = BatchFormationEvidence::Capacity {
                eligible_count: u64::try_from(witness.eligible_members.len()).unwrap(),
                max_size: witness.max_size,
            }
        },
        |witness| witness.cost_function_version += 1,
        |witness| witness.cost_function_signature.push(0),
        |witness| witness.eligible_members.swap(0, 1),
        |witness| {
            witness.eligible_members[0].work =
                WorkAmount::new(witness.eligible_members[0].work.raw() + 1)
        },
        |witness| witness.completion_events[0].key.phase = EventPhase::Arrival,
    ];

    for mutate in mutations {
        let (state, mut apply) = controller_batch_formation_delta();
        let witness = apply
            .resource_operations
            .iter_mut()
            .find_map(|operation| operation.active_batch_witness_endpoint_mut(true))
            .unwrap();
        mutate(witness);
        assert_apply_rejected_exactly(state, &apply);

        let (state, mut revert) = controller_batch_completion_delta();
        let witness = revert
            .resource_operations
            .iter_mut()
            .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
            .unwrap();
        mutate(witness);
        assert_revert_rejected_exactly(state, &revert);
    }
}

#[test]
fn scheduler_completion_events_match_receipt_exactly_for_partial_and_final_completion() {
    let mut state = formed_controller_batch(4, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();

    let mut missing = formed_controller_batch(4, 2);
    assert!(missing.events.remove_exact(&receipt.completion_events[0]));
    assert!(missing.assert_invariants("missing-receipt-event").is_err());

    let mut extra = formed_controller_batch(4, 2);
    let mut extra_event = receipt.completion_events[0].clone();
    extra_event.key.sequence = extra.next_sequence;
    extra.next_sequence = SequenceId(extra.next_sequence.0 + 1);
    extra.events.push(extra_event);
    assert!(extra.assert_invariants("extra-receipt-event").is_err());

    let member = receipt.members[0].instance;
    let event = receipt.completion_events[0].clone();
    let before = state.normalized_signature();
    let before_now = state.now;
    let mut advance = TransitionDelta {
        time: Some(ValueChange::new(before_now, event.key.at)),
        resource_operations: vec![state.resources.plan_advance_to(event.key.at).unwrap()],
        accounting: AccountingDelta {
            elapsed: event.key.at.checked_duration_since(before_now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.apply_delta(&advance).unwrap();
    let mut completion = Kernel::plan_single_completion_for_test(&state, member).unwrap();
    completion.consumed.push(event.clone());
    state.apply_delta(&completion).unwrap();
    advance.merge(completion).unwrap();
    let partial = advance;
    let partial_signature = state.normalized_signature();
    assert!(state.batch_formations.0.contains_key(&key));
    let retained = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap();
    assert_eq!(retained.completion_events, receipt.completion_events);
    assert!(state
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .is_some());
    assert!(!state.events.contains(&event));
    assert!(state.events.contains(&receipt.completion_events[1]));
    state
        .assert_invariants("valid-partial-batch-completion")
        .unwrap();

    state.events.push(event.clone());
    assert!(state
        .assert_invariants("completed-member-retains-event")
        .is_err());
    assert!(state.events.remove_exact(&event));
    assert_eq!(state.normalized_signature(), partial_signature);

    state.revert_delta(&partial).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&partial).unwrap();
    assert_eq!(state.normalized_signature(), partial_signature);
}

#[test]
fn partial_receipt_rejects_unissued_consumed_sequence_atomically() {
    let mut state = formed_controller_batch(4, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let member = receipt.members[0].instance;
    let event = receipt.completion_events[0].clone();
    let before_now = state.now;
    let advance = TransitionDelta {
        time: Some(ValueChange::new(before_now, event.key.at)),
        resource_operations: vec![state.resources.plan_advance_to(event.key.at).unwrap()],
        accounting: AccountingDelta {
            elapsed: event.key.at.checked_duration_since(before_now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.apply_delta(&advance).unwrap();
    let mut completion = Kernel::plan_single_completion_for_test(&state, member).unwrap();
    completion.consumed.push(event);
    state.apply_delta(&completion).unwrap();

    let unissued = state.next_sequence;
    state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[0]
        .key
        .sequence = unissued;
    state
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[0]
        .key
        .sequence = unissued;
    state
        .batch_formations
        .0
        .get_mut(&key)
        .unwrap()
        .completion_sequences
        .insert(member, unissued);

    let signature = state.normalized_signature();
    assert!(state
        .assert_invariants("unissued-consumed-receipt-sequence")
        .is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

#[test]
fn active_batch_anchor_rejects_consumed_sequence_rewrite_atomically() {
    let mut state = formed_controller_batch(4, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let member = receipt.members[0].instance;
    let original = receipt.completion_events[0].clone();
    let reused = SequenceId(0);

    state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[0]
        .key
        .sequence = reused;
    state
        .resources
        .active_batch_anchor_mut(key.resource, key.batch)
        .unwrap()
        .events[0]
        .key
        .sequence = reused;
    state
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[0]
        .key
        .sequence = reused;
    state
        .batch_formations
        .0
        .get_mut(&key)
        .unwrap()
        .completion_sequences
        .insert(member, reused);
    assert!(state.events.remove_exact(&original));
    state.events.push(ScheduledEvent::new(
        original.key.at,
        reused,
        EventPayload::Complete(member),
    ));

    assert_loaded_rejected_atomically(&mut state, "reused-consumed-batch-sequence");
}

#[test]
fn loaded_batch_issuance_rejects_every_copy_rewritten_to_historical_sequence() {
    let mut state = formed_controller_batch(4, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let original = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .completion_events[0]
        .clone();
    let EventPayload::Complete(member) = original.payload else {
        panic!("expected batch completion event");
    };
    let issued = state.batch_completion_issuances.0[&key].clone();

    rewrite_retained_completion_sequence(&mut state, key, 0, SequenceId(0));
    state
        .batch_completion_anchors
        .0
        .get_mut(&key)
        .unwrap()
        .events[0]
        .key
        .sequence = SequenceId(0);
    assert!(state.events.remove_exact(&original));
    state.events.push(ScheduledEvent::new(
        original.key.at,
        SequenceId(0),
        EventPayload::Complete(member),
    ));

    assert_eq!(state.batch_completion_issuances.0[&key], issued);
    assert_loaded_rejected_atomically(&mut state, "rewritten-all-batch-completion-copies");
}

#[test]
fn loaded_batch_anchor_rejects_missing_extra_and_changed_authority_atomically() {
    let mut missing = formed_controller_batch(4, 2);
    let key = *missing.batch_formations.0.keys().next().unwrap();
    missing
        .resources
        .remove_active_batch_anchor(key.resource, key.batch)
        .unwrap();
    assert_loaded_rejected_atomically(&mut missing, "missing-batch-completion-anchor");

    let mut changed = formed_controller_batch(4, 2);
    let key = *changed.batch_formations.0.keys().next().unwrap();
    changed
        .resources
        .active_batch_anchor_mut(key.resource, key.batch)
        .unwrap()
        .events[0]
        .key
        .sequence = SequenceId(0);
    assert_loaded_rejected_atomically(&mut changed, "changed-batch-completion-anchor");

    let mut extra = formed_controller_batch(4, 2);
    let key = *extra.batch_formations.0.keys().next().unwrap();
    let mut anchor = extra
        .resources
        .active_batch_completion_anchor(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let extra_batch = crate::engine_v2::WindowId(key.batch.0 + 100);
    anchor.batch = extra_batch;
    assert!(extra
        .resources
        .insert_active_batch_anchor(key.resource, extra_batch, anchor));
    assert_loaded_rejected_atomically(&mut extra, "extra-batch-completion-anchor");

    let mut missing_scheduler = formed_controller_batch(4, 2);
    let key = *missing_scheduler.batch_formations.0.keys().next().unwrap();
    missing_scheduler.batch_completion_anchors.0.remove(&key);
    assert_loaded_rejected_atomically(
        &mut missing_scheduler,
        "missing-scheduler-completion-anchor",
    );

    let mut changed_scheduler = formed_controller_batch(4, 2);
    let key = *changed_scheduler.batch_formations.0.keys().next().unwrap();
    changed_scheduler
        .batch_completion_anchors
        .0
        .get_mut(&key)
        .unwrap()
        .events[0]
        .key
        .sequence = SequenceId(0);
    assert_loaded_rejected_atomically(
        &mut changed_scheduler,
        "changed-scheduler-completion-anchor",
    );
}

#[test]
fn partial_batch_anchor_rejects_consumed_historical_sequence_reuse() {
    let (mut state, partial, key) = partially_completed_controller_batch();
    assert_eq!(state.batch_completion_issuances.0.len(), 1);
    assert!(partial.batch_completion_issuances.is_empty());
    rewrite_retained_completion_sequence(&mut state, key, 0, SequenceId(0));
    assert_loaded_rejected_atomically(&mut state, "partial-reused-consumed-batch-sequence");
}

#[test]
fn unreferenced_final_completion_removes_issuance_and_round_trips_exactly() {
    let (mut completed, completion) = controller_batch_completion_delta();
    assert!(completed.batch_formations.0.is_empty());
    assert!(completed.batch_completion_issuances.0.is_empty());
    assert_eq!(
        completed.batch_completion_issuances,
        crate::engine_v2::BatchCompletionIssuanceStore::default()
    );
    assert_eq!(completion.batch_completion_issuances.len(), 1);
    let removed = completion.batch_completion_issuances[0]
        .before
        .as_ref()
        .unwrap()
        .clone();
    assert!(completion.batch_completion_issuances[0].after.is_none());

    let after = completed.normalized_signature();
    completed.revert_delta(&completion).unwrap();
    assert_eq!(completed.batch_completion_issuances.0.len(), 1);
    let before = completed.normalized_signature();
    completed.apply_delta(&completion).unwrap();
    assert_eq!(completed.normalized_signature(), after);
    assert_ne!(before, after);

    completed
        .batch_completion_issuances
        .0
        .insert(removed.key, removed);
    assert_loaded_rejected_atomically(&mut completed, "orphan-inactive-batch-issuance");

    let (mut stale, stale_completion) = controller_batch_completion_delta();
    let issued = stale_completion.batch_completion_issuances[0]
        .before
        .as_ref()
        .unwrap()
        .members[0]
        .event
        .clone();
    stale.events.push(issued);
    assert_loaded_rejected_atomically(&mut stale, "stale-completion-after-issuance-compaction");

    let (mut active, valid_completion) = controller_batch_completion_delta();
    active.revert_delta(&valid_completion).unwrap();
    let mut missing_removal = valid_completion.clone();
    missing_removal.batch_completion_issuances.clear();
    assert_apply_rejected_exactly(active, &missing_removal);

    let (completed, valid_completion) = controller_batch_completion_delta();
    let mut missing_restoration = valid_completion.clone();
    missing_restoration.batch_completion_issuances.clear();
    assert_revert_rejected_exactly(completed, &missing_restoration);
}

#[test]
fn formation_issuance_is_exactly_coupled_and_cannot_be_orphaned() {
    let mut loaded_missing = formed_controller_batch(4, 2);
    let key = *loaded_missing.batch_formations.0.keys().next().unwrap();
    loaded_missing.batch_completion_issuances.0.remove(&key);
    assert_loaded_rejected_atomically(&mut loaded_missing, "missing-active-batch-issuance");

    let (state, mut missing) = controller_batch_formation_delta();
    missing.batch_completion_issuances.clear();
    assert_apply_rejected_exactly(state, &missing);

    let (state, mut changed) = controller_batch_formation_delta();
    changed.batch_completion_issuances[0]
        .after
        .as_mut()
        .unwrap()
        .members[0]
        .logical
        .instance += 1;
    assert_apply_rejected_exactly(state, &changed);

    let (state, mut orphan) = controller_batch_formation_delta();
    orphan.batch_formations.clear();
    assert_apply_rejected_exactly(state, &orphan);
}

#[test]
fn projected_batch_anchor_rejects_missing_changed_and_rewritten_lifecycle_edits() {
    let (state, mut missing) = controller_batch_formation_delta();
    assert!(missing
        .resource_operations
        .iter_mut()
        .any(|operation| operation.drop_inserted_batch_anchor()));
    assert_apply_rejected_exactly(state, &missing);

    let (state, mut changed) = controller_batch_formation_delta();
    changed
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_anchor_endpoint_mut(true))
        .unwrap()
        .events[0]
        .key
        .sequence = SequenceId(0);
    assert_apply_rejected_exactly(state, &changed);

    let (mut state, mut rewritten) = controller_batch_final_completion_delta_with_fifo(2, 3);
    state.revert_delta(&rewritten).unwrap();
    rewritten
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.retain_removed_batch_anchor_mut())
        .unwrap()
        .events[0]
        .key
        .sequence = SequenceId(0);
    assert_apply_rejected_exactly(state, &rewritten);

    let (state, mut missing_scheduler) = controller_batch_formation_delta();
    missing_scheduler.batch_completion_anchors.clear();
    assert_apply_rejected_exactly(state, &missing_scheduler);

    let (state, mut changed_scheduler) = controller_batch_formation_delta();
    changed_scheduler.batch_completion_anchors[0]
        .after
        .as_mut()
        .unwrap()
        .events[0]
        .key
        .sequence = SequenceId(0);
    assert_apply_rejected_exactly(state, &changed_scheduler);
}

pub(super) fn rewrite_resource_delta_authority(
    delta: &mut TransitionDelta,
    applying: bool,
    sequence: SequenceId,
) {
    let provenance = delta
        .batch_formations
        .iter_mut()
        .find_map(|edit| {
            if applying {
                edit.after.as_mut()
            } else {
                edit.before.as_mut()
            }
        })
        .unwrap();
    let member = provenance.members[0];
    provenance.completion_sequences.insert(member, sequence);
    delta
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_receipt_endpoint_mut(applying))
        .unwrap()
        .completion_events[0]
        .key
        .sequence = sequence;
    delta
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(applying))
        .unwrap()
        .completion_events[0]
        .key
        .sequence = sequence;
    delta
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_anchor_endpoint_mut(applying))
        .unwrap()
        .events[0]
        .key
        .sequence = sequence;
    let scheduler_anchor = delta
        .batch_completion_anchors
        .iter_mut()
        .find_map(|edit| {
            if applying {
                edit.after.as_mut()
            } else {
                edit.before.as_mut()
            }
        })
        .unwrap();
    scheduler_anchor.events[0].key.sequence = sequence;
    let events = if applying {
        &mut delta.scheduled
    } else {
        &mut delta.consumed
    };
    events
        .iter_mut()
        .find(|event| event.payload == EventPayload::Complete(member))
        .unwrap()
        .key
        .sequence = sequence;
}

#[test]
fn scheduler_anchor_rejects_coherent_resource_history_rewrites_on_apply_and_revert() {
    let (state, mut apply) = controller_batch_formation_delta();
    rewrite_resource_delta_authority(&mut apply, true, SequenceId(0));
    assert_apply_rejected_exactly(state, &apply);

    let (state, mut revert) = controller_batch_completion_delta();
    rewrite_resource_delta_authority(&mut revert, false, SequenceId(0));
    assert_revert_rejected_exactly(state, &revert);
}

pub(super) fn rewrite_final_completion_delta_authority(
    delta: &mut TransitionDelta,
    member: InstanceId,
    index: usize,
    sequence: SequenceId,
) {
    delta
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_receipt_endpoint_mut(false))
        .unwrap()
        .completion_events[index]
        .key
        .sequence = sequence;
    delta
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
        .unwrap()
        .completion_events[index]
        .key
        .sequence = sequence;
    delta
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_anchor_endpoint_mut(false))
        .unwrap()
        .events[index]
        .key
        .sequence = sequence;
    delta
        .batch_formations
        .iter_mut()
        .find_map(|edit| edit.before.as_mut())
        .unwrap()
        .completion_sequences
        .insert(member, sequence);
    delta
        .batch_completion_anchors
        .iter_mut()
        .find_map(|edit| edit.before.as_mut())
        .unwrap()
        .events[index]
        .key
        .sequence = sequence;
    delta
        .consumed
        .iter_mut()
        .find(|event| event.payload == EventPayload::Complete(member))
        .unwrap()
        .key
        .sequence = sequence;
}

#[test]
fn final_completion_anchor_rejects_coordinated_apply_and_revert_rewrites() {
    let (mut active, mut apply) = controller_batch_final_completion_delta_with_fifo(2, 3);
    active.revert_delta(&apply).unwrap();
    let key = *active.batch_formations.0.keys().next().unwrap();
    let receipt = active
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let index = receipt.members.len() - 1;
    let member = receipt.members[index].instance;
    let original = receipt.completion_events[index].clone();
    rewrite_retained_completion_sequence(&mut active, key, index, SequenceId(0));
    assert!(active.events.remove_exact(&original));
    active.events.push(ScheduledEvent::new(
        original.key.at,
        SequenceId(0),
        EventPayload::Complete(member),
    ));
    rewrite_final_completion_delta_authority(&mut apply, member, index, SequenceId(0));
    assert_apply_rejected_exactly(active, &apply);

    let (completed, mut revert) = controller_batch_final_completion_delta_with_fifo(2, 3);
    let provenance = revert
        .batch_formations
        .iter()
        .find_map(|edit| edit.before.as_ref())
        .unwrap();
    let index = provenance.members.len() - 1;
    let member = provenance.members[index];
    rewrite_final_completion_delta_authority(&mut revert, member, index, SequenceId(0));
    assert_revert_rejected_exactly(completed, &revert);
}

pub(super) fn partially_completed_controller_batch() -> (
    SchedulerState,
    TransitionDelta,
    crate::engine_v2::BatchFormationKey,
) {
    let mut state = formed_controller_batch(4, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let member = receipt.members[0].instance;
    let event = receipt.completion_events[0].clone();
    let before_now = state.now;
    let mut advance = TransitionDelta {
        time: Some(ValueChange::new(before_now, event.key.at)),
        resource_operations: vec![state.resources.plan_advance_to(event.key.at).unwrap()],
        accounting: AccountingDelta {
            elapsed: event.key.at.checked_duration_since(before_now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.apply_delta(&advance).unwrap();
    let mut completion = Kernel::plan_single_completion_for_test(&state, member).unwrap();
    completion.consumed.push(event);
    state.apply_delta(&completion).unwrap();
    advance.merge(completion).unwrap();
    (state, advance, key)
}

pub(super) fn rewrite_retained_completion_sequence(
    state: &mut SchedulerState,
    key: crate::engine_v2::BatchFormationKey,
    index: usize,
    sequence: SequenceId,
) {
    let member = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .members[index]
        .instance;
    state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[index]
        .key
        .sequence = sequence;
    state
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap()
        .completion_events[index]
        .key
        .sequence = sequence;
    state
        .resources
        .active_batch_anchor_mut(key.resource, key.batch)
        .unwrap()
        .events[index]
        .key
        .sequence = sequence;
    state
        .batch_formations
        .0
        .get_mut(&key)
        .unwrap()
        .completion_sequences
        .insert(member, sequence);
    state
        .batch_completion_anchors
        .0
        .get_mut(&key)
        .unwrap()
        .events[index]
        .key
        .sequence = sequence;
}

pub(super) fn assert_loaded_rejected_atomically(state: &mut SchedulerState, label: &'static str) {
    let signature = state.normalized_signature();
    assert!(state.assert_invariants(label).is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

#[test]
fn active_receipt_sequence_roles_close_running_completed_and_unrelated_origins() {
    let mut running = formed_controller_batch(4, 2);
    let running_signature = running.normalized_signature();
    running
        .assert_invariants("running-receipt-frontier-aliases")
        .unwrap();
    running.apply_delta(&TransitionDelta::default()).unwrap();
    running.revert_delta(&TransitionDelta::default()).unwrap();
    assert_eq!(running.normalized_signature(), running_signature);

    let (mut frontier_collision, _, key) = partially_completed_controller_batch();
    let retained_sequence = frontier_collision
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .completion_events[0]
        .key
        .sequence;
    frontier_collision.events.push(ScheduledEvent::new(
        frontier_collision.now,
        retained_sequence,
        EventPayload::AccountingCheckpoint,
    ));
    assert_loaded_rejected_atomically(
        &mut frontier_collision,
        "receipt-sequence-collides-with-unrelated-frontier",
    );

    let (mut policy_collision, _, key) = partially_completed_controller_batch();
    let retained_sequence = policy_collision
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .completion_events[0]
        .key
        .sequence;
    fixtures::operation(
        &mut policy_collision,
        99,
        vec![ResourceDemand::new(
            ResourceId(9),
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        1,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    fixtures::queue(&mut policy_collision, 99, 99, 99, retained_sequence.0);
    assert_loaded_rejected_atomically(
        &mut policy_collision,
        "receipt-sequence-collides-with-ready-policy",
    );

    let (mut receipt_collision, _, key) = partially_completed_controller_batch();
    let other_sequence = receipt_collision
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .completion_events[1]
        .key
        .sequence;
    rewrite_retained_completion_sequence(&mut receipt_collision, key, 0, other_sequence);
    assert_loaded_rejected_atomically(&mut receipt_collision, "two-receipt-events-collide");
}

#[test]
fn projected_receipt_authority_sequences_reject_unissued_apply_and_revert() {
    let (state, mut apply) = controller_batch_formation_delta();
    let unissued = apply.sequence.as_ref().unwrap().after;
    let provenance = apply.batch_formations[0].after.as_mut().unwrap();
    let member = provenance.members[0];
    provenance.completion_sequences.insert(member, unissued);
    apply
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_receipt_endpoint_mut(true))
        .unwrap()
        .completion_events[0]
        .key
        .sequence = unissued;
    apply
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(true))
        .unwrap()
        .completion_events[0]
        .key
        .sequence = unissued;
    apply
        .scheduled
        .iter_mut()
        .find(|event| event.payload == EventPayload::Complete(member))
        .unwrap()
        .key
        .sequence = unissued;
    assert_apply_rejected_exactly(state, &apply);

    let (state, mut revert) = controller_batch_completion_delta();
    let unissued = state.next_sequence;
    let provenance = revert.batch_formations[0].before.as_mut().unwrap();
    let member = provenance.members[0];
    provenance.completion_sequences.insert(member, unissued);
    revert
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_receipt_endpoint_mut(false))
        .unwrap()
        .completion_events[0]
        .key
        .sequence = unissued;
    revert
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
        .unwrap()
        .completion_events[0]
        .key
        .sequence = unissued;
    revert
        .consumed
        .iter_mut()
        .find(|event| event.payload == EventPayload::Complete(member))
        .unwrap()
        .key
        .sequence = unissued;
    assert_revert_rejected_exactly(state, &revert);
}

#[test]
fn zero_duration_merged_batch_authority_is_created_and_removed_atomically() {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            2,
            DurationTick::new(10).unwrap(),
            WorkAmount::ZERO,
        )
        .unwrap();
    let batch_demand = ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
        .with_batch(crate::engine_v2::BatchDemand::new(CohortId(9)));
    for id in 1_u32..=2 {
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0)),
                batch_demand.clone(),
            ],
            99,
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
    let after = state.normalized_signature();
    assert!(state.batch_formations.0.is_empty());
    assert!(state.resources.active_batch_receipt_keys().is_empty());
    assert!(state.batch_completion_anchors.0.is_empty());
    assert!(state.batch_completion_issuances.0.is_empty());
    assert_eq!(merged.batch_completion_anchors.len(), 2);
    assert_eq!(merged.batch_completion_issuances.len(), 2);
    state
        .assert_invariants("zero-duration-merged-batch-authority")
        .unwrap();

    state.revert_delta(&merged).unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert!(state.batch_completion_issuances.0.is_empty());

    let mut rewritten_apply = merged.clone();
    rewrite_resource_delta_authority(&mut rewritten_apply, true, SequenceId(0));
    let before_rejection = state.normalized_signature();
    assert!(state.apply_delta(&rewritten_apply).is_err());
    assert_eq!(state.normalized_signature(), before_rejection);

    state.apply_delta(&merged).unwrap();
    assert_eq!(state.normalized_signature(), after);
    assert!(state.batch_completion_issuances.0.is_empty());

    let provenance = merged
        .batch_formations
        .iter()
        .find_map(|edit| edit.before.as_ref())
        .unwrap();
    let member = provenance.members[0];
    let mut rewritten_revert = merged.clone();
    rewrite_final_completion_delta_authority(&mut rewritten_revert, member, 0, SequenceId(0));
    let after_rejection = state.normalized_signature();
    assert!(state.revert_delta(&rewritten_revert).is_err());
    assert_eq!(state.normalized_signature(), after_rejection);
}
