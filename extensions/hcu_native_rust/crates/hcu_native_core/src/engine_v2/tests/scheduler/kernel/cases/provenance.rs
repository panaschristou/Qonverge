use super::batch_formation::*;
use super::batch_receipts::*;
use super::lifecycle::timeout_state_with_issued_token;
use super::*;

pub(super) fn active_transfer_state() -> (SchedulerState, TransitionDelta, AllocationId) {
    let mut state = fixtures::two_hop_transfer_program();
    let delta = Kernel::step(&mut state).unwrap();
    let allocation = state.running.0.values().next().unwrap().allocations[0].id;
    (state, delta, allocation)
}

#[test]
fn route_records_reject_every_noncanonical_loaded_shape_atomically() {
    for mutation in [
        RouteRecordTestMutation::SwapPath,
        RouteRecordTestMutation::DuplicateFirstLink,
        RouteRecordTestMutation::WrongSource,
        RouteRecordTestMutation::WrongDestination,
        RouteRecordTestMutation::WrongReservation,
        RouteRecordTestMutation::WrongDuration,
        RouteRecordTestMutation::WrongCompletion,
        RouteRecordTestMutation::WrongTopologyVersion,
        RouteRecordTestMutation::WrongAggregate,
    ] {
        let (mut state, _, allocation) = active_transfer_state();
        assert!(state
            .resources
            .mutate_route_record_for_test(allocation, mutation));
        assert_loaded_rejected_atomically(&mut state, "noncanonical-loaded-route-record");
    }

    let (mut wrong_payload, _, _) = active_transfer_state();
    let NodeTemplate::Transfer(mut transfer) = wrong_payload
        .program
        .template(TemplateId(1))
        .unwrap()
        .clone()
    else {
        panic!("expected transfer template");
    };
    transfer.payload_bytes += 1;
    wrong_payload
        .program
        .replace(TemplateId(1), NodeTemplate::Transfer(transfer))
        .unwrap();
    assert_loaded_rejected_atomically(&mut wrong_payload, "route-payload-template-divergence");
}

#[test]
fn route_record_apply_and_revert_endpoints_use_the_loaded_canonical_rule() {
    for mutation in [
        RouteRecordTestMutation::SwapPath,
        RouteRecordTestMutation::DuplicateFirstLink,
        RouteRecordTestMutation::WrongSource,
        RouteRecordTestMutation::WrongDestination,
        RouteRecordTestMutation::WrongReservation,
        RouteRecordTestMutation::WrongDuration,
        RouteRecordTestMutation::WrongCompletion,
        RouteRecordTestMutation::WrongTopologyVersion,
        RouteRecordTestMutation::WrongAggregate,
    ] {
        let (mut apply_state, valid, _) = active_transfer_state();
        apply_state.revert_delta(&valid).unwrap();
        let mut malformed_apply = valid.clone();
        assert!(malformed_apply
            .resource_operations
            .iter_mut()
            .any(|operation| operation.mutate_route_endpoint_for_test(true, mutation)));
        assert_apply_rejected_exactly(apply_state, &malformed_apply);

        let (revert_state, mut malformed_revert) = completed_transfer_delta();
        revert_state
            .assert_invariants("valid-current-route-revert-matrix")
            .unwrap();
        assert!(malformed_revert
            .resource_operations
            .iter_mut()
            .any(|operation| operation.mutate_route_endpoint_for_test(false, mutation)));
        assert_revert_rejected_exactly(revert_state, &malformed_revert);
    }
}

#[test]
fn cohort_ownership_rejects_a_coherently_relocated_secondary_allocation() {
    let device = ResourceId(1);
    let cohort_resource = ResourceId(2);
    let wrong_resource = ResourceId(3);
    let ownership = crate::engine_v2::OwnershipTemplate::DqcCohort {
        device,
        cohort: CohortId(7),
        qubits: 4,
    };
    let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, ownership)]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    state
        .resources
        .insert_cohort_batch(cohort_resource, device)
        .unwrap();
    state
        .resources
        .insert_cohort_batch(wrong_resource, ResourceId(99))
        .unwrap();
    state
        .register_dqc_cohort_resource(device, cohort_resource)
        .unwrap();
    Kernel::step(&mut state).unwrap();

    let record = state.ownerships.0.values().next().unwrap();
    let secondary = record.allocations[1].id;
    assert!(state
        .resources
        .relocate_batch_allocation_for_test(secondary, wrong_resource));
    state.ownerships.0.values_mut().next().unwrap().allocations[1].resource = wrong_resource;
    assert_loaded_rejected_atomically(&mut state, "relocated-cohort-ownership-allocation");
}

#[derive(Clone, Copy, Debug)]
enum OwnershipBundleMutation {
    Missing,
    Extra,
    Reordered,
    WrongResource,
    WrongDevice,
    WrongCompatibility,
    WrongCapacity,
    WrongLane,
}

pub(super) fn ownership_bundle_case(
    template: crate::engine_v2::OwnershipTemplate,
) -> (SchedulerState, TransitionDelta) {
    let device = template.device();
    let mut state = fixtures::dqc_ownership_case(&[(1, 0, 5, template.clone())]);
    match template {
        crate::engine_v2::OwnershipTemplate::DqcPartition { .. } => state
            .resources
            .insert_partitioned(
                device,
                vec![crate::engine_v2::PartitionSpec::new(
                    crate::engine_v2::LaneId(0),
                    CapacityVector::new(0, 0, 0, 0, 10),
                )],
                1,
            )
            .unwrap(),
        crate::engine_v2::OwnershipTemplate::DqcCohort { .. } => {
            state
                .resources
                .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
                .unwrap();
            state
                .resources
                .insert_cohort_batch(ResourceId(2), device)
                .unwrap();
            state
                .register_dqc_cohort_resource(device, ResourceId(2))
                .unwrap();
        }
        _ => state
            .resources
            .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
            .unwrap(),
    }
    state
        .resources
        .insert_capacity(ResourceId(50), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let delta = Kernel::step(&mut state).unwrap();
    (state, delta)
}

pub(super) fn ownership_release_case(
    template: crate::engine_v2::OwnershipTemplate,
) -> (SchedulerState, TransitionDelta) {
    let (mut state, _) = ownership_bundle_case(template);
    for _ in 0..16 {
        let delta = Kernel::step(&mut state).unwrap();
        if delta
            .ownerships
            .iter()
            .any(|edit| edit.before.is_some() && edit.after.is_none())
        {
            return (state, delta);
        }
    }
    panic!("ownership fixture did not reach release within the focused bound");
}

fn mutate_ownership_bundle(
    record: &mut crate::engine_v2::OwnershipRecord,
    mutation: OwnershipBundleMutation,
) {
    match mutation {
        OwnershipBundleMutation::Missing => {
            record.allocations.pop();
        }
        OwnershipBundleMutation::Extra => {
            record.allocations.push(record.allocations[0].clone());
        }
        OwnershipBundleMutation::Reordered => record.allocations.swap(0, 1),
        OwnershipBundleMutation::WrongResource => record.allocations[0].resource = ResourceId(99),
        OwnershipBundleMutation::WrongDevice => {
            record.template = record.template.with_device(ResourceId(99))
        }
        OwnershipBundleMutation::WrongCompatibility => {
            let crate::engine_v2::OwnershipTemplate::DqcCohort { cohort, .. } =
                &mut record.template
            else {
                panic!("compatibility mutation requires cohort ownership");
            };
            cohort.0 += 1;
        }
        OwnershipBundleMutation::WrongCapacity => {
            record.allocations[0].capacity = CapacityVector::ZERO
        }
        OwnershipBundleMutation::WrongLane => {
            record.allocations[0].lane = if record.allocations[0].lane.is_some() {
                None
            } else {
                Some(crate::engine_v2::LaneId(9))
            }
        }
    }
}

#[test]
fn every_dqc_mode_closes_exact_ownership_bundles_on_load_apply_and_revert() {
    let device = ResourceId(1);
    let modes = [
        crate::engine_v2::OwnershipTemplate::DqcExclusive { device, qubits: 4 },
        crate::engine_v2::OwnershipTemplate::DqcCohort {
            device,
            cohort: CohortId(7),
            qubits: 4,
        },
        crate::engine_v2::OwnershipTemplate::DqcMultiprogrammed { device, qubits: 4 },
        crate::engine_v2::OwnershipTemplate::DqcPartition { device, qubits: 4 },
    ];
    for mode in modes {
        let mut mutations = vec![
            OwnershipBundleMutation::Missing,
            OwnershipBundleMutation::Extra,
            OwnershipBundleMutation::WrongResource,
            OwnershipBundleMutation::WrongDevice,
            OwnershipBundleMutation::WrongCapacity,
            OwnershipBundleMutation::WrongLane,
        ];
        if matches!(mode, crate::engine_v2::OwnershipTemplate::DqcCohort { .. }) {
            mutations.extend([
                OwnershipBundleMutation::Reordered,
                OwnershipBundleMutation::WrongCompatibility,
            ]);
        }
        for mutation in mutations {
            let (mut loaded, _) = ownership_bundle_case(mode.clone());
            mutate_ownership_bundle(loaded.ownerships.0.values_mut().next().unwrap(), mutation);
            assert_loaded_rejected_atomically(&mut loaded, "malformed-loaded-ownership-bundle");

            let (mut applied, valid) = ownership_bundle_case(mode.clone());
            applied.revert_delta(&valid).unwrap();
            let mut malformed_apply = valid.clone();
            mutate_ownership_bundle(
                malformed_apply.ownerships[0].after.as_mut().unwrap(),
                mutation,
            );
            assert_apply_rejected_exactly(applied, &malformed_apply);

            let (revert_state, mut malformed_revert) = ownership_release_case(mode.clone());
            revert_state
                .assert_invariants("valid-current-ownership-revert-matrix")
                .unwrap();
            mutate_ownership_bundle(
                malformed_revert.ownerships[0].before.as_mut().unwrap(),
                mutation,
            );
            assert_revert_rejected_exactly(revert_state, &malformed_revert);
        }

        let (mut coherent_extra, _) = ownership_bundle_case(mode);
        let owner = coherent_extra
            .ownerships
            .0
            .values()
            .next()
            .unwrap()
            .owner_instance;
        let operation = coherent_extra
            .resources
            .plan_admit_atomic(
                owner,
                &[ResourceDemand::new(
                    ResourceId(50),
                    CapacityVector::new(1, 0, 0, 0, 0),
                )],
                coherent_extra.now,
            )
            .unwrap();
        let extra = operation.allocations()[0].clone();
        coherent_extra
            .resources
            .apply_bundle_operation(&operation)
            .unwrap();
        coherent_extra
            .ownerships
            .0
            .values_mut()
            .next()
            .unwrap()
            .allocations
            .push(extra);
        coherent_extra.ownership_allocation_count += 1;
        assert_loaded_rejected_atomically(&mut coherent_extra, "coherent-extra-ownership");
    }
}

#[test]
fn partition_lane_truth_rejects_coherent_loaded_apply_and_revert_forgeries() {
    let mode = crate::engine_v2::OwnershipTemplate::DqcPartition {
        device: ResourceId(1),
        qubits: 4,
    };

    let (mut loaded, _) = ownership_bundle_case(mode.clone());
    let allocation = loaded.ownerships.0.values().next().unwrap().allocations[0].id;
    assert!(loaded
        .resources
        .mutate_partitioned_lane_for_test(allocation, crate::engine_v2::LaneId(9)));
    loaded.ownerships.0.values_mut().next().unwrap().allocations[0].lane =
        Some(crate::engine_v2::LaneId(9));
    assert_loaded_rejected_atomically(&mut loaded, "coherent-loaded-partition-lane-forgery");

    let (mut apply_state, valid_apply) = ownership_bundle_case(mode.clone());
    apply_state.revert_delta(&valid_apply).unwrap();
    let mut malformed_apply = valid_apply;
    let forged = malformed_apply
        .resource_operations
        .iter_mut()
        .find_map(|operation| {
            operation.mutate_partitioned_lane_endpoint_for_test(true, crate::engine_v2::LaneId(9))
        })
        .unwrap();
    let ownership = malformed_apply.ownerships[0].after.as_mut().unwrap();
    assert_eq!(ownership.allocations[0].id, forged);
    ownership.allocations[0].lane = Some(crate::engine_v2::LaneId(9));
    assert_apply_rejected_exactly(apply_state, &malformed_apply);

    let (revert_state, valid_revert) = ownership_release_case(mode);
    revert_state
        .assert_invariants("valid-current-partition-lane-revert")
        .unwrap();
    let mut malformed_revert = valid_revert;
    let forged = malformed_revert
        .resource_operations
        .iter_mut()
        .find_map(|operation| {
            operation.mutate_partitioned_lane_endpoint_for_test(false, crate::engine_v2::LaneId(9))
        })
        .unwrap();
    let ownership = malformed_revert.ownerships[0].before.as_mut().unwrap();
    assert_eq!(ownership.allocations[0].id, forged);
    ownership.allocations[0].lane = Some(crate::engine_v2::LaneId(9));
    assert_revert_rejected_exactly(revert_state, &malformed_revert);
}

pub(super) fn rewrite_event_member(event: &mut ScheduledEvent, member: InstanceId) {
    *event = ScheduledEvent::new(
        event.key.at,
        event.key.sequence,
        EventPayload::Complete(member),
    );
}

pub(super) fn coherently_reorder_nonleaders(state: &mut SchedulerState) {
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let second = receipt.members[1].instance;
    let third = receipt.members[2].instance;
    let second_event = receipt.completion_events[1].clone();
    let third_event = receipt.completion_events[2].clone();

    let receipt = state
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap();
    receipt.members.swap(1, 2);
    rewrite_event_member(&mut receipt.completion_events[1], third);
    rewrite_event_member(&mut receipt.completion_events[2], second);

    let witness = state
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap();
    witness.eligible_members.swap(1, 2);
    rewrite_event_member(&mut witness.completion_events[1], third);
    rewrite_event_member(&mut witness.completion_events[2], second);

    let anchor = state
        .resources
        .active_batch_anchor_mut(key.resource, key.batch)
        .unwrap();
    anchor.members.swap(1, 2);
    rewrite_event_member(&mut anchor.events[1], third);
    rewrite_event_member(&mut anchor.events[2], second);

    let provenance = state.batch_formations.0.get_mut(&key).unwrap();
    provenance.members.swap(1, 2);
    provenance.member_allocations.swap(1, 2);
    let second_sequence = provenance.completion_sequences[&second];
    let third_sequence = provenance.completion_sequences[&third];
    provenance
        .completion_sequences
        .insert(second, third_sequence);
    provenance
        .completion_sequences
        .insert(third, second_sequence);

    let scheduler_anchor = state.batch_completion_anchors.0.get_mut(&key).unwrap();
    scheduler_anchor.members.swap(1, 2);
    rewrite_event_member(&mut scheduler_anchor.events[1], third);
    rewrite_event_member(&mut scheduler_anchor.events[2], second);

    let issuance = state.batch_completion_issuances.0.get_mut(&key).unwrap();
    issuance.members.swap(1, 2);
    issuance.members[1].event = second_event.clone();
    issuance.members[2].event = third_event.clone();
    rewrite_event_member(&mut issuance.members[1].event, third);
    rewrite_event_member(&mut issuance.members[2].event, second);

    assert!(state.events.remove_exact(&second_event));
    assert!(state.events.remove_exact(&third_event));
    let mut second_position = second_event;
    let mut third_position = third_event;
    rewrite_event_member(&mut second_position, third);
    rewrite_event_member(&mut third_position, second);
    state.events.push(second_position);
    state.events.push(third_position);
}

pub(super) fn coherently_reorder_nonleaders_in_delta(delta: &mut TransitionDelta, applying: bool) {
    assert!(delta
        .resource_operations
        .iter_mut()
        .any(|operation| operation.coherently_reorder_batch_endpoint_for_test(applying)));
    let provenance = if applying {
        delta.batch_formations[0].after.as_mut().unwrap()
    } else {
        delta.batch_formations[0].before.as_mut().unwrap()
    };
    let second = provenance.members[1];
    let third = provenance.members[2];
    let second_sequence = provenance.completion_sequences[&second];
    let third_sequence = provenance.completion_sequences[&third];
    provenance.members.swap(1, 2);
    provenance.member_allocations.swap(1, 2);
    provenance
        .completion_sequences
        .insert(second, third_sequence);
    provenance
        .completion_sequences
        .insert(third, second_sequence);

    let anchor = if applying {
        delta.batch_completion_anchors[0].after.as_mut().unwrap()
    } else {
        delta.batch_completion_anchors[0].before.as_mut().unwrap()
    };
    anchor.members.swap(1, 2);
    rewrite_event_member(&mut anchor.events[1], third);
    rewrite_event_member(&mut anchor.events[2], second);

    let issuance = if applying {
        delta.batch_completion_issuances[0].after.as_mut().unwrap()
    } else {
        delta.batch_completion_issuances[0].before.as_mut().unwrap()
    };
    let second_event = issuance.members[1].event.clone();
    let third_event = issuance.members[2].event.clone();
    issuance.members.swap(1, 2);
    issuance.members[1].event = second_event;
    issuance.members[2].event = third_event;
    rewrite_event_member(&mut issuance.members[1].event, third);
    rewrite_event_member(&mut issuance.members[2].event, second);

    let events = if applying {
        &mut delta.scheduled
    } else {
        &mut delta.consumed
    };
    for event in events {
        match event.payload {
            EventPayload::Complete(member) if member == second => {
                rewrite_event_member(event, third)
            }
            EventPayload::Complete(member) if member == third => {
                rewrite_event_member(event, second)
            }
            _ => {}
        }
    }
}

#[test]
fn live_batch_order_rejects_a_coherent_all_copy_nonleader_rewrite() {
    let mut state = formed_controller_batch(4, 3);
    coherently_reorder_nonleaders(&mut state);
    assert_loaded_rejected_atomically(&mut state, "coherent-all-copy-batch-reorder");
}

#[test]
fn live_batch_order_rejects_coherent_all_copy_projected_apply_and_revert() {
    let (apply_state, mut malformed_apply) = controller_batch_formation_delta_with_fifo(4, 3);
    coherently_reorder_nonleaders_in_delta(&mut malformed_apply, true);
    assert_apply_rejected_exactly(apply_state, &malformed_apply);

    let (revert_state, mut malformed_revert) =
        controller_batch_final_completion_delta_with_fifo(4, 3);
    revert_state
        .assert_invariants("valid-current-selected-order-revert")
        .unwrap();
    coherently_reorder_nonleaders_in_delta(&mut malformed_revert, false);
    assert_revert_rejected_exactly(revert_state, &malformed_revert);
}

#[test]
fn timeout_tokens_reject_orphans_and_remain_bounded_across_sequential_batches() {
    let (mut orphan, issued) = timeout_state_with_issued_token();
    let mut extra = issued;
    extra.head = AllocationId(u64::MAX);
    assert!(orphan
        .resources
        .insert_issued_timeout_for_test(extra.resource, extra));
    assert_loaded_rejected_atomically(&mut orphan, "orphan-timeout-token");

    let controller = ResourceId(9);
    let batch = ResourceId(20);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(controller, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(batch, 1, DurationTick::new(10).unwrap(), WorkAmount::ZERO)
        .unwrap();
    for id in 1_u32..=24 {
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(batch, CapacityVector::ZERO)
                    .with_batch(crate::engine_v2::BatchDemand::new(CohortId(9))),
            ],
            0,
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
        fixtures::run_microsteps(&mut state);
        assert!(state.batch_completion_issuances.0.is_empty());
    }
    assert_eq!(
        state.resources.issued_timeout_count_for_test(batch),
        Some(0)
    );
}

#[test]
fn timeout_tokens_reject_missing_and_extra_loaded_apply_and_revert_endpoints() {
    let (mut missing_loaded, issued) = timeout_state_with_issued_token();
    assert!(missing_loaded
        .resources
        .remove_issued_timeout_for_test(issued.resource, issued));
    assert_loaded_rejected_atomically(&mut missing_loaded, "missing-loaded-timeout-token");

    let (mut extra_loaded, issued) = timeout_state_with_issued_token();
    let mut extra = issued;
    extra.head = AllocationId(u64::MAX);
    assert!(extra_loaded
        .resources
        .insert_issued_timeout_for_test(extra.resource, extra));
    assert_loaded_rejected_atomically(&mut extra_loaded, "extra-loaded-timeout-token");

    let (apply_state, mut missing_apply) = controller_batch_formation_delta();
    let issued = apply_state
        .events
        .iter()
        .find_map(|event| match event.payload {
            EventPayload::BatchTimeout(timeout) => Some(timeout),
            _ => None,
        })
        .unwrap();
    assert!(missing_apply
        .resource_operations
        .iter_mut()
        .any(|operation| { operation.set_timeout_token_endpoints_for_test(issued, true, false) }));
    let before = apply_state.normalized_signature();
    let mut apply_state = apply_state;
    let error = apply_state.apply_delta(&missing_apply).unwrap_err();
    assert!(error.to_string().contains("timeout"), "{error}");
    assert_eq!(apply_state.normalized_signature(), before);

    let (mut completed, mut missing_revert) = controller_batch_completion_delta();
    completed.revert_delta(&missing_revert).unwrap();
    let issued = match completed
        .batch_formations
        .0
        .values()
        .next()
        .unwrap()
        .evidence
    {
        BatchFormationEvidence::Timeout(timeout) => timeout,
        BatchFormationEvidence::Capacity { .. } => panic!("expected timeout formation"),
    };
    completed.apply_delta(&missing_revert).unwrap();
    assert!(missing_revert
        .resource_operations
        .iter_mut()
        .rev()
        .any(|operation| { operation.set_timeout_token_endpoints_for_test(issued, false, false) }));
    let before = completed.normalized_signature();
    let error = completed.revert_delta(&missing_revert).unwrap_err();
    assert!(error.to_string().contains("timeout"), "{error}");
    assert_eq!(completed.normalized_signature(), before);

    let (mut formed, mut extra_apply) = controller_batch_completion_delta();
    formed.revert_delta(&extra_apply).unwrap();
    let issued = match formed.batch_formations.0.values().next().unwrap().evidence {
        BatchFormationEvidence::Timeout(timeout) => timeout,
        BatchFormationEvidence::Capacity { .. } => panic!("expected timeout formation"),
    };
    assert!(extra_apply
        .resource_operations
        .iter_mut()
        .rev()
        .any(|operation| { operation.set_timeout_token_endpoints_for_test(issued, true, true) }));
    let before = formed.normalized_signature();
    let error = formed.apply_delta(&extra_apply).unwrap_err();
    assert!(error.to_string().contains("timeout"), "{error}");
    assert_eq!(formed.normalized_signature(), before);

    let mut queued = fixtures::timeout_batch_case();
    let mut extra_revert = Kernel::dispatch_to_fixed_point(&mut queued).unwrap();
    let issued = queued
        .events
        .iter()
        .find_map(|event| match event.payload {
            EventPayload::BatchTimeout(timeout) => Some(timeout),
            _ => None,
        })
        .unwrap();
    assert!(extra_revert
        .resource_operations
        .iter_mut()
        .any(|operation| { operation.set_timeout_token_endpoints_for_test(issued, true, true) }));
    let before = queued.normalized_signature();
    let error = queued.revert_delta(&extra_revert).unwrap_err();
    assert!(error.to_string().contains("timeout"), "{error}");
    assert_eq!(queued.normalized_signature(), before);
}

#[test]
fn loaded_and_projected_scheduler_clock_must_match_every_timeful_resource() {
    let (mut loaded, _, _) = active_transfer_state();
    loaded.now = Tick::new(1).unwrap();
    assert_loaded_rejected_atomically(&mut loaded, "loaded-route-clock-skew");

    let (apply_state, _, _) = active_transfer_state();
    let time_only = TransitionDelta {
        time: Some(ValueChange::new(Tick::ZERO, Tick::new(1).unwrap())),
        accounting: AccountingDelta {
            elapsed: DurationTick::new(1).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    assert_apply_rejected_exactly(apply_state, &time_only);

    let (mut revert_state, _, _) = active_transfer_state();
    let advance = TransitionDelta {
        time: Some(ValueChange::new(Tick::ZERO, Tick::new(1).unwrap())),
        resource_operations: vec![revert_state
            .resources
            .plan_advance_to(Tick::new(1).unwrap())
            .unwrap()],
        accounting: AccountingDelta {
            elapsed: DurationTick::new(1).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    revert_state.apply_delta(&advance).unwrap();
    assert_revert_rejected_exactly(revert_state, &time_only);
}

#[test]
fn retained_completion_authority_is_owned_directly_by_active_issuance() {
    let (state, earlier, later) = retained_inactive_issuance_state();
    assert!(state.batch_formations.0.contains_key(&earlier));
    let issuance = &state.batch_completion_issuances.0[&earlier];
    assert_eq!(issuance.key, earlier);
    assert!(!issuance.members.is_empty());
    assert!(!state.batch_formations.0.contains_key(&later));
    assert!(!state.batch_completion_issuances.0.contains_key(&later));
    assert!(state.batch_completion_dependencies.0.is_empty());
}

pub(super) fn completed_transfer_delta() -> (SchedulerState, TransitionDelta) {
    let (mut state, _, allocation) = active_transfer_state();
    for _ in 0..8 {
        let completion = Kernel::step(&mut state).unwrap();
        if state.resources.allocation_record(allocation).is_none() {
            return (state, completion);
        }
    }
    panic!("transfer did not complete within the focused fixture bound");
}

#[test]
fn route_revert_validation_reaches_a_malformed_restored_endpoint() {
    let (state, mut completion) = completed_transfer_delta();
    assert!(state
        .assert_invariants("valid-current-route-revert-endpoint")
        .is_ok());
    assert!(completion.resource_operations.iter_mut().any(|operation| {
        operation.mutate_route_endpoint_for_test(false, RouteRecordTestMutation::WrongCompletion)
    }));

    assert_revert_rejected_exactly(state, &completion);
}
