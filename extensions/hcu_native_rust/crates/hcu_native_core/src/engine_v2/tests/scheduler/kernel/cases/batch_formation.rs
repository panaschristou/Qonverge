use super::batch_receipts::{
    assert_apply_rejected_exactly, assert_loaded_rejected_atomically,
    assert_revert_rejected_exactly,
};
use super::*;

#[test]
fn monolithic_cohort_blocks_mid_cohort_footprint_reuse_until_every_member_drains() {
    let device = ResourceId(1);
    let cohort_resource = ResourceId(2);
    let ownership = |qubits| crate::engine_v2::OwnershipTemplate::DqcCohort {
        device,
        cohort: CohortId(7),
        qubits,
    };
    let mut state = fixtures::dqc_ownership_case(&[
        (1, 0, 5, ownership(6)),
        (2, 0, 10, ownership(4)),
        (3, 1, 1, ownership(6)),
    ]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    state
        .resources
        .insert_cohort_batch(cohort_resource, device)
        .unwrap();
    state
        .register_dqc_cohort_resource(device, cohort_resource)
        .unwrap();

    fixtures::run_microsteps(&mut state);
    assert_eq!(
        fixtures::dqc_service_rows(&state),
        vec![(1, 0, 5, None), (2, 0, 10, None), (3, 10, 11, None)]
    );
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn drain_before_refill_serializes_same_tick_incompatible_cohorts_and_round_trips() {
    let device = ResourceId(1);
    let cohort_resource = ResourceId(2);
    let mut state = fixtures::dqc_ownership_case(&[
        (
            1,
            0,
            5,
            crate::engine_v2::OwnershipTemplate::DqcCohort {
                device,
                cohort: CohortId(7),
                qubits: 5,
            },
        ),
        (
            2,
            0,
            5,
            crate::engine_v2::OwnershipTemplate::DqcCohort {
                device,
                cohort: CohortId(8),
                qubits: 5,
            },
        ),
    ]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();
    state
        .resources
        .insert_cohort_batch(cohort_resource, device)
        .unwrap();
    state
        .register_dqc_cohort_resource(device, cohort_resource)
        .unwrap();

    let before = state.normalized_signature();
    let first = Kernel::step(&mut state).unwrap();
    let first_group = state.normalized_signature();
    let cohort_statuses = state
        .ownerships
        .0
        .values()
        .map(|ownership| {
            let member = &ownership.allocations[1];
            state
                .resources
                .active_batch_member(cohort_resource, member.id)
                .unwrap()
                .unwrap()
                .1
        })
        .collect::<Vec<_>>();
    assert_eq!(
        cohort_statuses
            .iter()
            .filter(|status| **status == BatchMemberStatus::Ready)
            .count(),
        1
    );
    assert_eq!(
        cohort_statuses
            .iter()
            .filter(|status| **status == BatchMemberStatus::Queued)
            .count(),
        1
    );
    assert_eq!(
        state.resources.used(device).unwrap(),
        CapacityVector::new(0, 0, 0, 0, 10)
    );
    state
        .assert_invariants("one-active-incompatible-cohort")
        .unwrap();
    state.revert_delta(&first).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&first).unwrap();
    assert_eq!(state.normalized_signature(), first_group);

    fixtures::run_microsteps(&mut state);
    assert_eq!(
        fixtures::dqc_service_rows(&state),
        vec![(1, 0, 5, None), (2, 5, 10, None)]
    );
}

#[test]
fn monolithic_multiprogramming_reuses_only_a_released_logical_footprint() {
    let device = ResourceId(1);
    let ownership =
        |qubits| crate::engine_v2::OwnershipTemplate::DqcMultiprogrammed { device, qubits };
    let mut state = fixtures::dqc_ownership_case(&[
        (1, 0, 5, ownership(6)),
        (2, 0, 10, ownership(4)),
        (3, 1, 1, ownership(6)),
    ]);
    state
        .resources
        .insert_capacity(device, CapacityVector::new(0, 0, 0, 0, 10))
        .unwrap();

    fixtures::run_microsteps(&mut state);
    assert_eq!(
        fixtures::dqc_service_rows(&state),
        vec![(1, 0, 5, None), (2, 0, 10, None), (3, 5, 6, None)]
    );
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn partitioned_exclusive_holds_one_explicit_partition_until_release() {
    let device = ResourceId(1);
    let ownership = |qubits| crate::engine_v2::OwnershipTemplate::DqcPartition { device, qubits };
    let mut state = fixtures::dqc_ownership_case(&[
        (1, 0, 5, ownership(5)),
        (2, 0, 10, ownership(5)),
        (3, 1, 1, ownership(5)),
    ]);
    state
        .resources
        .insert_partitioned(
            device,
            vec![
                crate::engine_v2::PartitionSpec::new(
                    crate::engine_v2::LaneId(0),
                    CapacityVector::new(0, 0, 0, 0, 5),
                ),
                crate::engine_v2::PartitionSpec::new(
                    crate::engine_v2::LaneId(1),
                    CapacityVector::new(0, 0, 0, 0, 5),
                ),
            ],
            1,
        )
        .unwrap();

    fixtures::run_microsteps(&mut state);
    assert_eq!(
        fixtures::dqc_service_rows(&state),
        vec![(1, 0, 5, Some(0)), (2, 0, 10, Some(1)), (3, 5, 6, Some(0))]
    );
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn controller_timeout_batch_starts_once_in_policy_order_and_uses_batch_cost() {
    let mut state = fixtures::timeout_batch_case();

    let admission = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert_eq!(admission.started.len(), 2);
    assert_eq!(state.events.len(), 1);
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(10).unwrap()
    );

    let before_formation = state.normalized_signature();
    let formation = Kernel::step(&mut state).unwrap();
    let after_formation = state.normalized_signature();
    state.revert_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), before_formation);
    state.apply_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), after_formation);
    assert_eq!(
        Kernel::peek_next_boundary(&state).unwrap().at,
        Tick::new(20).unwrap()
    );
    Kernel::step(&mut state).unwrap();
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
    use crate::engine_v2::TraceSink;
    let rows = state.trace.retained_records();
    assert_eq!(
        rows.iter().map(|row| row.job.0).collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(
        rows.iter()
            .map(|row| row.started_at.raw())
            .collect::<Vec<_>>(),
        vec![10]
    );
}

#[test]
fn controller_batch_descriptor_forgeries_are_rejected_atomically() {
    fn reject_apply(
        state: &mut SchedulerState,
        valid: &TransitionDelta,
        mutate: impl FnOnce(&mut crate::engine_v2::BatchTraceDescriptor),
    ) {
        let mut malformed = valid.clone();
        let trace = malformed
            .running
            .iter_mut()
            .find_map(|edit| edit.after.as_mut()?.batch_trace.as_mut())
            .unwrap();
        mutate(trace);
        let before = state.normalized_signature();
        assert!(state.apply_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }

    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let formation = Kernel::step(&mut state).unwrap();
    let applied = state.normalized_signature();
    state.revert_delta(&formation).unwrap();

    reject_apply(&mut state, &formation, |trace| {
        trace.resource_label.push_str("_forged")
    });
    reject_apply(&mut state, &formation, |trace| {
        trace.duration = DurationTick::new(trace.duration.raw() + 1).unwrap()
    });
    reject_apply(&mut state, &formation, |trace| {
        trace.queue.enqueued_at = Tick::new(trace.queue.enqueued_at.raw() + 1).unwrap()
    });
    reject_apply(&mut state, &formation, |trace| {
        trace.started_at = Tick::new(trace.started_at.raw() + 1).unwrap()
    });
    reject_apply(&mut state, &formation, |trace| trace.capacity_units += 1);
    reject_apply(&mut state, &formation, |trace| {
        trace.queue.sequence = SequenceId(999)
    });

    state.apply_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), applied);
    for mutate in [
        (|trace: &mut crate::engine_v2::BatchTraceDescriptor| {
            trace.resource_label.push_str("_forged")
        }) as fn(&mut crate::engine_v2::BatchTraceDescriptor),
        |trace| trace.duration = DurationTick::new(trace.duration.raw() + 1).unwrap(),
    ] {
        let mut malformed = formation.clone();
        let trace = malformed
            .running
            .iter_mut()
            .find_map(|edit| edit.after.as_mut()?.batch_trace.as_mut())
            .unwrap();
        mutate(trace);
        let before = state.normalized_signature();
        assert!(state.revert_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }
}

#[test]
fn controller_batch_formation_provenance_forgeries_are_rejected_atomically() {
    fn reject(
        state: &mut SchedulerState,
        valid: &TransitionDelta,
        mutate: impl FnOnce(&mut crate::engine_v2::BatchFormationProvenance),
    ) {
        let mut malformed = valid.clone();
        mutate(malformed.batch_formations[0].after.as_mut().unwrap());
        let before = state.normalized_signature();
        assert!(state.apply_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }

    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let formation = Kernel::step(&mut state).unwrap();
    state.revert_delta(&formation).unwrap();

    assert_eq!(formation.batch_formations.len(), 1);
    reject(&mut state, &formation, |value| {
        value.leader = InstanceId(999)
    });
    reject(&mut state, &formation, |value| value.members.reverse());
    reject(&mut state, &formation, |value| {
        value.compatibility = CohortId(value.compatibility.0 + 1)
    });
    reject(&mut state, &formation, |value| {
        value.reason = crate::engine_v2::BatchFormationReason::Capacity
    });
    reject(&mut state, &formation, |value| {
        value.controller = ResourceId(value.controller.0 + 1)
    });
    reject(&mut state, &formation, |value| {
        value.physical_allocation.resource = ResourceId(value.physical_allocation.resource.0 + 1)
    });
    reject(&mut state, &formation, |value| {
        value.formed_work = WorkAmount::new(value.formed_work.raw() + 1)
    });
    reject(&mut state, &formation, |value| {
        value.completion_at = Tick::new(value.completion_at.raw() + 1).unwrap()
    });

    let mut malformed_event = formation.clone();
    let completion = malformed_event
        .scheduled
        .iter_mut()
        .find(|event| matches!(event.payload, EventPayload::Complete(_)))
        .unwrap();
    completion.key.at = Tick::new(completion.key.at.raw() + 1).unwrap();
    let before = state.normalized_signature();
    assert!(state.apply_delta(&malformed_event).is_err());
    assert_eq!(state.normalized_signature(), before);

    state.apply_delta(&formation).unwrap();
    for mutate in [
        (|value: &mut crate::engine_v2::BatchFormationProvenance| value.leader = InstanceId(999))
            as fn(&mut crate::engine_v2::BatchFormationProvenance),
        |value| value.members.reverse(),
        |value| value.compatibility = CohortId(value.compatibility.0 + 1),
        |value| value.controller = ResourceId(value.controller.0 + 1),
        |value| value.formed_work = WorkAmount::new(value.formed_work.raw() + 1),
        |value| value.completion_at = Tick::new(value.completion_at.raw() + 1).unwrap(),
    ] {
        let mut malformed = formation.clone();
        mutate(malformed.batch_formations[0].after.as_mut().unwrap());
        let before = state.normalized_signature();
        assert!(state.revert_delta(&malformed).is_err());
        assert_eq!(state.normalized_signature(), before);
    }
}

#[test]
fn loaded_controller_batch_rejects_impossible_descriptor_before_kernel_execution() {
    fn formed_state() -> SchedulerState {
        let mut state = fixtures::timeout_batch_case();
        Kernel::dispatch_to_fixed_point(&mut state).unwrap();
        Kernel::step(&mut state).unwrap();
        state
    }

    let mut label = formed_state();
    label
        .running
        .0
        .values_mut()
        .find_map(|running| running.batch_trace.as_mut())
        .unwrap()
        .resource_label
        .push_str("_forged");
    let signature = label.normalized_signature();
    assert!(label
        .assert_invariants("loaded-forged-batch-label")
        .is_err());
    assert!(Kernel::step(&mut label).is_err());
    assert_eq!(label.normalized_signature(), signature);

    let mut completion = formed_state();
    completion
        .batch_formations
        .0
        .values_mut()
        .next()
        .unwrap()
        .completion_at = Tick::new(999).unwrap();
    let signature = completion.normalized_signature();
    assert!(completion
        .assert_invariants("loaded-forged-batch-completion")
        .is_err());
    assert!(Kernel::step(&mut completion).is_err());
    assert_eq!(completion.normalized_signature(), signature);

    let mut allocation = formed_state();
    allocation
        .batch_formations
        .0
        .values_mut()
        .next()
        .unwrap()
        .physical_allocation
        .resource = ResourceId(999);
    let signature = allocation.normalized_signature();
    assert!(allocation
        .assert_invariants("loaded-forged-batch-allocation")
        .is_err());
    assert!(Kernel::step(&mut allocation).is_err());
    assert_eq!(allocation.normalized_signature(), signature);
}

#[test]
fn loaded_batch_rejects_coherent_cost_and_reason_rewrites() {
    fn formed_state() -> SchedulerState {
        let mut state = fixtures::timeout_batch_case();
        Kernel::dispatch_to_fixed_point(&mut state).unwrap();
        Kernel::step(&mut state).unwrap();
        state
    }

    let mut cost = formed_state();
    let key = *cost.batch_formations.0.keys().next().unwrap();
    let provenance = cost.batch_formations.0.get_mut(&key).unwrap();
    provenance.formed_work = WorkAmount::new(provenance.formed_work.raw() + 1);
    provenance.duration = DurationTick::new(provenance.duration.raw() + 1).unwrap();
    provenance.completion_at = provenance
        .formed_at
        .checked_add(provenance.duration)
        .unwrap();
    let completion_at = provenance.completion_at;
    let completion_sequences = provenance.completion_sequences.clone();
    let leader = provenance.leader;
    cost.running
        .0
        .get_mut(&leader)
        .unwrap()
        .batch_trace
        .as_mut()
        .unwrap()
        .duration = provenance.duration;
    let completions = cost
        .events
        .iter()
        .filter(|event| matches!(event.payload, EventPayload::Complete(_)))
        .cloned()
        .collect::<Vec<_>>();
    for event in completions {
        assert!(cost.events.remove_exact(&event));
    }
    for (member, sequence) in completion_sequences {
        cost.events.push(ScheduledEvent::new(
            completion_at,
            sequence,
            EventPayload::Complete(member),
        ));
    }
    assert!(cost
        .assert_invariants("coherent-batch-cost-rewrite")
        .is_err());

    let mut reason = formed_state();
    let key = *reason.batch_formations.0.keys().next().unwrap();
    let provenance = reason.batch_formations.0.get_mut(&key).unwrap();
    provenance.reason = crate::engine_v2::BatchFormationReason::Capacity;
    let oldest = provenance
        .members
        .iter()
        .filter_map(|member| reason.running.0.get(member))
        .flat_map(|running| &running.allocations)
        .filter(|allocation| provenance.member_allocations.contains(&allocation.id))
        .map(|allocation| allocation.started_at)
        .min()
        .unwrap();
    provenance.queue.enqueued_at = oldest;
    reason
        .running
        .0
        .get_mut(&provenance.leader)
        .unwrap()
        .batch_trace
        .as_mut()
        .unwrap()
        .queue = provenance.queue;
    assert!(reason
        .assert_invariants("coherent-batch-reason-rewrite")
        .is_err());
}

#[test]
fn active_batch_receipt_rejects_cost_member_reason_and_controller_forgeries_atomically() {
    fn formed_state() -> SchedulerState {
        let mut state = fixtures::timeout_batch_case();
        Kernel::dispatch_to_fixed_point(&mut state).unwrap();
        Kernel::step(&mut state).unwrap();
        state
    }

    fn reject(mut state: SchedulerState, label: &'static str) {
        let signature = state.normalized_signature();
        let error = state.assert_invariants(label).unwrap_err().to_string();
        assert!(error.contains("receipt"), "unexpected failure: {error}");
        assert!(state.apply_delta(&TransitionDelta::default()).is_err());
        assert_eq!(state.normalized_signature(), signature);
        assert!(state.revert_delta(&TransitionDelta::default()).is_err());
        assert_eq!(state.normalized_signature(), signature);
    }

    let mut version = formed_state();
    let key = *version.batch_formations.0.keys().next().unwrap();
    version
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .cost_function_version += 1;
    reject(version, "forged-batch-cost-version");

    let mut signature = formed_state();
    let key = *signature.batch_formations.0.keys().next().unwrap();
    signature
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap()
        .cost_function_signature
        .push(0);
    reject(signature, "forged-batch-cost-signature");

    let mut members = formed_state();
    let key = *members.batch_formations.0.keys().next().unwrap();
    let receipt = members
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap();
    receipt.members.swap(0, 1);
    receipt.members[0].work = WorkAmount::new(receipt.members[0].work.raw() + 1);
    reject(members, "forged-batch-members-order-work");

    let mut reason = formed_state();
    let key = *reason.batch_formations.0.keys().next().unwrap();
    let receipt = reason
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap();
    receipt.evidence = BatchFormationEvidence::Capacity {
        eligible_count: 4,
        max_size: 4,
    };
    receipt.descriptor.queue.enqueued_at = receipt.members[0].enqueued_at;
    reject(reason, "forged-batch-reason-enqueue");

    let mut controller = formed_state();
    let key = *controller.batch_formations.0.keys().next().unwrap();
    let receipt = controller
        .resources
        .active_batch_receipt_mut(key.resource, key.batch)
        .unwrap();
    receipt.controller = ResourceId(receipt.controller.0 + 1);
    receipt.physical_allocation.resource = receipt.controller;
    reject(controller, "forged-batch-controller-allocation");
}

#[test]
fn active_batch_receipt_is_removed_and_restored_with_completion_delta() {
    let mut state = fixtures::timeout_batch_case();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    Kernel::step(&mut state).unwrap();
    let formed = state.normalized_signature();
    assert_eq!(state.resources.active_batch_receipt_keys().len(), 1);

    let completion = Kernel::step(&mut state).unwrap();
    let completed = state.normalized_signature();
    assert!(state.batch_formations.0.is_empty());
    assert!(state.resources.active_batch_receipt_keys().is_empty());

    state.revert_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), formed);
    assert_eq!(state.resources.active_batch_receipt_keys().len(), 1);
    state.apply_delta(&completion).unwrap();
    assert_eq!(state.normalized_signature(), completed);
    assert!(state.resources.active_batch_receipt_keys().is_empty());
}

pub(super) fn pending_controller_batch(max_size: usize, members: u32) -> SchedulerState {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            max_size,
            DurationTick::new(10).unwrap(),
            WorkAmount::new(10),
        )
        .unwrap();
    let batch_demand = ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
        .with_batch(crate::engine_v2::BatchDemand::new(CohortId(9)));
    for id in 1..=members {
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
    state
}

pub(super) fn queued_controller_batch(max_size: usize, members: u32) -> SchedulerState {
    let mut state = pending_controller_batch(max_size, members);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    state
}

#[test]
fn prepared_capacity_batch_admission_preserves_exact_timeout_authority() {
    let mut state = pending_controller_batch(2, 2);

    let first = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_batch_admission_for_test(&mut state, first).unwrap();
    state
        .assert_invariants("first-prepared-batch-admission")
        .unwrap();

    let second = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    let committed = Kernel::commit_prepared_batch_admission_for_test(&mut state, second).unwrap();
    let due_now = committed
        .scheduled
        .iter()
        .find_map(|event| match event.payload {
            EventPayload::BatchTimeout(timeout) if timeout.at == Tick::ZERO => Some(timeout),
            _ => None,
        })
        .expect("capacity admission issues a due-now timeout token");
    assert!(committed.resource_operations[0]
        .newly_issued_batch_timeouts()
        .unwrap()
        .contains(&due_now));
    state
        .resources
        .validate_batch_timeout_identity(due_now)
        .unwrap();
    state
        .assert_invariants("capacity-prepared-batch-admission")
        .unwrap();
}

pub(super) fn formed_controller_batch(max_size: usize, members: u32) -> SchedulerState {
    let mut state = queued_controller_batch(max_size, members);
    Kernel::step(&mut state).unwrap();
    state
        .assert_invariants("canonical-formed-controller-batch")
        .unwrap();
    state
}

#[test]
fn batch_formation_does_not_scan_unrelated_resource_catalog_entries() {
    let mut state = queued_controller_batch(2, 2);
    for resource in 1_000_u32..2_000 {
        state
            .resources
            .insert_capacity(ResourceId(resource), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }

    reset_catalog_hot_path_footprint();
    Kernel::step(&mut state).unwrap();

    assert_eq!(catalog_hot_path_footprint().full_catalog_scans, 0);
}

#[test]
fn batch_completion_validation_is_bounded_to_the_selected_prefix() {
    let mut state = formed_controller_batch(2, 1_002);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let completion_at = receipt.completion_events[0].key.at;
    let mut advance = TransitionDelta {
        time: Some(ValueChange::new(state.now, completion_at)),
        resource_operations: vec![state.resources.plan_advance_to(completion_at).unwrap()],
        accounting: AccountingDelta {
            elapsed: completion_at.checked_duration_since(state.now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.reconcile_batch_timeout_tokens(&mut advance).unwrap();
    state.apply_delta(&advance).unwrap();

    reset_batch_validation_footprint();
    reset_catalog_hot_path_footprint();
    let mut completion =
        Kernel::plan_single_completion_for_test(&state, receipt.members[0].instance).unwrap();
    completion
        .consumed
        .push(receipt.completion_events[0].clone());
    state
        .reconcile_batch_timeout_tokens(&mut completion)
        .unwrap();
    state.apply_kernel_planned_delta(&completion).unwrap();

    let validation_footprint = exchange_batch_validation_footprint(None);
    assert_eq!(validation_footprint.global_active_receipt_visits, 0);
    assert_eq!(validation_footprint.post_formation_tail_visits, 0);
    assert_eq!(validation_footprint.receipt_discovery_visits, 0);
    assert_eq!(catalog_hot_path_footprint().full_catalog_scans, 0);
}

#[test]
fn batch_completion_rejects_wrong_exact_authority_without_mutation() {
    let state = formed_controller_batch(2, 2);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let member = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .members[0]
        .instance;
    let running = state.running.0.get(&member).unwrap();
    let before = state.normalized_signature();

    let wrong_batch = crate::engine_v2::WindowId(key.batch.0.checked_add(1).unwrap());
    assert!(state
        .resources
        .plan_complete_atomic_for_batch(
            member,
            &running.allocations,
            key.resource,
            wrong_batch,
            state.now,
        )
        .is_err());

    assert_eq!(state.normalized_signature(), before);
}

pub(super) fn controller_batch_formation_delta_with_fifo(
    max_size: usize,
    members: u32,
) -> (SchedulerState, TransitionDelta) {
    let mut state = queued_controller_batch(max_size, members);
    let formation = Kernel::step(&mut state).unwrap();
    state.revert_delta(&formation).unwrap();
    (state, formation)
}

pub(super) fn controller_batch_final_completion_delta_with_fifo(
    max_size: usize,
    members: u32,
) -> (SchedulerState, TransitionDelta) {
    let mut state = formed_controller_batch(max_size, members);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .clone();
    let completion_at = receipt.completion_events[0].key.at;
    let before_now = state.now;
    let mut advance = TransitionDelta {
        time: Some(ValueChange::new(before_now, completion_at)),
        resource_operations: vec![state.resources.plan_advance_to(completion_at).unwrap()],
        accounting: AccountingDelta {
            elapsed: completion_at.checked_duration_since(before_now).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    state.reconcile_batch_timeout_tokens(&mut advance).unwrap();
    state.apply_delta(&advance).unwrap();

    for (index, member) in receipt.members.iter().enumerate() {
        let mut completion =
            Kernel::plan_single_completion_for_test(&state, member.instance).unwrap();
        completion
            .consumed
            .push(receipt.completion_events[index].clone());
        state
            .reconcile_batch_timeout_tokens(&mut completion)
            .unwrap();
        state.apply_delta(&completion).unwrap();
        if index + 1 == receipt.members.len() {
            assert!(!state.batch_formations.0.contains_key(&key));
            return (state, completion);
        }
    }
    unreachable!("formed batch must contain a member")
}

#[test]
fn loaded_batch_witness_authenticates_every_selected_fifo_field_and_order() {
    type Mutation = fn(&mut BatchFormationWitness);
    let mutations: [Mutation; 5] = [
        |witness| {
            witness.eligible_members[0].work =
                WorkAmount::new(witness.eligible_members[0].work.raw() + 1)
        },
        |witness| {
            witness.eligible_members[0].enqueued_at =
                Tick::new(witness.eligible_members[0].enqueued_at.raw() + 1).unwrap()
        },
        |witness| witness.eligible_members[0].allocation = AllocationId(999),
        |witness| witness.eligible_members[0].instance = InstanceId(999),
        |witness| witness.eligible_members.swap(0, 1),
    ];

    for mutate in mutations {
        let mut state = formed_controller_batch(2, 4);
        let key = *state.batch_formations.0.keys().next().unwrap();
        let witness = state
            .resources
            .active_batch_witness_mut(key.resource, key.batch)
            .unwrap();
        assert_eq!(witness.eligible_members.len(), 2);
        mutate(witness);
        assert_loaded_rejected_atomically(&mut state, "rewritten-selected-batch-prefix");
    }
}

#[test]
fn loaded_batch_witness_rejects_selected_prefix_insertion_and_removal() {
    let mut inserted = formed_controller_batch(2, 3);
    let key = *inserted.batch_formations.0.keys().next().unwrap();
    let witness = inserted
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap();
    let mut extra = witness.eligible_members[1].clone();
    extra.allocation = AllocationId(999);
    extra.instance = InstanceId(999);
    witness.eligible_members.push(extra);
    assert_loaded_rejected_atomically(&mut inserted, "inserted-selected-batch-prefix");

    let mut removed = formed_controller_batch(2, 3);
    let key = *removed.batch_formations.0.keys().next().unwrap();
    removed
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap()
        .eligible_members
        .pop();
    assert_loaded_rejected_atomically(&mut removed, "removed-selected-batch-prefix");
}

#[test]
fn loaded_batch_witness_rejects_selected_member_role_changes_while_record_exists() {
    let mut state = formed_controller_batch(2, 3);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let selected = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .members[0]
        .allocation;
    assert!(state.resources.set_batch_member_status(
        key.resource,
        selected,
        BatchMemberStatus::Queued,
    ));
    assert_loaded_rejected_atomically(&mut state, "selected-batch-member-role-rewrite");

    let mut missing = formed_controller_batch(2, 3);
    let key = *missing.batch_formations.0.keys().next().unwrap();
    let selected = missing
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap()
        .members[0]
        .allocation;
    assert!(missing
        .resources
        .remove_batch_member_record(key.resource, selected));
    assert_loaded_rejected_atomically(&mut missing, "missing-running-batch-member-record");
}

#[test]
fn batch_witness_compresses_to_selected_prefix_and_retains_exact_aggregate() {
    let state = formed_controller_batch(2, 3);
    let key = *state.batch_formations.0.keys().next().unwrap();
    let witness = state
        .resources
        .active_batch_witness(key.resource, key.batch)
        .unwrap()
        .unwrap();
    let receipt = state
        .resources
        .active_batch_receipt(key.resource, key.batch)
        .unwrap()
        .unwrap();
    let provenance = &state.batch_formations.0[&key];
    let anchor = &state.batch_completion_anchors.0[&key];

    assert_eq!(witness.eligible_members.len(), 2);
    assert_eq!(witness.selected_count, 2);
    assert_eq!(receipt.members.len(), 2);
    assert_eq!(anchor.eligible_count, 3);
    assert!(matches!(
        witness.evidence,
        BatchFormationEvidence::Capacity {
            eligible_count: 3,
            max_size: 2
        }
    ));
    assert_eq!(receipt.evidence, witness.evidence);
    assert_eq!(provenance.evidence, witness.evidence);
}

#[test]
fn projected_apply_and_revert_close_selected_fifo_fields_and_order() {
    type Mutation = fn(&mut BatchFormationWitness);
    let mutations: [Mutation; 5] = [
        |witness| {
            witness.eligible_members[0].work =
                WorkAmount::new(witness.eligible_members[0].work.raw() + 1)
        },
        |witness| {
            witness.eligible_members[0].enqueued_at =
                Tick::new(witness.eligible_members[0].enqueued_at.raw() + 1).unwrap()
        },
        |witness| witness.eligible_members[0].allocation = AllocationId(999),
        |witness| witness.eligible_members[0].instance = InstanceId(999),
        |witness| witness.eligible_members.swap(0, 1),
    ];

    for mutate in mutations {
        let (state, mut apply) = controller_batch_formation_delta_with_fifo(2, 4);
        mutate(
            apply
                .resource_operations
                .iter_mut()
                .find_map(|operation| operation.active_batch_witness_endpoint_mut(true))
                .unwrap(),
        );
        assert_apply_rejected_exactly(state, &apply);

        let (state, mut revert) = controller_batch_final_completion_delta_with_fifo(2, 4);
        mutate(
            revert
                .resource_operations
                .iter_mut()
                .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
                .unwrap(),
        );
        assert_revert_rejected_exactly(state, &revert);
    }
}

#[test]
fn projected_apply_and_revert_reject_selected_prefix_insertion_and_removal() {
    for insert in [true, false] {
        let (state, mut apply) = controller_batch_formation_delta_with_fifo(2, 3);
        let witness = apply
            .resource_operations
            .iter_mut()
            .find_map(|operation| operation.active_batch_witness_endpoint_mut(true))
            .unwrap();
        if insert {
            let mut extra = witness.eligible_members[1].clone();
            extra.allocation = AllocationId(999);
            extra.instance = InstanceId(999);
            witness.eligible_members.push(extra);
        } else {
            witness.eligible_members.pop();
        }
        assert_apply_rejected_exactly(state, &apply);

        let (state, mut revert) = controller_batch_final_completion_delta_with_fifo(2, 3);
        let witness = revert
            .resource_operations
            .iter_mut()
            .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
            .unwrap();
        if insert {
            let mut extra = witness.eligible_members[1].clone();
            extra.allocation = AllocationId(999);
            extra.instance = InstanceId(999);
            witness.eligible_members.push(extra);
        } else {
            witness.eligible_members.pop();
        }
        assert_revert_rejected_exactly(state, &revert);
    }
}

#[test]
fn projected_apply_and_revert_reject_selected_member_role_changes() {
    let (state, mut apply) = controller_batch_formation_delta_with_fifo(2, 3);
    let selected = apply
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(true))
        .unwrap()
        .eligible_members[0]
        .allocation;
    assert!(apply.resource_operations.iter_mut().any(|operation| {
        operation.set_batch_member_status_endpoint(true, selected, BatchMemberStatus::Queued)
    }));
    assert_apply_rejected_exactly(state, &apply);

    let (state, mut revert) = controller_batch_final_completion_delta_with_fifo(2, 3);
    let selected = revert
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
        .unwrap()
        .eligible_members[1]
        .allocation;
    assert!(revert.resource_operations.iter_mut().any(|operation| {
        operation.set_batch_member_status_endpoint(false, selected, BatchMemberStatus::Queued)
    }));
    assert_revert_rejected_exactly(state, &revert);

    let (state, mut missing_apply) = controller_batch_formation_delta_with_fifo(2, 3);
    let selected = missing_apply
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(true))
        .unwrap()
        .eligible_members[0]
        .allocation;
    assert!(missing_apply
        .resource_operations
        .iter_mut()
        .any(|operation| { operation.remove_batch_member_record_endpoint(true, selected) }));
    assert_apply_rejected_exactly(state, &missing_apply);

    let (state, mut missing_revert) = controller_batch_final_completion_delta_with_fifo(2, 3);
    let selected = missing_revert
        .resource_operations
        .iter_mut()
        .find_map(|operation| operation.active_batch_witness_endpoint_mut(false))
        .unwrap()
        .eligible_members[1]
        .allocation;
    assert!(missing_revert
        .resource_operations
        .iter_mut()
        .any(|operation| { operation.remove_batch_member_record_endpoint(false, selected) }));
    assert_revert_rejected_exactly(state, &missing_revert);
}

#[test]
fn batch_witness_closure_supports_multiple_compatibility_groups() {
    let mut state = SchedulerState::default();
    for controller in [ResourceId(9), ResourceId(10)] {
        state
            .resources
            .insert_capacity(controller, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            2,
            DurationTick::new(10).unwrap(),
            WorkAmount::new(10),
        )
        .unwrap();
    for (id, controller) in [
        (1_u32, ResourceId(9)),
        (2, ResourceId(10)),
        (3, ResourceId(9)),
        (4, ResourceId(10)),
        (5, ResourceId(9)),
        (6, ResourceId(10)),
    ] {
        fixtures::operation(
            &mut state,
            id,
            vec![
                ResourceDemand::new(controller, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(ResourceId(20), CapacityVector::ZERO).with_batch(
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
    for _ in 0..2 {
        Kernel::step(&mut state).unwrap();
        if state.resources.active_batch_receipt_keys().len() == 2 {
            break;
        }
    }
    assert_eq!(state.resources.active_batch_receipt_keys().len(), 2);
    let signature = state.normalized_signature();
    state
        .assert_invariants("multiple-compatible-batch-fifo-closures")
        .unwrap();

    state.apply_delta(&TransitionDelta::default()).unwrap();
    state.revert_delta(&TransitionDelta::default()).unwrap();
    assert_eq!(state.normalized_signature(), signature);

    let keys = state.batch_formations.0.keys().copied().collect::<Vec<_>>();
    let issued = state.batch_completion_issuances.0[&keys[1]].members[0].clone();
    let dependency_key =
        crate::engine_v2::BatchCompletionDependencyKey::new(keys[0], 0, issued.member.allocation);
    assert!(!state
        .batch_completion_dependencies
        .0
        .contains_key(&dependency_key));
    state.batch_completion_dependencies.0.insert(
        dependency_key,
        crate::engine_v2::BatchCompletionDependency {
            key: dependency_key,
            member: issued.member,
            logical: issued.logical,
            event: issued.event,
        },
    );
    assert_loaded_rejected_atomically(&mut state, "orphan-completion-dependency");
}

#[test]
fn batch_witness_closure_ignores_unrelated_multi_resource_operations() {
    let mut state = formed_controller_batch(2, 3);
    for resource in [ResourceId(30), ResourceId(31)] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    fixtures::operation(
        &mut state,
        30,
        vec![
            ResourceDemand::new(ResourceId(30), CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(ResourceId(31), CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        1,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    let sequence = state.next_sequence.0;
    fixtures::queue(&mut state, 30, 30, 30, sequence);
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let formed = state.normalized_signature();

    let unrelated = Kernel::step(&mut state).unwrap();
    assert!(unrelated.resource_operations.iter().any(|operation| {
        let resources = operation
            .allocations()
            .iter()
            .map(|allocation| allocation.resource)
            .collect::<std::collections::BTreeSet<_>>();
        resources.contains(&ResourceId(30)) && resources.contains(&ResourceId(31))
    }));
    assert_eq!(state.resources.active_batch_receipt_keys().len(), 1);
    state
        .assert_invariants("unrelated-multi-resource-operation-with-batch-witness")
        .unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&unrelated).unwrap();
    assert_eq!(state.normalized_signature(), formed);
    state.apply_delta(&unrelated).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn batch_witness_selected_prefix_excludes_later_same_group_arrivals() {
    let mut state = formed_controller_batch(3, 4);
    fixtures::operation(
        &mut state,
        99,
        vec![
            ResourceDemand::new(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
                .with_batch(crate::engine_v2::BatchDemand::new(CohortId(999))),
        ],
        1,
        ResourceClass::DqcCtrl,
        CandidateClass::Batch,
    );
    let sequence = state.next_sequence.0;
    fixtures::queue(&mut state, 99, 99, 99, sequence);
    let formed = state.normalized_signature();

    let later_arrival = Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    assert!(state.running.0.contains_key(&InstanceId(99)));
    let later_allocation = state.running.0[&InstanceId(99)]
        .allocations
        .iter()
        .find(|allocation| allocation.resource == ResourceId(20))
        .unwrap();
    let key = *state.batch_formations.0.keys().next().unwrap();
    assert!(!state
        .resources
        .active_batch_witness_mut(key.resource, key.batch)
        .unwrap()
        .eligible_members
        .iter()
        .any(|member| member.instance == InstanceId(99)));
    let receipt_compatibility = state.batch_formations.0[&key].compatibility;
    let (later_member, later_status) = state
        .resources
        .active_batch_member(key.resource, later_allocation.id)
        .unwrap()
        .unwrap();
    assert_eq!(later_status, crate::engine_v2::BatchMemberStatus::Queued);
    assert_eq!(later_member.allocation, later_allocation.id);
    assert_eq!(later_member.instance, InstanceId(99));
    assert_eq!(later_member.compatibility, receipt_compatibility);
    assert_eq!(later_member.enqueued_at, state.now);
    assert_eq!(state.resources.active_batch_receipt_keys().len(), 1);
    state
        .assert_invariants("batch-witness-prefix-with-later-arrival")
        .unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&later_arrival).unwrap();
    assert_eq!(state.normalized_signature(), formed);
    state.apply_delta(&later_arrival).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

pub(super) fn queued_overlapping_same_group_batch_state() -> SchedulerState {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            2,
            DurationTick::new(10).unwrap(),
            WorkAmount::new(10),
        )
        .unwrap();
    for id in 1_u32..=4 {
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
    state
}

pub(super) fn overlapping_same_group_batch_state() -> SchedulerState {
    let mut state = queued_overlapping_same_group_batch_state();
    Kernel::step(&mut state).unwrap();
    state
}

pub(super) fn retained_inactive_issuance_state() -> (
    SchedulerState,
    crate::engine_v2::BatchFormationKey,
    crate::engine_v2::BatchFormationKey,
) {
    let mut state = overlapping_same_group_batch_state();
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
    for (index, member) in later_receipt.members.iter().enumerate() {
        let mut completion =
            Kernel::plan_single_completion_for_test(&state, member.instance).unwrap();
        completion
            .consumed
            .push(later_receipt.completion_events[index].clone());
        state.apply_delta(&completion).unwrap();
    }
    state
        .assert_invariants("retained-inactive-issuance-fixture")
        .unwrap();
    (state, earlier, later)
}

#[test]
fn selected_prefix_batches_retain_no_cross_batch_dependency_authority() {
    let (state, earlier, later) = retained_inactive_issuance_state();
    assert!(state.batch_formations.0.contains_key(&earlier));
    assert!(state.batch_completion_issuances.0.contains_key(&earlier));
    assert!(!state.batch_formations.0.contains_key(&later));
    assert!(!state.batch_completion_issuances.0.contains_key(&later));
    assert!(state.batch_completion_dependencies.0.is_empty());
}
