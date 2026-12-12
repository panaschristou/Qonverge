use super::fixtures::*;
use super::*;
use crate::engine_v2::ResourceAvailability;

#[test]
fn compact_operation_round_trip_restores_signature_and_revision() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let before = catalog.normalized_signature();
    let revision = catalog.resource_revision(resource).unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let operation = catalog
        .plan_admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap();

    assert_eq!(operation.effect_count(), 1);
    assert!(operation.journal_units() <= 3);
    catalog.apply_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.resource_revision(resource).unwrap(), revision + 1);
    catalog.revert_bundle_operation(&operation).unwrap();

    assert_eq!(catalog.resource_revision(resource).unwrap(), revision);
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn stale_revision_rejects_without_mutation() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let stale = catalog
        .plan_admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    catalog
        .admit_atomic(InstanceId(2), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(catalog.apply_bundle_operation(&stale).is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn inactive_service_advance_is_unjournaled_and_guards_global_boundary() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let victim = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let replacement = catalog
        .plan_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(2),
            &[service_demand(resource, 2, 1)],
            Tick::ZERO,
        )
        .unwrap();
    let replacement_id = replacement.outcome().started[0].id;
    catalog.apply_bundle_operation(&replacement).unwrap();
    let one = Tick::new(1).unwrap();
    catalog.advance_to(one).unwrap();
    catalog.complete(replacement_id, one).unwrap();

    let before = catalog.normalized_signature();
    let revision = catalog.resource_revision(resource).unwrap();
    let read_only = catalog.plan_advance_to(one).unwrap();
    assert_eq!(read_only.effect_count(), 0);
    assert_eq!(read_only.journal_units(), 0);

    catalog.apply_bundle_operation(&read_only).unwrap();
    assert_eq!(catalog.resource_revision(resource).unwrap(), revision);
    assert_eq!(catalog.normalized_signature(), before);
    catalog.revert_bundle_operation(&read_only).unwrap();
    assert_eq!(catalog.resource_revision(resource).unwrap(), revision);
    assert_eq!(catalog.normalized_signature(), before);

    let resume = catalog.plan_resume_preempted(victim.id, one).unwrap();
    catalog.apply_bundle_operation(&resume).unwrap();
    let resumed = catalog.normalized_signature();
    let resumed_revision = catalog.resource_revision(resource).unwrap();

    assert!(catalog
        .commit_prepared_bundle_operation_chain(std::slice::from_ref(&read_only))
        .is_err());
    assert_eq!(
        catalog.resource_revision(resource).unwrap(),
        resumed_revision
    );
    assert_eq!(catalog.normalized_signature(), resumed);
}

#[test]
fn operation_chain_preflight_rejects_a_stale_successor_without_mutation() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let first = catalog
        .plan_admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    let stale_successor = catalog
        .plan_admit_atomic(InstanceId(2), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    let before = catalog.normalized_signature();
    let revision = catalog.resource_revision(resource).unwrap();

    assert!(catalog
        .preflight_bundle_operation_chain(&[&first, &stale_successor], false, true)
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(catalog.resource_revision(resource).unwrap(), revision);
}

#[test]
fn operation_chain_projects_recovery_before_following_admission() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let drain = catalog
        .plan_topology_transition(&[(resource, ResourceAvailability::Draining)])
        .unwrap();
    catalog.apply_bundle_operation(&drain).unwrap();
    let drained = catalog.normalized_signature();

    let recovery = catalog
        .plan_topology_transition(&[(resource, ResourceAvailability::Available)])
        .unwrap();
    let mut projected = catalog.clone();
    projected.apply_bundle_operation(&recovery).unwrap();
    let admission = projected
        .plan_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap();

    catalog
        .preflight_bundle_operation_chain(&[&recovery, &admission], false, true)
        .unwrap();
    catalog.commit_preflighted_bundle_operation_chain(&[&recovery, &admission], false);
    assert_eq!(
        catalog.resource_availability(resource).unwrap(),
        ResourceAvailability::Available
    );
    assert_eq!(catalog.allocation_count(), 1);

    catalog
        .preflight_bundle_operation_chain(&[&admission, &recovery], true, true)
        .unwrap();
    catalog.commit_preflighted_bundle_operation_chain(&[&admission, &recovery], true);
    assert_eq!(catalog.normalized_signature(), drained);
}

#[test]
fn affinity_overwrite_revert_restores_the_previous_lane_mapping() {
    let resource = ResourceId(1);
    let key = affinity(3);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_replicated(resource, 2).unwrap();
    let first = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .with_affinity(key.clone());
    let allocation = catalog
        .admit_atomic(InstanceId(1), &[first], Tick::ZERO)
        .unwrap()
        .remove(0);
    catalog.complete(allocation.id, Tick::ZERO).unwrap();

    let overwrite = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .with_preferred_lane(crate::engine_v2::LaneId(1))
        .with_affinity(key);
    let operation = catalog
        .plan_admit_atomic(InstanceId(2), &[overwrite], Tick::ZERO)
        .unwrap();
    let before = catalog.normalized_signature();

    catalog.apply_bundle_operation(&operation).unwrap();
    catalog.revert_bundle_operation(&operation).unwrap();

    assert_eq!(catalog.normalized_signature(), before);
    assert!(operation.journal_units() <= 3);
}

#[test]
fn exclusive_partitioned_and_lock_receipts_are_compact_and_reversible() {
    let mut cases = Vec::new();

    let exclusive = ResourceId(1);
    let mut exclusive_catalog = ResourceCatalog::new();
    exclusive_catalog.insert_exclusive(exclusive).unwrap();
    cases.push((
        exclusive_catalog,
        ResourceDemand::new(exclusive, CapacityVector::new(1, 0, 0, 0, 0)),
    ));

    let partitioned = ResourceId(2);
    let mut partitioned_catalog = ResourceCatalog::new();
    partitioned_catalog
        .insert_partitioned(
            partitioned,
            vec![PartitionSpec::new(
                LaneId(0),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            17,
        )
        .unwrap();
    cases.push((
        partitioned_catalog,
        ResourceDemand::new(partitioned, CapacityVector::new(1, 0, 0, 0, 0)),
    ));

    let locks = ResourceId(3);
    let mut lock_catalog = ResourceCatalog::new();
    lock_catalog.insert_locks(locks).unwrap();
    cases.push((
        lock_catalog,
        ResourceDemand::new(locks, CapacityVector::ZERO).with_lock(LockId(9)),
    ));

    for (mut catalog, demand) in cases {
        let before = catalog.normalized_signature();
        let operation = catalog
            .plan_admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
            .unwrap();
        assert!(operation.journal_units() <= 3);
        catalog.apply_bundle_operation(&operation).unwrap();
        catalog.revert_bundle_operation(&operation).unwrap();
        assert_eq!(catalog.normalized_signature(), before);
    }
}

#[test]
fn route_receipt_scales_with_the_selected_path_and_round_trips() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route_with_endpoints(
            resource,
            23,
            vec![RouteEndpointId(0), RouteEndpointId(1), RouteEndpointId(2)],
            vec![
                RouteLink::new(
                    RouteLinkId(0),
                    RouteEndpointId(0),
                    RouteEndpointId(1),
                    CapacityVector::new(0, 0, 0, 10, 0),
                ),
                RouteLink::new(
                    RouteLinkId(1),
                    RouteEndpointId(1),
                    RouteEndpointId(2),
                    CapacityVector::new(0, 0, 0, 10, 0),
                ),
            ],
        )
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(0, 0, 0, 3, 0))
        .with_route(RouteDemand::new(RouteEndpointId(0), RouteEndpointId(2)));
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();
    let operation = catalog
        .plan_admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(operation.journal_units(), 4);
    let mut partial_link = operation.clone();
    assert!(
        partial_link.mutate_route_endpoint_for_test(true, RouteRecordTestMutation::WrongAggregate,)
    );
    assert!(catalog.apply_bundle_operation(&partial_link).is_err());
    assert_eq!(catalog.normalized_signature(), before);
    for (version, latency) in [(24, 0), (23, 1)] {
        let mut stale = ResourceCatalog::new();
        stale
            .insert_route_with_endpoints(
                resource,
                version,
                vec![RouteEndpointId(0), RouteEndpointId(1), RouteEndpointId(2)],
                vec![
                    RouteLink::new(
                        RouteLinkId(0),
                        RouteEndpointId(0),
                        RouteEndpointId(1),
                        CapacityVector::new(0, 0, 0, 10, 0),
                    )
                    .with_latency(crate::engine_v2::DurationTick::new(latency).unwrap()),
                    RouteLink::new(
                        RouteLinkId(1),
                        RouteEndpointId(1),
                        RouteEndpointId(2),
                        CapacityVector::new(0, 0, 0, 10, 0),
                    ),
                ],
            )
            .unwrap();
        let stale_before = stale.normalized_signature();
        assert!(stale.apply_bundle_operation(&operation).is_err());
        assert_eq!(stale.normalized_signature(), stale_before);
    }
    catalog.apply_bundle_operation(&operation).unwrap();
    let active = catalog.normalized_signature();
    reset_journal_build_footprint();
    let completion = catalog
        .plan_complete_atomic(InstanceId(1), operation.allocations(), Tick::ZERO)
        .unwrap();
    assert_eq!(journal_build_footprint(), Default::default());
    catalog.apply_bundle_operation(&completion).unwrap();
    catalog.revert_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), active);
    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn buffer_drop_oldest_and_notification_receipts_restore_queue_and_status() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 1, BufferOverflowPolicy::DropOldest)
        .unwrap();
    let first = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before_overflow = catalog.normalized_signature();
    reset_journal_build_footprint();
    let overflow = catalog
        .plan_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(2))],
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(journal_build_footprint(), Default::default());
    assert!(overflow.journal_units() <= 6);
    let mut stale_position = overflow.clone();
    assert!(stale_position.mutate_buffer_queue_position_for_test(false, usize::MAX));
    assert!(catalog.apply_bundle_operation(&stale_position).is_err());
    assert_eq!(catalog.normalized_signature(), before_overflow);
    catalog.apply_bundle_operation(&overflow).unwrap();
    catalog.revert_bundle_operation(&overflow).unwrap();
    assert_eq!(catalog.normalized_signature(), before_overflow);

    catalog.apply_bundle_operation(&overflow).unwrap();
    let before_completion = catalog.normalized_signature();
    reset_journal_build_footprint();
    let completion = catalog
        .plan_complete_atomic(InstanceId(2), overflow.allocations(), Tick::ZERO)
        .unwrap();
    assert_eq!(journal_build_footprint(), Default::default());
    catalog.apply_bundle_operation(&completion).unwrap();
    catalog.revert_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), before_completion);
    let before_notification = catalog.normalized_signature();
    reset_journal_build_footprint();
    let notification = catalog.plan_advance_to(Tick::ZERO).unwrap();
    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(notification.outcome().boundary_completed, vec![first.id]);
    assert_eq!(notification.outcome().dropped.len(), 1);
    catalog.apply_bundle_operation(&notification).unwrap();
    catalog.revert_bundle_operation(&notification).unwrap();
    assert_eq!(catalog.normalized_signature(), before_notification);
}

#[test]
fn buffer_journal_rejects_a_forged_target_queue_position_without_mutation() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 3, BufferOverflowPolicy::Backpressure)
        .unwrap();
    for (instance, token) in [(1, 11), (2, 12)] {
        catalog
            .admit_atomic(
                InstanceId(instance),
                &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(token))],
                Tick::ZERO,
            )
            .unwrap();
    }
    let before = catalog.normalized_signature();
    let operation = catalog
        .plan_admit_atomic(
            InstanceId(3),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(13))],
            Tick::ZERO,
        )
        .unwrap();
    let mut forged = operation.clone();
    assert!(forged.mutate_buffer_queue_position_for_test(true, 0));

    assert!(catalog.apply_bundle_operation(&forged).is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn buffer_journal_rejects_an_out_of_range_target_without_panicking() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(11))],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    let operation = catalog
        .plan_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(12))],
            Tick::ZERO,
        )
        .unwrap();
    let mut forged = operation.clone();
    assert!(forged.mutate_buffer_queue_position_for_test(true, usize::MAX));

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        catalog.apply_bundle_operation(&forged)
    }));
    assert!(matches!(result, Ok(Err(_))));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn batch_formation_receipt_restores_noncontiguous_queue_positions() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_batch(
            resource,
            2,
            DurationTick::new(10).unwrap(),
            LinearBatchCost::new(WorkAmount(1), WorkAmount(1), 1),
        )
        .unwrap();
    for (instance, cohort) in [(1, 7), (2, 8), (3, 7)] {
        catalog
            .admit_atomic(
                InstanceId(instance),
                &[ResourceDemand::new(resource, CapacityVector::ZERO)
                    .with_batch(BatchDemand::new(CohortId(cohort)))],
                Tick::ZERO,
            )
            .unwrap();
    }
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();
    let formation = catalog.plan_advance_to(Tick::ZERO).unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(formation.outcome().formed_batches.len(), 1);
    assert_eq!(formation.outcome().formed_batches[0].allocations.len(), 2);
    assert!(formation.journal_units() <= 8);
    catalog.apply_bundle_operation(&formation).unwrap();
    let active = catalog.normalized_signature();
    let completed = formation.outcome().formed_batches[0].allocations[0];
    let allocation = catalog.allocation_record(completed).unwrap().clone();
    reset_journal_build_footprint();
    let completion = catalog
        .plan_complete_atomic(allocation.instance, &[allocation], Tick::ZERO)
        .unwrap();
    assert_eq!(journal_build_footprint(), Default::default());
    catalog.apply_bundle_operation(&completion).unwrap();
    catalog.revert_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), active);
    catalog.revert_bundle_operation(&formation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn event_driven_batch_timeout_uses_a_direct_reversible_journal() {
    let resource = ResourceId(1);
    let timeout_at = Tick::new(10).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_event_driven_additive_batch(resource, 4, DurationTick::new(10).unwrap())
        .unwrap();
    let admission = catalog
        .plan_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO)
                .with_batch(BatchDemand::new(CohortId(7)).with_work(WorkAmount(3)))],
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(admission.outcome().next_boundary, None);
    let allocation = admission.allocations()[0].clone();
    catalog.apply_bundle_operation(&admission).unwrap();
    catalog.advance_to(timeout_at).unwrap();
    let timeout = catalog.batch_timeout_event(resource).unwrap().unwrap();
    assert_eq!(
        timeout,
        BatchTimeoutEvent {
            resource,
            compatibility: CohortId(7),
            head: allocation.id,
            at: timeout_at,
        }
    );
    let before = catalog.normalized_signature();

    reset_journal_build_footprint();
    let operation = catalog.plan_batch_timeout(timeout, timeout_at).unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(operation.outcome().formed_batches.len(), 1);
    catalog.apply_bundle_operation(&operation).unwrap();
    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn selected_prefix_batch_receipt_retains_exact_aggregate_and_round_trips() {
    const MEMBERS: u64 = 256;
    let resource = ResourceId(1);
    let compatibility = CohortId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_event_driven_additive_batch(resource, 1, DurationTick::new(10).unwrap())
        .unwrap();
    for id in 1..=MEMBERS {
        catalog
            .admit_atomic(
                InstanceId(id),
                &[ResourceDemand::new(resource, CapacityVector::ZERO)
                    .with_batch(BatchDemand::new(compatibility).with_work(WorkAmount(1)))],
                Tick::ZERO,
            )
            .unwrap();
    }
    let timeout = catalog.batch_timeout_event(resource).unwrap().unwrap();
    let mut operation = catalog.plan_batch_timeout(timeout, Tick::ZERO).unwrap();
    let formation = operation.outcome().formed_batches[0].clone();
    let leader = formation.members[0];
    let duration = DurationTick::new(10).unwrap();
    let completion_at = formation.formed_at.checked_add(duration).unwrap();
    let completion_events = vec![ScheduledEvent::new(
        completion_at,
        SequenceId(10),
        EventPayload::Complete(leader),
    )];
    let receipt = ActiveBatchReceipt {
        resource,
        batch: formation.id,
        formed_at: formation.formed_at,
        evidence: formation.evidence,
        compatibility,
        leader,
        members: formation.member_views.clone(),
        cost_function_version: 1,
        cost_function_signature: b"additive-member-work-v1".to_vec(),
        formed_work: formation.cost,
        controller: ResourceId(9),
        physical_allocation: Allocation {
            id: crate::engine_v2::AllocationId(10_000),
            resource: ResourceId(9),
            instance: leader,
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: Some(LaneId(0)),
            lock: None,
            affinity: None,
            started_at: formation.formed_at,
        },
        descriptor: BatchTraceDescriptor {
            source: "batch".to_string(),
            stage_signature: "batch:DQC_BATCH".to_string(),
            resource_label: "controller".to_string(),
            queue: QueueIdentity::batch(
                BatchQueueOrigin {
                    resource,
                    batch: formation.id,
                    leader,
                    compatibility,
                },
                formation.formed_at,
                SequenceId(1),
            ),
            started_at: formation.formed_at,
            duration,
            capacity_units: 1,
            queue_area_ticks: 0,
        },
        completion_events,
    };
    let stale_receipt = receipt.clone();
    catalog
        .bind_active_batch_receipt(
            &mut operation,
            receipt,
            formation.eligible_member_views.clone(),
        )
        .unwrap();

    let before = catalog.normalized_signature();
    catalog.apply_bundle_operation(&operation).unwrap();
    catalog.validate().unwrap();
    let applied = catalog.normalized_signature();
    let witness = catalog
        .active_batch_witness(resource, formation.id)
        .unwrap()
        .unwrap();
    let anchor = catalog
        .active_batch_completion_anchor(resource, formation.id)
        .unwrap()
        .unwrap();
    assert_eq!(witness.eligible_members.len(), 1);
    assert_eq!(witness.selected_count, 1);
    assert_eq!(anchor.eligible_count, MEMBERS);

    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.apply_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), applied);

    let mut stale_catalog = ResourceCatalog::new();
    stale_catalog
        .insert_event_driven_additive_batch(resource, 1, DurationTick::new(10).unwrap())
        .unwrap();
    for id in 1..=MEMBERS {
        stale_catalog
            .admit_atomic(
                InstanceId(id),
                &[ResourceDemand::new(resource, CapacityVector::ZERO)
                    .with_batch(BatchDemand::new(compatibility).with_work(WorkAmount(1)))],
                Tick::ZERO,
            )
            .unwrap();
    }
    let timeout = stale_catalog
        .batch_timeout_event(resource)
        .unwrap()
        .unwrap();
    let mut stale_operation = stale_catalog
        .plan_batch_timeout(timeout, Tick::ZERO)
        .unwrap();
    stale_catalog
        .admit_atomic(
            InstanceId(MEMBERS + 1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO)
                .with_batch(BatchDemand::new(compatibility).with_work(WorkAmount(1)))],
            Tick::ZERO,
        )
        .unwrap();
    let before_rejection = stale_catalog.normalized_signature();
    assert!(stale_catalog
        .bind_active_batch_receipt(
            &mut stale_operation,
            stale_receipt,
            formation.eligible_member_views,
        )
        .is_err());
    assert_eq!(stale_catalog.normalized_signature(), before_rejection);
}

#[test]
fn batch_timeout_token_reconciliation_uses_a_direct_set_journal() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_event_driven_additive_batch(resource, 4, DurationTick::new(10).unwrap())
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO)
                .with_batch(BatchDemand::new(CohortId(7)))],
            Tick::ZERO,
        )
        .unwrap();
    let timeout = catalog.batch_timeout_event(resource).unwrap().unwrap();
    assert!(catalog.remove_issued_timeout_for_test(resource, timeout));
    let before = catalog.normalized_signature();

    reset_journal_build_footprint();
    let mut operations = Vec::new();
    let additions = catalog
        .reconcile_local_batch_timeout_authority(
            &mut operations,
            resource,
            &BTreeSet::from([timeout]),
        )
        .unwrap();
    let operation = operations.pop().unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(additions, vec![timeout]);
    assert!(operations.is_empty());
    catalog.apply_bundle_operation(&operation).unwrap();
    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn preempt_and_resume_receipts_restore_service_state() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let low = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog.advance_to(Tick::new(25).unwrap()).unwrap();
    let before = catalog.normalized_signature();
    let preemption = catalog
        .plan_preempt_and_admit_atomic(
            &[low.id],
            InstanceId(2),
            &[service_demand(resource, 2, 10)],
            Tick::new(25).unwrap(),
        )
        .unwrap();

    assert_eq!(preemption.outcome().preempted, vec![low.id]);
    catalog.apply_bundle_operation(&preemption).unwrap();
    catalog.revert_bundle_operation(&preemption).unwrap();
    assert_eq!(catalog.normalized_signature(), before);

    catalog.apply_bundle_operation(&preemption).unwrap();
    let high = preemption.outcome().started[0].clone();
    catalog.advance_to(Tick::new(35).unwrap()).unwrap();
    catalog.complete(high.id, Tick::new(35).unwrap()).unwrap();
    let resume_at = Tick::new(40).unwrap();
    let idle_advance = catalog.plan_advance_to(resume_at).unwrap();
    assert_eq!(idle_advance.touched_resource_count(), 0);
    catalog.apply_bundle_operation(&idle_advance).unwrap();
    catalog.validate_at(resume_at).unwrap();
    let before_resume = catalog.normalized_signature();
    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    let resume = catalog.plan_resume_preempted(low.id, resume_at).unwrap();
    assert_eq!(catalog_hot_path_footprint().full_catalog_scans, 0);
    assert_eq!(catalog_hot_path_footprint().arbiter_clones, 0);
    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(resume.outcome().resumed, vec![low.id]);
    assert_eq!(resume.outcome().next_boundary, Tick::new(115).ok());
    catalog.apply_bundle_operation(&resume).unwrap();
    catalog.validate_at(resume_at).unwrap();
    catalog.revert_bundle_operation(&resume).unwrap();
    assert_eq!(catalog.normalized_signature(), before_resume);
    catalog.validate_at(resume_at).unwrap();
}

#[test]
fn mixed_preemptive_bundle_keeps_every_nonvictim_specialized_journal_direct() {
    let preemptive = ResourceId(1);
    let placement = ResourceId(2);
    let route = ResourceId(3);
    let buffer = ResourceId(4);
    let batch = ResourceId(5);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(preemptive, WorkRate::per_tick(1).unwrap())
        .unwrap();
    catalog.insert_replicated(placement, 2).unwrap();
    catalog
        .insert_route_with_endpoints(
            route,
            1,
            vec![RouteEndpointId(0), RouteEndpointId(1)],
            vec![RouteLink::new(
                RouteLinkId(0),
                RouteEndpointId(0),
                RouteEndpointId(1),
                CapacityVector::new(0, 0, 0, 1, 0),
            )],
        )
        .unwrap();
    catalog
        .insert_buffer(buffer, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    catalog
        .insert_batch(
            batch,
            2,
            DurationTick::new(10).unwrap(),
            LinearBatchCost::new(WorkAmount(1), WorkAmount(1), 1),
        )
        .unwrap();
    let victim = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(preemptive, 1, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();

    let operation = catalog
        .plan_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(2),
            &[
                service_demand(preemptive, 2, 10),
                ResourceDemand::new(placement, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(route, CapacityVector::new(0, 0, 0, 1, 0))
                    .with_route(RouteDemand::new(RouteEndpointId(0), RouteEndpointId(1))),
                ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(TokenId(7)),
                ResourceDemand::new(batch, CapacityVector::ZERO)
                    .with_batch(BatchDemand::new(CohortId(9))),
            ],
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(operation.allocations()[1].lane, Some(LaneId(0)));
    assert_eq!(operation.outcome().next_boundary, Some(Tick::ZERO));
    catalog.apply_bundle_operation(&operation).unwrap();
    let applied = catalog.normalized_signature();
    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.apply_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), applied);
}

#[test]
fn reserved_progress_receipt_round_trips_exact_remaining_work() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 10)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();
    let progress = catalog.plan_advance_to(Tick::new(4).unwrap()).unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(progress.arithmetic_progress_effects(), 1);
    catalog.apply_bundle_operation(&progress).unwrap();
    assert_eq!(catalog.remaining_exact(allocation.id).unwrap(), (6, 1));
    catalog.revert_bundle_operation(&progress).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn reserved_progress_receipt_rejects_identity_tampering_atomically() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 10)],
            Tick::ZERO,
        )
        .unwrap();
    let mut forged = catalog.plan_advance_to(Tick::new(4).unwrap()).unwrap();
    assert!(forged.mutate_reserved_progress_identity_for_test());
    let before = catalog.normalized_signature();
    let revision = catalog.resource_revision(resource).unwrap();

    assert!(catalog.apply_bundle_operation(&forged).is_err());
    assert_eq!(catalog.resource_revision(resource).unwrap(), revision);
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn shared_rate_receipt_tracks_only_affected_active_records() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::RateShared(Box::new(FairShareRate::new(WorkRate::per_tick(2).unwrap()))),
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 20)],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();
    let second = catalog
        .plan_admit_atomic(
            InstanceId(2),
            &[service_demand(resource, 2, 20)],
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert!(second.journal_units() <= 6);
    assert_eq!(second.arithmetic_progress_effects(), 0);
    assert_eq!(second.outcome().next_boundary, Some(Tick::new(20).unwrap()));
    catalog.apply_bundle_operation(&second).unwrap();
    catalog.revert_bundle_operation(&second).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}
