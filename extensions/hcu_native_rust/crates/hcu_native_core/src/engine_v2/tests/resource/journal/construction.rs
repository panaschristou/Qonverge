use super::fixtures::*;
use super::*;

#[test]
fn planned_admission_is_a_transaction_with_exact_boundary_round_trip() {
    let background = ResourceId(1);
    let demanded = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    for resource in [background, demanded] {
        catalog
            .insert_divisible(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
                ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
            )
            .unwrap();
    }
    catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(background, 1, 10)],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    let background_boundary = Some(Tick::new(10).unwrap());
    let admitted_boundary = Some(Tick::new(4).unwrap());
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        background_boundary
    );
    catalog.validate().unwrap();

    let admission: ResourceTransaction = catalog
        .plan_admit_atomic(InstanceId(2), &[service_demand(demanded, 2, 4)], Tick::ZERO)
        .unwrap();

    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        background_boundary
    );
    catalog.validate().unwrap();

    catalog.apply_bundle_operation(&admission).unwrap();
    let admitted = catalog.normalized_signature();
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        admitted_boundary
    );
    catalog.validate().unwrap();

    catalog.revert_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        background_boundary
    );
    catalog.validate().unwrap();

    catalog.apply_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), admitted);
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        admitted_boundary
    );
    catalog.validate().unwrap();
}

#[test]
fn single_resource_transaction_hot_paths_are_catalog_size_independent() {
    let demanded = ResourceId(1024);
    let mut catalog = ResourceCatalog::new();
    for id in 0..1024_u32 {
        catalog
            .insert_capacity(ResourceId(id), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    catalog
        .insert_capacity(demanded, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let demand = ResourceDemand::new(demanded, CapacityVector::new(1, 0, 0, 0, 0));

    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    let admission = catalog
        .plan_admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap();
    assert_single_resource_catalog_hot_path();

    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    catalog.apply_bundle_operation(&admission).unwrap();
    assert_single_resource_catalog_hot_path();

    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    catalog.revert_bundle_operation(&admission).unwrap();
    assert_single_resource_catalog_hot_path();
}

#[test]
fn idle_clock_resource_catches_up_on_first_touch_and_round_trips() {
    let resource = ResourceId(1);
    let target = Tick::new(7).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            resource,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(10),
                RouteEndpointId(11),
                CapacityVector::new(0, 0, 0, 10, 0),
            )],
        )
        .unwrap();

    let before_advance = catalog.normalized_signature();
    assert!(matches!(
        catalog.prepare_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::new(0, 0, 0, 3, 0))
                .with_route(RouteDemand::new(RouteEndpointId(10), RouteEndpointId(11)))],
            target,
        ),
        AdmissionResult::Rejected(AdmissionRejection::TimingUnavailable {
            resource: rejected_resource,
            current: Tick::ZERO,
            requested,
        }) if rejected_resource == resource && requested == target
    ));

    let advance = catalog.plan_advance_to(target).unwrap();
    assert_eq!(advance.touched_resource_count(), 0);
    assert_eq!(advance.journal_units(), 0);
    catalog.apply_bundle_operation(&advance).unwrap();
    catalog.validate_at(target).unwrap();
    let idle_at_target = catalog.normalized_signature();
    assert_ne!(idle_at_target, before_advance);

    catalog.revert_bundle_operation(&advance).unwrap();
    assert_eq!(catalog.normalized_signature(), before_advance);
    catalog.validate_at(Tick::ZERO).unwrap();
    catalog.apply_bundle_operation(&advance).unwrap();
    assert_eq!(catalog.normalized_signature(), idle_at_target);
    catalog.validate_at(target).unwrap();

    let demand = ResourceDemand::new(resource, CapacityVector::new(0, 0, 0, 3, 0))
        .with_route(RouteDemand::new(RouteEndpointId(10), RouteEndpointId(11)));
    let admission = catalog
        .plan_admit_atomic(InstanceId(1), &[demand], target)
        .unwrap();
    assert_eq!(admission.touched_resource_count(), 1);

    catalog.apply_bundle_operation(&admission).unwrap();
    catalog.validate_at(target).unwrap();
    let admitted = catalog.normalized_signature();

    catalog.revert_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), idle_at_target);
    catalog.validate_at(target).unwrap();

    catalog.apply_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), admitted);
    catalog.validate_at(target).unwrap();
}

#[test]
fn large_inactive_buffer_catches_up_without_cloning_its_arbiter() {
    const QUEUED: u64 = 512;

    let resource = ResourceId(1);
    let target = Tick::new(7).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(
            resource,
            usize::try_from(QUEUED + 1).unwrap(),
            BufferOverflowPolicy::Backpressure,
        )
        .unwrap();
    let mut first = None;
    for token in 0..QUEUED {
        let allocation = catalog
            .admit_atomic(
                InstanceId(token + 1),
                &[ResourceDemand::new(resource, CapacityVector::ZERO)
                    .with_token(TokenId(token + 1))],
                Tick::ZERO,
            )
            .unwrap()
            .remove(0);
        first.get_or_insert(allocation);
    }
    let first = first.unwrap();

    let advance = catalog.plan_advance_to(target).unwrap();
    assert_eq!(advance.touched_resource_count(), 0);
    catalog.apply_bundle_operation(&advance).unwrap();
    catalog.validate_at(target).unwrap();
    let before = catalog.normalized_signature();

    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    let admission = catalog
        .plan_admit_atomic(
            InstanceId(QUEUED + 1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(QUEUED + 1))],
            target,
        )
        .unwrap();
    let footprint = catalog_hot_path_footprint();
    assert_eq!(footprint.full_catalog_scans, 0);
    assert_eq!(footprint.resource_entry_visits, 1);
    assert_eq!(footprint.arbiter_clones, 0);
    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(admission.allocations()[0].started_at, target);

    catalog.apply_bundle_operation(&admission).unwrap();
    catalog.validate_at(target).unwrap();
    catalog.revert_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.validate_at(target).unwrap();

    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    let completion = catalog
        .plan_complete_atomic(InstanceId(1), std::slice::from_ref(&first), target)
        .unwrap();
    assert_eq!(catalog_hot_path_footprint().full_catalog_scans, 0);
    assert_eq!(catalog_hot_path_footprint().arbiter_clones, 0);
    assert_eq!(journal_build_footprint(), Default::default());
    catalog.apply_bundle_operation(&completion).unwrap();
    catalog.validate_at(target).unwrap();
    catalog.revert_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.validate_at(target).unwrap();
}

#[test]
fn inactive_service_and_batch_rebase_first_touch_boundaries() {
    let service = ResourceId(1);
    let batch = ResourceId(2);
    let target = Tick::new(7).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            service,
            CapacityVector::new(1, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    catalog
        .insert_event_driven_additive_batch(batch, 4, DurationTick::new(10).unwrap())
        .unwrap();

    let idle_advance = catalog.plan_advance_to(target).unwrap();
    assert_eq!(idle_advance.touched_resource_count(), 0);
    catalog.apply_bundle_operation(&idle_advance).unwrap();
    catalog.validate_at(target).unwrap();
    let before = catalog.normalized_signature();

    reset_catalog_hot_path_footprint();
    let admission = catalog
        .plan_admit_atomic(
            InstanceId(1),
            &[
                service_demand(service, 1, 3),
                ResourceDemand::new(batch, CapacityVector::ZERO)
                    .with_batch(BatchDemand::new(CohortId(7))),
            ],
            target,
        )
        .unwrap();
    assert_eq!(catalog_hot_path_footprint().full_catalog_scans, 0);
    assert_eq!(catalog_hot_path_footprint().resource_entry_visits, 2);
    assert_eq!(catalog_hot_path_footprint().arbiter_clones, 0);
    assert!(admission
        .allocations()
        .iter()
        .all(|allocation| allocation.started_at == target));
    assert_eq!(admission.outcome().next_boundary, Tick::new(10).ok());
    assert_eq!(
        admission.newly_issued_batch_timeouts().unwrap(),
        vec![BatchTimeoutEvent {
            resource: batch,
            compatibility: CohortId(7),
            head: admission.allocations()[1].id,
            at: Tick::new(17).unwrap(),
        }]
    );

    catalog.apply_bundle_operation(&admission).unwrap();
    let after = catalog.normalized_signature();
    catalog.validate_at(target).unwrap();
    catalog.revert_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.validate_at(target).unwrap();
    catalog.apply_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), after);
    catalog.validate_at(target).unwrap();
}

#[test]
fn active_clock_index_tracks_route_advance_completion_and_revert() {
    let active = ResourceId(1);
    let boundary = Tick::new(5).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            active,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(10),
                RouteEndpointId(11),
                CapacityVector::new(0, 0, 0, 10, 0),
            )
            .with_latency(DurationTick::new(5).unwrap())],
        )
        .unwrap();
    for offset in 0..128_u32 {
        let endpoint = 1_000 + offset * 2;
        catalog
            .insert_route(
                ResourceId(100 + offset),
                1,
                vec![RouteLink::new(
                    RouteLinkId(100 + offset),
                    RouteEndpointId(endpoint),
                    RouteEndpointId(endpoint + 1),
                    CapacityVector::new(0, 0, 0, 10, 0),
                )],
            )
            .unwrap();
    }
    let demand = ResourceDemand::new(active, CapacityVector::new(0, 0, 0, 3, 0))
        .with_route(RouteDemand::new(RouteEndpointId(10), RouteEndpointId(11)));
    let allocation = catalog
        .admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap()
        .remove(0);
    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), Some(boundary));
    let admitted = catalog.normalized_signature();

    reset_catalog_hot_path_footprint();
    let partial = catalog.plan_advance_to(Tick::new(1).unwrap()).unwrap();
    assert_eq!(catalog_hot_path_footprint().resource_entry_visits, 1);
    assert_eq!(partial.touched_resource_count(), 1);
    catalog.apply_bundle_operation(&partial).unwrap();
    catalog.validate_at(Tick::new(1).unwrap()).unwrap();
    catalog.revert_bundle_operation(&partial).unwrap();
    assert_eq!(catalog.normalized_signature(), admitted);
    catalog.validate_at(Tick::ZERO).unwrap();

    let due = catalog.plan_advance_to(boundary).unwrap();
    assert_eq!(due.outcome().boundary_completed, vec![allocation.id]);
    catalog.apply_bundle_operation(&due).unwrap();
    catalog.validate_at(boundary).unwrap();
    let before_completion = catalog.normalized_signature();
    let completion = catalog
        .plan_complete_atomic(InstanceId(1), std::slice::from_ref(&allocation), boundary)
        .unwrap();
    catalog.apply_bundle_operation(&completion).unwrap();
    let completed = catalog.normalized_signature();
    assert_eq!(catalog.next_internal_boundary(boundary), None);
    catalog.validate_at(boundary).unwrap();

    reset_catalog_hot_path_footprint();
    let idle = catalog.plan_advance_to(Tick::new(6).unwrap()).unwrap();
    assert_eq!(catalog_hot_path_footprint().resource_entry_visits, 0);
    assert_eq!(idle.touched_resource_count(), 0);

    catalog.revert_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), before_completion);
    catalog.validate_at(boundary).unwrap();
    catalog.apply_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), completed);
    catalog.validate_at(boundary).unwrap();
}

#[test]
fn active_clock_index_corruption_is_rejected_before_resource_mutation() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            resource,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(10),
                RouteEndpointId(11),
                CapacityVector::new(0, 0, 0, 10, 0),
            )],
        )
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(0, 0, 0, 3, 0))
        .with_route(RouteDemand::new(RouteEndpointId(10), RouteEndpointId(11)));
    let admission = catalog
        .plan_admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    let idle = catalog.normalized_signature();

    catalog.set_active_clock_membership_for_test(resource, true);
    assert!(catalog.validate().is_err());
    assert!(catalog.apply_bundle_operation(&admission).is_err());
    assert_eq!(catalog.normalized_signature(), idle);

    catalog.set_active_clock_membership_for_test(resource, false);
    catalog.validate().unwrap();
    catalog.apply_bundle_operation(&admission).unwrap();
    let active = catalog.normalized_signature();

    catalog.set_active_clock_membership_for_test(resource, false);
    assert!(catalog.validate().is_err());
    assert!(catalog
        .plan_admit_atomic(InstanceId(2), &[demand], Tick::ZERO)
        .is_err());
    assert_eq!(catalog.normalized_signature(), active);

    catalog.set_active_clock_membership_for_test(resource, true);
    catalog.revert_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), idle);
    catalog.validate().unwrap();
}

#[test]
fn rejection_and_duplicate_fault_preserve_signature_and_boundary() {
    let first = ResourceId(1);
    let saturated = ResourceId(2);
    let background = ResourceId(3);
    let mut catalog = ResourceCatalog::new();
    for resource in [first, background] {
        catalog
            .insert_divisible(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
                ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
            )
            .unwrap();
    }
    catalog
        .insert_capacity(saturated, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(90),
            &[ResourceDemand::new(
                saturated,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(91),
            &[service_demand(background, 91, 10)],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    let boundary_before = catalog.next_internal_boundary(Tick::ZERO);
    assert_eq!(boundary_before, Some(Tick::new(10).unwrap()));

    let late_rejection = catalog.prepare_admit_atomic(
        InstanceId(1),
        &[
            service_demand(first, 1, 4),
            ResourceDemand::new(saturated, CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        Tick::ZERO,
    );

    assert!(matches!(
        late_rejection,
        AdmissionResult::Rejected(AdmissionRejection::CapacityUnavailable { resource })
            if resource == saturated
    ));
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), boundary_before);

    let duplicate_fault = catalog.prepare_admit_atomic(
        InstanceId(2),
        &[service_demand(first, 2, 4), service_demand(first, 2, 4)],
        Tick::ZERO,
    );

    assert!(matches!(
        duplicate_fault,
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), boundary_before);
}

#[test]
fn placement_journals_are_direct_deterministic_and_fully_reversible() {
    let capacity_resource = ResourceId(1);
    let exclusive_resource = ResourceId(2);
    let lowest_lane_resource = ResourceId(3);
    let affinity_resource = ResourceId(4);
    let partitioned_resource = ResourceId(5);
    let lock_resource = ResourceId(6);
    let sticky_affinity = affinity(100);
    let lock = LockId(9);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(capacity_resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    catalog.insert_exclusive(exclusive_resource).unwrap();
    catalog.insert_replicated(lowest_lane_resource, 3).unwrap();
    catalog.insert_replicated(affinity_resource, 3).unwrap();
    catalog
        .insert_partitioned(
            partitioned_resource,
            vec![
                PartitionSpec::new(LaneId(0), CapacityVector::new(1, 0, 0, 0, 0)),
                PartitionSpec::new(LaneId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            ],
            17,
        )
        .unwrap();
    catalog.insert_locks(lock_resource).unwrap();

    let sticky = catalog
        .admit_atomic(
            InstanceId(90),
            &[
                ResourceDemand::new(affinity_resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_preferred_lane(LaneId(2))
                    .with_affinity(sticky_affinity.clone()),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog.complete(sticky.id, Tick::ZERO).unwrap();
    let occupied_partition = catalog
        .admit_atomic(
            InstanceId(91),
            &[
                ResourceDemand::new(partitioned_resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_preferred_lane(LaneId(0)),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    let demands = vec![
        ResourceDemand::new(capacity_resource, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceDemand::new(exclusive_resource, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceDemand::new(lowest_lane_resource, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceDemand::new(affinity_resource, CapacityVector::new(1, 0, 0, 0, 0))
            .with_affinity(sticky_affinity),
        ResourceDemand::new(partitioned_resource, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceDemand::new(lock_resource, CapacityVector::ZERO).with_lock(lock),
    ];
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();

    let admission = catalog
        .plan_admit_atomic(InstanceId(1), &demands, Tick::ZERO)
        .unwrap();

    assert_eq!(journal_build_footprint(), Default::default());
    assert_eq!(admission.allocations()[1].lane, Some(LaneId(0)));
    assert_eq!(admission.allocations()[2].lane, Some(LaneId(0)));
    assert_eq!(admission.allocations()[3].lane, Some(LaneId(2)));
    assert_eq!(admission.allocations()[4].lane, Some(LaneId(1)));
    assert_eq!(admission.allocations()[5].lock, Some(lock));
    assert_eq!(admission.journal_units(), 7);

    catalog.apply_bundle_operation(&admission).unwrap();
    let admitted = catalog.normalized_signature();
    assert_eq!(
        catalog.owner(partitioned_resource, LaneId(0)),
        Some(InstanceId(91))
    );
    assert_eq!(
        catalog.owner(partitioned_resource, LaneId(1)),
        Some(InstanceId(1))
    );
    assert_eq!(
        catalog.lock_owner(lock_resource, lock).unwrap(),
        Some(admission.allocations()[5].id)
    );
    catalog.revert_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.apply_bundle_operation(&admission).unwrap();
    assert_eq!(catalog.normalized_signature(), admitted);

    reset_journal_build_footprint();
    let completion = catalog
        .plan_complete_atomic(InstanceId(1), admission.allocations(), Tick::ZERO)
        .unwrap();
    assert_eq!(journal_build_footprint(), Default::default());

    catalog.apply_bundle_operation(&completion).unwrap();
    let completed = catalog.normalized_signature();
    catalog.revert_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), admitted);
    catalog.apply_bundle_operation(&completion).unwrap();
    assert_eq!(catalog.normalized_signature(), completed);
    assert_eq!(
        catalog.owner(partitioned_resource, LaneId(0)),
        Some(InstanceId(91))
    );
    assert!(catalog.lock_owner(lock_resource, lock).unwrap().is_none());
    assert_eq!(catalog.allocation_count(), 1);
    assert_eq!(occupied_partition.lane, Some(LaneId(0)));
}

#[test]
fn busy_affinity_falls_back_and_revert_restores_the_prior_mapping() {
    let resource = ResourceId(1);
    let identity = affinity(101);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_replicated(resource, 3).unwrap();
    let sticky = catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_preferred_lane(LaneId(2))
                    .with_affinity(identity.clone()),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog.complete(sticky.id, Tick::ZERO).unwrap();
    let blocker = catalog
        .admit_atomic(
            InstanceId(2),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_preferred_lane(LaneId(2)),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    let fallback = catalog
        .plan_admit_atomic(
            InstanceId(3),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_affinity(identity.clone()),
            ],
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(fallback.allocations()[0].lane, Some(LaneId(0)));
    catalog.apply_bundle_operation(&fallback).unwrap();
    catalog.revert_bundle_operation(&fallback).unwrap();
    assert_eq!(catalog.normalized_signature(), before);

    catalog.complete(blocker.id, Tick::ZERO).unwrap();
    let restored = catalog
        .admit_atomic(
            InstanceId(4),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_affinity(identity),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    assert_eq!(restored.lane, Some(LaneId(2)));
}

#[test]
fn single_completion_and_passive_advance_use_no_placement_snapshots_or_diffs() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_replicated(resource, 2).unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    reset_journal_build_footprint();
    catalog.complete(allocation.id, Tick::ZERO).unwrap();
    assert_eq!(journal_build_footprint(), Default::default());

    reset_journal_build_footprint();
    let operation = catalog.plan_advance_to(Tick::new(1).unwrap()).unwrap();
    assert_eq!(operation.effect_count(), 0);
    assert_eq!(journal_build_footprint(), Default::default());
}

#[test]
fn single_completion_preserves_the_completed_arbiters_local_boundary() {
    let placement = ResourceId(1);
    let service = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_replicated(placement, 1).unwrap();
    catalog
        .insert_divisible(
            service,
            CapacityVector::new(1, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    catalog
        .admit_atomic(InstanceId(2), &[service_demand(service, 2, 10)], Tick::ZERO)
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                placement,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    let delta = catalog.complete(allocation.id, Tick::ZERO).unwrap();

    assert_eq!(delta.next_boundary, None);
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        Some(Tick::new(10).unwrap())
    );
}

#[test]
fn late_placement_rejection_is_pre_mutation_and_uses_no_snapshot_diff_path() {
    let first = ResourceId(1);
    let saturated = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(first, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    catalog.insert_replicated(saturated, 1).unwrap();
    catalog
        .admit_atomic(
            InstanceId(90),
            &[ResourceDemand::new(
                saturated,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    reset_journal_build_footprint();

    let result = catalog.plan_admit_atomic(
        InstanceId(1),
        &[
            ResourceDemand::new(first, CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(saturated, CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        Tick::ZERO,
    );

    assert!(result.is_err());
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(journal_build_footprint(), Default::default());
}
