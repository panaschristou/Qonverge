use crate::engine_v2::{
    Allocation, BatchDemand, CapacityVector, CohortId, DurationTick, FairShareRate, InstanceId,
    JobId, LaneId, LinearBatchCost, LockId, LogicalOpId, PartitionSpec, ResourceCatalog,
    ResourceDemand, ResourceId, RouteDemand, RouteEndpointId, RouteLink, RouteLinkId,
    ServiceDemand, ServiceModel, TemplateId, Tick, TokenId, WorkAmount, WorkRate,
};

use super::arbiter::{catalog_hot_path_footprint, reset_catalog_hot_path_footprint};
use super::operation::{
    journal_build_footprint, reset_journal_build_footprint, ResourceOperationKind,
};

fn identity(instance: u64) -> LogicalOpId {
    LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, instance)
}

fn assert_cancel_round_trip(
    catalog: &mut ResourceCatalog,
    target: Allocation,
    unrelated: &[Allocation],
    now: Tick,
) {
    let before = catalog.normalized_signature();
    let operation = catalog
        .plan_cancel_atomic(target.instance, std::slice::from_ref(&target), now)
        .unwrap();

    assert_eq!(operation.kind, ResourceOperationKind::Cancel);
    assert_eq!(operation.allocations(), std::slice::from_ref(&target));
    assert_eq!(operation.outcome().released, vec![target.clone()]);
    assert!(operation.outcome().boundary_completed.is_empty());
    assert!(operation.outcome().started.is_empty());
    assert!(operation.outcome().dropped.is_empty());
    assert!(operation.outcome().formed_batches.is_empty());
    assert!(operation.outcome().preempted.is_empty());
    assert!(operation.outcome().resumed.is_empty());
    assert_eq!(catalog.normalized_signature(), before);

    catalog.apply_bundle_operation(&operation).unwrap();
    assert!(catalog.allocation_record(target.id).is_none());
    for allocation in unrelated {
        assert_eq!(catalog.allocation_record(allocation.id), Some(allocation));
    }
    catalog.validate_at(now).unwrap();

    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    for allocation in std::iter::once(&target).chain(unrelated) {
        assert_eq!(catalog.allocation_record(allocation.id), Some(allocation));
    }
    catalog.validate_at(now).unwrap();
}

#[derive(Clone, Copy, Debug)]
enum StaticCase {
    Capacity,
    Exclusive,
    Replicated,
    Partitioned,
    Lock,
}

#[test]
fn cancellation_releases_exact_static_placement_lease_and_round_trips() {
    let cases = [
        StaticCase::Capacity,
        StaticCase::Exclusive,
        StaticCase::Replicated,
        StaticCase::Partitioned,
        StaticCase::Lock,
    ];

    for case in cases {
        let resource = ResourceId(1);
        let unrelated_resource = ResourceId(2);
        let mut catalog = ResourceCatalog::new();
        catalog
            .insert_capacity(unrelated_resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
        let unrelated = catalog
            .admit_atomic(
                InstanceId(90),
                &[ResourceDemand::new(
                    unrelated_resource,
                    CapacityVector::new(1, 0, 0, 0, 0),
                )],
                Tick::ZERO,
            )
            .unwrap()
            .remove(0);

        let (target_demand, same_resource_demand) = match case {
            StaticCase::Capacity => {
                catalog
                    .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
                    .unwrap();
                let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
                (demand.clone(), Some(demand))
            }
            StaticCase::Exclusive => {
                catalog.insert_exclusive(resource).unwrap();
                (
                    ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)),
                    None,
                )
            }
            StaticCase::Replicated => {
                catalog.insert_replicated(resource, 2).unwrap();
                let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
                (demand.clone(), Some(demand))
            }
            StaticCase::Partitioned => {
                catalog
                    .insert_partitioned(
                        resource,
                        vec![
                            PartitionSpec::new(LaneId(0), CapacityVector::new(1, 0, 0, 0, 0)),
                            PartitionSpec::new(LaneId(1), CapacityVector::new(1, 0, 0, 0, 0)),
                        ],
                        7,
                    )
                    .unwrap();
                let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
                (demand.clone(), Some(demand))
            }
            StaticCase::Lock => {
                catalog.insert_locks(resource).unwrap();
                (
                    ResourceDemand::new(resource, CapacityVector::ZERO).with_lock(LockId(1)),
                    Some(ResourceDemand::new(resource, CapacityVector::ZERO).with_lock(LockId(2))),
                )
            }
        };
        let target = catalog
            .admit_atomic(InstanceId(1), &[target_demand], Tick::ZERO)
            .unwrap()
            .remove(0);
        let same_resource = same_resource_demand.map(|demand| {
            catalog
                .admit_atomic(InstanceId(2), &[demand], Tick::ZERO)
                .unwrap()
                .remove(0)
        });
        let mut survivors = vec![unrelated.clone()];
        survivors.extend(same_resource);

        assert_cancel_round_trip(&mut catalog, target, &survivors, Tick::ZERO);
    }
}

#[test]
fn cancellation_releases_exact_timed_and_queued_leases_and_round_trips() {
    type Setup = fn() -> (ResourceCatalog, Allocation, Vec<Allocation>);
    let cases: [(&str, Setup); 5] = [
        ("route", route_case),
        ("divisible", divisible_case),
        ("preemptive", preemptive_case),
        ("buffer", buffer_case),
        ("batch", batch_case),
    ];

    for (name, setup) in cases {
        let (mut catalog, target, survivors) = setup();
        assert!(!survivors.is_empty(), "{name} case must retain an occupant");
        assert_cancel_round_trip(&mut catalog, target, &survivors, Tick::ZERO);
    }
}

#[test]
fn cancellation_is_atomic_across_an_instances_resource_bundle() {
    let capacity = ResourceId(1);
    let locks = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(capacity, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    catalog.insert_locks(locks).unwrap();
    let demands = |lock| {
        vec![
            ResourceDemand::new(capacity, CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(locks, CapacityVector::ZERO).with_lock(lock),
        ]
    };
    let target = catalog
        .admit_atomic(InstanceId(1), &demands(LockId(1)), Tick::ZERO)
        .unwrap();
    let survivors = catalog
        .admit_atomic(InstanceId(2), &demands(LockId(2)), Tick::ZERO)
        .unwrap();
    let before = catalog.normalized_signature();

    let operation = catalog
        .plan_cancel_atomic(InstanceId(1), &target, Tick::ZERO)
        .unwrap();
    assert_eq!(operation.effect_count(), 2);
    assert_eq!(operation.outcome().released, target);
    catalog.apply_bundle_operation(&operation).unwrap();
    for allocation in &target {
        assert!(catalog.allocation_record(allocation.id).is_none());
    }
    for allocation in &survivors {
        assert_eq!(catalog.allocation_record(allocation.id), Some(allocation));
    }
    catalog.validate_at(Tick::ZERO).unwrap();

    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.validate_at(Tick::ZERO).unwrap();
}

#[test]
fn same_resource_multi_allocation_cancellation_round_trips_and_reapplies_exactly() {
    let resource = ResourceId(69);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(3, 0, 0, 0, 0))
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let first = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);
    let second = catalog
        .admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap()
        .remove(0);
    let allocations = vec![first, second];
    let before = catalog.normalized_signature();

    let cancellation = catalog
        .plan_cancel_atomic(InstanceId(1), &allocations, Tick::ZERO)
        .unwrap();
    assert_eq!(cancellation.effect_count(), 1);
    catalog.apply_bundle_operation(&cancellation).unwrap();
    let after = catalog.normalized_signature();
    assert!(allocations
        .iter()
        .all(|allocation| catalog.allocation_record(allocation.id).is_none()));

    catalog.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.apply_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), after);
    catalog.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn sequential_cancellations_plan_against_the_projected_catalog_endpoint() {
    let resource = ResourceId(70);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let first = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);
    let second = catalog
        .admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    let first_cancellation = catalog
        .plan_cancel_atomic(first.instance, std::slice::from_ref(&first), Tick::ZERO)
        .unwrap();
    let second_cancellation = catalog
        .plan_cancel_atomic_after(
            &[&first_cancellation],
            second.instance,
            std::slice::from_ref(&second),
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(catalog.normalized_signature(), before);

    catalog
        .preflight_bundle_operation_chain(&[&first_cancellation, &second_cancellation], false, true)
        .unwrap();
    catalog.apply_bundle_operation(&first_cancellation).unwrap();
    catalog
        .apply_bundle_operation(&second_cancellation)
        .unwrap();
    let after = catalog.normalized_signature();
    assert!(catalog.allocation_record(first.id).is_none());
    assert!(catalog.allocation_record(second.id).is_none());

    catalog
        .revert_bundle_operation(&second_cancellation)
        .unwrap();
    catalog
        .revert_bundle_operation(&first_cancellation)
        .unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.apply_bundle_operation(&first_cancellation).unwrap();
    catalog
        .apply_bundle_operation(&second_cancellation)
        .unwrap();
    assert_eq!(catalog.normalized_signature(), after);
}

#[test]
fn cancellation_planning_does_not_scan_or_snapshot_unrelated_catalog_state() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    for id in 2..=258 {
        catalog
            .insert_capacity(ResourceId(id), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    let target = catalog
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

    reset_catalog_hot_path_footprint();
    reset_journal_build_footprint();
    let operation = catalog
        .plan_cancel_atomic(InstanceId(1), &[target], Tick::ZERO)
        .unwrap();

    assert_eq!(operation.effect_count(), 1);
    assert!(operation.journal_units() <= 2);
    assert_eq!(catalog_hot_path_footprint().full_catalog_scans, 0);
    assert_eq!(catalog_hot_path_footprint().arbiter_clones, 0);
    assert_eq!(journal_build_footprint(), Default::default());
}

#[test]
fn shared_and_reserved_cancellation_preserve_exact_progress_and_replace_boundaries() {
    let cases = [
        (
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
            (90, 1),
            Tick::new(100).unwrap(),
        ),
        (
            ServiceModel::RateShared(Box::new(FairShareRate::new(WorkRate::per_tick(1).unwrap()))),
            (95, 1),
            Tick::new(105).unwrap(),
        ),
    ];

    for (model, expected_remaining, expected_boundary) in cases {
        let resource = ResourceId(60);
        let mut catalog = ResourceCatalog::new();
        catalog
            .insert_divisible(resource, CapacityVector::new(2, 0, 0, 0, 0), model)
            .unwrap();
        let demand = |instance| {
            ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                .with_service(ServiceDemand::new(identity(instance), WorkAmount(100)))
        };
        let target = catalog
            .admit_atomic(InstanceId(1), &[demand(1)], Tick::ZERO)
            .unwrap()
            .remove(0);
        let survivor = catalog
            .admit_atomic(InstanceId(2), &[demand(2)], Tick::ZERO)
            .unwrap()
            .remove(0);
        let now = Tick::new(10).unwrap();
        catalog.advance_to(now).unwrap();
        assert_eq!(
            catalog.remaining_exact(survivor.id).unwrap(),
            expected_remaining
        );
        let before = catalog.normalized_signature();

        let cancellation = catalog
            .plan_cancel_atomic(target.instance, std::slice::from_ref(&target), now)
            .unwrap();
        assert_eq!(
            cancellation.outcome().next_boundary,
            Some(expected_boundary)
        );
        catalog.apply_bundle_operation(&cancellation).unwrap();
        assert_eq!(
            catalog.remaining_exact(survivor.id).unwrap(),
            expected_remaining
        );
        catalog.validate_at(now).unwrap();

        catalog.revert_bundle_operation(&cancellation).unwrap();
        assert_eq!(catalog.normalized_signature(), before);
        catalog.validate_at(now).unwrap();
    }
}

#[test]
fn preemptive_cancellation_after_exact_advance_preserves_the_running_record() {
    let resource = ResourceId(61);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let demand = |instance, priority| {
        ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)).with_service(
            ServiceDemand::new(identity(instance), WorkAmount(100)).with_priority(priority),
        )
    };
    let paused = catalog
        .admit_atomic(InstanceId(1), &[demand(1, 1)], Tick::ZERO)
        .unwrap()
        .remove(0);
    let running = catalog
        .preempt_and_admit_atomic(&[paused.id], InstanceId(2), &[demand(2, 2)], Tick::ZERO)
        .unwrap()
        .started
        .remove(0);
    let now = Tick::new(10).unwrap();
    catalog.advance_to(now).unwrap();
    assert_eq!(catalog.remaining_exact(running.id).unwrap(), (90, 1));
    let before = catalog.normalized_signature();

    let cancellation = catalog
        .plan_cancel_atomic(paused.instance, std::slice::from_ref(&paused), now)
        .unwrap();
    assert_eq!(
        cancellation.outcome().next_boundary,
        Some(Tick::new(100).unwrap())
    );
    catalog.apply_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.remaining_exact(running.id).unwrap(), (90, 1));
    catalog.validate_at(now).unwrap();

    catalog.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);

    let single_resource = ResourceId(68);
    let mut single = ResourceCatalog::new();
    single
        .insert_preemptive(single_resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let running = single
        .admit_atomic(
            InstanceId(3),
            &[
                ResourceDemand::new(single_resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_service(ServiceDemand::new(identity(3), WorkAmount(100))),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    single.advance_to(now).unwrap();
    let before = single.normalized_signature();
    let cancellation = single
        .plan_cancel_atomic(running.instance, std::slice::from_ref(&running), now)
        .unwrap();
    assert_eq!(cancellation.outcome().next_boundary, None);
    single.apply_bundle_operation(&cancellation).unwrap();
    single.validate_at(now).unwrap();
    single.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(single.normalized_signature(), before);
}

#[test]
fn route_cancellation_replaces_the_earliest_indexed_boundary() {
    let resource = ResourceId(62);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            resource,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(1),
                RouteEndpointId(2),
                CapacityVector::new(2, 0, 0, 0, 0),
            )
            .with_latency(DurationTick::new(10).unwrap())],
        )
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .with_route(RouteDemand::new(RouteEndpointId(1), RouteEndpointId(2)));
    let earliest = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);
    let now = Tick::new(1).unwrap();
    catalog.advance_to(now).unwrap();
    let later = catalog
        .admit_atomic(InstanceId(2), &[demand], now)
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    let cancellation = catalog
        .plan_cancel_atomic(earliest.instance, std::slice::from_ref(&earliest), now)
        .unwrap();
    assert_eq!(
        cancellation.outcome().next_boundary,
        Some(Tick::new(11).unwrap())
    );
    catalog.apply_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.allocation_record(later.id), Some(&later));
    catalog.validate_at(now).unwrap();

    catalog.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn buffer_cancellation_removes_a_middle_token_and_pending_drop_authority() {
    let resource = ResourceId(63);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 3, super::BufferOverflowPolicy::Backpressure)
        .unwrap();
    let mut allocations = Vec::new();
    for instance in 1..=3 {
        allocations.push(
            catalog
                .admit_atomic(
                    InstanceId(instance),
                    &[ResourceDemand::new(resource, CapacityVector::ZERO)
                        .with_token(TokenId(instance))],
                    Tick::ZERO,
                )
                .unwrap()
                .remove(0),
        );
    }
    let target = allocations[1].clone();
    let now = Tick::new(5).unwrap();
    catalog.advance_to(now).unwrap();
    let before = catalog.normalized_signature();
    let cancellation = catalog
        .plan_cancel_atomic(target.instance, std::slice::from_ref(&target), now)
        .unwrap();
    catalog.apply_bundle_operation(&cancellation).unwrap();
    assert_eq!(
        catalog.buffer_tokens(resource).unwrap(),
        vec![TokenId(1), TokenId(3)]
    );
    catalog.validate_at(now).unwrap();
    catalog.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(
        catalog.buffer_tokens(resource).unwrap(),
        vec![TokenId(1), TokenId(2), TokenId(3)]
    );

    let dropped_resource = ResourceId(64);
    let mut dropped = ResourceCatalog::new();
    dropped
        .insert_buffer(dropped_resource, 1, super::BufferOverflowPolicy::DropNewest)
        .unwrap();
    let demand = |instance| {
        ResourceDemand::new(dropped_resource, CapacityVector::ZERO).with_token(TokenId(instance))
    };
    dropped
        .admit_atomic(InstanceId(1), &[demand(1)], Tick::ZERO)
        .unwrap();
    let pending = dropped
        .admit_atomic(InstanceId(2), &[demand(2)], Tick::ZERO)
        .unwrap()
        .remove(0);
    let before = dropped.normalized_signature();
    let cancellation = dropped
        .plan_cancel_atomic(pending.instance, std::slice::from_ref(&pending), Tick::ZERO)
        .unwrap();
    assert_eq!(cancellation.outcome().next_boundary, None);
    dropped.apply_bundle_operation(&cancellation).unwrap();
    dropped.validate_at(Tick::ZERO).unwrap();
    dropped.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(dropped.normalized_signature(), before);
}

#[test]
fn event_driven_batch_head_cancellation_issues_replacement_timeout_authority() {
    let resource = ResourceId(67);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_event_driven_additive_batch(resource, 4, DurationTick::new(10).unwrap())
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::ZERO)
        .with_batch(BatchDemand::new(CohortId(1)).with_work(WorkAmount(1)));
    let first = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);
    let second = catalog
        .admit_atomic(InstanceId(2), &[demand], Tick::ZERO)
        .unwrap()
        .remove(0);

    let cancellation = catalog
        .plan_cancel_atomic(first.instance, std::slice::from_ref(&first), Tick::ZERO)
        .unwrap();
    assert_eq!(cancellation.outcome().next_boundary, None);
    assert_eq!(
        cancellation.newly_issued_batch_timeouts().unwrap(),
        vec![crate::engine_v2::BatchTimeoutEvent {
            resource,
            compatibility: CohortId(1),
            head: second.id,
            at: Tick::new(10).unwrap(),
        }]
    );
    let before = catalog.normalized_signature();
    catalog.apply_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.allocation_record(second.id), Some(&second));
    catalog.revert_bundle_operation(&cancellation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn forged_and_stale_cancellation_fail_without_mutation() {
    let capacity = ResourceId(65);
    let locks = ResourceId(66);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(capacity, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    catalog.insert_locks(locks).unwrap();
    let target = catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(capacity, CapacityVector::new(1, 0, 0, 0, 0)),
                ResourceDemand::new(locks, CapacityVector::ZERO).with_lock(LockId(1)),
            ],
            Tick::ZERO,
        )
        .unwrap();
    let cancellation = catalog
        .plan_cancel_atomic(InstanceId(1), &target, Tick::ZERO)
        .unwrap();

    let mut forged = cancellation.clone();
    forged.outcome.boundary_completed.push(target[0].id);
    let before_forged = catalog.normalized_signature();
    assert!(catalog.apply_bundle_operation(&forged).is_err());
    assert_eq!(catalog.normalized_signature(), before_forged);

    let mut forged_allocation = target[0].clone();
    forged_allocation.capacity = CapacityVector::ZERO;
    assert!(catalog
        .plan_cancel_atomic(InstanceId(1), &[forged_allocation], Tick::ZERO)
        .is_err());
    assert_eq!(catalog.normalized_signature(), before_forged);
    assert!(catalog
        .plan_cancel_atomic(InstanceId(1), &[], Tick::ZERO)
        .is_err());

    let survivor = catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(
                capacity,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before_stale = catalog.normalized_signature();
    assert!(catalog.apply_bundle_operation(&cancellation).is_err());
    assert_eq!(catalog.normalized_signature(), before_stale);
    assert_eq!(catalog.allocation_record(target[0].id), Some(&target[0]));
    assert_eq!(catalog.allocation_record(target[1].id), Some(&target[1]));
    assert_eq!(catalog.allocation_record(survivor.id), Some(&survivor));
}

fn route_case() -> (ResourceCatalog, Allocation, Vec<Allocation>) {
    let resource = ResourceId(10);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            resource,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(1),
                RouteEndpointId(2),
                CapacityVector::new(2, 0, 0, 0, 0),
            )
            .with_latency(DurationTick::new(10).unwrap())],
        )
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .with_route(RouteDemand::new(RouteEndpointId(1), RouteEndpointId(2)));
    let target = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);
    let survivor = catalog
        .admit_atomic(InstanceId(2), &[demand], Tick::ZERO)
        .unwrap()
        .remove(0);
    (catalog, target, vec![survivor])
}

fn divisible_case() -> (ResourceCatalog, Allocation, Vec<Allocation>) {
    let resource = ResourceId(20);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let demand = |instance| {
        ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .with_service(ServiceDemand::new(identity(instance), WorkAmount(100)))
    };
    let target = catalog
        .admit_atomic(InstanceId(1), &[demand(1)], Tick::ZERO)
        .unwrap()
        .remove(0);
    let survivor = catalog
        .admit_atomic(InstanceId(2), &[demand(2)], Tick::ZERO)
        .unwrap()
        .remove(0);
    (catalog, target, vec![survivor])
}

fn preemptive_case() -> (ResourceCatalog, Allocation, Vec<Allocation>) {
    let resource = ResourceId(30);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let demand = |instance, priority| {
        ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0)).with_service(
            ServiceDemand::new(identity(instance), WorkAmount(100)).with_priority(priority),
        )
    };
    let paused = catalog
        .admit_atomic(InstanceId(1), &[demand(1, 1)], Tick::ZERO)
        .unwrap()
        .remove(0);
    let running = catalog
        .preempt_and_admit_atomic(&[paused.id], InstanceId(2), &[demand(2, 2)], Tick::ZERO)
        .unwrap()
        .started
        .remove(0);
    (catalog, paused, vec![running])
}

fn buffer_case() -> (ResourceCatalog, Allocation, Vec<Allocation>) {
    let resource = ResourceId(40);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 3, super::BufferOverflowPolicy::Backpressure)
        .unwrap();
    let mut allocations = Vec::new();
    for instance in 1..=3 {
        allocations.push(
            catalog
                .admit_atomic(
                    InstanceId(instance),
                    &[ResourceDemand::new(resource, CapacityVector::ZERO)
                        .with_token(TokenId(instance))],
                    Tick::ZERO,
                )
                .unwrap()
                .remove(0),
        );
    }
    let target = allocations.remove(1);
    (catalog, target, allocations)
}

fn batch_case() -> (ResourceCatalog, Allocation, Vec<Allocation>) {
    let resource = ResourceId(50);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_batch(
            resource,
            4,
            DurationTick::new(100).unwrap(),
            LinearBatchCost::new(WorkAmount(1), WorkAmount(0), 1),
        )
        .unwrap();
    let mut allocations = Vec::new();
    for instance in 1..=3 {
        allocations.push(
            catalog
                .admit_atomic(
                    InstanceId(instance),
                    &[
                        ResourceDemand::new(resource, CapacityVector::ZERO).with_batch(
                            BatchDemand::new(CohortId(1)).with_work(WorkAmount(instance as u128)),
                        ),
                    ],
                    Tick::ZERO,
                )
                .unwrap()
                .remove(0),
        );
    }
    let target = allocations.remove(1);
    (catalog, target, allocations)
}
