use super::*;

#[test]
fn partitioned_device_runs_disjoint_jobs_and_reuses_released_partitions() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_partitioned(
            resource,
            vec![
                PartitionSpec::new(LaneId(0), CapacityVector::new(1, 0, 0, 0, 10)),
                PartitionSpec::new(LaneId(1), CapacityVector::new(1, 0, 0, 0, 10)),
            ],
            7,
        )
        .unwrap();

    let first = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 10),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let second = catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 10),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    assert_eq!(first.lane, Some(LaneId(0)));
    assert_eq!(second.lane, Some(LaneId(1)));
    assert!(catalog
        .admit_atomic(
            InstanceId(3),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 1),
            )],
            Tick::ZERO,
        )
        .is_err());

    catalog.complete(first.id, Tick::ZERO).unwrap();
    let reused = catalog
        .admit_atomic(
            InstanceId(3),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 6),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    assert_eq!(reused.lane, Some(LaneId(0)));
}

#[test]
fn locks_have_explicit_ownership_independent_of_service_completion() {
    let resource = ResourceId(2);
    let lock = LockId(11);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_locks(resource).unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::ZERO).with_lock(lock);

    let held = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);
    assert_eq!(catalog.lock_owner(resource, lock).unwrap(), Some(held.id));
    assert!(catalog
        .admit_atomic(InstanceId(2), std::slice::from_ref(&demand), Tick::ZERO)
        .is_err());

    catalog.complete(held.id, Tick::new(50).unwrap()).unwrap();
    assert_eq!(catalog.lock_owner(resource, lock).unwrap(), None);
    assert!(catalog
        .admit_atomic(InstanceId(2), &[demand], Tick::new(50).unwrap())
        .is_ok());
}

#[test]
fn bounded_buffer_applies_backpressure_without_losing_fifo_tokens() {
    let resource = ResourceId(3);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let first = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(2))],
            Tick::ZERO,
        )
        .unwrap();

    assert!(catalog
        .admit_atomic(
            InstanceId(3),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(3))],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(
        catalog.buffer_front(resource).unwrap(),
        Some((first.id, TokenId(1)))
    );
    catalog.complete(first.id, Tick::ZERO).unwrap();
    assert_eq!(catalog.buffer_tokens(resource).unwrap(), vec![TokenId(2)]);
}

#[test]
fn drop_oldest_buffer_emits_an_explicit_same_tick_drop_boundary() {
    let resource = ResourceId(4);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 1, BufferOverflowPolicy::DropOldest)
        .unwrap();
    let old = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(2))],
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), Some(Tick::ZERO));
    let delta = catalog.advance_to(Tick::ZERO).unwrap();
    assert_eq!(delta.completed, vec![old.id]);
    assert_eq!(
        delta.dropped,
        vec![BufferDrop {
            allocation: old.id,
            token: TokenId(1),
        }]
    );
    assert_eq!(catalog.buffer_tokens(resource).unwrap(), vec![TokenId(2)]);
    catalog.complete(old.id, Tick::ZERO).unwrap();
}

#[test]
fn route_reserves_every_link_atomically_and_releases_the_exact_path() {
    let route = ResourceId(5);
    let a = RouteEndpointId(1);
    let b = RouteEndpointId(2);
    let c = RouteEndpointId(3);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            9,
            vec![
                RouteLink::new(RouteLinkId(1), a, b, CapacityVector::new(1, 0, 0, 100, 0)),
                RouteLink::new(RouteLinkId(2), b, c, CapacityVector::new(1, 0, 0, 100, 0)),
            ],
        )
        .unwrap();
    let demand = ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 60, 0))
        .with_route(RouteDemand::new(a, c));
    let allocation = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);

    assert_eq!(
        catalog.route_path(allocation.id).unwrap(),
        vec![RouteLinkId(1), RouteLinkId(2)]
    );
    let before = catalog.normalized_signature();
    assert!(catalog
        .admit_atomic(InstanceId(2), std::slice::from_ref(&demand), Tick::ZERO)
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);

    catalog.complete(allocation.id, Tick::ZERO).unwrap();
    assert!(catalog
        .admit_atomic(InstanceId(2), &[demand], Tick::ZERO)
        .is_ok());
}

#[test]
fn stale_route_admission_preserves_timing_rejection_precedence_when_the_path_is_busy() {
    let resource = ResourceId(5);
    let source = RouteEndpointId(1);
    let destination = RouteEndpointId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            resource,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                source,
                destination,
                CapacityVector::new(0, 0, 0, 1, 0),
            )],
        )
        .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(0, 0, 0, 1, 0))
        .with_route(RouteDemand::new(source, destination));
    catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    let before = catalog.normalized_signature();
    let requested = Tick::new(1).unwrap();

    assert!(matches!(
        catalog.plan_admit_atomic(InstanceId(2), &[demand], requested),
        Err(EngineV2Error::AdmissionRejected(
            AdmissionRejection::TimingUnavailable {
                resource: rejected,
                current: Tick::ZERO,
                requested: rejected_tick,
            }
        )) if rejected == resource && rejected_tick == requested
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn batch_timeout_preserves_policy_order_compatibility_and_exact_cost() {
    let resource = ResourceId(6);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_batch(
            resource,
            4,
            DurationTick::new(10).unwrap(),
            LinearBatchCost::new(WorkAmount(5), WorkAmount(2), 3),
        )
        .unwrap();
    for (instance, cohort, now) in [
        (InstanceId(1), CohortId(7), Tick::ZERO),
        (InstanceId(2), CohortId(8), Tick::new(1).unwrap()),
        (InstanceId(3), CohortId(7), Tick::new(2).unwrap()),
    ] {
        catalog.advance_to(now).unwrap();
        catalog
            .admit_atomic(
                instance,
                &[ResourceDemand::new(resource, CapacityVector::ZERO)
                    .with_batch(BatchDemand::new(cohort))],
                now,
            )
            .unwrap();
    }

    assert_eq!(
        catalog.next_internal_boundary(Tick::new(2).unwrap()),
        Some(Tick::new(10).unwrap())
    );
    let delta = catalog.advance_to(Tick::new(10).unwrap()).unwrap();
    assert_eq!(delta.formed_batches.len(), 1);
    assert_eq!(
        delta.formed_batches[0].members,
        vec![InstanceId(1), InstanceId(3)]
    );
    assert_eq!(delta.formed_batches[0].compatibility, CohortId(7));
    assert_eq!(delta.formed_batches[0].cost, WorkAmount(9));
    assert_eq!(
        catalog
            .batch_status(delta.formed_batches[0].allocations[0])
            .unwrap(),
        BatchMemberStatus::Ready
    );
}

#[test]
fn full_compatible_batch_forms_at_the_same_tick_without_waiting_for_timeout() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_batch(
            resource,
            2,
            DurationTick::new(100).unwrap(),
            LinearBatchCost::new(WorkAmount::ZERO, WorkAmount(1), 1),
        )
        .unwrap();
    let demand = || {
        ResourceDemand::new(resource, CapacityVector::ZERO)
            .with_batch(BatchDemand::new(CohortId(1)))
    };
    catalog
        .admit_atomic(InstanceId(1), &[demand()], Tick::ZERO)
        .unwrap();
    catalog
        .admit_atomic(InstanceId(2), &[demand()], Tick::ZERO)
        .unwrap();

    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), Some(Tick::ZERO));
    let delta = catalog.advance_to(Tick::ZERO).unwrap();
    assert_eq!(
        delta.formed_batches[0].members,
        vec![InstanceId(1), InstanceId(2)]
    );
}

#[test]
fn specialized_metadata_cannot_silently_bypass_its_own_arbiter() {
    let resource = ResourceId(8);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_token(TokenId(1))
            ],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn drop_newest_buffer_preserves_the_existing_head_and_reports_the_new_token() {
    let resource = ResourceId(9);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 1, BufferOverflowPolicy::DropNewest)
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::ZERO,
        )
        .unwrap();
    let newest = catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(2))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    let delta = catalog.advance_to(Tick::ZERO).unwrap();
    assert_eq!(delta.completed, vec![newest.id]);
    assert_eq!(
        delta.dropped,
        vec![BufferDrop {
            allocation: newest.id,
            token: TokenId(2),
        }]
    );
    assert_eq!(catalog.buffer_tokens(resource).unwrap(), vec![TokenId(1)]);
}

#[test]
fn buffer_rejects_out_of_order_consumption_without_mutation() {
    let resource = ResourceId(10);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(resource, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let first = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let second = catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(2))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    assert!(catalog.complete(second.id, Tick::ZERO).is_err());
    assert_eq!(catalog.normalized_signature(), before);
    catalog.complete(first.id, Tick::ZERO).unwrap();
}

#[test]
fn batch_cost_overflow_rolls_back_the_exact_pre_boundary_state() {
    let resource = ResourceId(11);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_batch(
            resource,
            1,
            DurationTick::new(10).unwrap(),
            LinearBatchCost::new(WorkAmount(u128::MAX), WorkAmount(1), 1),
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO)
                .with_batch(BatchDemand::new(CohortId(1)))],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(catalog.advance_to(Tick::ZERO).is_err());
    assert_eq!(catalog.normalized_signature(), before);
}
