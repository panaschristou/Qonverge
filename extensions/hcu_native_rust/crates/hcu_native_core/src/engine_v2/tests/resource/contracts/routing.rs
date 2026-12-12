use super::*;

#[test]
fn route_selects_the_lexicographically_first_shortest_feasible_path() {
    let route = ResourceId(12);
    let a = RouteEndpointId(1);
    let b = RouteEndpointId(2);
    let c = RouteEndpointId(3);
    let d = RouteEndpointId(4);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![
                RouteLink::new(RouteLinkId(3), a, d, CapacityVector::new(1, 0, 0, 0, 0)),
                RouteLink::new(RouteLinkId(4), d, c, CapacityVector::new(1, 0, 0, 0, 0)),
                RouteLink::new(RouteLinkId(1), a, b, CapacityVector::new(1, 0, 0, 0, 0)),
                RouteLink::new(RouteLinkId(2), b, c, CapacityVector::new(1, 0, 0, 0, 0)),
            ],
        )
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_route(RouteDemand::new(a, c)),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    assert_eq!(
        catalog.route_path(allocation.id).unwrap(),
        vec![RouteLinkId(1), RouteLinkId(2)]
    );
}

#[test]
fn route_selects_and_times_the_minimum_sum_of_per_hop_transfer_weights() {
    let route = ResourceId(120);
    let a = RouteEndpointId(1);
    let b = RouteEndpointId(2);
    let c = RouteEndpointId(3);
    let bandwidth = u64::try_from(TICKS_PER_SECOND).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![
                RouteLink::new(
                    RouteLinkId(1),
                    a,
                    b,
                    CapacityVector::new(0, 0, 0, bandwidth, 0),
                ),
                RouteLink::new(
                    RouteLinkId(2),
                    b,
                    c,
                    CapacityVector::new(0, 0, 0, bandwidth, 0),
                ),
                RouteLink::new(
                    RouteLinkId(3),
                    a,
                    c,
                    CapacityVector::new(0, 0, 0, bandwidth * 10, 0),
                )
                .with_latency(DurationTick::new(15).unwrap()),
            ],
        )
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                RouteDemand::new(a, c)
                    .with_transfer(10, crate::engine_v2::RoutePolicy::ShortestPathLatency),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    assert_eq!(
        catalog.route_path(allocation.id).unwrap(),
        vec![RouteLinkId(3)]
    );
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        Some(Tick::new(16).unwrap())
    );
}

#[test]
fn transfer_projection_uses_canonical_topology_duration_without_mutation() {
    let route = ResourceId(124);
    let source = ResourceId(1);
    let middle = ResourceId(2);
    let destination = ResourceId(3);
    let bandwidth = u64::try_from(TICKS_PER_SECOND).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![
                RouteLink::new(
                    RouteLinkId(1),
                    RouteEndpointId(source.0),
                    RouteEndpointId(middle.0),
                    CapacityVector::new(0, 0, 0, bandwidth, 0),
                )
                .with_latency(DurationTick::new(2).unwrap()),
                RouteLink::new(
                    RouteLinkId(2),
                    RouteEndpointId(middle.0),
                    RouteEndpointId(destination.0),
                    CapacityVector::new(0, 0, 0, bandwidth, 0),
                )
                .with_latency(DurationTick::new(3).unwrap()),
                RouteLink::new(
                    RouteLinkId(3),
                    RouteEndpointId(source.0),
                    RouteEndpointId(destination.0),
                    CapacityVector::new(0, 0, 0, bandwidth * 10, 0),
                )
                .with_latency(DurationTick::new(10).unwrap()),
            ],
        )
        .unwrap();
    let transfer = TransferTemplate {
        stage: "SEND_DQC".to_string(),
        source,
        destination,
        payload_bytes: 10,
        route_policy: crate::engine_v2::RoutePolicy::ShortestPathLatency,
        duration_override: None,
        persistent_output_buffer: None,
    };
    let before = catalog.normalized_signature();

    assert_eq!(
        catalog.projected_transfer_duration(&transfer).unwrap(),
        DurationTick::new(11).unwrap()
    );
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn transfer_projection_ignores_transient_exclusive_route_occupancy() {
    let route = ResourceId(125);
    let source = ResourceId(1);
    let destination = ResourceId(2);
    let bandwidth = u64::try_from(TICKS_PER_SECOND).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(source.0),
                RouteEndpointId(destination.0),
                CapacityVector::new(0, 0, 0, bandwidth, 0),
            )],
        )
        .unwrap();
    let transfer = TransferTemplate {
        stage: "SEND_DQC".to_string(),
        source,
        destination,
        payload_bytes: 7,
        route_policy: crate::engine_v2::RoutePolicy::ShortestPathLatency,
        duration_override: None,
        persistent_output_buffer: None,
    };
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                RouteDemand::new(RouteEndpointId(source.0), RouteEndpointId(destination.0))
                    .with_transfer(7, transfer.route_policy),
            )],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();

    assert_eq!(
        catalog.projected_transfer_duration(&transfer).unwrap(),
        DurationTick::new(7).unwrap()
    );
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn transfer_projection_handles_local_and_disconnected_endpoints_exactly() {
    let route = ResourceId(126);
    let source = ResourceId(1);
    let destination = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route_with_endpoints(
            route,
            1,
            vec![RouteEndpointId(source.0), RouteEndpointId(destination.0)],
            vec![],
        )
        .unwrap();
    let local = TransferTemplate {
        stage: "SEND_DQC".to_string(),
        source,
        destination: source,
        payload_bytes: u64::MAX,
        route_policy: crate::engine_v2::RoutePolicy::ShortestPathLatency,
        duration_override: None,
        persistent_output_buffer: None,
    };
    let disconnected = TransferTemplate {
        destination,
        ..local.clone()
    };

    assert_eq!(
        catalog.projected_transfer_duration(&local).unwrap(),
        DurationTick::ZERO
    );
    assert!(catalog.projected_transfer_duration(&disconnected).is_err());
}

#[test]
fn active_route_cannot_be_released_before_its_completion_tick() {
    let route = ResourceId(121);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(1),
                RouteEndpointId(2),
                CapacityVector::new(0, 0, 0, 1, 0),
            )],
        )
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                RouteDemand::new(RouteEndpointId(1), RouteEndpointId(2))
                    .with_transfer(1, crate::engine_v2::RoutePolicy::ShortestPathLatency),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    assert!(catalog.complete(allocation.id, Tick::ZERO).is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn route_weight_overflow_and_partial_link_failure_are_atomic() {
    let route = ResourceId(122);
    let mut overflow = ResourceCatalog::new();
    overflow
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(1),
                RouteEndpointId(2),
                CapacityVector::new(0, 0, 0, 1, 0),
            )
            .with_latency(DurationTick::new(i128::MAX).unwrap())],
        )
        .unwrap();
    let before = overflow.normalized_signature();
    assert!(overflow
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                RouteDemand::new(RouteEndpointId(1), RouteEndpointId(2))
                    .with_transfer(1, crate::engine_v2::RoutePolicy::ShortestPathLatency,),
            )],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(overflow.normalized_signature(), before);

    let mut partial = ResourceCatalog::new();
    partial
        .insert_route(
            route,
            1,
            vec![
                RouteLink::new(
                    RouteLinkId(1),
                    RouteEndpointId(1),
                    RouteEndpointId(2),
                    CapacityVector::new(0, 0, 0, 5, 0),
                ),
                RouteLink::new(
                    RouteLinkId(2),
                    RouteEndpointId(2),
                    RouteEndpointId(3),
                    CapacityVector::new(0, 0, 0, 4, 0),
                ),
            ],
        )
        .unwrap();
    let before = partial.normalized_signature();
    assert!(partial
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(route, CapacityVector::new(0, 0, 0, 5, 0),)
                    .with_route(RouteDemand::new(RouteEndpointId(1), RouteEndpointId(3),))
            ],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(partial.normalized_signature(), before);
}

#[test]
fn route_search_skips_request_infeasible_edges_and_keeps_the_feasible_frontier() {
    let route = ResourceId(123);
    for direct in [
        RouteLink::new(
            RouteLinkId(1),
            RouteEndpointId(1),
            RouteEndpointId(3),
            CapacityVector::new(0, 0, 0, 0, 0),
        ),
        RouteLink::new(
            RouteLinkId(1),
            RouteEndpointId(1),
            RouteEndpointId(3),
            CapacityVector::new(0, 0, 0, 1, 0),
        )
        .with_latency(DurationTick::new(i128::MAX).unwrap()),
    ] {
        let mut catalog = ResourceCatalog::new();
        catalog
            .insert_route(
                route,
                1,
                vec![
                    direct,
                    RouteLink::new(
                        RouteLinkId(2),
                        RouteEndpointId(1),
                        RouteEndpointId(2),
                        CapacityVector::new(0, 0, 0, 1, 0),
                    ),
                    RouteLink::new(
                        RouteLinkId(3),
                        RouteEndpointId(2),
                        RouteEndpointId(3),
                        CapacityVector::new(0, 0, 0, 1, 0),
                    ),
                ],
            )
            .unwrap();
        let allocation = catalog
            .admit_atomic(
                InstanceId(1),
                &[ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                    RouteDemand::new(RouteEndpointId(1), RouteEndpointId(3))
                        .with_transfer(1, crate::engine_v2::RoutePolicy::ShortestPathLatency),
                )],
                Tick::ZERO,
            )
            .unwrap()
            .remove(0);

        assert_eq!(
            catalog.route_path(allocation.id).unwrap(),
            vec![RouteLinkId(2), RouteLinkId(3)]
        );
    }
}

#[test]
fn partition_affinity_reuses_a_released_partition_and_busy_preference_falls_back() {
    let resource = ResourceId(13);
    let identity = LogicalOpId::new(JobId(1), TemplateId(2), 3, 4, 5, 6);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_partitioned(
            resource,
            vec![
                PartitionSpec::new(LaneId(0), CapacityVector::new(1, 0, 0, 0, 10)),
                PartitionSpec::new(LaneId(1), CapacityVector::new(1, 0, 0, 0, 20)),
            ],
            1,
        )
        .unwrap();
    let first = catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 5))
                    .with_preferred_lane(LaneId(1))
                    .with_affinity(identity.clone()),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let fallback = catalog
        .admit_atomic(
            InstanceId(2),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 5))
                    .with_preferred_lane(LaneId(1)),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    assert_eq!(fallback.lane, Some(LaneId(0)));

    catalog.complete(first.id, Tick::ZERO).unwrap();
    catalog.complete(fallback.id, Tick::ZERO).unwrap();
    let affinity = catalog
        .admit_atomic(
            InstanceId(3),
            &[
                ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 5))
                    .with_affinity(identity),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    assert_eq!(affinity.lane, Some(LaneId(1)));
}

#[test]
fn topology_and_batch_profile_versions_are_in_recurrence_signatures() {
    let route = ResourceId(14);
    let link = RouteLink::new(
        RouteLinkId(1),
        RouteEndpointId(1),
        RouteEndpointId(2),
        CapacityVector::new(1, 0, 0, 0, 0),
    );
    let mut topology_one = ResourceCatalog::new();
    topology_one.insert_route(route, 1, vec![link]).unwrap();
    let mut topology_two = ResourceCatalog::new();
    topology_two.insert_route(route, 2, vec![link]).unwrap();
    assert_ne!(
        topology_one.normalized_signature(),
        topology_two.normalized_signature()
    );

    let batch = ResourceId(15);
    let mut profile_one = ResourceCatalog::new();
    profile_one
        .insert_batch(
            batch,
            4,
            DurationTick::new(10).unwrap(),
            LinearBatchCost::new(WorkAmount(1), WorkAmount(2), 1),
        )
        .unwrap();
    let mut profile_two = ResourceCatalog::new();
    profile_two
        .insert_batch(
            batch,
            4,
            DurationTick::new(10).unwrap(),
            LinearBatchCost::new(WorkAmount(1), WorkAmount(2), 2),
        )
        .unwrap();
    assert_ne!(
        profile_one.normalized_signature(),
        profile_two.normalized_signature()
    );
}

#[test]
fn duplicate_partition_and_route_link_ids_are_rejected() {
    let duplicate_partition = PartitionSpec::new(LaneId(1), CapacityVector::new(1, 0, 0, 0, 10));
    let mut catalog = ResourceCatalog::new();
    assert!(catalog
        .insert_partitioned(
            ResourceId(16),
            vec![duplicate_partition, duplicate_partition],
            1,
        )
        .is_err());

    let duplicate_link = RouteLink::new(
        RouteLinkId(1),
        RouteEndpointId(1),
        RouteEndpointId(2),
        CapacityVector::new(1, 0, 0, 0, 0),
    );
    assert!(catalog
        .insert_route(ResourceId(17), 1, vec![duplicate_link, duplicate_link])
        .is_err());
}

#[test]
fn catalog_preserves_allocation_token_pairs_for_same_tick_cross_buffer_drops() {
    let first_buffer = ResourceId(18);
    let second_buffer = ResourceId(19);
    let mut catalog = ResourceCatalog::new();
    for resource in [first_buffer, second_buffer] {
        catalog
            .insert_buffer(resource, 1, BufferOverflowPolicy::DropOldest)
            .unwrap();
    }
    let first_old = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(first_buffer, CapacityVector::ZERO).with_token(TokenId(20))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let second_old = catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(second_buffer, CapacityVector::ZERO).with_token(TokenId(10))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog
        .admit_atomic(
            InstanceId(3),
            &[ResourceDemand::new(first_buffer, CapacityVector::ZERO).with_token(TokenId(21))],
            Tick::ZERO,
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(4),
            &[ResourceDemand::new(second_buffer, CapacityVector::ZERO).with_token(TokenId(11))],
            Tick::ZERO,
        )
        .unwrap();

    let delta = catalog.advance_to(Tick::ZERO).unwrap();
    assert_eq!(delta.completed, vec![first_old.id, second_old.id]);
    assert_eq!(
        delta.dropped,
        vec![
            BufferDrop {
                allocation: first_old.id,
                token: TokenId(20),
            },
            BufferDrop {
                allocation: second_old.id,
                token: TokenId(10),
            },
        ]
    );
}

#[test]
fn zero_hop_routes_require_explicit_canonical_endpoint_membership() {
    let route = ResourceId(20);
    let endpoint = RouteEndpointId(7);
    let mut inferred_empty = ResourceCatalog::new();
    inferred_empty.insert_route(route, 1, Vec::new()).unwrap();
    assert!(inferred_empty
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_route(RouteDemand::new(endpoint, endpoint))
            ],
            Tick::ZERO,
        )
        .is_err());

    let mut explicit = ResourceCatalog::new();
    explicit
        .insert_route_with_endpoints(route, 1, vec![endpoint], Vec::new())
        .unwrap();
    let local = explicit
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_route(RouteDemand::new(endpoint, endpoint)),
            ],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    assert!(explicit.route_path(local.id).unwrap().is_empty());
}

#[test]
fn routes_reject_unknown_source_or_destination_without_mutation() {
    let route = ResourceId(21);
    let a = RouteEndpointId(1);
    let b = RouteEndpointId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                a,
                b,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
        )
        .unwrap();
    let before = catalog.normalized_signature();

    for request in [
        RouteDemand::new(RouteEndpointId(99), b),
        RouteDemand::new(a, RouteEndpointId(99)),
    ] {
        assert!(catalog
            .admit_atomic(
                InstanceId(1),
                &[
                    ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 0, 0))
                        .with_route(request)
                ],
                Tick::ZERO,
            )
            .is_err());
        assert_eq!(catalog.normalized_signature(), before);
    }
}
