use std::collections::BTreeMap;

use super::*;

fn capacity(lanes: u32) -> CapacityVector {
    CapacityVector::new(lanes, 0, 0, 10, 0)
}

fn link(id: u32, source: u32, destination: u32, latency: i128) -> crate::engine_v2::RouteLink {
    crate::engine_v2::RouteLink::new(
        RouteLinkId(id),
        RouteEndpointId(source),
        RouteEndpointId(destination),
        capacity(1),
    )
    .with_latency(DurationTick::new(latency).unwrap())
}

#[test]
fn compiled_route_search_matches_the_canonical_oracle_for_general_topologies() {
    let endpoints = (1..=25).map(RouteEndpointId).collect::<Vec<_>>();
    let mut links = vec![
        link(4, 2, 4, 1),
        link(2, 1, 3, 1),
        link(3, 3, 4, 1),
        link(1, 1, 2, 1),
    ];
    links.extend((4..24).map(|source| {
        let id = 10 + source;
        link(id, source, source + 1, 1)
    }));
    links.extend((5..25).map(|destination| {
        let id = 100 + destination;
        link(id, destination, destination - 1, 2)
    }));
    let route = RouteArbiter::with_endpoints(ResourceId(901), 17, endpoints, links).unwrap();
    let mut usage = route.zero_route_usage_for_test();

    let cases = [
        (
            RouteDemand::new(RouteEndpointId(1), RouteEndpointId(4)),
            capacity(1),
        ),
        (
            RouteDemand::new(RouteEndpointId(4), RouteEndpointId(24)),
            capacity(1),
        ),
        (
            RouteDemand::new(RouteEndpointId(24), RouteEndpointId(24)),
            capacity(1),
        ),
        (
            RouteDemand::new(RouteEndpointId(1), RouteEndpointId(25)),
            capacity(1),
        ),
        (
            RouteDemand::new(RouteEndpointId(1), RouteEndpointId(4))
                .with_transfer(7, RoutePolicy::ShortestPathLatency),
            CapacityVector::ZERO,
        ),
    ];
    for (request, demand) in cases {
        let (compiled, canonical) = route
            .compiled_and_canonical_paths_for_test(request, demand, &usage)
            .unwrap();
        assert_eq!(compiled, canonical);
    }

    let (selected, canonical) = route
        .compiled_and_canonical_paths_for_test(
            RouteDemand::new(RouteEndpointId(1), RouteEndpointId(4)),
            capacity(1),
            &usage,
        )
        .unwrap();
    assert_eq!(selected, canonical);
    assert_eq!(
        selected.unwrap().0,
        vec![RouteLinkId(1), RouteLinkId(4)],
        "equal-weight routes retain canonical link-id lexicographic order",
    );

    usage.insert(RouteLinkId(1), capacity(1));
    let (selected, canonical) = route
        .compiled_and_canonical_paths_for_test(
            RouteDemand::new(RouteEndpointId(1), RouteEndpointId(4)),
            capacity(1),
            &usage,
        )
        .unwrap();
    assert_eq!(selected, canonical);
    assert_eq!(
        selected.unwrap().0,
        vec![RouteLinkId(2), RouteLinkId(3)],
        "residual capacity must redirect the route without changing ordering",
    );

    let clone = route.clone();
    assert!(
        route.shares_compiled_topology_for_test(&clone),
        "clones must share the immutable compiled topology",
    );
}

#[test]
fn compiled_route_search_fails_closed_on_a_stale_topology_revision() {
    let mut route = RouteArbiter::with_endpoints(
        ResourceId(902),
        4,
        vec![RouteEndpointId(1), RouteEndpointId(2)],
        vec![link(1, 1, 2, 1)],
    )
    .unwrap();
    let usage = BTreeMap::from([(RouteLinkId(1), CapacityVector::ZERO)]);
    route.invalidate_compiled_topology_revision_for_test();

    let error = route
        .compiled_route_path_for_test(
            RouteDemand::new(RouteEndpointId(1), RouteEndpointId(2)),
            capacity(1),
            &usage,
        )
        .unwrap_err();
    assert!(matches!(error, EngineV2Error::KernelInvariant { .. }));
}
