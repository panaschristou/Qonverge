use super::*;

fn append_expected_identity(bytes: &mut Vec<u8>, identity: &LogicalOpId) {
    bytes.extend_from_slice(&identity.job.0.to_le_bytes());
    bytes.extend_from_slice(&identity.template.0.to_le_bytes());
    bytes.extend_from_slice(&(identity.scope.coordinates().len() as u64).to_le_bytes());
    for coordinate in identity.scope.coordinates() {
        bytes.extend_from_slice(&coordinate.spawn.0.to_le_bytes());
        bytes.extend_from_slice(&coordinate.generation.to_le_bytes());
    }
    bytes.extend_from_slice(&identity.iteration.to_le_bytes());
    bytes.extend_from_slice(&identity.branch.to_le_bytes());
    bytes.extend_from_slice(&identity.attempt.to_le_bytes());
    bytes.extend_from_slice(&identity.instance.to_le_bytes());
}

#[test]
fn capacity_vector_rejects_any_overcommitted_dimension() {
    let capacity = CapacityVector::new(4, 8_000, 16_000, 100_000, 10);
    let used = CapacityVector::new(3, 6_000, 12_000, 40_000, 4);

    assert!(capacity.can_fit(used, CapacityVector::new(1, 2_000, 4_000, 60_000, 6)));
    assert!(!capacity.can_fit(used, CapacityVector::new(1, 2_001, 4_000, 60_000, 6)));
    assert!(!capacity.can_fit(used, CapacityVector::new(1, 2_000, 4_001, 60_000, 6)));
    assert!(!capacity.can_fit(used, CapacityVector::new(1, 2_000, 4_000, 60_001, 6)));
    assert!(!capacity.can_fit(used, CapacityVector::new(1, 2_000, 4_000, 60_000, 7)));
}

#[test]
fn capacity_addition_reports_integer_overflow() {
    let maximum = CapacityVector::new(u32::MAX, u32::MAX, u64::MAX, u64::MAX, u32::MAX);
    assert!(maximum
        .checked_add(CapacityVector::new(1, 0, 0, 0, 0))
        .is_err());
}

#[test]
fn resource_demand_defaults_to_no_service_metadata() {
    let demand = ResourceDemand::new(ResourceId(3), CapacityVector::ZERO);

    assert_eq!(demand.service, None);
}

#[test]
fn resource_demand_preserves_service_metadata() {
    let identity = LogicalOpId::new(
        crate::engine_v2::JobId(7),
        crate::engine_v2::TemplateId(11),
        13,
        17,
        19,
        23,
    );
    let service = ServiceDemand::new(identity, WorkAmount::new(29))
        .with_priority(-31)
        .with_weight(37)
        .expect("positive service weight should be accepted");
    let demand =
        ResourceDemand::new(ResourceId(3), CapacityVector::ZERO).with_service(service.clone());

    assert_eq!(demand.service, Some(service));
}

#[test]
fn resource_demand_sink_encoding_matches_complete_schema() {
    let capacity = CapacityVector::new(3, 5, 7, 11, 13);
    let affinity = LogicalOpId::new(
        crate::engine_v2::JobId(-17),
        crate::engine_v2::TemplateId(19),
        23,
        29,
        31,
        37,
    )
    .with_scope(
        crate::engine_v2::ExecutionScope::root().child(crate::engine_v2::TemplateId(41), 43),
    );
    let service_identity = LogicalOpId::new(
        crate::engine_v2::JobId(47),
        crate::engine_v2::TemplateId(53),
        59,
        61,
        67,
        71,
    )
    .with_scope(
        crate::engine_v2::ExecutionScope::root()
            .child(crate::engine_v2::TemplateId(73), 79)
            .child(crate::engine_v2::TemplateId(83), 89),
    );
    let service = ServiceDemand::new(service_identity, WorkAmount::new(97))
        .with_priority(-101)
        .with_weight(103)
        .unwrap();
    let route = RouteDemand::new(RouteEndpointId(107), RouteEndpointId(109))
        .with_transfer(113, RoutePolicy::ShortestPathLatency);
    let demand = ResourceDemand::new(ResourceId(127), capacity)
        .with_preferred_lane(LaneId(131))
        .with_affinity(affinity)
        .with_service(service)
        .with_lock(LockId(137))
        .with_token(TokenId(139))
        .with_route(route)
        .with_batch(BatchDemand::new(CohortId(149)).with_work(WorkAmount::new(151)));

    let mut legacy = Vec::new();
    demand.append_signature(&mut legacy);
    let mut encoded = Vec::new();
    demand.encode_signature(&mut encoded).unwrap();

    let mut expected = Vec::new();
    expected.extend_from_slice(&demand.resource.0.to_le_bytes());
    expected.extend_from_slice(&capacity.lanes.to_le_bytes());
    expected.extend_from_slice(&capacity.compute_milli.to_le_bytes());
    expected.extend_from_slice(&capacity.memory_bytes.to_le_bytes());
    expected.extend_from_slice(&capacity.bandwidth_bytes_per_s.to_le_bytes());
    expected.extend_from_slice(&capacity.qubits.to_le_bytes());
    expected.push(1);
    expected.extend_from_slice(&demand.preferred_lane.unwrap().0.to_le_bytes());
    expected.push(1);
    append_expected_identity(&mut expected, demand.affinity.as_ref().unwrap());
    expected.push(1);
    let service = demand.service.as_ref().unwrap();
    append_expected_identity(&mut expected, &service.identity);
    expected.extend_from_slice(&service.work.raw().to_le_bytes());
    expected.extend_from_slice(&service.priority.to_le_bytes());
    expected.extend_from_slice(&service.weight.to_le_bytes());
    expected.push(1);
    expected.extend_from_slice(&demand.lock.unwrap().0.to_le_bytes());
    expected.push(1);
    expected.extend_from_slice(&demand.token.unwrap().0.to_le_bytes());
    expected.push(1);
    let route = demand.route.unwrap();
    expected.extend_from_slice(&route.source.0.to_le_bytes());
    expected.extend_from_slice(&route.destination.0.to_le_bytes());
    expected.extend_from_slice(&route.payload_bytes.to_le_bytes());
    expected.push(route.policy.tag());
    expected.push(u8::from(route.exclusive));
    expected.push(0);
    expected.push(1);
    let batch = demand.batch.unwrap();
    expected.extend_from_slice(&batch.compatibility.0.to_le_bytes());
    expected.extend_from_slice(&batch.work.raw().to_le_bytes());

    assert_eq!(encoded, expected);
    assert_eq!(encoded, legacy);
}

#[test]
fn service_demand_rejects_zero_weight() {
    let identity = LogicalOpId::new(
        crate::engine_v2::JobId(7),
        crate::engine_v2::TemplateId(11),
        13,
        17,
        19,
        23,
    );

    assert!(ServiceDemand::new(identity, WorkAmount::ZERO)
        .with_weight(0)
        .is_err());
}
