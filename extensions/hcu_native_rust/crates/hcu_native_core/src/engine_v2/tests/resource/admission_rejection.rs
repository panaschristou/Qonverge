use crate::engine_v2::{
    AdmissionRejection, AdmissionResult, AllocationId, CohortId, DurationTick, EngineV2Error,
    InstanceId, JobId, LaneId, LockId, LogicalOpId, ResourceId, TemplateId, Tick, TokenId,
};

use super::route::{configure_route_search_for_test, route_search_expansions};
use super::{
    ActiveWork, Arbiter, BatchDemand, BufferOverflowPolicy, CapacityVector, PartitionSpec,
    RateFunction, ReplicatedServer, ResourceCatalog, ResourceDemand, RouteDemand, RouteEndpointId,
    RouteLink, RouteLinkId, ServiceDemand, ServiceModel, WorkAmount, WorkRate,
};

fn capacity(units: u32) -> CapacityVector {
    CapacityVector::new(units, 0, 0, 0, 0)
}

fn service_demand(resource: ResourceId, instance: u64, work: u128) -> ResourceDemand {
    ResourceDemand::new(resource, capacity(1)).with_service(ServiceDemand::new(
        LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, instance),
        WorkAmount(work),
    ))
}

#[derive(Clone, Debug)]
struct MalformedRate;

impl RateFunction for MalformedRate {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        Ok(vec![
            WorkRate {
                numerator: 1,
                denominator: 0,
            };
            active.len()
        ])
    }

    fn version(&self) -> u64 {
        1
    }

    fn normalized_signature(&self) -> Vec<u8> {
        b"malformed-rate".to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

fn assert_rejected(
    result: AdmissionResult<super::ResourceBundleOperation>,
    expected: AdmissionRejection,
) {
    match result {
        AdmissionResult::Rejected(actual) => assert_eq!(actual, expected),
        AdmissionResult::Prepared(_) => panic!("expected transient admission rejection"),
        AdmissionResult::Fault(error) => panic!("expected rejection, got fault: {error}"),
    }
}

#[test]
fn fatal_demand_fault_outranks_an_earlier_transient_rejection_without_mutation() {
    let saturated = ResourceId(1);
    let invalid_lane = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(saturated, capacity(1)).unwrap();
    catalog.insert_replicated(invalid_lane, 1).unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(saturated, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    let demands = [
        ResourceDemand::new(saturated, capacity(1)),
        ResourceDemand::new(invalid_lane, capacity(1)).with_preferred_lane(LaneId(9)),
    ];

    let result = catalog.prepare_admit_atomic(InstanceId(2), &demands, Tick::ZERO);

    assert!(matches!(
        result,
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn equal_precedence_rejections_follow_canonical_resource_order() {
    let lower = ResourceId(10);
    let higher = ResourceId(20);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(lower, capacity(1)).unwrap();
    catalog.insert_capacity(higher, capacity(1)).unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(lower, capacity(1)),
                ResourceDemand::new(higher, capacity(1)),
            ],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();

    assert_rejected(
        catalog.prepare_admit_atomic(
            InstanceId(2),
            &[
                ResourceDemand::new(higher, capacity(1)),
                ResourceDemand::new(lower, capacity(1)),
            ],
            Tick::ZERO,
        ),
        AdmissionRejection::CapacityUnavailable { resource: lower },
    );
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn canonical_preflight_preserves_input_allocation_order() {
    let lower = ResourceId(10);
    let higher = ResourceId(20);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(lower, capacity(1)).unwrap();
    catalog.insert_capacity(higher, capacity(1)).unwrap();
    let before = catalog.normalized_signature();

    let AdmissionResult::Prepared(operation) = catalog.prepare_admit_atomic(
        InstanceId(1),
        &[
            ResourceDemand::new(higher, capacity(1)),
            ResourceDemand::new(lower, capacity(1)),
        ],
        Tick::ZERO,
    ) else {
        panic!("expected prepared admission");
    };

    assert_eq!(
        operation
            .allocations()
            .iter()
            .map(|allocation| (allocation.resource, allocation.id))
            .collect::<Vec<_>>(),
        vec![(higher, AllocationId(0)), (lower, AllocationId(1))]
    );
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn typed_rejection_matrix_covers_every_transient_resource_category() {
    let mut capacity_catalog = ResourceCatalog::new();
    let capacity_resource = ResourceId(1);
    capacity_catalog
        .insert_capacity(capacity_resource, capacity(1))
        .unwrap();
    capacity_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(capacity_resource, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        capacity_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(capacity_resource, capacity(1))],
            Tick::ZERO,
        ),
        AdmissionRejection::CapacityUnavailable {
            resource: capacity_resource,
        },
    );

    let mut lane_catalog = ResourceCatalog::new();
    let lane_resource = ResourceId(2);
    lane_catalog.insert_replicated(lane_resource, 1).unwrap();
    lane_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(lane_resource, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        lane_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(lane_resource, capacity(1))],
            Tick::ZERO,
        ),
        AdmissionRejection::LaneUnavailable {
            resource: lane_resource,
            preferred: None,
        },
    );

    let mut partition_catalog = ResourceCatalog::new();
    let partition_resource = ResourceId(3);
    partition_catalog
        .insert_partitioned(
            partition_resource,
            vec![PartitionSpec::new(LaneId(7), capacity(1))],
            1,
        )
        .unwrap();
    partition_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(partition_resource, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        partition_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(partition_resource, capacity(1))],
            Tick::ZERO,
        ),
        AdmissionRejection::PartitionUnavailable {
            resource: partition_resource,
            preferred: None,
        },
    );

    let mut route_catalog = ResourceCatalog::new();
    let route_resource = ResourceId(4);
    let source = RouteEndpointId(1);
    let destination = RouteEndpointId(2);
    route_catalog
        .insert_route(
            route_resource,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                source,
                destination,
                capacity(1),
            )],
        )
        .unwrap();
    let route_demand = ResourceDemand::new(route_resource, capacity(1))
        .with_route(RouteDemand::new(source, destination));
    route_catalog
        .admit_atomic(
            InstanceId(1),
            std::slice::from_ref(&route_demand),
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        route_catalog.prepare_admit_atomic(
            InstanceId(2),
            std::slice::from_ref(&route_demand),
            Tick::ZERO,
        ),
        AdmissionRejection::RouteUnavailable {
            resource: route_resource,
        },
    );

    let mut ownership_catalog = ResourceCatalog::new();
    let ownership_resource = ResourceId(5);
    ownership_catalog
        .insert_exclusive(ownership_resource)
        .unwrap();
    ownership_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(ownership_resource, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        ownership_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(ownership_resource, capacity(1))],
            Tick::ZERO,
        ),
        AdmissionRejection::OwnershipUnavailable {
            resource: ownership_resource,
        },
    );

    let mut lock_catalog = ResourceCatalog::new();
    let lock_resource = ResourceId(6);
    let lock = LockId(9);
    lock_catalog.insert_locks(lock_resource).unwrap();
    lock_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(lock_resource, CapacityVector::ZERO).with_lock(lock)],
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        lock_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(lock_resource, CapacityVector::ZERO).with_lock(lock)],
            Tick::ZERO,
        ),
        AdmissionRejection::LockUnavailable {
            resource: lock_resource,
            lock,
        },
    );

    let mut buffer_catalog = ResourceCatalog::new();
    let buffer_resource = ResourceId(7);
    buffer_catalog
        .insert_buffer(buffer_resource, 1, BufferOverflowPolicy::Backpressure)
        .unwrap();
    buffer_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(buffer_resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::ZERO,
        )
        .unwrap();
    assert_rejected(
        buffer_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(buffer_resource, CapacityVector::ZERO).with_token(TokenId(2))],
            Tick::ZERO,
        ),
        AdmissionRejection::BufferUnavailable {
            resource: buffer_resource,
        },
    );

    let mut batch_catalog = ResourceCatalog::new();
    let batch_resource = ResourceId(8);
    batch_catalog
        .insert_cohort_batch(batch_resource, ResourceId(80))
        .unwrap();
    batch_catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(batch_resource, CapacityVector::ZERO)
                .with_batch(BatchDemand::new(CohortId(1)))],
            Tick::ZERO,
        )
        .unwrap();
    batch_catalog.advance_to(Tick::ZERO).unwrap();
    assert_rejected(
        batch_catalog.prepare_admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(batch_resource, CapacityVector::ZERO)
                .with_batch(BatchDemand::new(CohortId(2)))],
            Tick::ZERO,
        ),
        AdmissionRejection::BatchUnavailable {
            resource: batch_resource,
        },
    );

    let mut timing_catalog = ResourceCatalog::new();
    let timing_resource = ResourceId(9);
    timing_catalog
        .insert_buffer(timing_resource, 1, BufferOverflowPolicy::Backpressure)
        .unwrap();
    assert_rejected(
        timing_catalog.prepare_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(timing_resource, CapacityVector::ZERO).with_token(TokenId(1))],
            Tick::new(1).unwrap(),
        ),
        AdmissionRejection::TimingUnavailable {
            resource: timing_resource,
            current: Tick::ZERO,
            requested: Tick::new(1).unwrap(),
        },
    );
}

#[test]
fn legacy_result_boundary_retains_the_typed_rejection() {
    let resource = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(resource, capacity(1)).unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();

    assert!(matches!(
        catalog.admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, capacity(1))],
            Tick::ZERO,
        ),
        Err(EngineV2Error::AdmissionRejected(
            AdmissionRejection::CapacityUnavailable { resource: rejected }
        )) if rejected == resource
    ));
}

#[test]
fn direct_arbiter_rejection_and_fault_paths_are_pre_mutation() {
    let resource = ResourceId(1);
    let demand = ResourceDemand::new(resource, capacity(1));
    let mut server = ReplicatedServer::new(resource, 1).unwrap();
    server
        .admit(AllocationId(1), InstanceId(1), &demand, Tick::ZERO)
        .unwrap();
    let occupied = server.normalized_signature();

    assert!(matches!(
        server.admit(AllocationId(2), InstanceId(2), &demand, Tick::ZERO),
        Err(EngineV2Error::AdmissionRejected(
            AdmissionRejection::LaneUnavailable { resource: rejected, .. }
        )) if rejected == resource
    ));
    assert_eq!(server.normalized_signature(), occupied);

    let invalid = demand.with_preferred_lane(LaneId(9));
    assert!(matches!(
        server.admit(AllocationId(2), InstanceId(2), &invalid, Tick::ZERO),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(server.normalized_signature(), occupied);
}

#[test]
fn oversized_replicated_demand_is_a_lane_rejection_without_mutation() {
    let resource = ResourceId(1);
    let catalog = {
        let mut catalog = ResourceCatalog::new();
        catalog.insert_replicated(resource, 1).unwrap();
        catalog
    };
    let before = catalog.normalized_signature();

    assert_rejected(
        catalog.prepare_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, capacity(2))],
            Tick::ZERO,
        ),
        AdmissionRejection::LaneUnavailable {
            resource,
            preferred: None,
        },
    );
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn duplicate_and_unknown_demands_are_faults_even_when_another_resource_is_saturated() {
    let saturated = ResourceId(1);
    let unknown = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(saturated, capacity(1)).unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(saturated, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.prepare_admit_atomic(
            InstanceId(2),
            &[
                ResourceDemand::new(saturated, capacity(1)),
                ResourceDemand::new(unknown, capacity(1)),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Fault(EngineV2Error::UnknownResource(_))
    ));
    assert!(matches!(
        catalog.prepare_admit_atomic(
            InstanceId(2),
            &[
                ResourceDemand::new(saturated, capacity(1)),
                ResourceDemand::new(saturated, capacity(1)),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn invalid_clocked_demands_outrank_transient_timing_unavailability() {
    let mut catalogs_and_demands = Vec::new();

    let mut buffer = ResourceCatalog::new();
    buffer
        .insert_buffer(ResourceId(1), 1, BufferOverflowPolicy::Backpressure)
        .unwrap();
    catalogs_and_demands.push((
        buffer,
        ResourceDemand::new(ResourceId(1), CapacityVector::ZERO),
    ));

    let mut batch = ResourceCatalog::new();
    batch
        .insert_cohort_batch(ResourceId(2), ResourceId(20))
        .unwrap();
    catalogs_and_demands.push((
        batch,
        ResourceDemand::new(ResourceId(2), CapacityVector::ZERO),
    ));

    let mut route = ResourceCatalog::new();
    route
        .insert_route_with_endpoints(ResourceId(3), 1, vec![RouteEndpointId(1)], Vec::new())
        .unwrap();
    catalogs_and_demands.push((
        route,
        ResourceDemand::new(ResourceId(3), CapacityVector::ZERO),
    ));

    let mut divisible = ResourceCatalog::new();
    divisible
        .insert_divisible(
            ResourceId(4),
            capacity(1),
            super::ServiceModel::ReservedCapacity(super::WorkRate::new(1, 1).unwrap()),
        )
        .unwrap();
    catalogs_and_demands.push((divisible, ResourceDemand::new(ResourceId(4), capacity(1))));

    let mut preemptive = ResourceCatalog::new();
    preemptive
        .insert_preemptive(ResourceId(5), super::WorkRate::new(1, 1).unwrap())
        .unwrap();
    catalogs_and_demands.push((preemptive, ResourceDemand::new(ResourceId(5), capacity(1))));

    for (catalog, demand) in catalogs_and_demands {
        let before = catalog.normalized_signature();
        assert!(matches!(
            catalog.prepare_admit_atomic(InstanceId(1), &[demand], Tick::new(1).unwrap(),),
            AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
        ));
        assert_eq!(catalog.normalized_signature(), before);
    }
}

#[test]
fn deferred_planning_fault_outranks_an_earlier_transient_rejection() {
    let saturated = ResourceId(1);
    let malformed = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(saturated, capacity(1)).unwrap();
    catalog
        .insert_divisible(
            malformed,
            capacity(1),
            ServiceModel::RateShared(Box::new(MalformedRate)),
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(saturated, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.prepare_admit_atomic(
            InstanceId(2),
            &[
                ResourceDemand::new(saturated, capacity(1)),
                service_demand(malformed, 2, 10),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Fault(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn static_validation_outranks_an_earlier_deferred_planning_fault() {
    let malformed = ResourceId(1);
    let invalid = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            malformed,
            capacity(1),
            ServiceModel::RateShared(Box::new(MalformedRate)),
        )
        .unwrap();
    catalog.insert_capacity(invalid, capacity(1)).unwrap();
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.prepare_admit_atomic(
            InstanceId(1),
            &[
                service_demand(malformed, 1, 10),
                ResourceDemand::new(invalid, capacity(1)).with_preferred_lane(LaneId(0)),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn preemptive_static_validation_outranks_an_earlier_deferred_planning_fault() {
    let malformed = ResourceId(1);
    let invalid = ResourceId(2);
    let victim_resource = ResourceId(3);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            malformed,
            capacity(1),
            ServiceModel::RateShared(Box::new(MalformedRate)),
        )
        .unwrap();
    catalog.insert_capacity(invalid, capacity(1)).unwrap();
    catalog
        .insert_preemptive(victim_resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let victim = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(victim_resource, 1, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.prepare_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(2),
            &[
                service_demand(malformed, 2, 10),
                ResourceDemand::new(invalid, capacity(1)).with_preferred_lane(LaneId(0)),
                service_demand(victim_resource, 2, 10),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn preemptive_victim_fault_outranks_an_earlier_transient_rejection() {
    let saturated = ResourceId(1);
    let victim_resource = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(saturated, capacity(1)).unwrap();
    catalog
        .insert_preemptive(victim_resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(saturated, capacity(1))],
            Tick::ZERO,
        )
        .unwrap();
    let victim = catalog
        .admit_atomic(
            InstanceId(2),
            &[service_demand(victim_resource, 2, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.prepare_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(3),
            &[
                ResourceDemand::new(saturated, capacity(1)),
                ResourceDemand::new(victim_resource, capacity(1)),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn preemptive_victim_timing_is_transient_after_static_validation() {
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
    let before = catalog.normalized_signature();
    let requested = Tick::new(1).unwrap();

    assert!(matches!(
        catalog.prepare_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(2),
            &[ResourceDemand::new(resource, capacity(1))],
            requested,
        ),
        AdmissionResult::Fault(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);

    assert_rejected(
        catalog.prepare_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(2),
            &[service_demand(resource, 2, 10)],
            requested,
        ),
        AdmissionRejection::TimingUnavailable {
            resource,
            current: Tick::ZERO,
            requested,
        },
    );
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn equal_preemptive_rejections_follow_canonical_resource_order() {
    let lower = ResourceId(1);
    let higher = ResourceId(2);
    let victim_resource = ResourceId(3);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_capacity(lower, capacity(1)).unwrap();
    catalog.insert_capacity(higher, capacity(1)).unwrap();
    catalog
        .insert_preemptive(victim_resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(lower, capacity(1)),
                ResourceDemand::new(higher, capacity(1)),
            ],
            Tick::ZERO,
        )
        .unwrap();
    let victim = catalog
        .admit_atomic(
            InstanceId(2),
            &[service_demand(victim_resource, 2, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.prepare_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(3),
            &[
                ResourceDemand::new(higher, capacity(1)),
                service_demand(victim_resource, 3, 10),
                ResourceDemand::new(lower, capacity(1)),
            ],
            Tick::ZERO,
        ),
        AdmissionResult::Rejected(AdmissionRejection::CapacityUnavailable { resource })
            if resource == lower
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn mixed_preemptive_route_bundle_selects_its_route_once() {
    let route = ResourceId(1);
    let victim_resource = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(1),
                RouteEndpointId(2),
                capacity(1),
            )],
        )
        .unwrap();
    catalog
        .insert_preemptive(victim_resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let victim = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(victim_resource, 1, 100)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();
    configure_route_search_for_test(false);

    catalog
        .plan_preempt_and_admit_atomic(
            &[victim.id],
            InstanceId(2),
            &[
                ResourceDemand::new(route, capacity(1))
                    .with_route(RouteDemand::new(RouteEndpointId(1), RouteEndpointId(2))),
                service_demand(victim_resource, 2, 10),
            ],
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(route_search_expansions(), 2);
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn batch_service_start_with_an_invalid_controller_is_a_fatal_model_error() {
    let batch = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_fixed_batch(batch, 2, DurationTick::new(1).unwrap(), WorkAmount::ZERO)
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.plan_batch_service_start(InstanceId(1), batch, Tick::ZERO),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
}
