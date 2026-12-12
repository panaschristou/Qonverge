use super::*;
use crate::engine_v2::{
    ActiveWork, AllocationId, CohortId, InstanceId, JobId, LogicalOpId, RateFunction, ResourceId,
    ResumeDelta, ServiceDemand, ServiceModel, ServiceStatus, TemplateId, Tick, TokenId, WorkAmount,
    WorkRate,
};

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
        self.version().to_le_bytes().to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

fn service_demand(
    resource: ResourceId,
    instance: u64,
    work: u128,
    priority: i32,
) -> ResourceDemand {
    let identity = LogicalOpId::new(JobId(1), TemplateId(2), 0, 0, 0, instance);
    ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .with_service(ServiceDemand::new(identity, WorkAmount(work)).with_priority(priority))
}

fn catalog() -> ResourceCatalog {
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(ResourceId(1), CapacityVector::new(4, 8_000, 16_000, 0, 0))
        .unwrap();
    catalog
        .insert_capacity(ResourceId(2), CapacityVector::new(0, 0, 0, 100_000, 0))
        .unwrap();
    catalog
}

#[test]
#[ignore = "release-only compact admission planner allocation guard"]
fn single_resource_admission_planning_avoids_temporary_heap_storage() {
    const ITERATIONS: usize = 128;

    let catalog = catalog();
    let demand = ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0));
    let before = crate::test_allocator::snapshot();

    for instance in 1..=ITERATIONS {
        std::hint::black_box(
            catalog
                .plan_admit_atomic(
                    InstanceId(u64::try_from(instance).unwrap()),
                    std::slice::from_ref(&demand),
                    Tick::ZERO,
                )
                .unwrap(),
        );
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(
        allocation.allocation_calls,
        u64::try_from(ITERATIONS * 7).unwrap(),
        "compact single-resource planning must not allocate canonical-order or uniqueness scratch: {allocation:?}"
    );
    assert_eq!(allocation.allocated_bytes, 140_288, "{allocation:?}");
}

#[test]
fn compact_admission_planner_spills_without_reordering_arbitrary_bundles() {
    let mut catalog = ResourceCatalog::new();
    for resource in 100..112 {
        catalog
            .insert_capacity(ResourceId(resource), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    let demands = (100..112)
        .rev()
        .map(|resource| {
            ResourceDemand::new(ResourceId(resource), CapacityVector::new(1, 0, 0, 0, 0))
        })
        .collect::<Vec<_>>();
    let before = catalog.normalized_signature();

    let operation = catalog
        .plan_admit_atomic(InstanceId(1), &demands, Tick::ZERO)
        .unwrap();

    assert_eq!(
        operation
            .allocations()
            .iter()
            .map(|allocation| allocation.resource)
            .collect::<Vec<_>>(),
        demands
            .iter()
            .map(|demand| demand.resource)
            .collect::<Vec<_>>()
    );
    catalog.apply_bundle_operation(&operation).unwrap();
    catalog.revert_bundle_operation(&operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

fn compact_mixed_admission_fixture() -> (ResourceCatalog, Vec<ResourceDemand>) {
    let capacity = ResourceId(30);
    let route = ResourceId(20);
    let buffer = ResourceId(10);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(capacity, CapacityVector::new(4, 0, 0, 0, 0))
        .unwrap();
    catalog
        .insert_route(
            route,
            7,
            vec![
                RouteLink::new(
                    RouteLinkId(1),
                    RouteEndpointId(100),
                    RouteEndpointId(101),
                    CapacityVector::new(2, 0, 0, 0, 0),
                )
                .with_latency(DurationTick::new(3).unwrap()),
                RouteLink::new(
                    RouteLinkId(2),
                    RouteEndpointId(101),
                    RouteEndpointId(102),
                    CapacityVector::new(2, 0, 0, 0, 0),
                )
                .with_latency(DurationTick::new(5).unwrap()),
            ],
        )
        .unwrap();
    catalog
        .insert_buffer(buffer, 4, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let demands = vec![
        ResourceDemand::new(capacity, CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(TokenId(99)),
        ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 0, 0))
            .with_route(RouteDemand::new(RouteEndpointId(100), RouteEndpointId(102))),
    ];
    (catalog, demands)
}

#[test]
fn flat_compact_admission_matches_rich_apply_revert_and_public_operation() {
    let (origin, demands) = compact_mixed_admission_fixture();
    let instance = InstanceId(41);
    let rich = origin
        .plan_admit_atomic(instance, &demands, Tick::ZERO)
        .unwrap();
    let mut expected = origin.clone();
    expected.apply_bundle_operation(&rich).unwrap();

    let mut actual = origin.clone();
    let mut scratch = CompactResourceAdmission::default();
    let prepared = actual
        .plan_compact_admit_atomic_reusing(instance, &demands, Tick::ZERO, &mut scratch)
        .unwrap()
        .expect("capacity, route, and buffer admit through the flat tape");
    assert_eq!(prepared.materialize_operation(), rich);

    let applied = actual
        .commit_prepared_compact_resource_admission(prepared, None)
        .unwrap();
    assert_eq!(actual, expected);
    actual.revert_applied_compact_resource_admission(&applied);
    assert_eq!(actual, origin);
}

#[test]
fn flat_compact_admission_spills_arbitrary_cardinality_without_reordering() {
    let mut origin = ResourceCatalog::new();
    for resource in 100..124 {
        origin
            .insert_capacity(ResourceId(resource), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    let demands = (100..124)
        .rev()
        .map(|resource| {
            ResourceDemand::new(ResourceId(resource), CapacityVector::new(1, 0, 0, 0, 0))
        })
        .collect::<Vec<_>>();
    let instance = InstanceId(77);
    let rich = origin
        .plan_admit_atomic(instance, &demands, Tick::ZERO)
        .unwrap();
    let mut actual = origin.clone();
    let mut scratch = CompactResourceAdmission::default();
    let prepared = actual
        .plan_compact_admit_atomic_reusing(instance, &demands, Tick::ZERO, &mut scratch)
        .unwrap()
        .expect("arbitrary capacity cardinality uses the flat tape");
    assert_eq!(prepared.materialize_operation(), rich);
    let applied = actual
        .commit_prepared_compact_resource_admission(prepared, None)
        .unwrap();
    assert_eq!(
        applied
            .allocations()
            .iter()
            .map(|allocation| allocation.resource)
            .collect::<Vec<_>>(),
        demands
            .iter()
            .map(|demand| demand.resource)
            .collect::<Vec<_>>()
    );
    actual.revert_applied_compact_resource_admission(&applied);
    assert_eq!(actual, origin);
}

#[test]
fn flat_compact_admission_postcondition_failure_is_atomic() {
    let (mut catalog, demands) = compact_mixed_admission_fixture();
    let before = catalog.clone();
    let mut scratch = CompactResourceAdmission::default();
    let mut prepared = catalog
        .plan_compact_admit_atomic_reusing(InstanceId(9), &demands, Tick::ZERO, &mut scratch)
        .unwrap()
        .unwrap();
    prepared.corrupt_next_boundary_for_test();

    assert!(catalog
        .commit_prepared_compact_resource_admission(prepared, None)
        .is_err());
    assert_eq!(catalog, before);
}

fn catalog_with_inert_padding() -> ResourceCatalog {
    let mut catalog = ResourceCatalog::new();
    for resource in 1_000..2_024 {
        catalog
            .insert_capacity(ResourceId(resource), CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    catalog
}

fn scalar_active_capacity_resources(
    catalog: &ResourceCatalog,
) -> Result<Vec<ResourceId>, EngineV2Error> {
    catalog
        .resource_ids()
        .filter_map(|resource| match catalog.used(resource) {
            Ok(CapacityVector::ZERO) => None,
            Ok(_) => Some(Ok(resource)),
            Err(error) => Some(Err(error)),
        })
        .collect()
}

#[test]
fn active_capacity_resource_index_is_an_exact_full_scan_oracle_through_revert() {
    let mut catalog = catalog_with_inert_padding();
    let active = ResourceId(2_024);
    let zero_capacity = ResourceId(2_025);
    catalog
        .insert_replicated(active, 8)
        .expect("active replicated resource is valid");
    catalog
        .insert_capacity(zero_capacity, CapacityVector::ZERO)
        .expect("zero-capacity resource is valid");

    let active_operation = catalog
        .plan_admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                active,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .expect("active admission is valid");
    let zero_operation = catalog
        .plan_admit_atomic_at_frontier(
            InstanceId(2),
            &[ResourceDemand::new(zero_capacity, CapacityVector::ZERO)],
            Tick::ZERO,
            active_operation.next_allocation_after,
        )
        .expect("zero-capacity admission is valid");

    assert_eq!(
        catalog.active_capacity_resources().unwrap().as_slice(),
        scalar_active_capacity_resources(&catalog).unwrap()
    );

    catalog.apply_bundle_operation(&active_operation).unwrap();
    assert_eq!(
        catalog.active_capacity_resources().unwrap().as_slice(),
        scalar_active_capacity_resources(&catalog).unwrap()
    );
    catalog.apply_bundle_operation(&zero_operation).unwrap();
    assert_eq!(
        catalog.active_capacity_resources().unwrap().as_slice(),
        scalar_active_capacity_resources(&catalog).unwrap(),
        "zero-capacity allocations may be indexed candidates but must not become active"
    );

    catalog.revert_bundle_operation(&zero_operation).unwrap();
    catalog.revert_bundle_operation(&active_operation).unwrap();
    assert_eq!(
        catalog.active_capacity_resources().unwrap().as_slice(),
        scalar_active_capacity_resources(&catalog).unwrap()
    );
}

#[test]
fn catalog_clone_shares_entries_and_detaches_only_the_mutated_resource() {
    let original = catalog();
    let original_signature = original.normalized_signature();

    reset_catalog_hot_path_footprint();
    let mut cloned = original.clone();
    let clone_footprint = catalog_hot_path_footprint();

    assert_eq!(clone_footprint.catalog_clones, 1);
    assert_eq!(clone_footprint.catalog_clone_resource_entries, 2);
    assert_eq!(
        clone_footprint.arbiter_clones, 0,
        "catalog clone must not deep-clone any resource arbiter"
    );
    assert!(
        original.resources[&ResourceId(1)].shares_storage_with(&cloned.resources[&ResourceId(1)])
    );
    assert!(
        original.resources[&ResourceId(2)].shares_storage_with(&cloned.resources[&ResourceId(2)])
    );

    cloned
        .admit_atomic(
            InstanceId(100),
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(original.normalized_signature(), original_signature);
    assert_ne!(cloned.normalized_signature(), original_signature);
    assert!(
        !original.resources[&ResourceId(1)].shares_storage_with(&cloned.resources[&ResourceId(1)])
    );
    assert!(
        original.resources[&ResourceId(2)].shares_storage_with(&cloned.resources[&ResourceId(2)])
    );
}

#[test]
fn route_lookup_visits_only_the_indexed_candidate() {
    let mut catalog = catalog_with_inert_padding();
    let route = ResourceId(50);
    catalog
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(10),
                RouteEndpointId(11),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
        )
        .unwrap();

    reset_catalog_hot_path_footprint();
    assert_eq!(
        catalog
            .route_resource(ResourceId(10), ResourceId(11))
            .unwrap(),
        route
    );
    assert_eq!(
        catalog_hot_path_footprint(),
        CatalogHotPathFootprint {
            resource_entry_visits: 1,
            ..CatalogHotPathFootprint::default()
        }
    );
}

#[test]
fn cohort_lookup_visits_only_the_indexed_candidate() {
    let mut catalog = catalog_with_inert_padding();
    let device = ResourceId(9);
    let cohort = ResourceId(51);
    catalog.insert_cohort_batch(cohort, device).unwrap();

    reset_catalog_hot_path_footprint();
    assert_eq!(catalog.cohort_resource(device).unwrap(), cohort);
    assert_eq!(
        catalog_hot_path_footprint(),
        CatalogHotPathFootprint {
            resource_entry_visits: 1,
            ..CatalogHotPathFootprint::default()
        }
    );
}

#[test]
fn advance_planning_visits_only_active_clock_resources() {
    let mut catalog = catalog_with_inert_padding();
    let route = ResourceId(52);
    catalog
        .insert_route(
            route,
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(10),
                RouteEndpointId(11),
                CapacityVector::new(1, 0, 0, 0, 0),
            )
            .with_latency(DurationTick::new(10).unwrap())],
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
                    CapacityVector::new(1, 0, 0, 0, 0),
                )],
            )
            .unwrap();
    }

    reset_catalog_hot_path_footprint();
    let at = Tick::new(7).unwrap();
    let idle_operation = catalog.plan_advance_to(at).unwrap();
    assert_eq!(
        catalog_hot_path_footprint(),
        CatalogHotPathFootprint::default()
    );
    assert_eq!(idle_operation.touched_resource_count(), 0);
    catalog.apply_bundle_operation(&idle_operation).unwrap();
    catalog.validate_at(at).unwrap();

    catalog
        .admit_atomic(
            InstanceId(1),
            &[
                ResourceDemand::new(route, CapacityVector::new(1, 0, 0, 0, 0))
                    .with_route(RouteDemand::new(RouteEndpointId(10), RouteEndpointId(11))),
            ],
            at,
        )
        .unwrap();
    let before = catalog.normalized_signature();
    reset_catalog_hot_path_footprint();
    let active_operation = catalog.plan_advance_to(Tick::new(8).unwrap()).unwrap();
    assert_eq!(
        catalog_hot_path_footprint(),
        CatalogHotPathFootprint {
            resource_entry_visits: 1,
            ..CatalogHotPathFootprint::default()
        }
    );
    assert_eq!(active_operation.touched_resource_count(), 1);

    catalog.apply_bundle_operation(&active_operation).unwrap();
    let after = catalog.normalized_signature();
    catalog.validate_at(Tick::new(8).unwrap()).unwrap();
    catalog.revert_bundle_operation(&active_operation).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
    catalog.apply_bundle_operation(&active_operation).unwrap();
    assert_eq!(catalog.normalized_signature(), after);
}

#[test]
fn catalog_validation_rejects_each_corrupted_lookup_index() {
    let mut route_catalog = ResourceCatalog::new();
    route_catalog
        .insert_route(
            ResourceId(50),
            1,
            vec![RouteLink::new(
                RouteLinkId(1),
                RouteEndpointId(10),
                RouteEndpointId(11),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
        )
        .unwrap();
    route_catalog.lookup_index.routes_by_endpoint.clear();
    assert!(route_catalog.validate().is_err());

    let mut cohort_catalog = ResourceCatalog::new();
    cohort_catalog
        .insert_cohort_batch(ResourceId(51), ResourceId(9))
        .unwrap();
    cohort_catalog.lookup_index.cohorts_by_device.clear();
    assert!(cohort_catalog.validate().is_err());

    let mut clocked_catalog = ResourceCatalog::new();
    clocked_catalog
        .insert_buffer(ResourceId(52), 1, BufferOverflowPolicy::Backpressure)
        .unwrap();
    clocked_catalog.lookup_index.clocked_resources.clear();
    assert!(clocked_catalog.validate().is_err());
}

#[test]
fn boundary_index_projects_exact_minimum_over_touched_overrides() {
    let mut index = ResourceBoundaryIndex::default();
    index.set(ResourceId(1), Some(Tick::new(10).unwrap()));
    index.set(ResourceId(2), Some(Tick::new(5).unwrap()));
    index.set(ResourceId(3), None);
    assert_eq!(index.minimum(), Some(Tick::new(5).unwrap()));

    let clearing = BTreeMap::from([(ResourceId(2), None)]);
    assert_eq!(
        index.minimum_with_overrides(&clearing),
        Some(Tick::new(10).unwrap())
    );

    let replacing = BTreeMap::from([
        (ResourceId(1), Some(Tick::new(30).unwrap())),
        (ResourceId(2), Some(Tick::new(20).unwrap())),
    ]);
    assert_eq!(
        index.minimum_with_overrides(&replacing),
        Some(Tick::new(20).unwrap())
    );

    index.set(ResourceId(2), None);
    assert_eq!(index.minimum(), Some(Tick::new(10).unwrap()));
    assert_eq!(index.get(ResourceId(2)), None);
}

#[test]
fn boundary_index_does_not_mutate_an_unchanged_exact_endpoint() {
    reset_catalog_hot_path_footprint();
    let mut index = ResourceBoundaryIndex::default();
    let boundary = Some(Tick::new(10).unwrap());
    index.set(ResourceId(1), boundary);
    index.set(ResourceId(1), boundary);

    let footprint = catalog_hot_path_footprint();
    assert_eq!(footprint.boundary_index_set_calls, 2);
    assert_eq!(footprint.boundary_index_unchanged_sets, 1);
    assert_eq!(
        footprint.boundary_index_mutations, 1,
        "an exact unchanged boundary must not tear down and rebuild the canonical index"
    );
    assert_eq!(index.get(ResourceId(1)), boundary);
    assert_eq!(index.minimum(), boundary);
}

#[test]
fn bounded_resource_boundary_recurrence_churn_is_allocation_free_after_warmup() {
    let mut index = ResourceBoundaryIndex::default();
    index.set(ResourceId(1), Some(Tick::new(1).unwrap()));
    index.set(ResourceId(2), Some(Tick::new(2).unwrap()));

    let before = crate::test_allocator::snapshot();
    for raw in 3..67_i128 {
        index.set(ResourceId(2), Some(Tick::new(raw).unwrap()));
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(
        allocation.allocation_calls, 0,
        "bounded exact resource-boundary churn rebuilt heap nodes: {allocation:?}"
    );
    assert_eq!(index.minimum(), Some(Tick::new(1).unwrap()));
    assert_eq!(index.get(ResourceId(2)), Some(Tick::new(66).unwrap()));
}

#[test]
fn atomic_bundle_rolls_back_when_one_resource_rejects() {
    let mut catalog = catalog();
    let before = catalog.normalized_signature();
    let demands = vec![
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 2_000, 4_000, 0, 0)),
        ResourceDemand::new(ResourceId(2), CapacityVector::new(0, 0, 0, 100_001, 0)),
    ];

    assert!(catalog
        .admit_atomic(InstanceId(7), &demands, Tick::ZERO)
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(catalog.allocation_count(), 0);
}

#[test]
fn atomic_bundle_commits_every_resource_with_stable_allocation_ids() {
    let mut catalog = catalog();
    let demands = vec![
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 2_000, 4_000, 0, 0)),
        ResourceDemand::new(ResourceId(2), CapacityVector::new(0, 0, 0, 60_000, 0)),
    ];

    let allocations = catalog
        .admit_atomic(InstanceId(7), &demands, Tick::new(5).unwrap())
        .unwrap();

    assert_eq!(allocations.len(), 2);
    assert_eq!(allocations[0].id, AllocationId(0));
    assert_eq!(allocations[1].id, AllocationId(1));
    assert_eq!(catalog.allocation_count(), 2);
    assert_eq!(catalog.used(ResourceId(1)).unwrap(), demands[0].capacity);
    assert_eq!(catalog.used(ResourceId(2)).unwrap(), demands[1].capacity);
}

#[test]
fn partitioned_catalog_rejects_a_coherently_forged_nonexistent_lane() {
    let resource = ResourceId(40);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_partitioned(
            resource,
            vec![PartitionSpec::new(
                LaneId(0),
                CapacityVector::new(0, 0, 0, 0, 8),
            )],
            1,
        )
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(7),
            &[ResourceDemand::new(
                resource,
                CapacityVector::new(0, 0, 0, 0, 4),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let entry = catalog.resources.get_mut(&resource).unwrap();
    let ResourceArbiter::Partitioned(device) = &mut entry.arbiter else {
        panic!("expected partitioned device");
    };
    device.allocations.get_mut(&LaneId(0)).unwrap().lane = Some(LaneId(9));
    assert_eq!(
        catalog.allocation_record(allocation.id).unwrap().lane,
        Some(LaneId(9))
    );

    assert!(catalog.validate().is_err());
}

#[test]
fn drain_before_refill_rejects_two_active_groups_on_load_apply_and_revert() {
    let resource = ResourceId(41);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_cohort_batch(resource, ResourceId(9))
        .unwrap();
    let first = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(resource, CapacityVector::ZERO)
                .with_batch(super::super::BatchDemand::new(CohortId(7)))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let second = catalog
        .admit_atomic(
            InstanceId(2),
            &[ResourceDemand::new(resource, CapacityVector::ZERO)
                .with_batch(super::super::BatchDemand::new(CohortId(8)))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let formation = catalog.plan_advance_to(Tick::ZERO).unwrap();

    let mut malformed_apply = formation.clone();
    assert!(catalog.set_batch_member_ready_endpoint_for_test(
        &mut malformed_apply,
        true,
        resource,
        second.id,
    ));
    let before_apply = catalog.normalized_signature();
    assert!(catalog.apply_bundle_operation(&malformed_apply).is_err());
    assert_eq!(catalog.normalized_signature(), before_apply);

    catalog.apply_bundle_operation(&formation).unwrap();
    let mut malformed_loaded = catalog.clone();
    let entry = malformed_loaded.resources.get_mut(&resource).unwrap();
    let ResourceArbiter::Batch(server) = &mut entry.arbiter else {
        panic!("expected cohort BatchServer");
    };
    server.records.get_mut(&second.id).unwrap().status = BatchMemberStatus::Ready;
    server.queue.retain(|allocation| *allocation != second.id);
    server.next_boundary = None;
    assert!(malformed_loaded.validate().is_err());

    let completion = catalog
        .plan_complete_atomic(InstanceId(1), &[first], Tick::ZERO)
        .unwrap();
    catalog.apply_bundle_operation(&completion).unwrap();
    catalog.validate().unwrap();
    let mut malformed_revert = completion;
    assert!(catalog.set_batch_member_ready_endpoint_for_test(
        &mut malformed_revert,
        false,
        resource,
        second.id,
    ));
    let before_revert = catalog.normalized_signature();
    assert!(catalog.revert_bundle_operation(&malformed_revert).is_err());
    assert_eq!(catalog.normalized_signature(), before_revert);
}

#[test]
fn duplicate_resource_in_bundle_fails_without_mutation() {
    let mut catalog = catalog();
    let before = catalog.normalized_signature();
    let demands = vec![
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
        ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
    ];

    assert!(catalog
        .admit_atomic(InstanceId(1), &demands, Tick::ZERO)
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn completing_allocation_releases_exact_capacity() {
    let mut catalog = catalog();
    let demand = ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 2_000, 4_000, 0, 0));
    let allocation = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap()
        .remove(0);

    let released = catalog
        .complete(allocation.id, Tick::new(10).unwrap())
        .unwrap();

    assert_eq!(released.released, vec![allocation]);
    assert_eq!(catalog.used(ResourceId(1)).unwrap(), CapacityVector::ZERO);
    assert_eq!(catalog.allocation_count(), 0);
}

#[test]
fn catalog_exposes_concurrent_replicated_lanes_through_atomic_admission() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog.insert_replicated(resource, 2).unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));

    let first = catalog
        .admit_atomic(InstanceId(1), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();
    let second = catalog
        .admit_atomic(InstanceId(2), std::slice::from_ref(&demand), Tick::ZERO)
        .unwrap();

    assert_eq!(first[0].lane, Some(LaneId(0)));
    assert_eq!(second[0].lane, Some(LaneId(1)));
    assert!(catalog
        .admit_atomic(InstanceId(3), std::slice::from_ref(&demand), Tick::ZERO)
        .is_err());
}

#[test]
fn catalog_owns_divisible_admission_progress_completion_and_release() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let demand = service_demand(resource, 1, 10, 0);
    let allocation = catalog
        .admit_atomic(InstanceId(1), &[demand], Tick::ZERO)
        .unwrap()
        .remove(0);

    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        Some(Tick::new(10).unwrap())
    );
    let progress = catalog.advance_to(Tick::new(10).unwrap()).unwrap();
    assert_eq!(progress.completed, vec![allocation.id]);
    assert_eq!(progress.next_boundary, None);
    assert_eq!(
        catalog.service_status(allocation.id).unwrap(),
        ServiceStatus::Completed
    );

    let released = catalog
        .complete(allocation.id, Tick::new(10).unwrap())
        .unwrap();
    assert_eq!(released.released, vec![allocation]);
    assert_eq!(catalog.used(resource).unwrap(), CapacityVector::ZERO);
    assert_eq!(catalog.allocation_count(), 0);
}

#[test]
fn zero_work_service_completes_at_the_same_tick_through_the_catalog() {
    let resource = ResourceId(7);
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
            &[service_demand(resource, 1, 0, 0)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), Some(Tick::ZERO));
    assert_eq!(
        catalog.advance_to(Tick::ZERO).unwrap().completed,
        vec![allocation.id]
    );
    assert_eq!(
        catalog
            .complete(allocation.id, Tick::ZERO)
            .unwrap()
            .released,
        vec![allocation]
    );
}

#[test]
fn zero_work_release_waits_for_its_same_tick_completion_notification() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let running = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 10, 0)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let zero = catalog
        .admit_atomic(
            InstanceId(2),
            &[service_demand(resource, 2, 0, 0)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();

    assert!(catalog.complete(zero.id, Tick::ZERO).is_err());
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(
        catalog.advance_to(Tick::ZERO).unwrap().completed,
        vec![zero.id]
    );
    assert_eq!(
        catalog.next_internal_boundary(Tick::ZERO),
        Some(Tick::new(10).unwrap())
    );
    assert_eq!(catalog.remaining_exact(running.id).unwrap(), (10, 1));
    assert_eq!(
        catalog.complete(zero.id, Tick::ZERO).unwrap().released,
        vec![zero]
    );
}

#[test]
fn zero_work_preemptive_service_completes_at_the_same_tick() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 0, 0)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    assert_eq!(catalog.next_internal_boundary(Tick::ZERO), Some(Tick::ZERO));
    assert_eq!(
        catalog.advance_to(Tick::ZERO).unwrap().completed,
        vec![allocation.id]
    );
}

#[test]
fn atomic_bundle_rolls_back_when_divisible_rate_initialization_fails() {
    let capacity_resource = ResourceId(1);
    let service_resource = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(capacity_resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    catalog
        .insert_divisible(
            service_resource,
            CapacityVector::new(1, 0, 0, 0, 0),
            ServiceModel::RateShared(Box::new(MalformedRate)),
        )
        .unwrap();
    let before = catalog.normalized_signature();
    let demands = [
        ResourceDemand::new(capacity_resource, CapacityVector::new(1, 0, 0, 0, 0)),
        service_demand(service_resource, 1, 10, 0),
    ];

    assert!(matches!(
        catalog.admit_atomic(InstanceId(1), &demands, Tick::ZERO),
        Err(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(catalog.allocation_count(), 0);
}

#[test]
fn catalog_progress_rolls_back_all_resources_when_a_later_boundary_rejects() {
    let mut catalog = ResourceCatalog::new();
    for resource in [ResourceId(1), ResourceId(2)] {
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
            &[service_demand(ResourceId(1), 1, 20, 0)],
            Tick::ZERO,
        )
        .unwrap();
    catalog
        .admit_atomic(
            InstanceId(2),
            &[service_demand(ResourceId(2), 2, 10, 0)],
            Tick::ZERO,
        )
        .unwrap();
    let before = catalog.normalized_signature();

    assert!(matches!(
        catalog.advance_to(Tick::new(15).unwrap()),
        Err(EngineV2Error::BoundaryCrossed { .. })
    ));
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn catalog_preemption_and_resume_are_explicit_policy_selected_commands() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let low = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(resource, 1, 100, 1)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog.advance_to(Tick::new(25).unwrap()).unwrap();

    let preemption = catalog
        .preempt_and_admit_atomic(
            &[low.id],
            InstanceId(2),
            &[service_demand(resource, 2, 10, 10)],
            Tick::new(25).unwrap(),
        )
        .unwrap();
    assert_eq!(preemption.preempted, vec![low.id]);
    assert_eq!(catalog.remaining(low.id).unwrap(), WorkAmount(75));
    assert_eq!(
        catalog.service_status(low.id).unwrap(),
        ServiceStatus::Paused
    );

    let high = preemption.started[0].clone();
    assert_eq!(
        catalog
            .advance_to(Tick::new(35).unwrap())
            .unwrap()
            .completed,
        vec![high.id]
    );
    catalog.complete(high.id, Tick::new(35).unwrap()).unwrap();
    assert_eq!(
        catalog
            .resume_preempted(low.id, Tick::new(35).unwrap())
            .unwrap(),
        ResumeDelta { resumed: low.id }
    );
}

#[test]
fn non_preemptive_resource_rejects_preemption_without_mutation() {
    let resource = ResourceId(7);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let running = catalog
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
    let before = catalog.normalized_signature();

    assert!(catalog
        .preempt_and_admit_atomic(
            &[running.id],
            InstanceId(2),
            &[service_demand(resource, 2, 10, 10)],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn preemptive_replacement_bundle_is_admitted_atomically_across_resources() {
    let memory = ResourceId(1);
    let compute = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(memory, CapacityVector::new(0, 0, 100, 0, 0))
        .unwrap();
    catalog
        .insert_preemptive(compute, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let low = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(compute, 1, 100, 1)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let demands = [
        ResourceDemand::new(memory, CapacityVector::new(0, 0, 80, 0, 0)),
        service_demand(compute, 2, 10, 10),
    ];

    let delta = catalog
        .preempt_and_admit_atomic(&[low.id], InstanceId(2), &demands, Tick::ZERO)
        .unwrap();

    assert_eq!(delta.preempted, vec![low.id]);
    assert_eq!(delta.started.len(), 2);
    assert_eq!(delta.started[0].resource, memory);
    assert_eq!(delta.started[1].resource, compute);
    assert_eq!(catalog.used(memory).unwrap(), demands[0].capacity);
    assert_eq!(catalog.allocation_count(), 3);
}

#[test]
fn preemptive_bundle_replaces_multiple_policy_selected_victims_atomically() {
    let compute_a = ResourceId(1);
    let compute_b = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    for resource in [compute_a, compute_b] {
        catalog
            .insert_preemptive(resource, WorkRate::per_tick(1).unwrap())
            .unwrap();
    }
    let low_a = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(compute_a, 1, 100, 1)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let low_b = catalog
        .admit_atomic(
            InstanceId(2),
            &[service_demand(compute_b, 2, 100, 1)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let demands = [
        service_demand(compute_a, 3, 10, 10),
        service_demand(compute_b, 4, 20, 10),
    ];

    let delta = catalog
        .preempt_and_admit_atomic(&[low_a.id, low_b.id], InstanceId(3), &demands, Tick::ZERO)
        .unwrap();

    assert_eq!(delta.preempted, vec![low_a.id, low_b.id]);
    assert_eq!(delta.started.len(), 2);
    assert_eq!(delta.started[0].resource, compute_a);
    assert_eq!(delta.started[1].resource, compute_b);
    assert_eq!(
        catalog.service_status(low_a.id).unwrap(),
        ServiceStatus::Paused
    );
    assert_eq!(
        catalog.service_status(low_b.id).unwrap(),
        ServiceStatus::Paused
    );
}

#[test]
fn failed_replacement_after_an_earlier_admission_restores_the_whole_catalog() {
    let memory = ResourceId(1);
    let compute = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(memory, CapacityVector::new(0, 0, 100, 0, 0))
        .unwrap();
    catalog
        .insert_preemptive(compute, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let low = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(compute, 1, 100, 1)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();
    let demands = [
        ResourceDemand::new(memory, CapacityVector::new(0, 0, 80, 0, 0)),
        service_demand(compute, 2, 10, 10),
    ];

    // Reusing the victim's instance fails only after memory admission and
    // preemption have begun, exercising transactional rollback.
    assert!(catalog
        .preempt_and_admit_atomic(&[low.id], InstanceId(1), &demands, Tick::ZERO)
        .is_err());

    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(catalog.used(memory).unwrap(), CapacityVector::ZERO);
    assert_eq!(
        catalog.service_status(low.id).unwrap(),
        ServiceStatus::Running
    );
}

#[test]
fn failed_preemptive_replacement_bundle_restores_victim_and_other_resources() {
    let memory = ResourceId(1);
    let compute = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(memory, CapacityVector::new(0, 0, 10, 0, 0))
        .unwrap();
    catalog
        .insert_preemptive(compute, WorkRate::per_tick(1).unwrap())
        .unwrap();
    let low = catalog
        .admit_atomic(
            InstanceId(1),
            &[service_demand(compute, 1, 100, 1)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let before = catalog.normalized_signature();
    let demands = [
        service_demand(compute, 2, 10, 10),
        ResourceDemand::new(memory, CapacityVector::new(0, 0, 11, 0, 0)),
    ];

    assert!(catalog
        .preempt_and_admit_atomic(&[low.id], InstanceId(2), &demands, Tick::ZERO)
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
    assert_eq!(
        catalog.service_status(low.id).unwrap(),
        ServiceStatus::Running
    );
}

#[test]
fn validation_rejects_an_arbiter_allocation_without_reverse_owner_mapping() {
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let allocation = catalog
        .admit_atomic(
            InstanceId(1),
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    catalog.allocation_owners.remove(&allocation.id);

    assert!(catalog.validate().is_err());
}
