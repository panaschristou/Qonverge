use super::*;

pub(super) fn affinity(instance: u64) -> LogicalOpId {
    LogicalOpId::new(JobId(7), TemplateId(11), 0, 0, 0, instance)
}

pub(super) fn service_demand(resource: ResourceId, instance: u64, work: u128) -> ResourceDemand {
    ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .with_service(ServiceDemand::new(affinity(instance), WorkAmount(work)))
}

pub(super) fn assert_single_resource_catalog_hot_path() {
    let footprint = catalog_hot_path_footprint();
    assert_eq!(footprint.full_catalog_scans, 0);
    assert_eq!(footprint.resource_entry_visits, 1);
    assert_eq!(footprint.arbiter_clones, 0);
    assert_eq!(journal_build_footprint(), Default::default());
}

pub(super) fn compact_allocation(
    id: u64,
    resource: ResourceId,
    instance: u64,
    lane: Option<LaneId>,
    started_at: Tick,
) -> Allocation {
    Allocation {
        id: AllocationId(id),
        resource,
        instance: InstanceId(instance),
        capacity: CapacityVector::new(1, 0, 0, 0, 0),
        lane,
        lock: None,
        affinity: None,
        started_at,
    }
}
