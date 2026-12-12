use super::*;
use crate::engine_v2::{
    AllocationId, Arbiter, CapacityVector, InstanceId, LaneId, ResourceDemand, ResourceId, Tick,
};

#[test]
fn exclusive_server_allows_exactly_one_active_allocation() {
    let resource = ResourceId(1);
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let mut server = ExclusiveServer::new(resource);

    let first = server
        .admit(AllocationId(1), InstanceId(1), &demand, Tick::ZERO)
        .unwrap();
    assert_eq!(first.lane, Some(LaneId(0)));
    assert!(server
        .admit(AllocationId(2), InstanceId(2), &demand, Tick::ZERO,)
        .is_err());

    server.complete(first.id, Tick::new(1).unwrap()).unwrap();
    assert!(server
        .admit(
            AllocationId(2),
            InstanceId(2),
            &demand,
            Tick::new(1).unwrap(),
        )
        .is_ok());
}
