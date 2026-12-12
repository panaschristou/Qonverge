use super::*;
use crate::engine_v2::{
    AllocationId, Arbiter, CapacityVector, InstanceId, JobId, LaneId, LogicalOpId, ResourceDemand,
    ResourceId, TemplateId, Tick,
};

fn demand(resource: ResourceId) -> ResourceDemand {
    ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
}

#[test]
fn replicated_server_fills_all_available_lanes() {
    let resource = ResourceId(1);
    let mut server = ReplicatedServer::new(resource, 4).unwrap();
    let allocations = (0..4)
        .map(|n| {
            server.admit(
                AllocationId(n),
                InstanceId(n),
                &demand(resource),
                Tick::ZERO,
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert_eq!(
        allocations
            .iter()
            .map(|allocation| allocation.lane.unwrap())
            .collect::<Vec<_>>(),
        vec![LaneId(0), LaneId(1), LaneId(2), LaneId(3)]
    );
    assert!(server
        .admit(
            AllocationId(4),
            InstanceId(4),
            &demand(resource),
            Tick::ZERO,
        )
        .is_err());
}

#[test]
fn preferred_lane_is_used_when_available_and_falls_back_deterministically() {
    let resource = ResourceId(1);
    let mut server = ReplicatedServer::new(resource, 3).unwrap();
    let preferred = demand(resource).with_preferred_lane(LaneId(2));

    let first = server
        .admit(AllocationId(1), InstanceId(1), &preferred, Tick::ZERO)
        .unwrap();
    let second = server
        .admit(AllocationId(2), InstanceId(2), &preferred, Tick::ZERO)
        .unwrap();

    assert_eq!(first.lane, Some(LaneId(2)));
    assert_eq!(second.lane, Some(LaneId(0)));
}

#[test]
fn completion_verifies_identity_and_reuses_the_lowest_free_lane() {
    let resource = ResourceId(1);
    let mut server = ReplicatedServer::new(resource, 2).unwrap();
    let first = server
        .admit(
            AllocationId(10),
            InstanceId(1),
            &demand(resource),
            Tick::ZERO,
        )
        .unwrap();
    server
        .admit(
            AllocationId(11),
            InstanceId(2),
            &demand(resource),
            Tick::ZERO,
        )
        .unwrap();
    let before = server.normalized_signature();

    assert!(server
        .complete(AllocationId(99), Tick::new(5).unwrap())
        .is_err());
    assert_eq!(server.normalized_signature(), before);
    server.complete(first.id, Tick::new(5).unwrap()).unwrap();
    let replacement = server
        .admit(
            AllocationId(12),
            InstanceId(3),
            &demand(resource),
            Tick::new(5).unwrap(),
        )
        .unwrap();

    assert_eq!(replacement.lane, Some(LaneId(0)));
}

#[test]
fn logical_affinity_reuses_its_lane_when_that_lane_is_available() {
    let resource = ResourceId(1);
    let identity = LogicalOpId::new(JobId(1), TemplateId(2), 3, 4, 5, 6);
    let mut server = ReplicatedServer::new(resource, 2).unwrap();
    let lane_zero = server
        .admit(
            AllocationId(1),
            InstanceId(1),
            &demand(resource).with_preferred_lane(LaneId(0)),
            Tick::ZERO,
        )
        .unwrap();
    let affine = server
        .admit(
            AllocationId(2),
            InstanceId(2),
            &demand(resource).with_affinity(identity.clone()),
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(affine.lane, Some(LaneId(1)));

    server
        .complete(lane_zero.id, Tick::new(1).unwrap())
        .unwrap();
    server.complete(affine.id, Tick::new(1).unwrap()).unwrap();
    server
        .admit(
            AllocationId(3),
            InstanceId(3),
            &demand(resource).with_preferred_lane(LaneId(0)),
            Tick::new(1).unwrap(),
        )
        .unwrap();
    let reused = server
        .admit(
            AllocationId(4),
            InstanceId(4),
            &demand(resource).with_affinity(identity),
            Tick::new(1).unwrap(),
        )
        .unwrap();

    assert_eq!(reused.lane, Some(LaneId(1)));
}

#[test]
fn affinity_signature_distinguishes_execution_scope() {
    let resource = ResourceId(1);
    let root_identity = LogicalOpId::new(JobId(1), TemplateId(2), 3, 4, 5, 6);
    let scoped_identity = root_identity
        .clone()
        .with_scope(crate::engine_v2::ExecutionScope::root().child(TemplateId(9), 1));
    let mut root = ReplicatedServer::new(resource, 1).unwrap();
    root.affinity.insert(root_identity, LaneId(0));
    let mut scoped = ReplicatedServer::new(resource, 1).unwrap();
    scoped.affinity.insert(scoped_identity, LaneId(0));

    assert_ne!(root.normalized_signature(), scoped.normalized_signature());
}
