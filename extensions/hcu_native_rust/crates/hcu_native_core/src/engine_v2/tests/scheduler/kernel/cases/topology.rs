use super::*;
use crate::engine_v2::{
    AdmissionRejection, AdmissionResult, ResourceAvailability, TopologyChange, TopologyEvent,
};

fn demand(resource: ResourceId) -> ResourceDemand {
    ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
}

#[test]
fn drain_is_a_reversible_resource_transaction_and_does_not_block_completion() {
    let resource = ResourceId(1);
    let mut catalog = crate::engine_v2::ResourceCatalog::new();
    catalog.insert_replicated(resource, 2).unwrap();
    let allocations = catalog
        .admit_atomic(InstanceId(1), &[demand(resource)], Tick::ZERO)
        .unwrap();
    let before_drain = catalog.normalized_signature();

    let drain = catalog
        .plan_topology_transition(&[(resource, ResourceAvailability::Draining)])
        .unwrap();
    catalog.apply_bundle_operation(&drain).unwrap();
    let drained = catalog.normalized_signature();
    assert_ne!(drained, before_drain);
    assert_eq!(
        catalog.resource_availability(resource).unwrap(),
        ResourceAvailability::Draining
    );
    assert!(matches!(
        catalog.prepare_admit_atomic(InstanceId(2), &[demand(resource)], Tick::ZERO),
        AdmissionResult::Rejected(AdmissionRejection::ResourceUnavailable { resource: rejected })
            if rejected == resource
    ));

    let complete = catalog
        .plan_complete_atomic(InstanceId(1), &allocations, Tick::ZERO)
        .unwrap();
    catalog.apply_bundle_operation(&complete).unwrap();
    assert_eq!(catalog.allocation_count(), 0);

    catalog.revert_bundle_operation(&complete).unwrap();
    catalog.revert_bundle_operation(&drain).unwrap();
    assert_eq!(catalog.normalized_signature(), before_drain);
    catalog.apply_bundle_operation(&drain).unwrap();
    assert_eq!(catalog.normalized_signature(), drained);
}

#[test]
fn automatic_recovery_binds_to_the_live_epoch_after_intervening_topology_changes() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(resource, 2).unwrap();
    fixtures::operation(
        &mut state,
        1,
        vec![demand(resource)],
        4,
        ResourceClass::Cpu,
        crate::engine_v2::CandidateClass::Regular,
    );
    fixtures::queue(&mut state, 1, 1, 1, 0);

    let recovery_at = Tick::new(10).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(1),
        EventPayload::Topology(TopologyEvent::exact(
            0,
            1,
            vec![TopologyChange::DrainResource {
                resource,
                recovery_at: Some(recovery_at),
            }],
        )),
    ));
    state.events.push(ScheduledEvent::new(
        Tick::new(5).unwrap(),
        SequenceId(2),
        EventPayload::Topology(TopologyEvent::new(1, 2)),
    ));
    state.next_sequence = SequenceId(3);

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.topology_epoch, 1);
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.ready_len(resource), 1);
    assert_eq!(
        state.resources.resource_availability(resource).unwrap(),
        ResourceAvailability::Draining
    );

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.topology_epoch, 2);
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.ready_len(resource), 1);

    Kernel::step(&mut state).unwrap();
    assert_eq!(state.topology_epoch, 3);
    assert_eq!(state.running_count(), 1);
    assert_eq!(state.ready_len(resource), 0);
    assert_eq!(
        state.resources.resource_availability(resource).unwrap(),
        ResourceAvailability::Available
    );
}

#[test]
fn malformed_topology_change_is_failure_atomic() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state.resources.insert_exclusive(resource).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Topology(TopologyEvent::exact(
            0,
            1,
            vec![
                TopologyChange::DrainResource {
                    resource,
                    recovery_at: None,
                },
                TopologyChange::RecoverResource { resource },
            ],
        )),
    ));
    state.next_sequence = SequenceId(1);
    let before = state.normalized_signature();

    assert!(Kernel::step(&mut state).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.topology_epoch, 0);
    assert_eq!(
        state.resources.resource_availability(resource).unwrap(),
        ResourceAvailability::Available
    );
}

#[test]
fn topology_resource_transaction_requires_an_exact_epoch_increment() {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state.resources.insert_exclusive(resource).unwrap();
    let before = state.normalized_signature();

    let operation = state
        .resources
        .plan_topology_transition(&[(resource, ResourceAvailability::Draining)])
        .unwrap();
    let mut missing_epoch = TransitionDelta {
        boundary: BoundaryReason::TopologyChange,
        ..TransitionDelta::default()
    };
    missing_epoch.resource_operations.push(operation);
    assert!(state.apply_delta(&missing_epoch).is_err());
    assert_eq!(state.normalized_signature(), before);

    let leap = TransitionDelta {
        boundary: BoundaryReason::TopologyChange,
        topology_epoch: Some(ValueChange::new(0, 2)),
        ..TransitionDelta::default()
    };
    assert!(state.apply_delta(&leap).is_err());
    assert_eq!(state.normalized_signature(), before);
}
