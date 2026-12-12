use std::collections::BTreeMap;

use super::super::{
    BoundaryReason, EngineV2Error, EventPayload, ResourceAvailability, ScheduledEvent,
    SchedulerState, SequenceId, Tick, TopologyChange, TopologyEvent, TopologyTransition,
    TransitionDelta, ValueChange,
};
use super::action_delta;

pub(super) fn apply(
    state: &SchedulerState,
    event: &TopologyEvent,
) -> Result<TransitionDelta, EngineV2Error> {
    let transition = event.resolve(state.now, state.topology_epoch)?;
    validate_changes(state, &transition)?;

    let mut delta = action_delta(BoundaryReason::TopologyChange);
    delta.topology_epoch = Some(ValueChange::new(
        transition.previous_epoch,
        transition.next_epoch,
    ));

    let mut availability = Vec::with_capacity(transition.changes.len());
    let mut recoveries = BTreeMap::<Tick, Vec<TopologyChange>>::new();
    for change in &transition.changes {
        match *change {
            TopologyChange::DrainResource {
                resource,
                recovery_at,
            } => {
                availability.push((resource, ResourceAvailability::Draining));
                if let Some(at) = recovery_at {
                    recoveries
                        .entry(at)
                        .or_default()
                        .push(TopologyChange::RecoverResource { resource });
                }
            }
            TopologyChange::RecoverResource { resource } => {
                availability.push((resource, ResourceAvailability::Available));
            }
        }
    }
    if !availability.is_empty() {
        delta
            .resource_operations
            .push(state.resources.plan_topology_transition(&availability)?);
    }

    let mut sequence = state.next_sequence;
    for (at, changes) in recoveries {
        delta.scheduled.push(ScheduledEvent::new(
            at,
            sequence,
            EventPayload::Topology(TopologyEvent::increment_current(changes)),
        ));
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    if sequence != state.next_sequence {
        delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    }
    Ok(delta)
}

fn validate_changes(
    state: &SchedulerState,
    transition: &TopologyTransition,
) -> Result<(), EngineV2Error> {
    if transition.at != state.now {
        return Err(EngineV2Error::ModelValidation(
            "topology transition tick does not match scheduler time".to_string(),
        ));
    }
    if transition
        .changes
        .windows(2)
        .any(|pair| pair[0].resource() >= pair[1].resource())
    {
        return Err(EngineV2Error::ModelValidation(
            "topology changes must have unique increasing resource ids".to_string(),
        ));
    }
    for change in &transition.changes {
        let resource = change.resource();
        let current = state.resources.resource_availability(resource)?;
        match *change {
            TopologyChange::DrainResource { recovery_at, .. } => {
                if current != ResourceAvailability::Available {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "resource {} is already draining",
                        resource.0
                    )));
                }
                if recovery_at.is_some_and(|at| at <= transition.at) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "resource {} recovery must follow its drain tick",
                        resource.0
                    )));
                }
            }
            TopologyChange::RecoverResource { .. } => {
                if current != ResourceAvailability::Draining {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "resource {} is not draining",
                        resource.0
                    )));
                }
            }
        }
    }
    Ok(())
}
