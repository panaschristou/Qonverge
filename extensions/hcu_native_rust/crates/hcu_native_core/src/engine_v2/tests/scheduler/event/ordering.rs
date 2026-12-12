use super::{batch_timeout, event};
use crate::engine_v2::{
    EventFrontier, EventPayload, EventPhase, InstanceId, JobId, ResourceId, TopologyEvent,
};

#[test]
fn same_time_events_follow_every_phase_before_sequence() {
    let mut frontier = EventFrontier::default();
    frontier.push(event(10, 1, EventPayload::Arrive(JobId(1))));
    frontier.push(event(10, 9, EventPayload::Complete(InstanceId(9))));
    frontier.push(event(
        10,
        12,
        EventPayload::Topology(TopologyEvent::new(3, 4)),
    ));
    frontier.push(event(10, 2, EventPayload::Materialize(InstanceId(2))));
    frontier.push(event(10, 4, batch_timeout(4)));
    frontier.push(event(10, 5, EventPayload::Dispatch(ResourceId(5))));
    frontier.push(event(10, 0, EventPayload::AccountingCheckpoint));

    let phases: Vec<_> = std::iter::from_fn(|| frontier.pop())
        .map(|event| event.key.phase)
        .collect();

    assert_eq!(
        phases,
        vec![
            EventPhase::Topology,
            EventPhase::Completion,
            EventPhase::Materialization,
            EventPhase::Arrival,
            EventPhase::Admission,
            EventPhase::Dispatch,
            EventPhase::Accounting,
        ]
    );
}
