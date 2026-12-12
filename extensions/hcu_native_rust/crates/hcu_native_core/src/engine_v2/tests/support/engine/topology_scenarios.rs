use super::*;

pub(in crate::engine_v2::tests) fn two_hop_transfer_program() -> SchedulerState {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_route(
            ResourceId(10),
            1,
            vec![
                RouteLink::new(
                    RouteLinkId(1),
                    RouteEndpointId(1),
                    RouteEndpointId(2),
                    CapacityVector::new(0, 0, 0, 100, 0),
                )
                .with_latency(DurationTick::new(2).unwrap()),
                RouteLink::new(
                    RouteLinkId(2),
                    RouteEndpointId(2),
                    RouteEndpointId(3),
                    CapacityVector::new(0, 0, 0, 100, 0),
                )
                .with_latency(DurationTick::new(3).unwrap()),
            ],
        )
        .unwrap();
    state
        .program
        .insert(
            TemplateId(1),
            NodeTemplate::Transfer(TransferTemplate {
                stage: "SEND_DQC".to_string(),
                source: ResourceId(1),
                destination: ResourceId(3),
                payload_bytes: 100,
                route_policy: RoutePolicy::ShortestPathLatency,
                duration_override: None,
                persistent_output_buffer: None,
            }),
        )
        .unwrap();
    operation(
        &mut state,
        2,
        vec![],
        1,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    state
        .program
        .insert(
            TemplateId(3),
            NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(1), TemplateId(2)])),
        )
        .unwrap();
    state.program.set_root(JobId(1), TemplateId(3)).unwrap();
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    state.next_sequence = SequenceId(1);
    state
}

pub(in crate::engine_v2::tests) fn dqc_ownership_case(
    ownerships: &[(i64, i128, i128, OwnershipTemplate)],
) -> SchedulerState {
    let mut state = SchedulerState::default();
    let mut next_template = 1_u32;
    for (sequence, (job, arrival, duration, ownership)) in ownerships.iter().enumerate() {
        let acquire = TemplateId(next_template);
        let service = TemplateId(next_template + 1);
        let release = TemplateId(next_template + 2);
        let root = TemplateId(next_template + 3);
        next_template += 4;
        state
            .program
            .insert(
                acquire,
                NodeTemplate::Acquire(AcquireTemplate {
                    ownership: ownership.clone(),
                }),
            )
            .unwrap();
        operation(
            &mut state,
            service.0,
            vec![],
            *duration,
            ResourceClass::Dqc,
            CandidateClass::Regular,
        );
        let NodeTemplate::Operation(mut dqc) = state.program.template(service).unwrap().clone()
        else {
            unreachable!()
        };
        dqc.name = "DQC".to_string();
        state
            .program
            .replace(service, NodeTemplate::Operation(dqc))
            .unwrap();
        state
            .program
            .insert(
                release,
                NodeTemplate::Release(ReleaseTemplate {
                    ownership: ownership.clone(),
                }),
            )
            .unwrap();
        state
            .program
            .register_dqc_lifecycle(DqcOwnershipLifecycle {
                acquire,
                services: vec![service],
                release,
            })
            .unwrap();
        state
            .program
            .insert(
                root,
                NodeTemplate::Sequence(SequenceTemplate::new(vec![acquire, service, release])),
            )
            .unwrap();
        state.program.set_root(JobId(*job), root).unwrap();
        state.events.push(ScheduledEvent::new(
            Tick::new(*arrival).unwrap(),
            SequenceId(sequence as u64),
            EventPayload::Arrive(JobId(*job)),
        ));
    }
    state.next_sequence = SequenceId(ownerships.len() as u64);
    state
}

pub(in crate::engine_v2::tests) fn dqc_service_rows(
    state: &SchedulerState,
) -> Vec<(i64, i128, i128, Option<u16>)> {
    use crate::engine_v2::TraceSink;

    let mut rows = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .map(|record| {
            (
                record.job.0,
                record.started_at.raw(),
                record.completed_at.raw(),
                record.lane.map(|lane| lane.0),
            )
        })
        .collect::<Vec<_>>();
    rows.sort_by_key(|(job, started_at, _, _)| (*started_at, *job));
    rows
}
