use super::*;

pub(in crate::engine_v2::tests) fn timeout_batch_case() -> SchedulerState {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            4,
            DurationTick::new(10).unwrap(),
            WorkAmount::new(10),
        )
        .unwrap();
    let batch_demand = ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
        .with_batch(crate::engine_v2::BatchDemand::new(CohortId(9)));
    for (template, instance, job, sequence) in [(1, 1, 1, 0), (2, 2, 2, 1)] {
        operation(
            &mut state,
            template,
            vec![
                ResourceDemand::new(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0)),
                batch_demand.clone(),
            ],
            99,
            ResourceClass::DqcCtrl,
            CandidateClass::Batch,
        );
        queue(&mut state, instance, job, template, sequence);
    }
    state
}

pub(in crate::engine_v2::tests) fn same_time_completion_and_arrival() -> SchedulerState {
    let resource = ResourceId(1);
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(resource, 1).unwrap();
    operation(
        &mut state,
        1,
        vec![demand.clone()],
        5,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    operation(
        &mut state,
        2,
        vec![demand.clone()],
        5,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    occupy(&mut state, 1, 1, 1, &[demand]);
    state
        .instances
        .0
        .insert(InstanceId(2), instance(2, 2, 2, InstanceStatus::Ready));
    state.program.set_root(JobId(2), TemplateId(2)).unwrap();
    state.rebuild_executable_indexes_for_setup();
    state.events.push(ScheduledEvent::new(
        Tick::new(5).unwrap(),
        SequenceId(1),
        EventPayload::Arrive(JobId(2)),
    ));
    state.events.push(ScheduledEvent::new(
        Tick::new(5).unwrap(),
        SequenceId(0),
        EventPayload::Complete(InstanceId(1)),
    ));
    state.next_sequence = SequenceId(2);
    state
}

pub(in crate::engine_v2::tests) fn four_lane_five_item_queue() -> SchedulerState {
    let resource = ResourceId(1);
    let demand = ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0));
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(resource, 4).unwrap();
    operation(
        &mut state,
        1,
        vec![demand],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    for id in 1..=5 {
        queue(&mut state, id, id as i64, 1, id - 1);
    }
    state
}

pub(in crate::engine_v2::tests) fn blocked_head_queue(policy_kind: PolicyKind) -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState {
        policy: policy(policy_kind),
        ..SchedulerState::default()
    };
    state.resources.insert_replicated(resource, 1).unwrap();
    operation(
        &mut state,
        1,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    operation(
        &mut state,
        2,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    queue(&mut state, 2, 2, 2, 1);
    state
}

pub(in crate::engine_v2::tests) fn every_same_tick_phase() -> SchedulerState {
    let mut state = same_time_completion_and_arrival();
    state
        .resources
        .insert_capacity(ResourceId(21), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            2,
            DurationTick::new(5).unwrap(),
            WorkAmount::ZERO,
        )
        .unwrap();
    let batch_demand = ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
        .with_batch(crate::engine_v2::BatchDemand::new(CohortId(21)));
    operation(
        &mut state,
        4,
        vec![batch_demand.clone()],
        0,
        ResourceClass::DqcCtrl,
        CandidateClass::Batch,
    );
    let batch_allocation = occupy(&mut state, 4, 4, 4, &[batch_demand]);
    operation(
        &mut state,
        3,
        vec![ResourceDemand::new(
            ResourceId(1),
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        0,
        ResourceClass::Other,
        CandidateClass::Regular,
    );
    state
        .instances
        .0
        .insert(InstanceId(3), instance(3, 3, 3, InstanceStatus::Ready));
    state.program.set_root(JobId(3), TemplateId(3)).unwrap();
    let at = Tick::new(5).unwrap();
    for event in [
        ScheduledEvent::new(
            at,
            SequenceId(2),
            EventPayload::Topology(TopologyEvent::new(0, 1)),
        ),
        ScheduledEvent::new(at, SequenceId(3), EventPayload::Materialize(InstanceId(3))),
        ScheduledEvent::new(
            at,
            SequenceId(4),
            EventPayload::BatchTimeout(crate::engine_v2::BatchTimeoutEvent {
                resource: ResourceId(20),
                compatibility: CohortId(21),
                head: batch_allocation[0].id,
                at,
            }),
        ),
        ScheduledEvent::new(at, SequenceId(5), EventPayload::Dispatch(ResourceId(1))),
        ScheduledEvent::new(at, SequenceId(6), EventPayload::AccountingCheckpoint),
    ] {
        state.events.push(event);
    }
    state.next_sequence = SequenceId(7);
    state
}

pub(in crate::engine_v2::tests) fn independent_partition_queue() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_partitioned(
            resource,
            vec![
                PartitionSpec::new(LaneId(0), CapacityVector::new(1, 0, 0, 0, 2)),
                PartitionSpec::new(LaneId(1), CapacityVector::new(1, 0, 0, 0, 4)),
            ],
            0,
        )
        .unwrap();
    operation(
        &mut state,
        1,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 2),
        )],
        10,
        ResourceClass::Dqc,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    queue(&mut state, 2, 2, 1, 1);
    state
}

pub(in crate::engine_v2::tests) fn divisible_capacity_queue() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
        )
        .unwrap();
    let placeholder = LogicalOpId::new(JobId(0), TemplateId(1), 0, 0, 0, 0);
    operation(
        &mut state,
        1,
        vec![
            ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                .with_service(ServiceDemand::new(placeholder, WorkAmount::new(10))),
        ],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    queue(&mut state, 2, 2, 1, 1);
    state
}

pub(in crate::engine_v2::tests) fn rate_shared_queue(work: u128) -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_divisible(
            resource,
            CapacityVector::new(2, 0, 0, 0, 0),
            ServiceModel::RateShared(Box::new(FairShareRate::new(WorkRate::per_tick(1).unwrap()))),
        )
        .unwrap();
    let placeholder = LogicalOpId::new(JobId(0), TemplateId(1), 0, 0, 0, 0);
    operation(
        &mut state,
        1,
        vec![
            ResourceDemand::new(resource, CapacityVector::new(1, 0, 0, 0, 0))
                .with_service(ServiceDemand::new(placeholder, WorkAmount::new(work))),
        ],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    queue(&mut state, 2, 2, 1, 1);
    state
}

pub(in crate::engine_v2::tests) fn multi_service_bundle(
    first_work: u128,
    second_work: u128,
) -> SchedulerState {
    let mut state = SchedulerState::default();
    for resource in [ResourceId(1), ResourceId(2)] {
        state
            .resources
            .insert_divisible(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
                ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
            )
            .unwrap();
    }
    state.resources.insert_replicated(ResourceId(3), 1).unwrap();
    let placeholder = LogicalOpId::new(JobId(0), TemplateId(1), 0, 0, 0, 0);
    operation(
        &mut state,
        1,
        vec![
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                ServiceDemand::new(placeholder.clone(), WorkAmount::new(first_work)),
            ),
            ResourceDemand::new(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0)).with_service(
                ServiceDemand::new(placeholder, WorkAmount::new(second_work)),
            ),
            ResourceDemand::new(ResourceId(3), CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        5,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    state
}

pub(in crate::engine_v2::tests) fn atomic_rejection_queue() -> SchedulerState {
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_capacity(ResourceId(2), CapacityVector::ZERO)
        .unwrap();
    operation(
        &mut state,
        1,
        vec![
            ResourceDemand::new(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0)),
            ResourceDemand::new(ResourceId(2), CapacityVector::new(1, 0, 0, 0, 0)),
        ],
        10,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    state
}

pub(in crate::engine_v2::tests) fn zero_duration_queue() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState::default();
    state.resources.insert_replicated(resource, 1).unwrap();
    operation(
        &mut state,
        1,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        0,
        ResourceClass::Cpu,
        CandidateClass::Regular,
    );
    queue(&mut state, 1, 1, 1, 0);
    state
}

pub(in crate::engine_v2::tests) fn context_rebuild_queue() -> SchedulerState {
    let resource = ResourceId(1);
    let mut state = SchedulerState {
        policy: PolicyState {
            kind: PolicyKind::MaxPressure,
            params: params(&[
                ("gate_dqc_ctrl", Value::Bool(true)),
                ("gate_min_tasks", Value::from(2)),
                ("gate_max_wait_s", Value::from(1)),
            ]),
            version: 1,
        },
        ..SchedulerState::default()
    };
    state.resources.insert_replicated(resource, 2).unwrap();
    operation(
        &mut state,
        1,
        vec![ResourceDemand::new(
            resource,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        10,
        ResourceClass::DqcCtrl,
        CandidateClass::DqcControlStage,
    );
    queue(&mut state, 1, 1, 1, 0);
    queue(&mut state, 2, 2, 1, 1);
    state
}
