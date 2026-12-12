use super::*;

pub(in crate::engine_v2::tests) fn candidate(instance: u64, sequence: u64) -> Candidate {
    Candidate {
        instance: InstanceId(instance),
        queue_sequence: SequenceId(sequence),
        resource: ResourceClass::Cpu,
        class: CandidateClass::Regular,
        enqueued_at: Tick::ZERO,
        duration: DurationTick::ZERO,
        task_device_workload: DurationTick::ZERO,
        next_node_workload: DurationTick::ZERO,
        feeds_qa: false,
        feeds_dqc: false,
        qec_drain_overage: 0,
    }
}

pub(in crate::engine_v2::tests) fn context<'a>(
    policy: &'a PolicyState,
    now: i128,
    qa_backlog: u64,
    dqc_backlog: u64,
) -> PolicyContext<'a> {
    policy.context(Tick::new(now).unwrap(), qa_backlog, dqc_backlog)
}

pub(in crate::engine_v2::tests) fn policy(kind: PolicyKind) -> PolicyState {
    PolicyState {
        kind,
        params: BTreeMap::new(),
        version: 1,
    }
}

pub(in crate::engine_v2::tests) fn rank(
    policy: &PolicyState,
    context: &PolicyContext<'_>,
    mut candidates: Vec<Candidate>,
) -> Vec<Candidate> {
    candidates.retain(|candidate| {
        policy.eligibility(candidate, context) == CandidateEligibility::Eligible
    });
    candidates.sort_by_key(|candidate| std::cmp::Reverse(policy.rank(candidate, context)));
    candidates
}

pub(in crate::engine_v2::tests) fn params(values: &[(&str, Value)]) -> BTreeMap<String, Value> {
    values
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect()
}

pub(in crate::engine_v2::tests) fn operation(
    state: &mut SchedulerState,
    template: u32,
    demands: Vec<ResourceDemand>,
    duration: i128,
    resource: ResourceClass,
    class: CandidateClass,
) {
    state
        .program
        .insert(
            TemplateId(template),
            NodeTemplate::Operation(
                OperationTemplate::new("kernel-op", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands,
                        duration: DurationTick::new(duration).unwrap(),
                        resource,
                        class,
                        task_device_workload: DurationTick::new(duration).unwrap(),
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
}

pub(in crate::engine_v2::tests) fn eligible_operation(
    state: &mut SchedulerState,
    template: u32,
    demand: ResourceDemand,
    eligibility: ResourceEligibility,
    duration: i128,
    resource: ResourceClass,
) {
    state
        .program
        .insert(
            TemplateId(template),
            NodeTemplate::Operation(
                OperationTemplate::new("eligible-op", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands: vec![demand],
                        eligibility,
                        duration: DurationTick::new(duration).unwrap(),
                        resource,
                        task_device_workload: DurationTick::new(duration).unwrap(),
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
}

pub(in crate::engine_v2::tests) fn instance(
    id: u64,
    job: i64,
    template: u32,
    status: InstanceStatus,
) -> RuntimeInstance {
    RuntimeInstance {
        id: InstanceId(id),
        identity: LogicalOpId::new(JobId(job), TemplateId(template), 0, 0, 0, id),
        template: TemplateId(template),
        status,
        remaining_work: WorkAmount::new(1),
    }
}

pub(in crate::engine_v2::tests) fn ready(
    state: &mut SchedulerState,
    id: u64,
    job: i64,
    template: u32,
) {
    let instance = instance(id, job, template, InstanceStatus::Ready);
    state.instances.0.insert(instance.id, instance);
    state.rebuild_executable_indexes_for_setup();
}

pub(in crate::engine_v2::tests) fn queue(
    state: &mut SchedulerState,
    id: u64,
    job: i64,
    template: u32,
    sequence: u64,
) {
    state
        .program
        .set_root(JobId(job), TemplateId(template))
        .unwrap();
    let instance = instance(id, job, template, InstanceStatus::Queued);
    let NodeTemplate::Operation(operation) = state.program.template(TemplateId(template)).unwrap()
    else {
        panic!("queued fixture template is not an operation");
    };
    if let ResourceEligibility::SameBase {
        base,
        candidates,
        sticky,
    } = &operation.scheduling.eligibility
    {
        let selected = if *sticky {
            state.bound_resource(JobId(job), base)
        } else {
            None
        }
        .unwrap_or_else(|| {
            candidates
                .iter()
                .copied()
                .min_by_key(|resource| {
                    let used = state.resources.used(*resource).unwrap();
                    let load = if matches!(
                        operation.scheduling.resource,
                        ResourceClass::Qa | ResourceClass::Dqc
                    ) {
                        u64::from(used.qubits)
                    } else {
                        u64::from(used.lanes)
                    };
                    (load, state.ready_len(*resource), *resource)
                })
                .unwrap()
        });
        if *sticky {
            state.resource_bindings.insert(
                crate::engine_v2::ResourceBindingKey::new(JobId(job), base),
                selected,
            );
        }
        state.instance_bindings.insert(InstanceId(id), selected);
    }
    state.instances.0.insert(instance.id, instance);
    state.ready.0.insert(
        InstanceId(id),
        ReadyEntry::new(InstanceId(id), Tick::ZERO, SequenceId(sequence)),
    );
    state.next_sequence = SequenceId(state.next_sequence.0.max(sequence + 1));
    state.rebuild_executable_indexes_for_setup();
}

pub(in crate::engine_v2::tests) fn occupy(
    state: &mut SchedulerState,
    id: u64,
    job: i64,
    template: u32,
    demands: &[ResourceDemand],
) -> Vec<Allocation> {
    if state.program.root(JobId(job)).is_err() {
        state
            .program
            .set_root(JobId(job), TemplateId(template))
            .unwrap();
    }
    let instance = instance(id, job, template, InstanceStatus::Running);
    state.instances.0.insert(instance.id, instance);
    let allocations = state
        .resources
        .admit_atomic(InstanceId(id), demands, state.now)
        .unwrap();
    state.insert_running_for_setup(RunningEntry::new(InstanceId(id), allocations.clone()));
    state.rebuild_executable_indexes_for_setup();
    allocations
}

pub(in crate::engine_v2::tests) fn release_for_setup(
    state: &mut SchedulerState,
    instance: InstanceId,
) {
    let running = state.running.0.remove(&instance).unwrap();
    for allocation in &running.allocations {
        state.resources.complete(allocation.id, state.now).unwrap();
    }
    state.running_allocation_count -= running.allocations.len();
    let runtime = state.instances.0.get_mut(&instance).unwrap();
    runtime.status = InstanceStatus::Completed;
    runtime.remaining_work = WorkAmount::ZERO;
    state.rebuild_executable_indexes_for_setup();
}

pub(in crate::engine_v2::tests) fn run_microsteps(state: &mut SchedulerState) {
    for _ in 0..100 {
        if crate::engine_v2::Kernel::peek_next_boundary(state).is_none() {
            return;
        }
        crate::engine_v2::Kernel::step(state).unwrap();
    }
    panic!(
        "microstep fixture did not quiesce; next boundary: {:?}",
        crate::engine_v2::Kernel::peek_next_boundary(state)
    );
}
