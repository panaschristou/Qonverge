use super::super::{
    AcquireTemplate, BoundaryReason, CandidateClass, CapacityVector, ConditionalTemplate,
    ConstructionContext, ControlCoordinate, CursorId, DqcOwnershipLifecycle, DurationTick,
    EngineV2Error, EventPayload, ExecutionPath, ExecutionScope, InstanceId, InstanceStatus, JobId,
    LogicalOpId, LoopTemplate, NodeTemplate, OperationIterationPartition, OperationScheduling,
    OperationTemplate, OwnershipTemplate, Program, ReleaseTemplate, ResourceClass, ResourceDemand,
    ResourceId, ScheduledEvent, SchedulerState, SequenceId, SequenceTemplate, SpawnSpec,
    SpawnTemplate, StructuralFallbackReason, StructuralFamilyKey, TemplateId, Tick,
    TransitionDelta, WorkAmount,
};
use super::Kernel;

const JOB: JobId = JobId(16_003);
const LEAF: TemplateId = TemplateId(1);
const SPAWN: TemplateId = TemplateId(2);
const ROOT: TemplateId = TemplateId(3);
const RESOURCE: ResourceId = ResourceId(1);

fn cursor_id(job: JobId) -> CursorId {
    CursorId(u64::from_ne_bytes(job.0.to_ne_bytes()))
}

fn schedule_arrival(state: &mut SchedulerState, job: JobId) {
    assert!(state.events.is_empty());
    assert_eq!(state.next_sequence, SequenceId(0));
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(job),
    ));
    state.next_sequence = SequenceId(1);
}

fn homogeneous_compact_program(
    job: JobId,
    count: u64,
    max_in_flight: u32,
    scheduling: OperationScheduling,
) -> Program {
    let mut program = Program::new();
    program
        .insert(
            LEAF,
            NodeTemplate::Operation(
                OperationTemplate::new("production-compact-member", WorkAmount::new(1))
                    .with_scheduling(scheduling),
            ),
        )
        .unwrap();
    program
        .insert(
            SPAWN,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    LEAF,
                    SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            ROOT,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![SPAWN])),
        )
        .unwrap();
    program.set_root(job, ROOT).unwrap();
    program
}

fn assert_delta_round_trip(state: &mut SchedulerState, delta: &TransitionDelta) {
    let before = state.normalized_signature();
    state.apply_delta(delta).unwrap();
    let after = state.normalized_signature();
    state.revert_delta(delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

fn step_with_round_trip(state: &mut SchedulerState) -> TransitionDelta {
    let before = state.normalized_signature();
    let delta = Kernel::step(state).unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
    delta
}

fn assert_typed_fallback(
    program: Program,
    expected: StructuralFallbackReason,
) -> (SchedulerState, TransitionDelta) {
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    let delta = Kernel::plan_external_arrival_for_test(&state, JOB).unwrap();
    let reasons = delta
        .diagnostic_boundaries
        .iter()
        .filter_map(|reason| match reason {
            BoundaryReason::StructuralFallback(reason) => Some(*reason),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(reasons, vec![expected]);
    assert!(delta.structural_families.is_empty());
    assert!(delta.structural_fallbacks.is_empty());
    assert!(delta.structural_completion_tables.is_empty());
    assert!(delta.structural_recurrences.is_empty());
    assert_delta_round_trip(&mut state, &delta);
    assert_eq!(
        state
            .diagnostics
            .boundary_reasons
            .get(&BoundaryReason::StructuralFallback(expected)),
        Some(&1)
    );
    (state, delta)
}

#[test]
fn zero_stage_arrival_terminates_once_without_phantom_work() {
    let mut program = Program::new();
    program
        .insert(
            ROOT,
            NodeTemplate::Sequence(SequenceTemplate::new(Vec::new())),
        )
        .unwrap();
    program.set_root(JOB, ROOT).unwrap();
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    schedule_arrival(&mut state, JOB);

    let delta = step_with_round_trip(&mut state);

    assert!(state.events.is_empty());
    assert!(state.instances.0.is_empty());
    assert!(state.ready.0.is_empty());
    assert!(state.running.0.is_empty());
    assert_eq!(state.structural_families.len(), 0);
    assert_eq!(state.structural_fallbacks.len(), 0);
    assert!(state.cursors.0.get(&cursor_id(JOB)).unwrap().is_complete());
    assert!(delta.instances.is_empty());
    let terminal = state.normalized_signature();
    assert!(matches!(
        Kernel::step(&mut state),
        Err(EngineV2Error::NoBoundary)
    ));
    assert_eq!(state.normalized_signature(), terminal);
}

#[test]
fn post_final_compact_completion_retires_authority_without_reopening_the_cursor() {
    let scheduling = OperationScheduling {
        demands: vec![ResourceDemand::new(
            RESOURCE,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        duration: DurationTick::ZERO,
        resource: ResourceClass::Cpu,
        class: CandidateClass::Regular,
        ..OperationScheduling::default()
    };
    let program = homogeneous_compact_program(JOB, 1, 1, scheduling);
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    state
        .resources
        .insert_capacity(RESOURCE, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    schedule_arrival(&mut state, JOB);

    step_with_round_trip(&mut state);

    assert!(state.events.is_empty());
    assert!(state.ready.0.is_empty());
    assert!(state.running.0.is_empty());
    assert_eq!(state.structural_families.len(), 0);
    assert_eq!(state.structural_fallbacks.len(), 0);
    assert_eq!(state.instances.0.len(), 1);
    assert!(state
        .instances
        .0
        .values()
        .all(|instance| instance.status == InstanceStatus::Completed));
    assert!(state.cursors.0.get(&cursor_id(JOB)).unwrap().is_complete());
    let terminal = state.normalized_signature();
    assert!(matches!(
        Kernel::step(&mut state),
        Err(EngineV2Error::NoBoundary)
    ));
    assert_eq!(state.normalized_signature(), terminal);
}

#[test]
fn unbounded_branch_enters_typed_lazy_fallback() {
    let first = TemplateId(10);
    let second = TemplateId(11);
    let branch = TemplateId(12);
    let spawn = TemplateId(13);
    let mut program = Program::new();
    for template in [first, second] {
        program
            .insert(
                template,
                NodeTemplate::Operation(OperationTemplate::new(
                    "unbounded-branch-member",
                    WorkAmount::new(1),
                )),
            )
            .unwrap();
    }
    program
        .insert(
            branch,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![first, second])),
        )
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    branch,
                    SpawnSpec::CuttingFragments {
                        count: 1_000_000_000,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(JOB, spawn).unwrap();

    let (state, delta) =
        assert_typed_fallback(program, StructuralFallbackReason::HeterogeneousChild);

    assert!(delta.instances.is_empty());
    assert!(state.instances.0.is_empty());
    assert!(!state.cursors.0.get(&cursor_id(JOB)).unwrap().is_complete());
}

#[test]
fn heterogeneous_lifecycle_enters_typed_exact_fallback() {
    let acquire = TemplateId(20);
    let service = TemplateId(21);
    let release = TemplateId(22);
    let spawn = TemplateId(23);
    let root = TemplateId(24);
    let device = ResourceId(7);
    let ownership = OwnershipTemplate::DqcExclusive { device, qubits: 1 };
    let mut program = Program::new();
    program
        .insert(
            acquire,
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    program
        .insert(
            service,
            NodeTemplate::Operation(
                OperationTemplate::new("heterogeneous-lifecycle-service", WorkAmount::new(1))
                    .with_scheduling(OperationScheduling {
                        resource: ResourceClass::Dqc,
                        ..OperationScheduling::default()
                    }),
            ),
        )
        .unwrap();
    program
        .insert(
            release,
            NodeTemplate::Release(ReleaseTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    program
        .register_dqc_lifecycle(DqcOwnershipLifecycle {
            acquire,
            services: vec![service],
            release,
        })
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    acquire,
                    SpawnSpec::CuttingFragments {
                        count: 1,
                        max_in_flight: 1,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![spawn, service, release])),
        )
        .unwrap();
    program.set_root(JOB, root).unwrap();

    let (state, delta) = assert_typed_fallback(program, StructuralFallbackReason::DynamicOwnership);

    assert_eq!(delta.ready.len(), 1);
    assert_eq!(state.ready.0.len(), 1);
    assert_eq!(state.instances.0.len(), 1);
}

#[test]
fn unsupported_compound_fragment_enters_typed_bounded_fallback() {
    let leaf = TemplateId(30);
    let fragment = TemplateId(31);
    let spawn = TemplateId(32);
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(OperationTemplate::new(
                "unsupported-compound-fragment-member",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    program
        .insert(
            fragment,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![leaf])),
        )
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    fragment,
                    SpawnSpec::CuttingFragments {
                        count: 5,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(JOB, spawn).unwrap();

    let (state, delta) =
        assert_typed_fallback(program, StructuralFallbackReason::HeterogeneousChild);

    assert_eq!(delta.ready.len(), 2);
    assert_eq!(state.ready.0.len(), 2);
    assert_eq!(state.instances.0.len(), 2);
}

#[test]
fn heterogeneous_behavior_uses_the_minimal_exact_production_partition() {
    let count = 10;
    let operation = OperationTemplate::new("minimal-production-partition", WorkAmount::new(22))
        .with_scheduling(OperationScheduling {
            duration: DurationTick::new(23).unwrap(),
            task_device_workload: DurationTick::new(17).unwrap(),
            next_node_workload: DurationTick::new(15).unwrap(),
            ..OperationScheduling::default()
        })
        .with_iteration_partition(OperationIterationPartition::dqc_with_next_node(count).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(LEAF, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            SPAWN,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    LEAF,
                    SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight: 3,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(JOB, SPAWN).unwrap();
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };

    let delta = Kernel::plan_external_arrival_for_test(&state, JOB).unwrap();

    assert_eq!(delta.structural_families.len(), 1);
    let source = delta.structural_families[0].after.as_ref().unwrap();
    let bands = source
        .descriptor()
        .behavior_partition()
        .bands()
        .iter()
        .map(|band| (band.domain().start(), band.domain().len()))
        .collect::<Vec<_>>();
    assert_eq!(bands, vec![(0, 2), (2, 1), (3, 2), (5, 2), (7, 3)]);
    assert!(source
        .descriptor()
        .behavior_partition()
        .bands()
        .windows(2)
        .all(|pair| pair[0].behavior_signature() != pair[1].behavior_signature()));
    assert_delta_round_trip(&mut state, &delta);
}

#[test]
fn nested_child_families_keep_exact_coordinates_and_do_not_overwrite_siblings() {
    let inner_spawn = TemplateId(40);
    let child_loop = TemplateId(41);
    let child_sequence = TemplateId(42);
    let outer_spawn = TemplateId(43);
    let inner_count = 3;
    let mut program = Program::new();
    program
        .insert(
            LEAF,
            NodeTemplate::Operation(
                OperationTemplate::new("nested-production-member", WorkAmount::new(3))
                    .with_iteration_partition(
                        OperationIterationPartition::dqc(inner_count).unwrap(),
                    )
                    .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            inner_spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    LEAF,
                    SpawnSpec::CuttingFragments {
                        count: inner_count,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            child_loop,
            NodeTemplate::Loop(LoopTemplate::new(inner_spawn, 1)),
        )
        .unwrap();
    program
        .insert(
            child_sequence,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![child_loop])),
        )
        .unwrap();
    program
        .insert(
            outer_spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    child_sequence,
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(JOB, outer_spawn).unwrap();
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };

    let delta = Kernel::plan_external_arrival_for_test(&state, JOB).unwrap();

    assert_eq!(delta.structural_families.len(), 2);
    let limits = super::super::MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let sources = delta
        .structural_families
        .iter()
        .map(|edit| edit.after.as_ref().unwrap().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        sources[0].descriptor().instances().end_exclusive(),
        sources[1].descriptor().instances().first()
    );
    for (outer_generation, source) in sources.iter().enumerate() {
        let outer_generation = u64::try_from(outer_generation).unwrap();
        let validated = source
            .descriptor()
            .validated(&state.program, &context)
            .unwrap();
        for ordinal in [0, inner_count - 1] {
            let member = validated.resolve(ordinal, &context).unwrap();
            assert_eq!(
                member.path(),
                &ExecutionPath::new(
                    outer_spawn,
                    vec![
                        ControlCoordinate::Spawn {
                            template: outer_spawn,
                            generation: outer_generation,
                        },
                        ControlCoordinate::Sequence {
                            template: child_sequence,
                            index: 0,
                        },
                        ControlCoordinate::Loop {
                            template: child_loop,
                            iteration: 0,
                        },
                        ControlCoordinate::Spawn {
                            template: inner_spawn,
                            generation: ordinal,
                        },
                    ],
                )
            );
            assert_eq!(
                member.logical(),
                &LogicalOpId::new(JOB, LEAF, ordinal, 0, 0, member.instance().0).with_scope(
                    ExecutionScope::root()
                        .child(outer_spawn, outer_generation)
                        .child(inner_spawn, ordinal),
                )
            );
        }
    }

    let before = state.normalized_signature();
    state.apply_delta(&delta).unwrap();
    let after = state.normalized_signature();
    let cursor = state.cursors.0.get(&cursor_id(JOB)).unwrap();
    for source in &sources {
        let key = StructuralFamilyKey::from_descriptor(source.descriptor());
        assert!(state.structural_families.get(&key).is_some());
        for instance in [
            source.descriptor().instances().first(),
            InstanceId(source.descriptor().instances().end_exclusive().0 - 1),
        ] {
            assert_eq!(cursor.structural_family_for_instance(instance), Some(&key));
        }
    }
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn production_step_creates_ready_exposure_without_manual_ready_ranges() {
    let scheduling = OperationScheduling {
        demands: vec![ResourceDemand::new(
            RESOURCE,
            CapacityVector::new(1, 0, 0, 0, 0),
        )],
        duration: DurationTick::new(5).unwrap(),
        resource: ResourceClass::Cpu,
        class: CandidateClass::Regular,
        ..OperationScheduling::default()
    };
    let program = homogeneous_compact_program(JOB, 64, 8, scheduling);
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    state
        .resources
        .insert_capacity(RESOURCE, CapacityVector::new(0, 0, 0, 0, 0))
        .unwrap();
    schedule_arrival(&mut state, JOB);
    assert!(state.ready.0.is_empty());
    assert!(state.instances.0.is_empty());
    assert_eq!(state.structural_families.len(), 0);

    let delta = step_with_round_trip(&mut state);

    assert_eq!(delta.structural_families.len(), 1);
    assert_eq!(state.structural_families.len(), 1);
    assert_eq!(state.instances.0.len(), 1);
    assert_eq!(state.ready.0.len(), 1);
    assert_eq!(state.ready_len(RESOURCE), 8);
    let ready = *state.ready.0.keys().next().unwrap();
    assert_eq!(
        state
            .structural_recurrence
            .ready_multiplicity(ready)
            .unwrap(),
        8
    );
}

#[derive(Debug, Eq, PartialEq)]
struct MaterializationFootprint {
    family_edits: usize,
    completion_table_edits: usize,
    recurrence_edits: usize,
    lifecycle_edits: usize,
    instance_edits: usize,
    ready_edits: usize,
    cursor_edits: usize,
    behavior_bands: usize,
    descriptor_signature_bytes: usize,
    completion_signature_bytes: usize,
    source_signature_bytes: usize,
    resident_family_entries: usize,
    resident_recurrence_entries: usize,
    resident_instances: usize,
    resident_ready_heads: usize,
}

fn materialization_footprint(count: u64) -> MaterializationFootprint {
    let program = homogeneous_compact_program(JOB, count, 8, OperationScheduling::default());
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    let delta = Kernel::plan_external_arrival_for_test(&state, JOB).unwrap();
    let source = delta.structural_families[0].after.as_ref().unwrap();
    let mut footprint = MaterializationFootprint {
        family_edits: delta.structural_families.len(),
        completion_table_edits: delta.structural_completion_tables.len(),
        recurrence_edits: delta.structural_recurrences.len(),
        lifecycle_edits: delta.structural_lifecycles.len(),
        instance_edits: delta.instances.len(),
        ready_edits: delta.ready.len(),
        cursor_edits: delta.cursors.len(),
        behavior_bands: source.descriptor().behavior_partition().bands().len(),
        descriptor_signature_bytes: source.descriptor().signature().len(),
        completion_signature_bytes: source.completion().signature().len(),
        source_signature_bytes: source.signature().len(),
        resident_family_entries: 0,
        resident_recurrence_entries: 0,
        resident_instances: 0,
        resident_ready_heads: 0,
    };
    let before = state.normalized_signature();
    state.apply_delta(&delta).unwrap();
    footprint.resident_family_entries = state.structural_families.resident_cardinality();
    footprint.resident_recurrence_entries = state.structural_recurrence.resident_cardinality();
    footprint.resident_instances = state.instances.0.len();
    footprint.resident_ready_heads = state.ready.0.len();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    footprint
}

#[test]
fn resident_and_construction_footprints_are_independent_of_family_cardinality() {
    let small = materialization_footprint(8);
    let billion = materialization_footprint(1_000_000_000);

    assert_eq!(billion, small);
    assert_eq!(billion.family_edits, 1);
    assert_eq!(billion.resident_instances, 1);
    assert_eq!(billion.resident_ready_heads, 1);
}
