use super::*;
use crate::engine_v2::foundation::limits::ConstructionContext;
use crate::engine_v2::foundation::performance_instrumentation::{
    performance_footprint, reset_performance_footprint,
};
use crate::engine_v2::{
    CandidateClass, CapacityVector, ConstructionLimitKind, ControlCoordinate, DurationTick,
    ExecutionPath, LogicalOpId, LoopTemplate, OperationIterationPartition, OperationScheduling,
    OperationTemplate, Program, ResourceDemand, RuntimeInstance, SequenceTemplate, SpawnSpec,
    SpawnTemplate, StructuralFallbackReason, WorkAmount,
};

#[test]
fn scalar_final_cursor_checkpoint_moves_its_snapshot_without_cloning() {
    let job = JobId(9_001);
    let operation = TemplateId(9_002);
    let mut program = Program::new();
    program
        .insert(
            operation,
            NodeTemplate::Operation(OperationTemplate::new(
                "cursor-clone-test",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    program.set_root(job, operation).unwrap();
    let state = SchedulerState {
        program,
        ..SchedulerState::default()
    };

    reset_performance_footprint();
    let delta = materialize_cursor(&state, job, None, BoundaryReason::ExternalArrival).unwrap();

    let typed = crate::engine_v2::scheduler::executor::lower_shadow_effects(&delta).unwrap();
    crate::engine_v2::scheduler::executor::validate_shadow_effects(&state, &delta, &typed).unwrap();

    assert_eq!(delta.cursors.len(), 1);
    assert_eq!(performance_footprint().cursor_snapshot_clones, 0);
    assert_eq!(
        performance_footprint().materialization_transaction_clones,
        0
    );
}

#[test]
fn production_billion_round_spawn_registers_one_bounded_family_transaction() {
    const BILLION: u64 = 1_000_000_000;
    const ISSUE_WINDOW: usize = 8;
    let program = crate::engine_v2::tests::structural_family_tests::family_program();
    let mut state = crate::engine_v2::tests::structural_family_tests::unarrived_state_for(program);
    let before = state.normalized_signature();

    let delta =
        materialize_cursor(&state, JobId(71), None, BoundaryReason::ExternalArrival).unwrap();

    assert_eq!(delta.structural_families.len(), 1);
    assert_eq!(delta.structural_completion_tables.len(), 1);
    let descriptor = delta.structural_families[0]
        .after
        .as_ref()
        .unwrap()
        .descriptor();
    assert_eq!(
        delta.structural_recurrences.len(),
        descriptor.behavior_partition().bands().len() + 1
    );
    assert_eq!(delta.structural_lifecycles.len(), 1);
    assert_eq!(delta.instances.len(), 2);
    assert_eq!(delta.ready.len(), 1);
    assert_eq!(delta.cursors.len(), 1);
    assert_eq!(
        delta.sequence,
        Some(ValueChange::new(
            SequenceId(2_000_000_000),
            SequenceId(2_000_000_000 + BILLION),
        ))
    );
    assert_eq!(
        delta.queue_sequence,
        Some(ValueChange::new(
            SequenceId(2_000_000_000),
            SequenceId(2_000_000_000 + BILLION),
        ))
    );

    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let validated = descriptor.validated(&state.program, &context).unwrap();
    for ordinal in [0, BILLION / 2, BILLION - 1] {
        let member = validated.resolve(ordinal, &context).unwrap();
        let instance = InstanceId(1 + ordinal);
        let expected_scope = ExecutionScope::root().child(TemplateId(2), ordinal);
        let expected_path = ExecutionPath::new(
            TemplateId(3),
            vec![
                ControlCoordinate::Sequence {
                    template: TemplateId(3),
                    index: 0,
                },
                ControlCoordinate::Spawn {
                    template: TemplateId(2),
                    generation: ordinal,
                },
            ],
        );

        assert_eq!(member.ordinal(), ordinal);
        assert_eq!(member.instance(), instance);
        assert_eq!(
            member.scheduler_sequence(),
            SequenceId(2_000_000_000 + ordinal)
        );
        assert_eq!(
            member.public_sequence(),
            Some((TemplateId(1), SequenceId(2_000_000_000 + ordinal)))
        );
        assert_eq!(
            member.logical(),
            &LogicalOpId::new(JobId(71), TemplateId(1), ordinal, 0, 0, instance.0)
                .with_scope(expected_scope)
        );
        assert_eq!(member.path(), &expected_path);
    }

    state.apply_delta(&delta).unwrap();
    assert_eq!(state.structural_families.len(), 1);
    assert_eq!(state.structural_families.resident_cardinality(), 6);
    assert_eq!(state.structural_recurrence.lifecycle_count(), 1);
    assert_eq!(
        state
            .structural_recurrence
            .ready_multiplicity(*state.ready.0.keys().next().unwrap())
            .unwrap(),
        ISSUE_WINDOW as u64
    );
    state
        .assert_invariants("production compact family registration")
        .unwrap();

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_heterogeneous_bands_share_one_member_window() {
    let job = JobId(72);
    let leaf = TemplateId(1);
    let spawn = TemplateId(2);
    let count = 10;
    let max_in_flight = 3;
    let operation =
        OperationTemplate::new("heterogeneous-production-partition", WorkAmount::new(22))
            .with_scheduling(OperationScheduling {
                duration: DurationTick::new(23).unwrap(),
                task_device_workload: DurationTick::new(17).unwrap(),
                next_node_workload: DurationTick::new(15).unwrap(),
                ..OperationScheduling::default()
            })
            .with_iteration_partition(
                OperationIterationPartition::dqc_with_next_node(count).unwrap(),
            )
            .unwrap();
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    leaf,
                    SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(job, spawn).unwrap();
    let mut state = SchedulerState {
        program,
        next_sequence: SequenceId(100),
        next_queue_sequence: SequenceId(200),
        ..SchedulerState::default()
    };
    let before = state.normalized_signature();

    let delta = materialize_cursor(&state, job, None, BoundaryReason::ExternalArrival).unwrap();

    assert_eq!(delta.structural_families.len(), 1);
    assert_eq!(delta.structural_completion_tables.len(), 1);
    assert_eq!(delta.structural_recurrences.len(), 7);
    assert_eq!(
        delta
            .structural_recurrences
            .iter()
            .map(|edit| edit.key())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        5
    );
    assert_eq!(delta.structural_lifecycles.len(), 2);
    assert_eq!(delta.ready.len(), 2);
    let descriptor = delta.structural_families[0]
        .after
        .as_ref()
        .unwrap()
        .descriptor();
    let bands = descriptor
        .behavior_partition()
        .bands()
        .iter()
        .map(|band| (band.domain().start(), band.domain().len()))
        .collect::<Vec<_>>();
    assert_eq!(bands, vec![(0, 2), (2, 1), (3, 2), (5, 2), (7, 3)]);

    state.apply_delta(&delta).unwrap();
    assert_eq!(state.structural_families.len(), 1);
    assert_eq!(state.structural_recurrence.lifecycle_count(), 2);
    assert_eq!(
        state
            .ready
            .0
            .keys()
            .map(|instance| {
                state
                    .structural_recurrence
                    .ready_multiplicity(*instance)
                    .unwrap()
            })
            .sum::<u64>(),
        u64::from(max_in_flight)
    );
    state
        .assert_invariants("heterogeneous compact family registration")
        .unwrap();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_family_scheduler_sequence_overflow_is_atomic() {
    const BILLION: u64 = 1_000_000_000;
    let program = crate::engine_v2::tests::structural_family_tests::family_program();
    let mut state = crate::engine_v2::tests::structural_family_tests::unarrived_state_for(program);
    state.next_sequence = SequenceId(u64::MAX - BILLION + 1);
    let before = state.normalized_signature();

    let error =
        materialize_cursor(&state, JobId(71), None, BoundaryReason::ExternalArrival).unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::IdentityOverflow("sequence range")
    ));
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_family_public_sequence_overflow_is_atomic() {
    const BILLION: u64 = 1_000_000_000;
    let program = crate::engine_v2::tests::structural_family_tests::family_program();
    let mut state = crate::engine_v2::tests::structural_family_tests::unarrived_state_for(program);
    state.next_queue_sequence = SequenceId(u64::MAX - BILLION + 1);
    let before = state.normalized_signature();

    let error =
        materialize_cursor(&state, JobId(71), None, BoundaryReason::ExternalArrival).unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::IdentityOverflow("sequence range")
    ));
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_family_instance_range_overflow_is_atomic() {
    let mut program = crate::engine_v2::tests::structural_family_tests::family_program();
    let second_job = JobId(72);
    program.set_root(second_job, TemplateId(3)).unwrap();
    let existing = crate::engine_v2::tests::structural_family_tests::descriptor(
        &program,
        0,
        1,
        u64::MAX - 1,
        101,
        201,
    );
    let mut state = crate::engine_v2::tests::structural_family_tests::state_for(program);
    state
        .apply_delta(&crate::engine_v2::tests::structural_family_tests::insert_delta(existing))
        .unwrap();
    let before = state.normalized_signature();

    let error =
        materialize_cursor(&state, second_job, None, BoundaryReason::ExternalArrival).unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::IdentityOverflow("instance range")
    ));
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_family_binding_candidate_limit_is_atomic() {
    const REQUESTED: u32 = 4_097;
    const REQUESTED_U64: u64 = 4_097;
    const LIMIT: u64 = 4_096;
    let job = JobId(81);
    let leaf = TemplateId(1);
    let root = TemplateId(2);
    let candidates = (1..=REQUESTED).map(ResourceId).collect::<Vec<_>>();
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(
                OperationTemplate::new("candidate-limit-round", WorkAmount::new(1))
                    .with_scheduling(OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            candidates[0],
                            CapacityVector::new(1, 0, 0, 0, 0),
                        )],
                        eligibility: ResourceEligibility::SameBase {
                            base: "CPU".to_string(),
                            candidates,
                            sticky: false,
                        },
                        duration: DurationTick::new(1).unwrap(),
                        resource: ResourceClass::Cpu,
                        class: CandidateClass::Regular,
                        ..OperationScheduling::default()
                    }),
            ),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    leaf,
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 1,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    let before = state.normalized_signature();

    let error = materialize_cursor(&state, job, None, BoundaryReason::ExternalArrival).unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            authority: "resource-binding candidate count",
            kind: ConstructionLimitKind::Count,
            requested: REQUESTED_U64,
            limit: LIMIT,
        }
    ));
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_registration_rejects_unrelated_state_edits_atomically() {
    let program = crate::engine_v2::tests::structural_family_tests::family_program();
    let mut state = crate::engine_v2::tests::structural_family_tests::unarrived_state_for(program);
    let before = state.normalized_signature();
    let mut delta =
        materialize_cursor(&state, JobId(71), None, BoundaryReason::ExternalArrival).unwrap();
    delta.topology_epoch = Some(ValueChange::new(0, 1));

    let error = state.apply_delta(&delta).unwrap_err();

    assert!(error
        .to_string()
        .contains("structural authority edits are administrative-only"));
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn production_family_starts_after_existing_structural_instance_reservation() {
    let mut program = crate::engine_v2::tests::structural_family_tests::family_program();
    let second_job = JobId(72);
    program.set_root(second_job, TemplateId(3)).unwrap();
    let existing = crate::engine_v2::tests::structural_family_tests::descriptor(
        &program,
        17,
        64,
        101,
        1_000_000_000,
        1_000_000_000,
    );
    let mut state = crate::engine_v2::tests::structural_family_tests::state_for(program);
    state
        .apply_delta(&crate::engine_v2::tests::structural_family_tests::insert_delta(existing))
        .unwrap();

    let delta =
        materialize_cursor(&state, second_job, None, BoundaryReason::ExternalArrival).unwrap();
    let descriptor = delta.structural_families[0]
        .after
        .as_ref()
        .unwrap()
        .descriptor();

    assert_eq!(descriptor.instances().first(), InstanceId(165));
    state.apply_delta(&delta).unwrap();
    state
        .assert_invariants("nonoverlapping production compact family")
        .unwrap();
}

#[test]
fn heterogeneous_cutting_child_uses_exact_scalar_fallback() {
    let job = JobId(9);
    let leaf = TemplateId(1);
    let child = TemplateId(2);
    let root = TemplateId(3);
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(OperationTemplate::new("fallback-round", WorkAmount::new(3))),
        )
        .unwrap();
    program
        .insert(
            child,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![leaf])),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    child,
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut state = SchedulerState {
        program,
        ..SchedulerState::default()
    };
    let before = state.normalized_signature();

    let delta = materialize_cursor(&state, job, None, BoundaryReason::ExternalArrival).unwrap();

    assert!(delta.structural_families.is_empty());
    assert!(delta.structural_recurrences.is_empty());
    assert_eq!(delta.instances.len(), 4);
    assert_eq!(delta.ready.len(), 2);
    let fallback_reason =
        BoundaryReason::StructuralFallback(StructuralFallbackReason::HeterogeneousChild);
    assert!(delta.diagnostic_boundaries.contains(&fallback_reason));
    state.apply_delta(&delta).unwrap();
    assert_eq!(
        state.diagnostics.boundary_reasons.get(&fallback_reason),
        Some(&1)
    );
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn nested_cutting_family_uses_job_root_path_and_exact_lifecycle() {
    let job = JobId(10);
    let leaf = TemplateId(1);
    let inner_spawn = TemplateId(2);
    let child_loop = TemplateId(3);
    let child_sequence = TemplateId(4);
    let outer_spawn = TemplateId(5);
    let count = 3;
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(
                OperationTemplate::new("nested-round", WorkAmount::new(3))
                    .with_iteration_partition(OperationIterationPartition::dqc(count).unwrap())
                    .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            inner_spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    leaf,
                    SpawnSpec::CuttingFragments {
                        count,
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
    program.set_root(job, outer_spawn).unwrap();
    let mut state = SchedulerState {
        program,
        next_sequence: SequenceId(100),
        next_queue_sequence: SequenceId(200),
        ..SchedulerState::default()
    };
    let before = state.normalized_signature();

    let delta = materialize_cursor(&state, job, None, BoundaryReason::ExternalArrival).unwrap();

    assert_eq!(delta.structural_families.len(), 2);
    assert!(delta
        .diagnostic_boundaries
        .contains(&BoundaryReason::StructuralFallback(
            StructuralFallbackReason::HeterogeneousChild
        )));
    assert!(!delta
        .diagnostic_boundaries
        .contains(&BoundaryReason::StructuralFallback(
            StructuralFallbackReason::NestedCursorRoot
        )));
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    for (outer_generation, edit) in delta.structural_families.iter().enumerate() {
        let outer_generation = u64::try_from(outer_generation).unwrap();
        let descriptor = edit.after.as_ref().unwrap().descriptor();
        let validated = descriptor.validated(&state.program, &context).unwrap();
        for ordinal in [0, 1, count - 1] {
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
                &LogicalOpId::new(job, leaf, ordinal, 0, 0, member.instance().0).with_scope(
                    ExecutionScope::root()
                        .child(outer_spawn, outer_generation)
                        .child(inner_spawn, ordinal),
                )
            );
        }
    }

    state.apply_delta(&delta).unwrap();
    state
        .assert_invariants("nested compact family registration")
        .unwrap();
    let mut cursor = state.cursors.0.get(&cursor_id(job)).unwrap().clone();
    for edit in &delta.structural_families {
        let descriptor = edit.after.as_ref().unwrap().descriptor();
        let last_instance = InstanceId(descriptor.instances().end_exclusive().0 - 1);
        assert!(cursor
            .structural_family_for_instance(last_instance)
            .is_some());
        cursor
            .complete_structural_member(last_instance, true)
            .unwrap();
    }
    let next_instance = delta
        .structural_families
        .last()
        .unwrap()
        .after
        .as_ref()
        .unwrap()
        .descriptor()
        .instances()
        .end_exclusive()
        .0;
    let mut continuation = crate::engine_v2::MaterializationAction::default();
    cursor
        .materialize_ready_ordered_in_place(
            &state.program,
            job,
            &mut CanonicalInstanceIds {
                next: next_instance,
            },
            &mut continuation,
        )
        .unwrap();
    assert!(continuation.instances.is_empty());
    assert!(continuation.chunks.is_empty());
    assert!(cursor.is_complete());
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn persisted_binding_hint_overrides_materialization_load_selection() {
    let first = ResourceId(1);
    let selected = ResourceId(2);
    let template = TemplateId(1);
    let mut state = SchedulerState::default();
    for resource in [first, selected] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    state
        .program
        .insert(
            template,
            NodeTemplate::Operation(
                OperationTemplate::new("hinted", WorkAmount::new(1)).with_scheduling(
                    OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            first,
                            CapacityVector::new(1, 0, 0, 0, 0),
                        )],
                        eligibility: ResourceEligibility::SameBase {
                            base: "CPU".to_string(),
                            candidates: vec![first, selected],
                            sticky: false,
                        },
                        duration: DurationTick::new(1).unwrap(),
                        resource: ResourceClass::Cpu,
                        class: CandidateClass::Regular,
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    let runtime = RuntimeInstance {
        id: InstanceId(1),
        identity: LogicalOpId::new(JobId(1), template, 0, 0, 0, 1),
        template,
        status: InstanceStatus::Ready,
        remaining_work: WorkAmount::new(1),
    };
    let mut delta = TransitionDelta::default();

    plan_instance_binding(
        &state,
        &runtime,
        Some(selected),
        false,
        &mut delta,
        &mut BTreeMap::new(),
        &mut BTreeMap::new(),
    )
    .unwrap();

    assert_eq!(delta.instance_bindings[0].after, Some(selected));
}

#[test]
fn quality_projection_uses_the_active_execution_scope_binding() {
    let job = JobId(1);
    let first = ResourceId(1);
    let selected = ResourceId(2);
    let template = TemplateId(1);
    let scope = crate::engine_v2::ExecutionScope::root().child(TemplateId(9), 4);
    let mut state = SchedulerState::default();
    for resource in [first, selected] {
        state
            .resources
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }
    state
        .resource_bindings
        .insert(ResourceBindingKey::new(job, "CPU"), first);
    state.resource_bindings.insert(
        ResourceBindingKey::in_scope(job, scope.clone(), "CPU"),
        selected,
    );

    let projected = project_eligible_resource(
        &state,
        ResourceProjection {
            job,
            scope: &scope,
            template,
            class: ResourceClass::Cpu,
            static_resource: Some(first),
            eligibility: &ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![first, selected],
                sticky: true,
            },
        },
        &mut ProjectedBindings::default(),
    )
    .unwrap();

    assert_eq!(projected, selected);
}

#[test]
fn quality_projection_partitions_operations_by_spawn_generation() {
    let job = JobId(1);
    let resource = ResourceId(1);
    let template = TemplateId(1);
    let spawn = TemplateId(9);
    let scope = crate::engine_v2::ExecutionScope::root().child(spawn, 1);
    let mut state = SchedulerState::default();
    state
        .resources
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let operation = OperationTemplate::new("partitioned", WorkAmount::new(3))
        .with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            duration: DurationTick::new(3).unwrap(),
            ..OperationScheduling::default()
        })
        .with_iteration_partition(OperationIterationPartition::dqc(2).unwrap())
        .unwrap();
    state
        .program
        .insert(template, NodeTemplate::Operation(operation))
        .unwrap();

    let (_, duration) = project_operation(
        &state,
        job,
        &scope,
        0,
        template,
        &mut ProjectedBindings::default(),
    )
    .unwrap();

    assert_eq!(duration, 1);
}

#[test]
fn time_advantage_comparison_is_exact_inclusive_and_overflow_safe() {
    assert!(time_advantage_allows(3, 2, 1.5_f64.to_bits()).unwrap());
    assert!(!time_advantage_allows(4, 2, 1.5_f64.to_bits()).unwrap());
    assert!(
        !time_advantage_allows(3, 2, f64::from_bits(1.5_f64.to_bits() - 1).to_bits(),).unwrap()
    );
    assert!(time_advantage_allows(3, 2, f64::from_bits(1.5_f64.to_bits() + 1).to_bits(),).unwrap());

    assert!(time_advantage_allows(u128::MAX, 1_u128 << 127, 2.0_f64.to_bits()).unwrap());
    assert!(time_advantage_allows(u128::MAX >> 1, u128::MAX, 0.5_f64.to_bits(),).unwrap());
    assert!(!time_advantage_allows((u128::MAX >> 1) + 1, u128::MAX, 0.5_f64.to_bits(),).unwrap());
    assert!(!time_advantage_allows(1, u128::MAX, f64::from_bits(1).to_bits()).unwrap());
    assert!(time_advantage_allows(u128::MAX, 1, f64::MAX.to_bits()).unwrap());
    assert!(time_advantage_allows(0, 0, 1.0_f64.to_bits()).unwrap());
    assert!(!time_advantage_allows(1, 0, 1.0_f64.to_bits()).unwrap());

    for factor in [0.0, -0.0, -1.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert!(matches!(
            time_advantage_allows(1, 1, factor.to_bits()),
            Err(EngineV2Error::ModelValidation(_))
        ));
    }
}
