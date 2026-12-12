use super::*;

#[test]
fn cutting_spawn_materializes_initial_window_in_generation_order() {
    let job = JobId(17);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            child,
            NodeTemplate::Operation(OperationTemplate::new("child", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(child, 5, 2)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let mut cursor = CursorState::at_root(spawn);
    let mut ids = TestIds::default();
    let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(action.instances.len(), 2);
    assert_eq!(ids.allocations, 2);
    assert_eq!(
        action.instances[0].identity.scope.coordinates()[0].generation,
        0
    );
    assert_eq!(
        action.instances[1].identity.scope.coordinates()[0].generation,
        1
    );
    assert!(!cursor.is_complete());
}

#[test]
fn cutting_spawn_refills_one_slot_after_out_of_order_child_completion() {
    let job = JobId(17);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            child,
            NodeTemplate::Operation(OperationTemplate::new("child", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(child, 4, 2)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let mut cursor = CursorState::at_root(spawn);
    let mut ids = TestIds::default();
    let initial = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let before_unknown = cursor.clone();
    assert!(cursor.complete_instance(InstanceId(99)).is_err());
    assert_eq!(cursor, before_unknown);

    cursor.complete_instance(initial.instances[1].id).unwrap();
    let refill = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(refill.instances.len(), 1);
    assert_eq!(
        refill.instances[0].identity.scope.coordinates()[0].generation,
        2
    );
    assert_eq!(ids.allocations, 3);
}

#[test]
fn cutting_spawn_allocation_failure_restores_cursor_exactly() {
    let job = JobId(17);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            child,
            NodeTemplate::Operation(OperationTemplate::new("child", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(child, 3, 2)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let mut cursor = CursorState::at_root(spawn);
    let before = cursor.clone();
    let error = cursor
        .materialize_ready(&program, job, &mut FailAfterOneIds { next: 0 })
        .unwrap_err();

    assert!(error.to_string().contains("spawned sibling"));
    assert_eq!(cursor, before);
}

#[test]
fn cutting_spawn_holds_parent_sequence_until_every_child_finishes() {
    let job = JobId(17);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let continuation = TemplateId(3);
    let root = TemplateId(4);
    let mut program = Program::new();
    program
        .insert(
            child,
            NodeTemplate::Operation(OperationTemplate::new("child", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(child, 2, 2)))
        .unwrap();
    program
        .insert(
            continuation,
            NodeTemplate::Operation(OperationTemplate::new("continuation", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![spawn, continuation])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut cursor = CursorState::at_root(root);
    let mut ids = TestIds::default();
    let initial = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor.complete_instance(initial.instances[0].id).unwrap();
    let blocked = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert!(blocked.instances.is_empty());
    assert_eq!(
        blocked.blocked,
        Some(MaterializationBlock::Structural(spawn))
    );

    cursor.complete_instance(initial.instances[1].id).unwrap();
    let continued = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(continued.instances.len(), 1);
    assert_eq!(continued.instances[0].template, continuation);
}

#[test]
fn cutting_spawn_uses_generation_for_partitioned_operation_iteration() {
    let job = JobId(17);
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let operation = OperationTemplate::new("partitioned", WorkAmount::new(10))
        .with_iteration_partition(OperationIterationPartition::dqc(3).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(child, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(child, 3, 3)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let action = CursorState::at_root(spawn)
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();

    assert_eq!(
        action
            .instances
            .iter()
            .map(|instance| instance.identity.iteration)
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(
        action
            .instances
            .iter()
            .map(|instance| instance.remaining_work.raw())
            .collect::<Vec<_>>(),
        vec![4, 3, 3]
    );
}

#[test]
fn nested_cutting_spawn_emits_lexicographic_scopes() {
    let job = JobId(17);
    let leaf = TemplateId(1);
    let inner = TemplateId(2);
    let outer = TemplateId(3);
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(OperationTemplate::new("leaf", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(inner, NodeTemplate::Spawn(cutting_spawn(leaf, 2, 2)))
        .unwrap();
    program
        .insert(outer, NodeTemplate::Spawn(cutting_spawn(inner, 2, 2)))
        .unwrap();
    program.set_root(job, outer).unwrap();

    let action = CursorState::at_root(outer)
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();
    let generations = action
        .instances
        .iter()
        .map(|instance| {
            instance
                .identity
                .scope
                .coordinates()
                .iter()
                .map(|coordinate| coordinate.generation)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    assert_eq!(
        generations,
        vec![vec![0, 0], vec![0, 1], vec![1, 0], vec![1, 1]]
    );
}

#[test]
fn spawned_decisions_include_parent_path_and_nested_generation() {
    let job = JobId(17);
    let leaf = TemplateId(1);
    let decision = TemplateId(2);
    let spawn = TemplateId(3);
    let sequence = TemplateId(4);
    let root = TemplateId(5);
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(OperationTemplate::new("leaf", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![leaf])),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(decision, 2, 2)))
        .unwrap();
    program
        .insert(
            sequence,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![spawn])),
        )
        .unwrap();
    program
        .insert(root, NodeTemplate::Loop(LoopTemplate::new(sequence, 1)))
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut cursor = CursorState::at_root(root);
    let mut ids = TestIds::default();
    let blocked = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(
        blocked.blocked,
        Some(MaterializationBlock::BranchChoice(decision))
    );
    let first = cursor.decision_identity(job, decision).unwrap();
    assert_eq!(
        first.path.coordinates(),
        &[
            ControlCoordinate::Loop {
                template: root,
                iteration: 0,
            },
            ControlCoordinate::Sequence {
                template: sequence,
                index: 0,
            },
            ControlCoordinate::Spawn {
                template: spawn,
                generation: 0,
            },
        ]
    );

    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let partially_materialized = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(partially_materialized.instances.len(), 1);
    assert_eq!(
        partially_materialized.blocked,
        Some(MaterializationBlock::BranchChoice(decision))
    );
    let second = cursor.decision_identity(job, decision).unwrap();
    assert_eq!(
        second.path.coordinates().last(),
        Some(&ControlCoordinate::Spawn {
            template: spawn,
            generation: 1,
        })
    );
    assert_ne!(first, second);
}

#[test]
fn spawned_decision_context_uses_the_nested_child_scope_and_iteration() {
    let job = JobId(17);
    let leaf = TemplateId(1);
    let decision = TemplateId(2);
    let child_loop = TemplateId(3);
    let spawn = TemplateId(4);
    let mut program = Program::new();
    program
        .insert(
            leaf,
            NodeTemplate::Operation(OperationTemplate::new("leaf", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![leaf])),
        )
        .unwrap();
    program
        .insert(
            child_loop,
            NodeTemplate::Loop(LoopTemplate::new(decision, 2)),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(child_loop, 1, 1)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let mut cursor = CursorState::at_root(spawn);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let (scope, iteration) = cursor.current_decision_execution_context().unwrap();
    assert_eq!(scope.coordinates()[0].generation, 0);
    assert_eq!(iteration, 0);

    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor.complete_instance(first.instances[0].id).unwrap();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let (scope, iteration) = cursor.current_decision_execution_context().unwrap();
    assert_eq!(scope.coordinates()[0].generation, 0);
    assert_eq!(iteration, 1);
}

#[test]
fn sibling_spawn_binding_hints_are_selected_by_instance_not_template() {
    let job = JobId(17);
    let leaf = TemplateId(1);
    let decision = TemplateId(2);
    let spawn = TemplateId(3);
    let resource_a = ResourceId(10);
    let resource_b = ResourceId(11);
    let operation =
        OperationTemplate::new("leaf", WorkAmount::new(1)).with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                resource_a,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            eligibility: ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![resource_a, resource_b],
                sticky: true,
            },
            ..OperationScheduling::default()
        });
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![leaf])),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(decision, 2, 2)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let mut cursor = CursorState::at_root(spawn);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor
        .resolve_branch_with_bindings(
            &program,
            BranchChoice::Index(0),
            BTreeMap::from([(leaf, resource_a)]),
        )
        .unwrap();
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(first.instances.len(), 1);
    cursor
        .resolve_branch_with_bindings(
            &program,
            BranchChoice::Index(0),
            BTreeMap::from([(leaf, resource_b)]),
        )
        .unwrap();
    let second = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(second.instances.len(), 1);

    assert_eq!(
        cursor.binding_hint_for_instance(first.instances[0].id, leaf),
        Some(resource_a)
    );
    assert_eq!(
        cursor.binding_hint_for_instance(second.instances[0].id, leaf),
        Some(resource_b)
    );
}

#[test]
fn spawned_instance_inherits_binding_hint_from_enclosing_decision() {
    let job = JobId(17);
    let leaf = TemplateId(1);
    let spawn = TemplateId(2);
    let decision = TemplateId(3);
    let resource_a = ResourceId(10);
    let resource_b = ResourceId(11);
    let operation =
        OperationTemplate::new("leaf", WorkAmount::new(1)).with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                resource_a,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            eligibility: ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![resource_a, resource_b],
                sticky: true,
            },
            ..OperationScheduling::default()
        });
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(leaf, 1, 1)))
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![spawn])),
        )
        .unwrap();
    program.set_root(job, decision).unwrap();

    let mut cursor = CursorState::at_root(decision);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor
        .resolve_branch_with_bindings(
            &program,
            BranchChoice::Index(0),
            BTreeMap::from([(leaf, resource_b)]),
        )
        .unwrap();
    let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(action.instances.len(), 1);
    assert_eq!(
        cursor.binding_hint_for_instance(action.instances[0].id, leaf),
        Some(resource_b)
    );
}

#[test]
fn cutting_spawn_refills_when_one_child_completes_as_a_sibling_emits_work() {
    let job = JobId(17);
    let first_leaf = TemplateId(1);
    let second_leaf = TemplateId(2);
    let work_branch = TemplateId(3);
    let empty_branch = TemplateId(4);
    let decision = TemplateId(5);
    let spawn = TemplateId(6);
    let mut program = Program::new();
    for (template, name) in [(first_leaf, "first"), (second_leaf, "second")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(OperationTemplate::new(name, WorkAmount::new(1))),
            )
            .unwrap();
    }
    program
        .insert(
            work_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![first_leaf, second_leaf])),
        )
        .unwrap();
    program
        .insert(
            empty_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(Vec::new())),
        )
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![work_branch, empty_branch])),
        )
        .unwrap();
    program
        .insert(spawn, NodeTemplate::Spawn(cutting_spawn(decision, 3, 2)))
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let mut cursor = CursorState::at_root(spawn);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(first.instances.len(), 1);
    assert_eq!(first.instances[0].template, first_leaf);
    assert_eq!(
        first.blocked,
        Some(MaterializationBlock::BranchChoice(decision))
    );

    cursor.resolve_branch(BranchChoice::Index(1)).unwrap();
    cursor.complete_instance(first.instances[0].id).unwrap();
    let refilled = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(refilled.instances.len(), 1);
    assert_eq!(refilled.instances[0].template, second_leaf);
    assert_eq!(
        refilled.blocked,
        Some(MaterializationBlock::BranchChoice(decision))
    );
    let identity = cursor.decision_identity(job, decision).unwrap();
    assert_eq!(
        identity.path.coordinates().last(),
        Some(&ControlCoordinate::Spawn {
            template: spawn,
            generation: 2,
        })
    );
}

#[test]
fn retry_spawn_sequence_and_branch_coordinates_are_all_signed() {
    let job = JobId(17);
    let child = TemplateId(1);
    let unselected_spawn = TemplateId(2);
    let selected_spawn = TemplateId(3);
    let conditional = TemplateId(4);
    let sequence = TemplateId(5);
    let retry = TemplateId(6);
    let mut program = Program::new();
    program
        .insert(
            child,
            NodeTemplate::Operation(OperationTemplate::new("child", WorkAmount::new(1))),
        )
        .unwrap();
    for spawn in [unselected_spawn, selected_spawn] {
        program
            .insert(
                spawn,
                NodeTemplate::Spawn(SpawnTemplate {
                    child,
                    count: Some(1),
                    spec: None,
                }),
            )
            .unwrap();
    }
    program
        .insert(
            conditional,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![
                unselected_spawn,
                selected_spawn,
            ])),
        )
        .unwrap();
    program
        .insert(
            sequence,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![conditional])),
        )
        .unwrap();
    program
        .insert(
            retry,
            NodeTemplate::Retry(RetryTemplate {
                body: sequence,
                max_attempts: 3,
            }),
        )
        .unwrap();
    program.set_root(job, retry).unwrap();

    let mut cursor = CursorState::at_root(retry);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor.resolve_branch(BranchChoice::Index(1)).unwrap();
    let blocked = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(
        blocked.blocked,
        Some(MaterializationBlock::Structural(selected_spawn))
    );

    let identity = cursor.decision_identity(job, selected_spawn).unwrap();
    assert_eq!(
        identity.path.coordinates(),
        &[
            ControlCoordinate::Retry {
                template: retry,
                attempt: 0,
            },
            ControlCoordinate::Sequence {
                template: sequence,
                index: 0,
            },
            ControlCoordinate::Conditional {
                template: conditional,
                choice: 1,
            },
            ControlCoordinate::Spawn {
                template: selected_spawn,
                generation: 0,
            },
        ]
    );

    let mut expected = b"DID1".to_vec();
    expected.extend_from_slice(&job.0.to_le_bytes());
    expected.extend_from_slice(&selected_spawn.0.to_le_bytes());
    expected.extend_from_slice(&retry.0.to_le_bytes());
    expected.extend_from_slice(&4_u64.to_le_bytes());
    expected.push(4);
    expected.extend_from_slice(&retry.0.to_le_bytes());
    expected.extend_from_slice(&0_u32.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&sequence.0.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.push(3);
    expected.extend_from_slice(&conditional.0.to_le_bytes());
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.push(5);
    expected.extend_from_slice(&selected_spawn.0.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    assert_eq!(identity.canonical_bytes(), expected);
}

#[test]
fn decision_identity_rejects_a_noncurrent_site_without_mutation() {
    let job = JobId(9);
    let branch = TemplateId(1);
    let decision = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            branch,
            NodeTemplate::Operation(OperationTemplate::new("branch", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![branch])),
        )
        .unwrap();
    program.set_root(job, decision).unwrap();

    let mut cursor = CursorState::at_root(decision);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let before = cursor.clone();

    assert!(matches!(
        cursor.decision_identity(job, branch),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(cursor, before);
    assert_eq!(
        cursor.decision_identity(job, decision).unwrap().site,
        decision
    );
    assert_eq!(cursor, before);
}
