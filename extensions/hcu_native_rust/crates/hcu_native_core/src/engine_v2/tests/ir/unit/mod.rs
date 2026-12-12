use std::collections::BTreeMap;

use super::*;
use crate::engine_v2::{
    CandidateClass, CapacityVector, ControlCoordinate, DurationTick, EngineV2Error, InstanceId,
    JobId, ResourceClass, ResourceDemand, ResourceId, TemplateId, WorkAmount,
};

mod fork_cases;
mod schema_cases;
mod spawn_cases;

#[derive(Default)]
struct TestIds {
    next: u64,
    allocations: u64,
}

impl InstanceIdAllocator for TestIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        let id = InstanceId(self.next);
        self.next = self
            .next
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("test instance"))?;
        self.allocations += 1;
        Ok(id)
    }
}

struct FailOnceIds {
    failed: bool,
}

impl InstanceIdAllocator for FailOnceIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        if !self.failed {
            self.failed = true;
            Err(EngineV2Error::IdentityOverflow("injected"))
        } else {
            Ok(InstanceId(9))
        }
    }
}

struct FailAfterOneIds {
    next: u64,
}

impl InstanceIdAllocator for FailAfterOneIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        if self.next == 1 {
            return Err(EngineV2Error::IdentityOverflow("injected spawned sibling"));
        }
        let id = InstanceId(self.next);
        self.next += 1;
        Ok(id)
    }
}

#[test]
fn billion_iteration_loop_materializes_one_body_instance() {
    let job = JobId(1);
    let body = TemplateId(1);
    let root = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            body,
            NodeTemplate::Operation(OperationTemplate::new("qec-round", WorkAmount::new(100))),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Loop(LoopTemplate::new(body, 1_000_000_000)),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    assert_eq!(program.template_count(), 2);
    let mut cursor = CursorState::at_root(program.root(job).unwrap());
    let mut ids = TestIds::default();
    let actions = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(actions.instances.len(), 1);
    assert_eq!(actions.instances[0].template, body);
    assert_eq!(actions.instances[0].identity.iteration, 0);
    assert_eq!(cursor.loop_iteration(), Some(0));
    assert_eq!(ids.allocations, 1);
}

#[test]
fn conditional_materializes_only_selected_branch() {
    let job = JobId(7);
    let left = TemplateId(1);
    let right = TemplateId(2);
    let root = TemplateId(3);
    let mut program = Program::new();
    program
        .insert(
            left,
            NodeTemplate::Operation(OperationTemplate::new("left", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            right,
            NodeTemplate::Operation(OperationTemplate::new("right", WorkAmount::new(2))),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![left, right])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut cursor = CursorState::at_root(root);
    let mut ids = TestIds::default();
    let blocked = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert!(blocked.instances.is_empty());
    assert_eq!(
        blocked.blocked,
        Some(MaterializationBlock::BranchChoice(root))
    );
    assert_eq!(ids.allocations, 0);

    cursor.resolve_branch(BranchChoice::Index(1)).unwrap();
    let actions = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(actions.instances.len(), 1);
    assert_eq!(actions.instances[0].template, right);
    assert_eq!(actions.instances[0].identity.branch, 1);
    assert_eq!(ids.allocations, 1);
}

#[test]
fn conditional_binding_hints_are_retained_and_signed() {
    let job = JobId(7);
    let branch = TemplateId(1);
    let root = TemplateId(2);
    let selected = ResourceId(9);
    let mut program = Program::new();
    program
        .insert(
            branch,
            same_base_operation("branch", selected, vec![selected]),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![branch])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut cursor = CursorState::at_root(root);
    cursor
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();
    let mut without_hints = cursor.clone();
    without_hints
        .resolve_branch(BranchChoice::Index(0))
        .unwrap();
    cursor
        .resolve_branch_with_bindings(
            &program,
            BranchChoice::Index(0),
            BTreeMap::from([(branch, selected)]),
        )
        .unwrap();

    assert_eq!(cursor.binding_hint(branch), Some(selected));
    let signature = |cursor: &CursorState| {
        let mut bytes = Vec::new();
        cursor.append_signature(&mut bytes);
        bytes
    };
    assert_ne!(signature(&cursor), signature(&without_hints));
}

#[test]
fn conditional_binding_hints_fail_closed_before_cursor_mutation() {
    let job = JobId(7);
    let hinted = TemplateId(1);
    let exact = TemplateId(2);
    let selected_branch = TemplateId(3);
    let sibling = TemplateId(4);
    let root = TemplateId(5);
    let candidate = ResourceId(9);
    let mut program = Program::new();
    program
        .insert(
            hinted,
            same_base_operation("hinted", candidate, vec![candidate]),
        )
        .unwrap();
    program
        .insert(
            exact,
            NodeTemplate::Operation(OperationTemplate::new("exact", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            selected_branch,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![hinted, exact])),
        )
        .unwrap();
    program
        .insert(
            sibling,
            same_base_operation("sibling", candidate, vec![candidate]),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![selected_branch, sibling])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut unresolved = CursorState::at_root(root);
    unresolved
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();
    for hints in [
        BTreeMap::from([(TemplateId(99), candidate)]),
        BTreeMap::from([(sibling, candidate)]),
        BTreeMap::from([(exact, candidate)]),
        BTreeMap::from([(hinted, ResourceId(10))]),
    ] {
        let mut cursor = unresolved.clone();
        assert!(matches!(
            cursor.resolve_branch_with_bindings(&program, BranchChoice::Index(0), hints),
            Err(EngineV2Error::ModelValidation(_))
        ));
        assert_eq!(cursor, unresolved);
    }
}

fn same_base_operation(
    name: &str,
    source: ResourceId,
    candidates: Vec<ResourceId>,
) -> NodeTemplate {
    NodeTemplate::Operation(
        OperationTemplate::new(name, WorkAmount::new(1)).with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                source,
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
    )
}

#[test]
fn invalid_branch_choice_fails_without_allocating_an_instance() {
    let job = JobId(1);
    let branch = TemplateId(1);
    let root = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            branch,
            NodeTemplate::Operation(OperationTemplate::new("only", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![branch])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut cursor = CursorState::at_root(root);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert!(matches!(
        cursor.resolve_branch(BranchChoice::Index(4)),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(ids.allocations, 0);
}

#[test]
fn loop_completion_advances_one_iteration_without_expanding_the_tail() {
    let job = JobId(1);
    let body = TemplateId(1);
    let root = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            body,
            NodeTemplate::Operation(OperationTemplate::new("body", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(root, NodeTemplate::Loop(LoopTemplate::new(body, 3)))
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut cursor = CursorState::at_root(root);
    let mut ids = TestIds::default();

    for expected_iteration in 0..3 {
        let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();
        assert_eq!(action.instances.len(), 1);
        assert_eq!(action.instances[0].identity.iteration, expected_iteration);
        cursor.complete_instance(action.instances[0].id).unwrap();
    }

    assert!(cursor.is_complete());
    assert_eq!(ids.allocations, 3);
    assert_eq!(program.template_count(), 2);
}

#[test]
fn iteration_partition_preserves_nondivisible_totals_above_f64_integer_precision() {
    let job = JobId(1);
    let body = TemplateId(1);
    let root = TemplateId(2);
    let count = 3_u64;
    let total = (1_i128 << 53) + 5;
    let total_duration = DurationTick::new(total).unwrap();
    let operation = OperationTemplate::new(
        "partitioned-dqc",
        WorkAmount::new(u128::try_from(total).unwrap()),
    )
    .with_scheduling(OperationScheduling {
        duration: total_duration,
        task_device_workload: total_duration,
        ..OperationScheduling::default()
    })
    .with_iteration_partition(OperationIterationPartition::dqc(count).unwrap())
    .unwrap();
    let expected = [total / 3 + 1, total / 3, total / 3];

    let effective = (0..count)
        .map(|iteration| operation.effective_at(iteration).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        effective
            .iter()
            .map(|operation| operation.scheduling.duration.raw())
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        effective
            .iter()
            .map(|operation| operation.scheduling.duration.raw())
            .sum::<i128>(),
        total
    );
    assert_eq!(
        effective
            .iter()
            .map(|operation| operation.work.raw())
            .sum::<u128>(),
        u128::try_from(total).unwrap()
    );
    assert!(operation.effective_at(count).is_err());
    for (iteration, owned) in effective.iter().enumerate() {
        let iteration = u64::try_from(iteration).unwrap();
        let scalars = operation.effective_scalars_at(iteration).unwrap();
        assert_eq!(scalars.0, owned.work);
        assert_eq!(
            (scalars.1, scalars.2, scalars.3),
            (
                owned.scheduling.duration,
                owned.scheduling.task_device_workload,
                owned.scheduling.next_node_workload,
            )
        );
    }
    assert!(operation.effective_scalars_at(count).is_err());

    let mut program = Program::new();
    program
        .insert(body, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(root, NodeTemplate::Loop(LoopTemplate::new(body, count)))
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut cursor = CursorState::at_root(root);
    let mut ids = TestIds::default();
    let mut materialized_work = Vec::new();
    for _ in 0..count {
        let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();
        materialized_work.push(action.instances[0].remaining_work.raw());
        cursor.complete_instance(action.instances[0].id).unwrap();
    }
    assert_eq!(
        materialized_work,
        expected.map(|ticks| u128::try_from(ticks).unwrap())
    );
}

#[test]
#[ignore = "release-only immutable operation materialization allocation guard"]
fn operation_materialization_borrows_immutable_template_payload() {
    struct ControlReset;

    impl Drop for ControlReset {
        fn drop(&mut self) {
            set_legacy_operation_projection_control_for_test(false);
        }
    }

    let _control_reset = ControlReset;
    let job = JobId(1);
    let root = TemplateId(1);
    let duration = DurationTick::new(17).unwrap();
    let operation = OperationTemplate::new(
        "operation-with-rich-immutable-materialization-metadata",
        WorkAmount::new(17),
    )
    .with_scheduling(OperationScheduling {
        demands: vec![ResourceDemand::new(
            ResourceId(1),
            CapacityVector::new(1, 1_000, 4_096, 8_192, 0),
        )],
        duration,
        task_device_workload: duration,
        next_node_workload: duration,
        public_trace: Some(Box::new(OperationTraceDescriptor {
            source: "immutable-source".to_string(),
            stage_signature: "immutable-stage".to_string(),
            resource_label: "immutable-resource".to_string(),
            resource_labels: BTreeMap::from([
                (ResourceId(1), "resource-one".to_string()),
                (ResourceId(2), "resource-two".to_string()),
            ]),
            task_index: 7,
            capacity_units: 1_000,
            capacity_scale: 1_000,
            queue_area_ticks: Some(19),
        })),
        ..OperationScheduling::default()
    })
    .with_iteration_partition(OperationIterationPartition::dqc(2).unwrap())
    .unwrap();
    let mut program = Program::new();
    program
        .insert(root, NodeTemplate::Operation(operation))
        .unwrap();
    program.set_root(job, root).unwrap();

    let measure = |legacy_control| {
        set_legacy_operation_projection_control_for_test(legacy_control);
        let mut cursor = CursorState::at_root(root);
        let mut ids = TestIds::default();
        let before = crate::test_allocator::snapshot();
        let mut action = crate::engine_v2::MaterializationAction::default();
        cursor
            .materialize_ready_ordered_in_place(&program, job, &mut ids, &mut action)
            .unwrap();
        let allocation = crate::test_allocator::snapshot().delta_since(before);
        (action, cursor, allocation)
    };

    let (candidate_action, candidate_cursor, candidate_allocation) = measure(false);
    let (legacy_action, legacy_cursor, legacy_allocation) = measure(true);

    eprintln!(
        "operation_materialization_allocation candidate={candidate_allocation:?} legacy={legacy_allocation:?}"
    );
    assert_eq!(candidate_action, legacy_action);
    assert_eq!(candidate_cursor, legacy_cursor);
    assert!(
        candidate_allocation.allocation_calls < legacy_allocation.allocation_calls,
        "borrowed materialization must remove immutable-template allocations: candidate={candidate_allocation:?} legacy={legacy_allocation:?}"
    );
    assert!(
        candidate_allocation.allocated_bytes < legacy_allocation.allocated_bytes,
        "borrowed materialization must remove immutable-template bytes: candidate={candidate_allocation:?} legacy={legacy_allocation:?}"
    );
}

#[test]
fn duplicate_template_rejection_preserves_the_original_definition() {
    let id = TemplateId(1);
    let original = NodeTemplate::Operation(OperationTemplate::new("original", WorkAmount::new(1)));
    let replacement =
        NodeTemplate::Operation(OperationTemplate::new("replacement", WorkAmount::new(2)));
    let mut program = Program::new();
    program.insert(id, original.clone()).unwrap();

    assert!(matches!(
        program.insert(id, replacement),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(program.template(id).unwrap(), &original);
}

#[test]
fn allocation_failure_leaves_the_pending_node_retryable() {
    let job = JobId(1);
    let root = TemplateId(1);
    let mut program = Program::new();
    program
        .insert(
            root,
            NodeTemplate::Operation(OperationTemplate::new("retryable", WorkAmount::new(1))),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut cursor = CursorState::at_root(root);
    let mut ids = FailOnceIds { failed: false };

    assert!(matches!(
        cursor.materialize_ready(&program, job, &mut ids),
        Err(EngineV2Error::IdentityOverflow("injected"))
    ));
    let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(action.instances.len(), 1);
    assert_eq!(action.instances[0].id, InstanceId(9));
    assert_eq!(action.instances[0].template, root);
}

#[test]
fn retry_zero_is_rejected_by_validation_and_cursor_without_materializing_its_body() {
    let job = JobId(1);
    let body = TemplateId(1);
    let root = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            body,
            NodeTemplate::Operation(OperationTemplate::new("body", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Retry(RetryTemplate {
                body,
                max_attempts: 0,
            }),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut cursor = CursorState::at_root(root);
    let before = cursor.clone();
    let mut ids = TestIds::default();

    assert!(matches!(
        program.validate(),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert!(matches!(
        cursor.materialize_ready(&program, job, &mut ids),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert_eq!(cursor, before);
    assert_eq!(ids.allocations, 0);
}

#[test]
fn nested_loops_and_reused_templates_have_distinct_decision_paths() {
    let job = JobId(41);
    let leaf = TemplateId(1);
    let decision = TemplateId(2);
    let inner_loop = TemplateId(3);
    let outer_loop = TemplateId(4);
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
            inner_loop,
            NodeTemplate::Loop(LoopTemplate::new(decision, 2)),
        )
        .unwrap();
    program
        .insert(
            outer_loop,
            NodeTemplate::Loop(LoopTemplate::new(inner_loop, 2)),
        )
        .unwrap();
    program.set_root(job, outer_loop).unwrap();

    let mut cursor = CursorState::at_root(outer_loop);
    let mut ids = TestIds::default();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let first = cursor.decision_identity(job, decision).unwrap();

    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor.complete_instance(action.instances[0].id).unwrap();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let second = cursor.decision_identity(job, decision).unwrap();

    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor.complete_instance(action.instances[0].id).unwrap();
    cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let third = cursor.decision_identity(job, decision).unwrap();

    assert_eq!(first.path.root(), outer_loop);
    assert_eq!(first.site, decision);
    assert_eq!(
        first.path.coordinates(),
        &[
            ControlCoordinate::Loop {
                template: outer_loop,
                iteration: 0,
            },
            ControlCoordinate::Loop {
                template: inner_loop,
                iteration: 0,
            },
        ]
    );
    assert_eq!(
        second.path.coordinates(),
        &[
            ControlCoordinate::Loop {
                template: outer_loop,
                iteration: 0,
            },
            ControlCoordinate::Loop {
                template: inner_loop,
                iteration: 1,
            },
        ]
    );
    assert_eq!(
        third.path.coordinates(),
        &[
            ControlCoordinate::Loop {
                template: outer_loop,
                iteration: 1,
            },
            ControlCoordinate::Loop {
                template: inner_loop,
                iteration: 0,
            },
        ]
    );
    assert_ne!(first, second);
    assert_ne!(first, third);
    assert_ne!(second, third);
}

fn cutting_spawn(child: TemplateId, count: u64, max_in_flight: u32) -> SpawnTemplate {
    SpawnTemplate::with_spec(
        child,
        SpawnSpec::CuttingFragments {
            count,
            max_in_flight,
        },
    )
    .unwrap()
}

fn bounded_window(body: TemplateId, count: u64, max_in_flight: u32) -> WindowTemplate {
    WindowTemplate::new(body, count, max_in_flight).unwrap()
}

#[test]
fn billion_window_materializes_only_initial_bound_in_generation_order() {
    let job = JobId(19);
    let body = TemplateId(1);
    let window = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            body,
            NodeTemplate::Operation(OperationTemplate::new("window-body", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            window,
            NodeTemplate::Window(bounded_window(body, 1_000_000_000, 2)),
        )
        .unwrap();
    program.set_root(job, window).unwrap();

    let mut cursor = CursorState::at_root(window);
    let mut ids = TestIds::default();
    let action = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(program.template_count(), 2);
    assert_eq!(action.instances.len(), 2);
    assert_eq!(ids.allocations, 2);
    assert_eq!(action.instances[0].identity.iteration, 0);
    assert_eq!(action.instances[1].identity.iteration, 1);
    assert!(!cursor.is_complete());
}

#[test]
fn window_refills_one_slot_after_out_of_order_child_completion() {
    let job = JobId(19);
    let body = TemplateId(1);
    let window = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            body,
            NodeTemplate::Operation(OperationTemplate::new("window-body", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(window, NodeTemplate::Window(bounded_window(body, 4, 2)))
        .unwrap();
    program.set_root(job, window).unwrap();

    let mut cursor = CursorState::at_root(window);
    let mut ids = TestIds::default();
    let initial = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let before_unknown = cursor.clone();
    assert!(cursor.complete_instance(InstanceId(99)).is_err());
    assert_eq!(cursor, before_unknown);

    cursor.complete_instance(initial.instances[1].id).unwrap();
    let refill = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(refill.instances.len(), 1);
    assert_eq!(refill.instances[0].identity.iteration, 2);
    assert_eq!(ids.allocations, 3);
    cursor.complete_instance(initial.instances[0].id).unwrap();
}

#[test]
fn window_allocation_failure_restores_cursor_and_retry_generations() {
    let job = JobId(19);
    let body = TemplateId(1);
    let window = TemplateId(2);
    let mut program = Program::new();
    program
        .insert(
            body,
            NodeTemplate::Operation(OperationTemplate::new("window-body", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(window, NodeTemplate::Window(bounded_window(body, 3, 2)))
        .unwrap();
    program.set_root(job, window).unwrap();

    let mut cursor = CursorState::at_root(window);
    let before = cursor.clone();
    let error = cursor
        .materialize_ready(&program, job, &mut FailAfterOneIds { next: 0 })
        .unwrap_err();

    assert!(error.to_string().contains("spawned sibling"));
    assert_eq!(cursor, before);
    let retry = cursor
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();
    assert_eq!(
        retry
            .instances
            .iter()
            .map(|instance| instance.identity.iteration)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
}

#[test]
fn window_child_finishes_its_full_sequence_before_slot_refill() {
    let job = JobId(19);
    let first = TemplateId(1);
    let second = TemplateId(2);
    let body = TemplateId(3);
    let window = TemplateId(4);
    let mut program = Program::new();
    for (template, name) in [(first, "first"), (second, "second")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(OperationTemplate::new(name, WorkAmount::new(1))),
            )
            .unwrap();
    }
    program
        .insert(
            body,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![first, second])),
        )
        .unwrap();
    program
        .insert(window, NodeTemplate::Window(bounded_window(body, 3, 2)))
        .unwrap();
    program.set_root(job, window).unwrap();

    let mut cursor = CursorState::at_root(window);
    let mut ids = TestIds::default();
    let initial = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(
        initial
            .instances
            .iter()
            .map(|instance| (instance.template, instance.identity.iteration))
            .collect::<Vec<_>>(),
        vec![(first, 0), (first, 1)]
    );

    cursor.complete_instance(initial.instances[1].id).unwrap();
    let same_generation = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(same_generation.instances.len(), 1);
    assert_eq!(same_generation.instances[0].template, second);
    assert_eq!(same_generation.instances[0].identity.iteration, 1);

    cursor
        .complete_instance(same_generation.instances[0].id)
        .unwrap();
    let refill = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(refill.instances.len(), 1);
    assert_eq!(refill.instances[0].template, first);
    assert_eq!(refill.instances[0].identity.iteration, 2);
}

#[test]
fn malformed_window_bounds_are_rejected_transactionally() {
    let body = TemplateId(1);
    let window = TemplateId(2);
    let mut program = Program::new();
    program.insert(body, operation("body")).unwrap();
    let before = program.clone();
    let before_signature = program.normalized_signature();

    for (count, max_in_flight) in [(0, 1), (1, 0), (1, 2)] {
        assert!(WindowTemplate::new(body, count, max_in_flight).is_err());
        assert!(program
            .insert(
                window,
                NodeTemplate::Window(WindowTemplate {
                    body,
                    count,
                    max_in_flight,
                }),
            )
            .is_err());
        assert_eq!(program, before);
        assert_eq!(program.normalized_signature(), before_signature);
    }
}

#[test]
fn window_decisions_follow_each_child_generation_path() {
    let job = JobId(19);
    let branch = TemplateId(1);
    let body = TemplateId(2);
    let window = TemplateId(3);
    let mut program = Program::new();
    program.insert(branch, operation("branch")).unwrap();
    program
        .insert(
            body,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![branch])),
        )
        .unwrap();
    program
        .insert(window, NodeTemplate::Window(bounded_window(body, 2, 2)))
        .unwrap();
    program.set_root(job, window).unwrap();

    let mut cursor = CursorState::at_root(window);
    let mut ids = TestIds::default();
    let blocked = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(
        blocked.blocked,
        Some(MaterializationBlock::BranchChoice(body))
    );
    assert_eq!(
        cursor
            .decision_identity(job, body)
            .unwrap()
            .path
            .coordinates()
            .last(),
        Some(&ControlCoordinate::Window {
            template: window,
            generation: 0,
        })
    );

    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(first.instances.len(), 1);
    assert_eq!(first.instances[0].identity.iteration, 0);
    assert_eq!(
        first.blocked,
        Some(MaterializationBlock::BranchChoice(body))
    );
    assert_eq!(
        cursor
            .decision_identity(job, body)
            .unwrap()
            .path
            .coordinates()
            .last(),
        Some(&ControlCoordinate::Window {
            template: window,
            generation: 1,
        })
    );

    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let second = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(second.instances.len(), 1);
    assert_eq!(second.instances[0].identity.iteration, 1);
}

fn operation(name: &str) -> NodeTemplate {
    NodeTemplate::Operation(OperationTemplate::new(name, WorkAmount::new(1)))
}

fn random_resolver(site: u64, weights: &[u64]) -> BranchResolver {
    BranchResolver::KeyedRandom {
        site: DecisionSiteId(site),
        probabilities: weights
            .iter()
            .copied()
            .map(Probability::from_units)
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
    }
}
