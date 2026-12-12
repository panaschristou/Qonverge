use super::*;

#[derive(Default)]
struct TestIds {
    next: u64,
}

impl InstanceIdAllocator for TestIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        let id = InstanceId(self.next);
        self.next += 1;
        Ok(id)
    }
}

#[test]
fn cursor_clone_shares_immutable_frame_storage_and_detaches_on_mutation() {
    let original = CursorState {
        root: TemplateId(1),
        scope: ExecutionScope::root(),
        path_prefix: ExecutionPath::new(TemplateId(1), Vec::new()),
        compact_prefix_rejection: None,
        frames: vec![
            CursorFrame::Node {
                template: TemplateId(2),
            },
            CursorFrame::Barrier {
                template: TemplateId(3),
            },
        ]
        .into(),
        completed: false,
    };

    let allocation_before = crate::test_allocator::snapshot();
    let mut cloned = original.clone();
    let clone_allocation = crate::test_allocator::snapshot().delta_since(allocation_before);
    assert_eq!(clone_allocation.allocated_bytes, 0);
    assert_eq!(clone_allocation.allocation_calls, 0);

    cloned.frames.pop();
    assert_eq!(original.frames.len(), 2);
    assert_eq!(cloned.frames.len(), 1);
}

#[test]
fn scoped_cursor_materializes_leaf_with_exact_scope() {
    let job = JobId(3);
    let root = TemplateId(6);
    let scope = crate::engine_v2::ExecutionScope::root()
        .child(TemplateId(20), 4)
        .child(TemplateId(21), 7);
    let mut program = Program::new();
    program
        .insert(
            root,
            NodeTemplate::Operation(super::super::OperationTemplate::new(
                "scoped",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut cursor = CursorState::in_scope(root, scope.clone());

    let action = cursor
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();

    assert_eq!(cursor.scope(), &scope);
    assert_eq!(action.instances[0].identity.scope, scope);
}

#[test]
fn sibling_cursor_scopes_separate_decision_identity() {
    let job = JobId(3);
    let root = TemplateId(6);
    let branch = TemplateId(7);
    let spawn = TemplateId(20);
    let mut program = Program::new();
    program
        .insert(
            branch,
            NodeTemplate::Operation(super::super::OperationTemplate::new(
                "branch",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Conditional(super::super::ConditionalTemplate::new(vec![branch])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let mut left = CursorState::in_scope(
        root,
        crate::engine_v2::ExecutionScope::root().child(spawn, 0),
    );
    let mut right = CursorState::in_scope(
        root,
        crate::engine_v2::ExecutionScope::root().child(spawn, 1),
    );
    left.materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();
    right
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();

    let left_identity = left.decision_identity(job, root).unwrap();
    let right_identity = right.decision_identity(job, root).unwrap();

    assert_ne!(left_identity, right_identity);
    assert_eq!(
        left_identity.path.coordinates(),
        &[ControlCoordinate::Spawn {
            template: spawn,
            generation: 0,
        }]
    );
    assert_eq!(
        right_identity.path.coordinates(),
        &[ControlCoordinate::Spawn {
            template: spawn,
            generation: 1,
        }]
    );
}

#[test]
fn nested_materialization_uses_one_outer_transaction_snapshot() {
    use super::super::{ForkTemplate, JoinTemplate};
    use crate::engine_v2::foundation::performance_instrumentation::{
        performance_footprint, reset_performance_footprint,
    };

    let job = JobId(8_100);
    let left = TemplateId(8_101);
    let right = TemplateId(8_102);
    let join = TemplateId(8_103);
    let fork = TemplateId(8_104);
    let mut program = Program::new();
    for (template, name) in [(left, "left"), (right, "right")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(super::super::OperationTemplate::new(
                    name,
                    WorkAmount::new(1),
                )),
            )
            .unwrap();
    }
    program
        .insert(
            join,
            NodeTemplate::Join(JoinTemplate {
                expected_children: 2,
            }),
        )
        .unwrap();
    program
        .insert(
            fork,
            NodeTemplate::Fork(ForkTemplate {
                children: vec![left, right],
                join,
            }),
        )
        .unwrap();
    program.set_root(job, fork).unwrap();
    program.validate().unwrap();
    let mut cursor = CursorState::at_root(fork);

    reset_performance_footprint();
    let action = cursor
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap();

    assert_eq!(action.instances.len(), 2);
    assert_eq!(
        performance_footprint().materialization_transaction_clones,
        1
    );
}

#[test]
fn outer_materialization_transaction_rolls_back_a_late_child_failure() {
    use super::super::{ForkTemplate, JoinTemplate};
    use crate::engine_v2::foundation::performance_instrumentation::{
        performance_footprint, reset_performance_footprint,
    };

    struct FailSecondAllocation {
        allocations: usize,
    }

    impl InstanceIdAllocator for FailSecondAllocation {
        fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
            if self.allocations == 1 {
                return Err(EngineV2Error::IdentityOverflow(
                    "test second child allocation",
                ));
            }
            let id = InstanceId(self.allocations as u64);
            self.allocations += 1;
            Ok(id)
        }
    }

    let job = JobId(8_200);
    let left = TemplateId(8_201);
    let right = TemplateId(8_202);
    let join = TemplateId(8_203);
    let fork = TemplateId(8_204);
    let mut program = Program::new();
    for (template, name) in [(left, "left"), (right, "right")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(super::super::OperationTemplate::new(
                    name,
                    WorkAmount::new(1),
                )),
            )
            .unwrap();
    }
    program
        .insert(
            join,
            NodeTemplate::Join(JoinTemplate {
                expected_children: 2,
            }),
        )
        .unwrap();
    program
        .insert(
            fork,
            NodeTemplate::Fork(ForkTemplate {
                children: vec![left, right],
                join,
            }),
        )
        .unwrap();
    program.set_root(job, fork).unwrap();
    program.validate().unwrap();
    let mut cursor = CursorState::at_root(fork);
    let before = cursor.clone();
    let mut ids = FailSecondAllocation { allocations: 0 };

    reset_performance_footprint();
    let error = cursor
        .materialize_ready(&program, job, &mut ids)
        .unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::IdentityOverflow("test second child allocation")
    ));
    assert_eq!(cursor, before);
    assert_eq!(
        performance_footprint().materialization_transaction_clones,
        1
    );
}

#[test]
fn full_segment_retry_resets_every_live_child_with_the_next_attempt_identity() {
    use super::super::{ForkTemplate, JoinTemplate, RetryTemplate};

    let job = JobId(9);
    let left = TemplateId(1);
    let right = TemplateId(2);
    let join = TemplateId(3);
    let fork = TemplateId(4);
    let retry = TemplateId(5);
    let mut program = Program::new();
    for (template, name) in [(left, "left"), (right, "right")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(super::super::OperationTemplate::new(
                    name,
                    WorkAmount::new(1),
                )),
            )
            .unwrap();
    }
    program
        .insert(
            join,
            NodeTemplate::Join(JoinTemplate {
                expected_children: 2,
            }),
        )
        .unwrap();
    program
        .insert(
            fork,
            NodeTemplate::Fork(ForkTemplate {
                children: vec![left, right],
                join,
            }),
        )
        .unwrap();
    program
        .insert(
            retry,
            NodeTemplate::Retry(RetryTemplate {
                body: fork,
                max_attempts: 2,
            }),
        )
        .unwrap();
    program.set_root(job, retry).unwrap();
    program.validate().unwrap();

    let mut ids = TestIds::default();
    let mut cursor = CursorState::at_root(retry);
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(first.instances.len(), 2);
    assert!(first
        .instances
        .iter()
        .all(|instance| instance.identity.attempt == 0));

    let reset = cursor
        .retry_segment(&program, first.instances[0].id)
        .unwrap();
    assert_eq!(reset.attempt, 1);
    assert_eq!(
        reset.cancelled,
        first
            .instances
            .iter()
            .map(|instance| instance.id)
            .collect::<Vec<_>>()
    );

    let second = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(second.instances.len(), 2);
    assert!(second
        .instances
        .iter()
        .all(|instance| instance.identity.attempt == 1));
}

#[test]
fn current_operation_retry_preserves_siblings_and_increments_only_the_failed_leaf() {
    use super::super::{ForkTemplate, JoinTemplate};

    let job = JobId(10);
    let left = TemplateId(11);
    let right = TemplateId(12);
    let join = TemplateId(13);
    let fork = TemplateId(14);
    let mut program = Program::new();
    for (template, name) in [(left, "left"), (right, "right")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(super::super::OperationTemplate::new(
                    name,
                    WorkAmount::new(1),
                )),
            )
            .unwrap();
    }
    program
        .insert(
            join,
            NodeTemplate::Join(JoinTemplate {
                expected_children: 2,
            }),
        )
        .unwrap();
    program
        .insert(
            fork,
            NodeTemplate::Fork(ForkTemplate {
                children: vec![left, right],
                join,
            }),
        )
        .unwrap();
    program.set_root(job, fork).unwrap();
    program.validate().unwrap();

    let mut ids = TestIds::default();
    let mut cursor = CursorState::at_root(fork);
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let reset = cursor
        .retry_current_operation(&program, first.instances[0].id, 3)
        .unwrap();
    assert_eq!(reset.cancelled, vec![first.instances[0].id]);
    assert_eq!(reset.attempt, 1);

    let second = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(second.instances.len(), 1);
    assert_eq!(second.instances[0].template, left);
    assert_eq!(second.instances[0].identity.attempt, 1);

    let mut visited = Vec::new();
    cursor.visit_active_instances(&mut |instance| visited.push(instance));
    visited.sort_unstable();
    assert_eq!(
        visited,
        vec![first.instances[1].id, second.instances[0].id],
        "active-instance visitation must enumerate each live fork leaf exactly once"
    );
}

#[test]
fn full_job_retry_resets_all_concurrent_branches_under_one_attempt() {
    use super::super::{ForkTemplate, JoinTemplate};

    let job = JobId(11);
    let left = TemplateId(21);
    let right = TemplateId(22);
    let join = TemplateId(23);
    let root = TemplateId(24);
    let mut program = Program::new();
    for (template, name) in [(left, "left"), (right, "right")] {
        program
            .insert(
                template,
                NodeTemplate::Operation(super::super::OperationTemplate::new(
                    name,
                    WorkAmount::new(1),
                )),
            )
            .unwrap();
    }
    program
        .insert(
            join,
            NodeTemplate::Join(JoinTemplate {
                expected_children: 2,
            }),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Fork(ForkTemplate {
                children: vec![left, right],
                join,
            }),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    program.validate().unwrap();

    let mut ids = TestIds::default();
    let mut cursor = CursorState::at_root(root);
    let first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let reset = cursor.retry_job(&program, 3).unwrap();
    assert_eq!(
        reset.cancelled,
        first
            .instances
            .iter()
            .map(|instance| instance.id)
            .collect::<Vec<_>>()
    );
    assert_eq!(reset.attempt, 1);

    let second = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(second.instances.len(), 2);
    assert!(second
        .instances
        .iter()
        .all(|instance| instance.identity.attempt == 1));
}

#[test]
fn cursor_signature_encodes_private_frames_with_binary_tags() {
    let cursor = CursorState::at_root(TemplateId(6));
    let mut actual = Vec::new();
    cursor.append_signature(&mut actual);
    let mut streamed = Vec::new();
    cursor.encode_signature(&mut streamed).unwrap();
    let mut expected = b"CUR7".to_vec();
    expected.extend_from_slice(&6_u32.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&6_u32.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.push(0);
    expected.push(0);
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&6_u32.to_le_bytes());

    assert_eq!(actual, expected);
    assert_eq!(streamed, expected);
}

#[test]
fn cursor_streaming_signature_preserves_every_legacy_frame_encoding() {
    fn push_u32(bytes: &mut Vec<u8>, value: u32) {
        bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn push_u64(bytes: &mut Vec<u8>, value: u64) {
        bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn push_nested_cursor(bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"CUR7");
        push_u32(bytes, 50);
        push_u64(bytes, 0);
        push_u32(bytes, 50);
        push_u64(bytes, 0);
        bytes.push(0);
        bytes.push(0);
        push_u64(bytes, 1);
        bytes.push(9);
        push_u32(bytes, 51);
    }

    let nested = CursorState {
        root: TemplateId(50),
        scope: ExecutionScope::root(),
        path_prefix: ExecutionPath::new(TemplateId(50), Vec::new()),
        compact_prefix_rejection: None,
        frames: vec![CursorFrame::Barrier {
            template: TemplateId(51),
        }]
        .into(),
        completed: false,
    };
    let cursor = CursorState {
        root: TemplateId(99),
        scope: ExecutionScope::root().child(TemplateId(90), 91),
        path_prefix: ExecutionPath::new(
            TemplateId(99),
            vec![ControlCoordinate::Spawn {
                template: TemplateId(90),
                generation: 91,
            }],
        ),
        compact_prefix_rejection: Some(StructuralFallbackReason::NestedCursorRoot),
        frames: vec![
            CursorFrame::Node {
                template: TemplateId(1),
            },
            CursorFrame::Leaf {
                template: TemplateId(2),
                instance: InstanceId(3),
            },
            CursorFrame::Sequence {
                template: TemplateId(4),
                children: vec![TemplateId(5), TemplateId(6)],
                index: 1,
            },
            CursorFrame::Fork {
                template: TemplateId(7),
                join: TemplateId(8),
                child_templates: vec![TemplateId(52)],
                initialized: true,
                children: vec![nested.clone()],
            },
            CursorFrame::Fork {
                template: TemplateId(9),
                join: TemplateId(10),
                child_templates: Vec::new(),
                initialized: false,
                children: Vec::new(),
            },
            CursorFrame::Join {
                template: TemplateId(10),
                completed: 11,
                expected: 12,
            },
            CursorFrame::Loop {
                template: TemplateId(13),
                body: TemplateId(14),
                iteration: 15,
                iterations: Some(16),
            },
            CursorFrame::Loop {
                template: TemplateId(17),
                body: TemplateId(18),
                iteration: 19,
                iterations: None,
            },
            CursorFrame::Conditional {
                template: TemplateId(20),
                branches: vec![TemplateId(21), TemplateId(22)],
                choice: Some(1),
                binding_hints: BTreeMap::from([
                    (TemplateId(23), ResourceId(24)),
                    (TemplateId(25), ResourceId(26)),
                ]),
            },
            CursorFrame::Conditional {
                template: TemplateId(27),
                branches: Vec::new(),
                choice: None,
                binding_hints: BTreeMap::new(),
            },
            CursorFrame::Retry {
                template: TemplateId(28),
                body: TemplateId(29),
                attempt: 30,
                max_attempts: 31,
            },
            CursorFrame::Spawn {
                template: TemplateId(32),
                state: SpawnFrameState::Structural { generation: 33 },
            },
            CursorFrame::Spawn {
                template: TemplateId(34),
                state: SpawnFrameState::CuttingFragments {
                    child: TemplateId(35),
                    count: 36,
                    next_generation: 37,
                    max_in_flight: 38,
                    children: vec![nested],
                },
            },
            CursorFrame::Barrier {
                template: TemplateId(39),
            },
            CursorFrame::Window {
                template: TemplateId(40),
                body: TemplateId(41),
                count: 42,
                next_generation: 43,
                max_in_flight: 44,
                children: Vec::new(),
            },
        ]
        .into(),
        completed: true,
    };

    let mut expected = b"CUR7".to_vec();
    push_u32(&mut expected, 99);
    push_u64(&mut expected, 1);
    push_u32(&mut expected, 90);
    push_u64(&mut expected, 91);
    push_u32(&mut expected, 99);
    push_u64(&mut expected, 1);
    expected.push(5);
    push_u32(&mut expected, 90);
    push_u64(&mut expected, 91);
    expected.push(1);
    expected.push(0);
    expected.push(1);
    push_u64(&mut expected, 15);

    expected.push(0);
    push_u32(&mut expected, 1);
    expected.push(1);
    push_u32(&mut expected, 2);
    push_u64(&mut expected, 3);
    expected.push(2);
    push_u32(&mut expected, 4);
    push_u64(&mut expected, 2);
    push_u32(&mut expected, 5);
    push_u32(&mut expected, 6);
    push_u64(&mut expected, 1);
    expected.push(3);
    push_u32(&mut expected, 7);
    push_u32(&mut expected, 8);
    push_u64(&mut expected, 1);
    push_u32(&mut expected, 52);
    expected.push(1);
    push_u64(&mut expected, 1);
    push_nested_cursor(&mut expected);
    expected.push(3);
    push_u32(&mut expected, 9);
    push_u32(&mut expected, 10);
    push_u64(&mut expected, 0);
    expected.push(0);
    push_u64(&mut expected, 0);
    expected.push(4);
    push_u32(&mut expected, 10);
    push_u32(&mut expected, 11);
    push_u32(&mut expected, 12);
    expected.push(5);
    push_u32(&mut expected, 13);
    push_u32(&mut expected, 14);
    push_u64(&mut expected, 15);
    expected.push(1);
    push_u64(&mut expected, 16);
    expected.push(5);
    push_u32(&mut expected, 17);
    push_u32(&mut expected, 18);
    push_u64(&mut expected, 19);
    expected.push(0);
    expected.push(6);
    push_u32(&mut expected, 20);
    push_u64(&mut expected, 2);
    push_u32(&mut expected, 21);
    push_u32(&mut expected, 22);
    expected.push(1);
    push_u32(&mut expected, 1);
    push_u64(&mut expected, 2);
    push_u32(&mut expected, 23);
    push_u32(&mut expected, 24);
    push_u32(&mut expected, 25);
    push_u32(&mut expected, 26);
    expected.push(6);
    push_u32(&mut expected, 27);
    push_u64(&mut expected, 0);
    expected.push(0);
    push_u64(&mut expected, 0);
    expected.push(7);
    push_u32(&mut expected, 28);
    push_u32(&mut expected, 29);
    push_u32(&mut expected, 30);
    push_u32(&mut expected, 31);
    expected.push(8);
    push_u32(&mut expected, 32);
    expected.push(0);
    push_u64(&mut expected, 33);
    expected.push(8);
    push_u32(&mut expected, 34);
    expected.push(1);
    push_u32(&mut expected, 35);
    push_u64(&mut expected, 36);
    push_u64(&mut expected, 37);
    push_u32(&mut expected, 38);
    push_u64(&mut expected, 1);
    push_nested_cursor(&mut expected);
    expected.push(9);
    push_u32(&mut expected, 39);
    expected.push(10);
    push_u32(&mut expected, 40);
    push_u32(&mut expected, 41);
    push_u64(&mut expected, 42);
    push_u64(&mut expected, 43);
    push_u32(&mut expected, 44);
    push_u64(&mut expected, 0);

    let mut streamed = Vec::new();
    cursor.encode_signature(&mut streamed).unwrap();
    let mut appended = Vec::new();
    cursor.append_signature(&mut appended);

    assert_eq!(streamed, expected);
    assert_eq!(appended, expected);
}
