use super::*;

fn simple_fork(expected_children: u32) -> (Program, JobId, TemplateId) {
    let job = JobId(18);
    let left = TemplateId(1);
    let right = TemplateId(2);
    let join = TemplateId(3);
    let fork = TemplateId(4);
    let mut program = Program::new();
    program.insert(left, operation("left")).unwrap();
    program.insert(right, operation("right")).unwrap();
    program
        .insert(join, NodeTemplate::Join(JoinTemplate { expected_children }))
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
    (program, job, fork)
}

#[test]
fn fork_materializes_children_concurrently_and_joins_after_every_child() {
    let job = JobId(18);
    let left_first = TemplateId(1);
    let left_second = TemplateId(2);
    let left = TemplateId(3);
    let right = TemplateId(4);
    let join = TemplateId(5);
    let fork = TemplateId(6);
    let mut program = Program::new();
    for (template, name) in [
        (left_first, "left-first"),
        (left_second, "left-second"),
        (right, "right"),
    ] {
        program.insert(template, operation(name)).unwrap();
    }
    program
        .insert(
            left,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![left_first, left_second])),
        )
        .unwrap();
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

    let mut cursor = CursorState::at_root(fork);
    let mut ids = TestIds::default();
    let initial = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(
        initial
            .instances
            .iter()
            .map(|instance| instance.template)
            .collect::<Vec<_>>(),
        vec![left_first, right]
    );

    cursor.complete_instance(initial.instances[1].id).unwrap();
    cursor.complete_instance(initial.instances[0].id).unwrap();
    let continuation = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(continuation.instances.len(), 1);
    assert_eq!(continuation.instances[0].template, left_second);

    cursor
        .complete_instance(continuation.instances[0].id)
        .unwrap();
    let terminal = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert!(terminal.instances.is_empty());
    assert!(terminal.blocked.is_none());
    assert!(cursor.is_complete());
}

#[test]
fn structurally_waiting_fork_child_does_not_hide_ready_sibling_continuation() {
    let job = JobId(19);
    let waiting_body = TemplateId(1);
    let waiting_window = TemplateId(2);
    let sibling_first = TemplateId(3);
    let sibling_second = TemplateId(4);
    let sibling = TemplateId(5);
    let join = TemplateId(6);
    let fork = TemplateId(7);
    let mut program = Program::new();
    for (template, name) in [
        (waiting_body, "waiting"),
        (sibling_first, "sibling-first"),
        (sibling_second, "sibling-second"),
    ] {
        program.insert(template, operation(name)).unwrap();
    }
    program
        .insert(
            waiting_window,
            NodeTemplate::Window(WindowTemplate::new(waiting_body, 1, 1).unwrap()),
        )
        .unwrap();
    program
        .insert(
            sibling,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![sibling_first, sibling_second])),
        )
        .unwrap();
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
                children: vec![waiting_window, sibling],
                join,
            }),
        )
        .unwrap();
    program.set_root(job, fork).unwrap();

    let mut cursor = CursorState::at_root(fork);
    let mut ids = TestIds::default();
    let initial = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    assert_eq!(
        initial
            .instances
            .iter()
            .map(|instance| instance.template)
            .collect::<Vec<_>>(),
        vec![waiting_body, sibling_first]
    );

    cursor.complete_instance(initial.instances[1].id).unwrap();
    let continuation = cursor.materialize_ready(&program, job, &mut ids).unwrap();

    assert_eq!(continuation.instances.len(), 1);
    assert_eq!(continuation.instances[0].template, sibling_second);
    assert!(continuation.blocked.is_none());
}

#[test]
fn fork_join_count_mismatch_restores_cursor() {
    let (program, job, fork) = simple_fork(1);
    let mut cursor = CursorState::at_root(fork);
    let before = cursor.clone();

    let error = cursor
        .materialize_ready(&program, job, &mut TestIds::default())
        .unwrap_err();

    assert!(error.to_string().contains("disagree on child count"));
    assert_eq!(cursor, before);
}

#[test]
fn fork_allocation_failure_restores_cursor_and_retry_order() {
    let (program, job, fork) = simple_fork(2);
    let mut cursor = CursorState::at_root(fork);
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
            .map(|instance| (instance.template, instance.identity.instance))
            .collect::<Vec<_>>(),
        vec![(TemplateId(1), 0), (TemplateId(2), 1)]
    );
}
