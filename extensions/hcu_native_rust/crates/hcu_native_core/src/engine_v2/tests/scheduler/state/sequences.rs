use super::*;

#[test]
fn advancing_time_rejects_regression_without_mutating_state() {
    let mut state = SchedulerState::default();
    state.advance_to(Tick::new(5).unwrap()).unwrap();
    let before = state.normalized_signature();

    assert!(state.advance_to(Tick::new(4).unwrap()).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn event_before_scheduler_time_is_rejected_without_mutation() {
    let mut state = SchedulerState::default();
    state.advance_to(Tick::new(5).unwrap()).unwrap();
    let before = state.normalized_signature();
    let delta = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(1))),
        scheduled: vec![ScheduledEvent::new(
            Tick::new(4).unwrap(),
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        )],
        ..TransitionDelta::default()
    };

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn explicit_sequence_journal_rejects_missing_or_duplicate_issuance() {
    let mut state = SchedulerState::default();
    let before = state.normalized_signature();
    let missing = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(2))),
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        )],
        ..TransitionDelta::default()
    };
    assert!(state.apply_delta(&missing).is_err());
    assert_eq!(state.normalized_signature(), before);

    let duplicate = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(1))),
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        )],
        ready: vec![ReadyEdit {
            instance: InstanceId(1),
            before: None,
            after: Some(ReadyEntry::new(InstanceId(1), Tick::ZERO, SequenceId(0))),
        }],
        ..TransitionDelta::default()
    };
    assert!(state.apply_delta(&duplicate).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn sequence_issuance_without_an_explicit_journal_is_rejected() {
    let mut state = SchedulerState::default();
    let delta = TransitionDelta {
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        )],
        ..TransitionDelta::default()
    };
    let before = state.normalized_signature();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn malformed_sequence_journal_is_rejected_transactionally_on_revert() {
    let mut state = SchedulerState::default();
    let valid = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(2))),
        scheduled: vec![
            ScheduledEvent::new(Tick::ZERO, SequenceId(0), EventPayload::Arrive(JobId(1))),
            ScheduledEvent::new(Tick::ZERO, SequenceId(1), EventPayload::Arrive(JobId(2))),
        ],
        ..TransitionDelta::default()
    };
    state.apply_delta(&valid).unwrap();
    let before = state.normalized_signature();
    let mut malformed = valid;
    malformed.scheduled.remove(1);

    assert!(state.revert_delta(&malformed).is_err());
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.next_sequence, SequenceId(2));
    assert_eq!(state.events.len(), 2);
}

#[test]
fn loaded_event_and_policy_sequence_origins_are_globally_unique() {
    let mut event_event = SchedulerState {
        next_sequence: SequenceId(1),
        ..SchedulerState::default()
    };
    event_event.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    event_event.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(2)),
    ));
    assert!(event_event
        .assert_invariants("duplicate-event-event")
        .is_err());

    let mut ready_ready = SchedulerState::default();
    insert_queued_for_setup(&mut ready_ready, queued_instance(InstanceId(1)));
    insert_queued_for_setup(&mut ready_ready, queued_instance(InstanceId(2)));
    ready_ready
        .ready
        .0
        .get_mut(&InstanceId(2))
        .unwrap()
        .queue_sequence = SequenceId(0);
    ready_ready.next_sequence = SequenceId(1);
    assert!(ready_ready
        .assert_invariants("duplicate-ready-ready")
        .is_err());

    let mut event_ready = SchedulerState::default();
    insert_queued_for_setup(&mut event_ready, queued_instance(InstanceId(1)));
    event_ready.next_sequence = SequenceId(1);
    event_ready.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(2)),
    ));
    assert!(event_ready
        .assert_invariants("duplicate-event-ready")
        .is_err());
    let signature = event_ready.normalized_signature();
    assert!(event_ready
        .apply_delta(&TransitionDelta::default())
        .is_err());
    assert_eq!(event_ready.normalized_signature(), signature);
    assert!(event_ready
        .revert_delta(&TransitionDelta::default())
        .is_err());
    assert_eq!(event_ready.normalized_signature(), signature);
}

#[test]
fn loaded_public_queue_sequence_rejects_unrelated_sources_atomically() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    for id in [InstanceId(1), InstanceId(2)] {
        let runtime = queued_instance(id);
        let public_queue =
            QueueIdentity::source(&runtime, runtime.template, Tick::ZERO, SequenceId(1));
        state.instances.0.insert(id, runtime);
        state.ready.0.insert(
            id,
            ReadyEntry::new(id, Tick::ZERO, SequenceId(id.0 - 1)).with_public_queue(public_queue),
        );
    }
    state.next_sequence = SequenceId(2);
    state.next_queue_sequence = SequenceId(2);
    let signature = state.normalized_signature();

    assert!(state.assert_invariants("duplicate-public-source").is_err());
    assert!(state.apply_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
    assert!(state.revert_delta(&TransitionDelta::default()).is_err());
    assert_eq!(state.normalized_signature(), signature);
}

#[test]
fn loaded_sequence_counters_are_bounded_but_numeric_domains_are_independent() {
    let mut stale_event = SchedulerState::default();
    stale_event.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    assert!(stale_event
        .assert_invariants("stale-event-counter")
        .is_err());

    let mut stale_public = SchedulerState::default();
    insert_queued_for_setup(&mut stale_public, queued_instance(InstanceId(1)));
    let runtime = stale_public.instances.0[&InstanceId(1)].clone();
    stale_public
        .ready
        .0
        .get_mut(&InstanceId(1))
        .unwrap()
        .public_queue = Some(QueueIdentity::source(
        &runtime,
        runtime.template,
        Tick::ZERO,
        SequenceId(1),
    ));
    stale_public.next_sequence = SequenceId(1);
    assert!(stale_public
        .assert_invariants("stale-public-counter")
        .is_err());

    let mut equal_domains = SchedulerState::default();
    insert_queued_for_setup(&mut equal_domains, queued_instance(InstanceId(1)));
    let runtime = equal_domains.instances.0[&InstanceId(1)].clone();
    let ready = equal_domains.ready.0.get_mut(&InstanceId(1)).unwrap();
    ready.queue_sequence = SequenceId(1);
    ready.public_queue = Some(QueueIdentity::source(
        &runtime,
        runtime.template,
        Tick::ZERO,
        SequenceId(1),
    ));
    equal_domains.next_sequence = SequenceId(2);
    equal_domains.next_queue_sequence = SequenceId(2);
    equal_domains.rebuild_executable_indexes_for_setup();
    equal_domains
        .assert_invariants("equal-separate-domains")
        .unwrap();
}

#[test]
fn event_only_delta_does_not_clone_unrelated_scheduler_stores() {
    let mut state = SchedulerState::default();
    state
        .program
        .insert(
            TemplateId(3),
            NodeTemplate::Operation(OperationTemplate::new("stable", WorkAmount::new(5))),
        )
        .unwrap();
    state.program.set_root(JobId(7), TemplateId(3)).unwrap();
    state
        .cursors
        .0
        .insert(CursorId(1), CursorState::at_root(TemplateId(3)));
    state
        .instances
        .0
        .insert(InstanceId(1), instance(InstanceId(1)));
    state.rebuild_executable_indexes_for_setup();

    let program_name = match state.program.template(TemplateId(3)).unwrap() {
        NodeTemplate::Operation(operation) => operation.name.as_ptr() as usize,
        _ => unreachable!(),
    };
    let cursor = state.cursors.0.get(&CursorId(1)).unwrap() as *const CursorState as usize;
    let instance =
        state.instances.0.get(&InstanceId(1)).unwrap() as *const RuntimeInstance as usize;
    let delta = TransitionDelta {
        boundary: BoundaryReason::ExternalArrival,
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(1))),
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(9)),
        )],
        ..TransitionDelta::default()
    };

    state.apply_delta(&delta).unwrap();
    assert_eq!(
        match state.program.template(TemplateId(3)).unwrap() {
            NodeTemplate::Operation(operation) => operation.name.as_ptr() as usize,
            _ => unreachable!(),
        },
        program_name
    );
    assert_eq!(
        state.cursors.0.get(&CursorId(1)).unwrap() as *const CursorState as usize,
        cursor
    );
    assert_eq!(
        state.instances.0.get(&InstanceId(1)).unwrap() as *const RuntimeInstance as usize,
        instance
    );

    state.revert_delta(&delta).unwrap();
    assert_eq!(
        match state.program.template(TemplateId(3)).unwrap() {
            NodeTemplate::Operation(operation) => operation.name.as_ptr() as usize,
            _ => unreachable!(),
        },
        program_name
    );
    assert_eq!(
        state.cursors.0.get(&CursorId(1)).unwrap() as *const CursorState as usize,
        cursor
    );
    assert_eq!(
        state.instances.0.get(&InstanceId(1)).unwrap() as *const RuntimeInstance as usize,
        instance
    );
}

#[test]
fn scheduler_signature_has_explicit_top_level_and_store_tags() {
    let mut state = SchedulerState::default();
    state
        .instances
        .0
        .insert(InstanceId(1), instance(InstanceId(1)));
    let signature = state.normalized_signature();

    assert!(signature.starts_with(b"SCH4\x01"));
    assert!(signature.windows(4).any(|bytes| bytes == b"EVF1"));
    assert!(signature.windows(4).any(|bytes| bytes == b"PRG9"));
    assert!(signature.windows(4).any(|bytes| bytes == b"QST4"));
    assert!(signature.windows(4).any(|bytes| bytes == b"CURS"));
    assert!(signature.windows(4).any(|bytes| bytes == b"INST"));
    assert!(signature.windows(4).any(|bytes| bytes == b"POL1"));
    assert!(!signature.windows(4).any(|bytes| bytes == b"DIA1"));
    assert!(state.diagnostics_signature().starts_with(b"DIA1"));
}
