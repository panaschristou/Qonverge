use super::*;
use crate::engine_v2::{ReadyEdit, ReadyEntry, SequenceId};

#[test]
fn independent_validator_accepts_the_exact_materialization_snapshot() {
    let (state, delta) = materialization_fixture();
    let program = lower_shadow_effects(&delta).unwrap();

    validate_shadow_effects(&state, &delta, &program).unwrap();
}

#[test]
fn independent_validator_accepts_exact_ready_and_policy_order() {
    let (state, delta) = ready_policy_fixture();
    let program = lower_shadow_effects(&delta).unwrap();

    validate_shadow_effects(&state, &delta, &program).unwrap();
}

#[test]
fn independent_validator_accepts_exact_resource_lifecycle() {
    let (state, delta) = resource_lifecycle_fixture();
    let program = lower_shadow_effects(&delta).unwrap();

    validate_shadow_effects(&state, &delta, &program).unwrap();
}

#[test]
fn independent_validator_accepts_exact_completion_and_rejects_detached_receipts() {
    let (state, delta) = completion_lifecycle_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    validate_shadow_effects(&state, &delta, &program).unwrap();

    let mut detached = delta.clone();
    detached.completed[0].operation_index = 1;
    let detached_program = lower_shadow_effects(&detached).unwrap();
    let error = validation_error(&state, &detached, &detached_program);
    assert!(error.contains("completed allocation report"));
}

#[test]
fn independent_validator_accepts_exact_cancellation_and_rejects_missing_status_transition() {
    let (state, delta) = cancellation_lifecycle_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    validate_shadow_effects(&state, &delta, &program).unwrap();

    let mut detached = delta.clone();
    detached.instances.clear();
    let detached_program = lower_shadow_effects(&detached).unwrap();
    let error = validation_error(&state, &detached, &detached_program);
    assert!(error.contains("instance status transitions"));
}

#[test]
fn independent_validator_accepts_qec_process_and_rejects_stale_state() {
    let (state, delta) = qec_process_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    validate_shadow_effects(&state, &delta, &program).unwrap();

    let mut stale = state;
    stale
        .qec
        .preflight_edits(&stale.program, &delta.qec_processes, true)
        .unwrap();
    stale.qec.commit_preflighted(&delta.qec_processes, true);
    let error = validation_error(&stale, &delta, &program);
    assert!(error.contains("QEC") || error.contains("before-value guard mismatch"));
}

#[test]
fn independent_validator_accepts_exact_chained_qec_retry_and_rejects_retry_mutation() {
    let (state, delta) = qec_retry_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    validate_shadow_effects(&state, &delta, &program).unwrap();

    let mut mutated = delta.clone();
    mutated.qec_processes[1].retry_attempt = Some(2);
    let mutated_program = lower_shadow_effects(&mutated).unwrap();
    let error = validation_error(&state, &mutated, &mutated_program);
    assert!(error.contains("QEC"));
}

#[test]
fn independent_validator_accepts_exact_qec_buffer_handoff_and_drain() {
    let (state, handoff) = qec_buffer_handoff_fixture();
    let program = lower_shadow_effects(&handoff).unwrap();
    validate_shadow_effects(&state, &handoff, &program).unwrap();

    let mut detached = handoff.clone();
    detached.qec_processes.clear();
    let detached_program = lower_shadow_effects(&detached).unwrap();
    let error = validation_error(&state, &detached, &detached_program);
    assert!(error.contains("QEC buffer-token creation"));

    let (drain_state, drain) = qec_buffer_drain_fixture();
    let drain_program = lower_shadow_effects(&drain).unwrap();
    validate_shadow_effects(&drain_state, &drain, &drain_program).unwrap();
}

#[test]
fn independent_validator_accepts_batch_lifecycle_and_rejects_mismatched_identity() {
    let (state, delta) = batch_lifecycle_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    validate_shadow_effects(&state, &delta, &program).unwrap();

    let mut mismatched = delta.clone();
    mismatched.batch_completion_anchors[0]
        .after
        .as_mut()
        .unwrap()
        .batch = WindowId(4);
    let mismatched_program = lower_shadow_effects(&mismatched).unwrap();
    let error = validation_error(&state, &mismatched, &mismatched_program);
    assert!(error.contains("batch completion anchor"));
}

#[test]
fn independent_validator_accepts_exact_event_diagnostics_and_lifecycle_metadata() {
    for (state, delta) in [
        canonical_lifecycle_span_fixture(),
        event_authority_fixture(),
    ] {
        let program = lower_shadow_effects(&delta).unwrap();
        validate_shadow_effects(&state, &delta, &program).unwrap();
    }

    let (state, delta) = event_authority_fixture();
    let mut omitted = lower_shadow_effects(&delta).unwrap();
    omitted
        .effects
        .retain(|effect| effect.surface() != EffectSurface::Diagnostics);
    omitted.declarations.truncate(omitted.effects.len());
    omitted
        .declared_surfaces
        .remove(&EffectSurface::Diagnostics);
    let error = validation_error(&state, &delta, &omitted);
    assert!(error.contains("declared effect surface mismatch"));
}

#[test]
fn independent_validator_rejects_a_stale_canonical_lifecycle_partition() {
    let (state, mut delta) = canonical_lifecycle_span_fixture();
    delta.instances.pop().unwrap();
    let program = lower_shadow_effects(&delta).unwrap();

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("canonical lifecycle span"), "{error}");
}

#[test]
fn independent_validator_accepts_exact_structural_recurrence_accounting_and_trace() {
    for (state, delta) in [structural_family_fixture(), accounting_trace_fixture()] {
        let program = lower_shadow_effects(&delta).unwrap();
        validate_shadow_effects(&state, &delta, &program).unwrap();
    }
}

#[test]
fn independent_validator_rejects_event_accounting_trace_and_recurrence_mutations() {
    let (state, delta) = event_authority_fixture();
    let mut event_program = lower_shadow_effects(&delta).unwrap();
    let event = event_program
        .effects
        .iter_mut()
        .find_map(|effect| match effect {
            EffectInstruction::ScheduleEvent { event, .. } => Some(event),
            _ => None,
        })
        .unwrap();
    **event = ScheduledEvent::new(
        Tick::new(4).unwrap(),
        SequenceId(1),
        EventPayload::Dispatch(ResourceId(8)),
    );
    let error = validation_error(&state, &delta, &event_program);
    assert!(
        error.contains("event")
            || error.contains("canonical effect snapshot mismatch")
            || error.contains("effect declaration mismatch"),
        "{error}"
    );

    let (state, delta) = accounting_trace_fixture();
    let mut accounting_program = lower_shadow_effects(&delta).unwrap();
    let accounting = accounting_program
        .effects
        .iter_mut()
        .find_map(|effect| match effect {
            EffectInstruction::ApplyAccounting { delta, .. } => Some(delta),
            _ => None,
        })
        .unwrap();
    accounting.elapsed = DurationTick::new(6).unwrap();
    let error = validation_error(&state, &delta, &accounting_program);
    assert!(
        error.contains("accounting") || error.contains("canonical effect snapshot mismatch"),
        "{error}"
    );

    let mut missing_trace = lower_shadow_effects(&delta).unwrap();
    let trace_index = missing_trace
        .effects
        .iter()
        .position(|effect| effect.surface() == EffectSurface::Trace)
        .unwrap();
    missing_trace.effects.remove(trace_index);
    missing_trace.declarations.remove(trace_index);
    missing_trace
        .declared_surfaces
        .remove(&EffectSurface::Trace);
    let error = validation_error(&state, &delta, &missing_trace);
    assert!(error.contains("declared effect surface mismatch"));
}

#[test]
fn independent_validator_rejects_an_undeclared_touched_resource() {
    let (state, delta) = resource_lifecycle_fixture();
    let mut program = lower_shadow_effects(&delta).unwrap();
    mutate_shadow_declaration_shape(&mut program, 1, |shape| {
        shape.operand_coverage = EffectOperandCoverage::PrimaryOnly;
    })
    .unwrap();

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("effect declaration mismatch"));
}

#[test]
fn independent_validator_rejects_stale_resource_journal_authority() {
    let (mut state, delta) = resource_lifecycle_fixture();
    state
        .resources
        .commit_prepared_bundle_operation_chain(&delta.resource_operations)
        .unwrap();
    let program = lower_shadow_effects(&delta).unwrap();

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("resource") || error.contains("revision"));
}

#[test]
fn independent_validator_rejects_detached_start_receipt() {
    let (state, mut delta) = resource_lifecycle_fixture();
    delta.started[0].operation_index = 1;
    let program = lower_shadow_effects(&delta).unwrap();

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("started allocation report"));
}

#[test]
fn independent_validator_rejects_mismatched_ownership_allocation_bundle() {
    let (state, mut delta) = resource_lifecycle_fixture();
    delta.ownerships[0]
        .after
        .as_mut()
        .unwrap()
        .allocations
        .pop();
    let program = lower_shadow_effects(&delta).unwrap();

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("ownership allocation bundle"));
}

#[test]
fn independent_validator_projects_chained_edits_in_canonical_order() {
    let (state, mut delta) = materialization_fixture();
    let ready = delta.instances[0].after.clone().unwrap();
    let mut queued = ready.clone();
    queued.status = crate::engine_v2::InstanceStatus::Queued;
    delta.instances.push(InstanceEdit {
        instance: ready.id,
        before: Some(ready),
        after: Some(queued),
    });
    let cursor = delta.cursors[0].after.clone().unwrap();
    delta.cursors.push(CursorEdit {
        cursor: CursorId(3),
        before: Some(cursor),
        after: None,
    });
    let program = lower_shadow_effects(&delta).unwrap();

    validate_shadow_effects(&state, &delta, &program).unwrap();
}

#[test]
fn independent_validator_projects_chained_ready_edits() {
    let (state, mut delta) = ready_policy_fixture();
    let enqueued = delta.ready[0].after.clone().unwrap();
    let mut reordered = enqueued.clone();
    reordered.queue_sequence = SequenceId(2);
    delta.ready.push(ReadyEdit {
        instance: InstanceId(1),
        before: Some(enqueued),
        after: Some(reordered),
    });
    let program = lower_shadow_effects(&delta).unwrap();

    validate_shadow_effects(&state, &delta, &program).unwrap();
}

#[test]
fn independent_validator_rejects_reordered_ready_policy_effects() {
    let (state, mut delta) = ready_policy_fixture();
    delta.ready.push(ReadyEdit {
        instance: InstanceId(2),
        before: None,
        after: Some(ReadyEntry::new(InstanceId(2), Tick::ZERO, SequenceId(2))),
    });
    let mut program = lower_shadow_effects(&delta).unwrap();
    program.effects.swap(6, 7);

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("effect declaration mismatch") || error.contains("snapshot mismatch"));

    let mut fully_redeclared = lower_shadow_effects(&delta).unwrap();
    fully_redeclared.effects.swap(7, 8);
    reintern_shadow_declarations(&mut fully_redeclared).unwrap();
    let error = validation_error(&state, &delta, &fully_redeclared);
    assert!(error.contains("canonical effect-family order"), "{error}");
}

#[test]
fn independent_validator_rejects_source_and_instruction_mutations() {
    let (state, mut delta) = materialization_fixture();
    let mut program = lower_shadow_effects(&delta).unwrap();

    if let EffectInstruction::SetTime { change } = &mut program.effects[1] {
        change.after = Tick::new(6).unwrap();
    } else {
        panic!("canonical instruction order changed");
    }
    let instruction_error = validation_error(&state, &delta, &program);
    assert!(instruction_error.contains("canonical effect snapshot mismatch"));

    let exact_program = lower_shadow_effects(&delta).unwrap();
    delta.time.as_mut().unwrap().after = Tick::new(7).unwrap();
    let source_error = validation_error(&state, &delta, &exact_program);
    assert!(source_error.contains("canonical effect snapshot mismatch"));
}

#[test]
fn independent_validator_rejects_wrong_before_state_without_mutation() {
    let (mut state, delta) = materialization_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    state.now = Tick::new(1).unwrap();

    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("before-value guard mismatch"));
}

#[test]
fn topology_epoch_is_typed_and_its_before_value_is_guarded() {
    let (mut state, mut delta) = materialization_fixture();
    delta.topology_epoch = Some(ValueChange::new(0, 1));
    let program = lower_shadow_effects(&delta).unwrap();

    assert!(program.opaque_surfaces.is_empty());
    assert!(program
        .declared_surfaces
        .contains(&EffectSurface::TopologyEpoch));
    validate_shadow_effects(&state, &delta, &program).unwrap();

    state.topology_epoch = 1;
    let error = validation_error(&state, &delta, &program);
    assert!(error.contains("before-value guard mismatch"));
}
