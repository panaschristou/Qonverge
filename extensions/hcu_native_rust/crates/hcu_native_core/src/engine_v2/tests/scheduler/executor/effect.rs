use super::*;
use std::collections::BTreeSet;

fn declaration(program: &EffectProgram, index: usize) -> EffectDeclaration {
    expanded_shadow_declaration(program, index).unwrap()
}

#[test]
fn materialization_effects_are_complete_and_deterministically_ordered() {
    let (_state, delta) = materialization_fixture();
    let first = lower_shadow_effects(&delta).unwrap();
    let second = lower_shadow_effects(&delta).unwrap();

    assert_eq!(first, second);
    assert_eq!(first.effects.len(), 6);
    assert_eq!(first.declarations.len(), first.effects.len());
    assert_eq!(
        first
            .effects
            .iter()
            .map(EffectInstruction::operand)
            .collect::<Vec<_>>(),
        vec![
            EffectOperand::SchedulerChoiceAuthority,
            EffectOperand::Clock,
            EffectOperand::InstanceFrontier,
            EffectOperand::Instance(InstanceId(1)),
            EffectOperand::Cursor(CursorId(3)),
            EffectOperand::DiagnosticBoundary(BoundaryReason::Materialization),
        ]
    );
    assert_eq!(
        first.declared_surfaces,
        BTreeSet::from([
            EffectSurface::TransitionEnvelope,
            EffectSurface::SchedulerChoiceAuthority,
            EffectSurface::Time,
            EffectSurface::InstanceFrontier,
            EffectSurface::Instances,
            EffectSurface::Cursors,
            EffectSurface::Diagnostics,
        ])
    );
    assert!(first.opaque_surfaces.is_empty());

    for index in 0..first.declarations.len() {
        let declaration = declaration(&first, index);
        let id = EffectInstructionId::new(index).unwrap();
        let operand = first.effects[index].operand();
        assert_eq!(declaration.id, id);
        assert_eq!(
            declaration.accesses,
            vec![
                EffectAccess::new(operand.clone(), EffectAccessKind::Read),
                EffectAccess::new(operand.clone(), EffectAccessKind::Write),
            ]
        );
        assert_eq!(declaration.guards, vec![EffectGuard::BeforeValue(operand)]);
        assert_eq!(
            declaration.order_after,
            index
                .checked_sub(1)
                .map(|predecessor| EffectInstructionId::new(predecessor).unwrap())
                .into_iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            declaration.inverse,
            Some(
                if first.effects[index].surface() == EffectSurface::Diagnostics {
                    EffectInverse::DirectionSwap
                } else {
                    EffectInverse::EndpointSwap
                }
            )
        );
        assert_eq!(declaration.accounting, Some(AccountingEffect::Preserve));
        assert_eq!(declaration.trace, Some(TraceEffect::Preserve));
        assert_eq!(
            declaration.failure_points,
            vec![
                EffectFailurePoint::Preflight,
                EffectFailurePoint::Commit,
                EffectFailurePoint::Rollback,
            ]
        );
    }
}

#[test]
fn every_typed_instruction_has_an_exact_involution() {
    let (_state, delta) = ready_policy_fixture();
    let program = lower_shadow_effects(&delta).unwrap();

    for effect in &program.effects {
        assert_eq!(effect.inverse().inverse(), *effect);
    }
}

#[test]
fn ready_policy_effects_preserve_sequence_and_queue_order() {
    let (_state, delta) = ready_policy_fixture();
    let program = lower_shadow_effects(&delta).unwrap();

    assert_eq!(program.effects.len(), 9);
    assert_eq!(
        program
            .effects
            .iter()
            .map(EffectInstruction::operand)
            .collect::<Vec<_>>(),
        vec![
            EffectOperand::SchedulerChoiceAuthority,
            EffectOperand::Clock,
            EffectOperand::InstanceFrontier,
            EffectOperand::EventSequenceFrontier,
            EffectOperand::QueueSequenceFrontier,
            EffectOperand::Instance(InstanceId(1)),
            EffectOperand::Ready(InstanceId(1)),
            EffectOperand::Cursor(CursorId(3)),
            EffectOperand::DiagnosticBoundary(BoundaryReason::Materialization),
        ]
    );
    assert_eq!(
        declaration(&program, 3).partition,
        EffectPartition::Authority
    );
    assert_eq!(declaration(&program, 4).partition, EffectPartition::Policy);
    assert_eq!(declaration(&program, 6).partition, EffectPartition::Policy);
    assert!(program
        .declared_surfaces
        .contains(&EffectSurface::EventSequence));
    assert!(program
        .declared_surfaces
        .contains(&EffectSurface::QueueSequence));
    assert!(program.declared_surfaces.contains(&EffectSurface::Ready));
    assert!(program.opaque_surfaces.is_empty());
}

#[test]
fn resource_lifecycle_effects_keep_multi_resource_bundles_atomic() {
    let (_state, delta) = resource_lifecycle_fixture();
    let first = lower_shadow_effects(&delta).unwrap();
    let second = lower_shadow_effects(&delta).unwrap();

    assert_eq!(first, second);
    assert!(first.opaque_surfaces.is_empty());
    assert_eq!(
        first
            .effects
            .iter()
            .map(EffectInstruction::surface)
            .collect::<Vec<_>>(),
        vec![
            EffectSurface::SchedulerChoiceAuthority,
            EffectSurface::ResourceOperations,
            EffectSurface::StartedAllocations,
            EffectSurface::Instances,
            EffectSurface::Ready,
            EffectSurface::Running,
            EffectSurface::Ownerships,
            EffectSurface::ResourceBindings,
            EffectSurface::InstanceBindings,
            EffectSurface::Diagnostics,
        ]
    );
    assert!(matches!(
        &first.effects[1],
        EffectInstruction::ApplyResourceBundle {
            direction: EffectDirection::Apply,
            ..
        }
    ));
    let resource_operands = vec![
        EffectOperand::ResourceAdvanceFrontier,
        EffectOperand::ResourceAllocationFrontier,
        EffectOperand::Resource(ResourceId(3)),
        EffectOperand::Resource(ResourceId(5)),
        EffectOperand::AllocationOwner(AllocationId(0)),
        EffectOperand::AllocationOwner(AllocationId(1)),
    ];
    assert_eq!(first.effects[1].operands(), resource_operands);
    assert!(matches!(
        &first.effects[2],
        EffectInstruction::RecordStartedAllocation {
            direction: LifecycleReceiptDirection::Emit,
            ..
        }
    ));
    assert_eq!(
        declaration(&first, 1).inverse,
        Some(EffectInverse::DirectionSwap)
    );
    assert_eq!(
        declaration(&first, 1).accesses,
        resource_operands
            .iter()
            .flat_map(|operand| [
                EffectAccess::new(operand.clone(), EffectAccessKind::Read),
                EffectAccess::new(operand.clone(), EffectAccessKind::Write),
            ])
            .collect::<Vec<_>>()
    );
    assert_eq!(
        declaration(&first, 1).guards,
        resource_operands
            .into_iter()
            .map(EffectGuard::BeforeValue)
            .collect::<Vec<_>>()
    );
    for surface in [
        EffectSurface::ResourceOperations,
        EffectSurface::StartedAllocations,
        EffectSurface::Running,
        EffectSurface::Ownerships,
        EffectSurface::ResourceBindings,
        EffectSurface::InstanceBindings,
    ] {
        assert!(first.declared_surfaces.contains(&surface));
    }
}

#[test]
fn completion_receipts_are_typed_and_direction_reversible() {
    let (_state, delta) = completion_lifecycle_fixture();
    let program = lower_shadow_effects(&delta).unwrap();

    assert!(program.opaque_surfaces.is_empty());
    assert!(matches!(
        &program.effects[2],
        EffectInstruction::RecordCompletedAllocation {
            direction: LifecycleReceiptDirection::Emit,
            ..
        }
    ));
    assert_eq!(
        program.effects[2].operand(),
        EffectOperand::CompletedAllocation(InstanceId(1), 0)
    );
    assert_eq!(
        declaration(&program, 2).inverse,
        Some(EffectInverse::DirectionSwap)
    );
    assert_eq!(program.effects[2].inverse().inverse(), program.effects[2]);
}

#[test]
fn qec_process_buffer_and_batch_lifecycles_have_exact_keyed_operands() {
    let (_state, qec_delta) = qec_process_fixture();
    let qec = lower_shadow_effects(&qec_delta).unwrap();
    assert!(qec.opaque_surfaces.is_empty());
    assert_eq!(
        qec.effects[1].operand(),
        EffectOperand::QecProcess(JobId(9))
    );
    assert_eq!(qec.effects[1].partition(), EffectPartition::Qec);

    let (_state, retry_delta) = qec_retry_fixture();
    let retry = lower_shadow_effects(&retry_delta).unwrap();
    assert!(retry.opaque_surfaces.is_empty());
    assert!(matches!(
        &retry.effects[2],
        EffectInstruction::EditQecProcess(edit)
            if edit.transition == QecTransitionKind::Retry && edit.retry_attempt == Some(1)
    ));
    assert_eq!(retry.effects[2].inverse().inverse(), retry.effects[2]);

    let (_state, handoff_delta) = qec_buffer_handoff_fixture();
    let handoff = lower_shadow_effects(&handoff_delta).unwrap();
    assert!(handoff.opaque_surfaces.is_empty());
    let token_effect = handoff
        .effects
        .iter()
        .find(|effect| effect.surface() == EffectSurface::QecBufferTokens)
        .unwrap();
    assert!(matches!(
        token_effect.operand(),
        EffectOperand::QecBufferToken(_)
    ));
    assert_eq!(token_effect.inverse().inverse(), *token_effect);

    let (_state, batch_delta) = batch_lifecycle_fixture();
    let batch = lower_shadow_effects(&batch_delta).unwrap();
    assert!(batch.opaque_surfaces.is_empty());
    assert_eq!(
        batch
            .effects
            .iter()
            .skip(1)
            .map(EffectInstruction::surface)
            .collect::<Vec<_>>(),
        vec![
            EffectSurface::BatchFormations,
            EffectSurface::BatchCompletionAnchors,
            EffectSurface::BatchCompletionIssuances,
            EffectSurface::BatchCompletionDependencies,
            EffectSurface::Diagnostics,
        ]
    );
    assert!(batch
        .effects
        .iter()
        .filter(|effect| effect.surface() != EffectSurface::Diagnostics)
        .skip(1)
        .all(|effect| effect.partition() == EffectPartition::Batch));
    for effect in &batch.effects {
        assert_eq!(effect.inverse().inverse(), *effect);
    }
}

#[test]
fn lifecycle_event_and_diagnostic_authority_are_fully_typed() {
    let (_state, lifecycle_delta) = canonical_lifecycle_span_fixture();
    let lifecycle = lower_shadow_effects(&lifecycle_delta).unwrap();
    assert!(lifecycle.opaque_surfaces.is_empty());
    assert_eq!(
        lifecycle
            .effects
            .iter()
            .filter(|effect| effect.surface() == EffectSurface::CanonicalLifecycleSpans)
            .count(),
        2
    );
    assert!(lifecycle
        .declared_surfaces
        .contains(&EffectSurface::Diagnostics));

    let (_state, event_delta) = event_authority_fixture();
    let event = lower_shadow_effects(&event_delta).unwrap();
    assert!(event.opaque_surfaces.is_empty());
    for surface in [
        EffectSurface::TopologyEpoch,
        EffectSurface::ScheduledEvents,
        EffectSurface::ConsumedEvents,
        EffectSurface::CompactEventSequences,
        EffectSurface::Diagnostics,
    ] {
        assert!(event.declared_surfaces.contains(&surface));
    }
    assert!(event.effects.iter().any(|effect| matches!(
        effect,
        EffectInstruction::ScheduleEvent { change, .. }
            if *change == ValueChange::new(false, true)
    )));
    assert!(event.effects.iter().any(|effect| matches!(
        effect,
        EffectInstruction::ConsumeEvent { change, .. }
            if *change == ValueChange::new(true, false)
    )));
    assert!(event
        .effects
        .iter()
        .all(|effect| { effect.inverse().inverse() == *effect }));
}

#[test]
fn structural_accounting_and_trace_effects_declare_their_exact_authorities() {
    let (_state, structural_delta) = structural_family_fixture();
    let structural = lower_shadow_effects(&structural_delta).unwrap();
    assert!(structural.opaque_surfaces.is_empty());
    let structural_effect = structural
        .effects
        .iter()
        .find(|effect| effect.surface() == EffectSurface::StructuralFamilies)
        .unwrap();
    assert!(matches!(
        structural_effect.operand(),
        EffectOperand::StructuralFamily(_)
    ));
    assert_eq!(structural_effect.partition(), EffectPartition::Structural);

    let (_state, accounting_delta) = accounting_trace_fixture();
    let accounting = lower_shadow_effects(&accounting_delta).unwrap();
    assert!(accounting.opaque_surfaces.is_empty());
    assert!(accounting
        .declared_surfaces
        .contains(&EffectSurface::Accounting));
    assert!(accounting.declared_surfaces.contains(&EffectSurface::Trace));
    let accounting_declaration = accounting
        .effects
        .iter()
        .position(|effect| effect.surface() == EffectSurface::Accounting)
        .map(|index| declaration(&accounting, index))
        .unwrap();
    assert_eq!(
        accounting_declaration.accounting,
        Some(AccountingEffect::Update)
    );
    assert_eq!(accounting_declaration.trace, Some(TraceEffect::Preserve));
    let trace_declaration = accounting
        .effects
        .iter()
        .position(|effect| effect.surface() == EffectSurface::Trace)
        .map(|index| declaration(&accounting, index))
        .unwrap();
    assert_eq!(
        trace_declaration.accounting,
        Some(AccountingEffect::Preserve)
    );
    assert_eq!(trace_declaration.trace, Some(TraceEffect::Update));
}

fn reject_declaration_mutation(mutator: impl FnOnce(&mut EffectDeclarationShape)) -> String {
    let (state, delta) = materialization_fixture();
    let mut program = lower_shadow_effects(&delta).unwrap();
    mutate_shadow_declaration_shape(&mut program, 3, mutator).unwrap();
    validation_error(&state, &delta, &program)
}

#[test]
fn independent_validator_rejects_hidden_reads_and_writes() {
    let read_error = reject_declaration_mutation(|declaration| {
        declaration.reads = false;
    });
    assert!(read_error.contains("effect declaration mismatch"));

    let write_error = reject_declaration_mutation(|declaration| {
        declaration.writes = false;
    });
    assert!(write_error.contains("effect declaration mismatch"));
}

#[test]
fn independent_validator_rejects_guard_and_order_omissions() {
    let guard_error =
        reject_declaration_mutation(|declaration| declaration.before_value_guard = false);
    assert!(guard_error.contains("effect declaration mismatch"));

    let order_error =
        reject_declaration_mutation(|declaration| declaration.ordered_after_previous = false);
    assert!(order_error.contains("effect declaration mismatch"));
}

#[test]
fn independent_validator_rejects_inverse_accounting_trace_and_failure_omissions() {
    let inverse_error = reject_declaration_mutation(|declaration| declaration.inverse = None);
    assert!(inverse_error.contains("effect declaration mismatch"));

    let accounting_error = reject_declaration_mutation(|declaration| declaration.accounting = None);
    assert!(accounting_error.contains("effect declaration mismatch"));

    let trace_error = reject_declaration_mutation(|declaration| declaration.trace = None);
    assert!(trace_error.contains("effect declaration mismatch"));

    let failure_error = reject_declaration_mutation(|declaration| {
        declaration.failure_points = declaration.failure_points.without_rollback();
    });
    assert!(failure_error.contains("effect declaration mismatch"));
}
