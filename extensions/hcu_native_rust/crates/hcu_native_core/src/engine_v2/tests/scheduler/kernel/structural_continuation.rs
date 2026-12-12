use super::super::completion_locus::{
    CompletionLocusBand, CompletionLocusTable, ContinuationShapeFormula,
};
use super::super::structural_family::StructuralSourceEnvelope;
use super::super::structural_recurrence::{
    StructuralCompletionLocus, StructuralCompletionTableEdit, StructuralLifecycleEdit,
    StructuralLifecycleWitness, StructuralRecurrenceEdit, StructuralRecurrencePreflight,
    StructuralRecurrenceState,
};
use super::super::{
    BoundaryReason, ConstructionContext, CursorId, CursorState, EngineV2Error, EventPayload,
    InstanceEdit, InstanceId, InstanceIdAllocator, InstanceRange, InstanceStatus, JobId,
    MaterializationChunk, MaterializationLimits, NodeTemplate, OperationIterationPartition,
    OperationTemplate, Program, QueueIdentity, ReadyEdit, ReadyEntry, RuntimeInstance,
    SchedulerState, SequenceId, SequenceRange, SequenceTemplate, SpawnSpec, SpawnTemplate,
    StructuralFamilyKey, TemplateId, Tick, TransitionDelta, WorkAmount,
};
use super::Kernel;
use crate::engine_v2::tests::structural_family_tests::{insert_delta, state_for};

const JOB: JobId = JobId(71);
const FAMILY_CURSOR: CursorId = CursorId(71);

struct TestIds {
    next: u64,
}

impl InstanceIdAllocator for TestIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        let instance = InstanceId(self.next);
        self.next = self
            .next
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("test instance"))?;
        Ok(instance)
    }
}

struct ResumeFixture {
    state: SchedulerState,
    source: StructuralSourceEnvelope,
    instance: InstanceId,
}

fn single_member_program() -> Program {
    let leaf = TemplateId(1);
    let spawn = TemplateId(2);
    let root = TemplateId(3);
    let operation = OperationTemplate::new("continuation-member", WorkAmount::new(10))
        .with_iteration_partition(OperationIterationPartition::dqc(1).unwrap())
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
            NodeTemplate::Sequence(SequenceTemplate::new(vec![spawn])),
        )
        .unwrap();
    program.set_root(JOB, root).unwrap();
    program
}

fn resume_fixture(recurrence_cursor: CursorId) -> ResumeFixture {
    let program = single_member_program();
    let root = program.root(JOB).unwrap();
    let mut cursor = CursorState::at_root(root);
    let mut action = crate::engine_v2::MaterializationAction::default();
    cursor
        .materialize_ready_ordered_in_place(&program, JOB, &mut TestIds { next: 101 }, &mut action)
        .unwrap();
    let [MaterializationChunk::SpawnFamily(plan)] = action.chunks.as_slice() else {
        panic!("single cutting spawn did not certify as one compact family");
    };

    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let instances = InstanceRange::new(InstanceId(101), plan.len()).unwrap();
    let scheduler_sequences = SequenceRange::new(SequenceId(211), plan.len()).unwrap();
    let public_sequences = plan
        .public_source()
        .map(|template| {
            SequenceRange::new(SequenceId(311), plan.len()).map(|range| (template, range))
        })
        .transpose()
        .unwrap();
    let descriptor = plan
        .bind(
            &program,
            instances,
            scheduler_sequences,
            public_sequences,
            &context,
        )
        .unwrap();
    let family = StructuralFamilyKey::from_descriptor(&descriptor);
    cursor
        .bind_structural_family(plan.spawn(), family, instances)
        .unwrap();

    let band = CompletionLocusBand::new(
        descriptor.domain().clone(),
        ContinuationShapeFormula::Resume {
            target: descriptor.leaf().template(),
            path: descriptor.leaf().path().clone(),
        },
        &context,
    )
    .unwrap();
    let table = CompletionLocusTable::new(&program, &descriptor, vec![band], &context).unwrap();
    let source = StructuralSourceEnvelope::new(
        &program,
        descriptor,
        table,
        FAMILY_CURSOR,
        &cursor,
        &context,
    )
    .unwrap();

    let mut state = state_for(program);
    state.cursors.0.insert(FAMILY_CURSOR, cursor);
    state.apply_delta(&insert_delta(source.clone())).unwrap();

    let recurrence = if recurrence_cursor == FAMILY_CURSOR {
        StructuralRecurrenceState::new(
            StructuralCompletionLocus::new(&source, 0, &context).unwrap(),
        )
        .unwrap()
    } else {
        StructuralRecurrenceState::new_for_descriptor_test(
            source.descriptor(),
            recurrence_cursor,
            0,
            &source.completion().bands()[0],
            &context,
        )
        .unwrap()
    }
    .expose_at(1, Tick::ZERO)
    .unwrap();
    let registration = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_completion_tables: vec![StructuralCompletionTableEdit::insert(
            StructuralFamilyKey::from_descriptor(source.descriptor()),
            source.completion().clone(),
        )],
        structural_recurrences: vec![StructuralRecurrenceEdit::insert(recurrence.clone())],
        ..TransitionDelta::default()
    };
    state
        .structural_recurrence
        .preflight_edits(StructuralRecurrencePreflight::new(
            (
                &registration.structural_completion_tables,
                &registration.structural_recurrences,
                &[],
                &[],
            ),
            (&[], &[]),
            true,
            (
                &state.structural_families,
                &state.structural_fallbacks,
                &state.program,
            ),
        ))
        .unwrap();
    state.structural_recurrence.commit_preflighted(
        &registration.structural_completion_tables,
        &registration.structural_recurrences,
        &[],
        &[],
        true,
    );

    let (recurrence_edit, witness) = state
        .structural_recurrence
        .plan_issue(recurrence.key())
        .unwrap();
    let member = source
        .descriptor()
        .validated(&state.program, &context)
        .unwrap()
        .resolve(witness.structural_ordinal(), &context)
        .unwrap();
    let template = source.descriptor().leaf().template();
    let work = state
        .program
        .executable_work_for_job_at(member.logical().job, template, member.logical().iteration)
        .unwrap();
    let ready_runtime = RuntimeInstance {
        id: member.instance(),
        identity: member.logical().clone(),
        template,
        status: InstanceStatus::Ready,
        remaining_work: work,
    };
    let mut queued_runtime = ready_runtime.clone();
    queued_runtime.status = InstanceStatus::Queued;
    let mut ready = ReadyEntry::new(member.instance(), state.now, member.scheduler_sequence());
    if let Some((source_template, sequence)) = member.public_sequence() {
        ready = ready.with_public_queue(QueueIdentity::source(
            &queued_runtime,
            source_template,
            state.now,
            sequence,
        ));
    }
    let lifecycle =
        StructuralLifecycleWitness::queued(witness, source.descriptor(), state.now).unwrap();
    state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_recurrences: vec![recurrence_edit],
            structural_lifecycles: vec![StructuralLifecycleEdit::insert(lifecycle)],
            instances: vec![
                InstanceEdit {
                    instance: member.instance(),
                    before: None,
                    after: Some(ready_runtime.clone()),
                },
                InstanceEdit {
                    instance: member.instance(),
                    before: Some(ready_runtime),
                    after: Some(queued_runtime),
                },
            ],
            ready: vec![ReadyEdit {
                instance: member.instance(),
                before: None,
                after: Some(ready),
            }],
            ..TransitionDelta::default()
        })
        .unwrap();

    let prepared = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, prepared).unwrap();
    ResumeFixture {
        state,
        source,
        instance: member.instance(),
    }
}

#[test]
fn matching_resume_handoff_consumes_witness_and_finally_retires_source_reversibly() {
    let ResumeFixture {
        mut state,
        source,
        instance,
    } = resume_fixture(FAMILY_CURSOR);
    let family = StructuralFamilyKey::from_descriptor(source.descriptor());
    let before = state.normalized_signature();

    let handoff = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();

    assert!(handoff
        .consumed
        .iter()
        .any(|event| event.payload == EventPayload::Materialize(instance)));
    let continuation_removals = handoff
        .structural_continuations
        .iter()
        .filter(|edit| matches!(edit.endpoints(), (Some(_), None)))
        .count();
    assert_eq!(continuation_removals, 1);
    assert_eq!(state.structural_recurrence.continuation_count(), 0);
    assert_eq!(state.structural_recurrence.len(), 0);
    assert!(state.structural_families.get(&family).is_none());
    assert!(state.cursors.0.get(&FAMILY_CURSOR).unwrap().is_complete());
    state
        .assert_invariants("completed structural continuation handoff")
        .unwrap();

    state.revert_delta(&handoff).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&handoff).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn resume_handoff_bound_to_wrong_cursor_rejects_without_mutation() {
    let ResumeFixture {
        mut state,
        instance: _,
        source: _,
    } = resume_fixture(CursorId(41));
    let before = state.normalized_signature();

    let error = Kernel::step(&mut state).unwrap_err();

    assert!(
        error.to_string().contains("cursor"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
}
