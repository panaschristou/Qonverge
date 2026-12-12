use super::super::structural_family::StructuralSourceEnvelope;
use super::super::structural_recurrence::{
    StructuralCompletionLocus, StructuralCompletionTableEdit, StructuralRecurrenceEdit,
    StructuralRecurrenceKey, StructuralRecurrencePreflight, StructuralRecurrenceState,
};
use super::super::{
    BatchDemand, BoundaryReason, CandidateClass, CapacityVector, CohortId, ConstructionContext,
    CursorState, DurationTick, InstanceId, MaterializationLimits, NodeTemplate,
    OperationIterationPartition, OperationScheduling, OperationTemplate, Program, ResourceClass,
    ResourceDemand, ResourceId, SchedulerState, SequenceTemplate, SpawnSpec, SpawnTemplate,
    StructuralFamilyEdit, StructuralFamilyKey, TemplateId, Tick, TransitionDelta, WorkAmount,
};
use super::Kernel;
use crate::engine_v2::tests::structural_family_tests::demote_delta;
use crate::engine_v2::tests::structural_source_tests::{source_fixture_for_program, CURSOR, JOB};

const LEAF: TemplateId = TemplateId(17);
const SPAWN: TemplateId = TemplateId(18);
const ROOT: TemplateId = TemplateId(19);

struct StructuralBatchFixture {
    state: SchedulerState,
    source: StructuralSourceEnvelope,
    instances: [InstanceId; 2],
}

fn structural_batch_fixture() -> StructuralBatchFixture {
    let batch_demand = ResourceDemand::new(ResourceId(20), CapacityVector::ZERO)
        .with_batch(BatchDemand::new(CohortId(9)));
    let operation = OperationTemplate::new("structural-batch", WorkAmount::new(1))
        .with_iteration_partition(OperationIterationPartition::dqc(2).unwrap())
        .unwrap()
        .with_scheduling(OperationScheduling {
            demands: vec![
                ResourceDemand::new(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0)),
                batch_demand,
            ],
            duration: DurationTick::new(99).unwrap(),
            resource: ResourceClass::DqcCtrl,
            class: CandidateClass::Batch,
            task_device_workload: DurationTick::new(99).unwrap(),
            ..OperationScheduling::default()
        });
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
                        count: 2,
                        max_in_flight: 2,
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
    program.set_root(JOB, ROOT).unwrap();

    let fixture = source_fixture_for_program(program, 0, 2, 1_000);
    let cursor = CursorState::at_root(fixture.descriptor.authority().root());
    let source = fixture.source(CURSOR, &cursor);
    let family = StructuralFamilyKey::from_descriptor(source.descriptor());
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let recurrence = StructuralRecurrenceState::new(
        StructuralCompletionLocus::new(&source, 0, &context).unwrap(),
    )
    .unwrap()
    .expose_at(2, Tick::ZERO)
    .unwrap();
    let recurrence_key = recurrence.key().clone();
    let instances = [
        fixture.descriptor.instances().at(0).unwrap(),
        fixture.descriptor.instances().at(1).unwrap(),
    ];
    let mut state = fixture.state(Some(cursor));
    state
        .resources
        .insert_capacity(ResourceId(9), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    state
        .resources
        .insert_fixed_batch(
            ResourceId(20),
            4,
            DurationTick::new(10).unwrap(),
            WorkAmount::new(10),
        )
        .unwrap();
    state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(source.clone())],
            ..TransitionDelta::default()
        })
        .unwrap();
    let registration = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_completion_tables: vec![StructuralCompletionTableEdit::insert(
            family,
            fixture.completion.clone(),
        )],
        structural_recurrences: vec![StructuralRecurrenceEdit::insert(recurrence)],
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
    promote(&mut state, recurrence_key.clone(), 0);
    promote(&mut state, recurrence_key, 1);

    StructuralBatchFixture {
        state,
        source,
        instances,
    }
}

fn promote(state: &mut SchedulerState, recurrence: StructuralRecurrenceKey, ordinal: u64) {
    let delta = Kernel::promote_structural_member(state, recurrence, ordinal).unwrap();
    state.apply_delta(&delta).unwrap();
}

#[test]
fn controller_batch_formation_updates_structural_leader_binding_and_round_trips() {
    let StructuralBatchFixture {
        mut state,
        instances,
        ..
    } = structural_batch_fixture();
    Kernel::dispatch_to_fixed_point(&mut state).unwrap();
    let before = state.normalized_signature();

    let formation = Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();
    let leader = instances
        .into_iter()
        .find(|instance| state.running.0[instance].batch_leader)
        .unwrap();
    let running = &state.running.0[&leader];
    let lifecycle = state.structural_recurrence.lifecycle(leader).unwrap();

    assert_eq!(formation.structural_lifecycles.len(), 1);
    assert_eq!(
        lifecycle.running_allocations(),
        Some(running.allocations.as_slice())
    );
    state
        .assert_invariants("structural controller batch formation")
        .unwrap();

    state.revert_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&formation).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn prepared_structural_batch_admission_rejects_source_demotion_atomically() {
    let StructuralBatchFixture {
        mut state, source, ..
    } = structural_batch_fixture();
    let prepared = Kernel::prepare_single_batch_admission_for_test(&state).unwrap();
    state.apply_delta(&demote_delta(source)).unwrap();
    let before = state.normalized_signature();
    let resources_before = state.resources.normalized_signature();

    let error = Kernel::commit_prepared_batch_admission_for_test(&mut state, prepared).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("prepared admission structural authority is stale"),
        "{error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.resources.normalized_signature(), resources_before);
}
