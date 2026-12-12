use super::completion_locus::{
    CompletionLocusBand, CompletionLocusTable, ContinuationShapeFormula,
};
use super::state::{reset_scheduler_preflight_footprint, scheduler_preflight_footprint};
use super::structural_family::{
    reset_structural_family_preflight_footprint, structural_family_preflight_footprint,
    StructuralMemberLocator, StructuralSourceEnvelope,
};
use super::structural_formula::{
    ResourceBindingFormula, SelectorFormula, StructuralCoordinateFormula, StructuralDomain,
    StructuralFamilyDescriptor, StructuralLeafFormula, StructuralPathFormula,
    StructuralProgramAuthority,
};
use super::{
    BoundaryReason, ConstructionContext, CursorEdit, CursorId, CursorState, EngineV2Error,
    EventPayload, InstanceEdit, InstanceId, InstanceRange, InstanceStatus, JobId, LogicalOpId,
    MaterializationLimits, NodeTemplate, OperationIterationPartition, OperationTemplate, Program,
    QueueIdentity, ReadyEdit, ReadyEntry, RuntimeInstance, ScheduledEvent, SchedulerState,
    SequenceId, SequenceRange, SequenceTemplate, SpawnSpec, SpawnTemplate, StructuralFallbackEdit,
    StructuralFamilyEdit, StructuralFamilyKey, TemplateId, Tick, TransitionDelta, ValueChange,
    WorkAmount,
};

const JOB: JobId = JobId(71);
const LEAF: TemplateId = TemplateId(1);
const SPAWN: TemplateId = TemplateId(2);
const ROOT: TemplateId = TemplateId(3);
const FAMILY_CURSOR: CursorId = CursorId(71);
const BILLION: u64 = 1_000_000_000;

#[path = "family/integrity.rs"]
mod integrity;
#[path = "family/lifecycle.rs"]
mod lifecycle;
#[path = "family/source.rs"]
mod source;

pub(crate) fn family_program() -> Program {
    family_program_with_work(WorkAmount::new(10))
}

pub(crate) fn family_program_with_work(work: WorkAmount) -> Program {
    family_program_with_cardinality(work, BILLION)
}

pub(crate) fn family_program_with_cardinality(work: WorkAmount, cardinality: u64) -> Program {
    let operation = OperationTemplate::new("compact-qec-round", work)
        .with_iteration_partition(OperationIterationPartition::dqc(cardinality).unwrap())
        .unwrap();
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
                        count: cardinality,
                        max_in_flight: 8,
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
    program
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn descriptor(
    program: &Program,
    domain_start: u64,
    len: u64,
    first_instance: u64,
    first_scheduler_sequence: u64,
    first_public_sequence: u64,
) -> StructuralSourceEnvelope {
    let descriptor = try_descriptor(
        program,
        domain_start,
        len,
        first_instance,
        first_scheduler_sequence,
        LEAF,
        first_public_sequence,
    )
    .unwrap();
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let band = CompletionLocusBand::new(
        descriptor.domain().clone(),
        ContinuationShapeFormula::Terminal,
        &context,
    )
    .unwrap();
    let completion = CompletionLocusTable::new(program, &descriptor, vec![band], &context).unwrap();
    StructuralSourceEnvelope::new(
        program,
        descriptor,
        completion,
        FAMILY_CURSOR,
        &CursorState::at_root(ROOT),
        &context,
    )
    .unwrap()
}

#[allow(clippy::too_many_arguments)]
fn try_descriptor(
    program: &Program,
    domain_start: u64,
    len: u64,
    first_instance: u64,
    first_scheduler_sequence: u64,
    public_source_template: TemplateId,
    first_public_sequence: u64,
) -> Result<StructuralFamilyDescriptor, EngineV2Error> {
    try_descriptor_with_public(
        program,
        domain_start,
        len,
        first_instance,
        first_scheduler_sequence,
        Some((public_source_template, first_public_sequence)),
    )
}

fn try_descriptor_with_public(
    program: &Program,
    domain_start: u64,
    len: u64,
    first_instance: u64,
    first_scheduler_sequence: u64,
    public_sequence: Option<(TemplateId, u64)>,
) -> Result<StructuralFamilyDescriptor, EngineV2Error> {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(domain_start, len, &context).unwrap();
    let authority = StructuralProgramAuthority::new(program, JOB, &context).unwrap();
    let path = StructuralPathFormula::new(
        ROOT,
        domain,
        vec![
            StructuralCoordinateFormula::Sequence {
                template: ROOT,
                index: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Spawn {
                template: SPAWN,
                generation: SelectorFormula::affine(0, 1),
            },
        ],
        &context,
    )
    .unwrap();
    let leaf = StructuralLeafFormula::new(
        LEAF,
        path,
        SelectorFormula::affine(0, 1),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        &context,
    )
    .unwrap();
    let binding =
        ResourceBindingFormula::from_program(program, &authority, LEAF, &context).unwrap();
    let public_sequences = public_sequence
        .map(|(template, first)| {
            SequenceRange::new(SequenceId(first), len).map(|range| (template, range))
        })
        .transpose()?;
    StructuralFamilyDescriptor::new(
        program,
        authority,
        leaf,
        binding,
        InstanceRange::new(InstanceId(first_instance), len).unwrap(),
        SequenceRange::new(SequenceId(first_scheduler_sequence), len).unwrap(),
        public_sequences,
        &context,
    )
}

fn descriptor_without_public(
    program: &Program,
    domain_start: u64,
    len: u64,
    first_instance: u64,
    first_scheduler_sequence: u64,
) -> StructuralSourceEnvelope {
    let descriptor = try_descriptor_with_public(
        program,
        domain_start,
        len,
        first_instance,
        first_scheduler_sequence,
        None,
    )
    .unwrap();
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let band = CompletionLocusBand::new(
        descriptor.domain().clone(),
        ContinuationShapeFormula::Terminal,
        &context,
    )
    .unwrap();
    let completion = CompletionLocusTable::new(program, &descriptor, vec![band], &context).unwrap();
    StructuralSourceEnvelope::new(
        program,
        descriptor,
        completion,
        FAMILY_CURSOR,
        &CursorState::at_root(ROOT),
        &context,
    )
    .unwrap()
}

pub(crate) fn unarrived_state_for(program: Program) -> SchedulerState {
    SchedulerState {
        program,
        next_sequence: SequenceId(2_000_000_000),
        next_queue_sequence: SequenceId(2_000_000_000),
        ..SchedulerState::default()
    }
}

pub(crate) fn state_for(program: Program) -> SchedulerState {
    let mut state = unarrived_state_for(program);
    state
        .cursors
        .0
        .insert(FAMILY_CURSOR, CursorState::at_root(ROOT));
    state
}

pub(crate) fn insert_delta(source: StructuralSourceEnvelope) -> TransitionDelta {
    TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(source)],
        ..TransitionDelta::default()
    }
}

pub(crate) fn remove_delta(source: StructuralSourceEnvelope) -> TransitionDelta {
    TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::remove(source)],
        ..TransitionDelta::default()
    }
}

pub(crate) fn demote_delta(source: StructuralSourceEnvelope) -> TransitionDelta {
    TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::remove(source.clone())],
        structural_fallbacks: vec![StructuralFallbackEdit::insert(source)],
        ..TransitionDelta::default()
    }
}

pub(crate) fn apply_family_edits_direct(
    state: &mut SchedulerState,
    edits: &[StructuralFamilyEdit],
    applying: bool,
) -> Result<(), EngineV2Error> {
    state.structural_families.preflight_edits(
        edits,
        applying,
        &state.program,
        &state.cursors.0,
        &std::collections::BTreeMap::new(),
        &std::collections::BTreeMap::new(),
    )?;
    state
        .structural_families
        .commit_preflighted(edits, applying);
    Ok(())
}

fn assert_direct_family_rejected_without_mutation(
    state: &mut SchedulerState,
    edits: &[StructuralFamilyEdit],
    applying: bool,
    needle: &str,
) {
    let before = state.normalized_signature();
    let error = apply_family_edits_direct(state, edits, applying).unwrap_err();
    assert!(
        error.to_string().contains(needle),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
}

fn assert_rejected_without_mutation(
    state: &mut SchedulerState,
    delta: &TransitionDelta,
    needle: &str,
) {
    let before = state.normalized_signature();
    let error = state.apply_delta(delta).unwrap_err();
    assert!(
        error.to_string().contains(needle),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
}

fn apply_family_with_scheduler_footprint(
    state: &mut SchedulerState,
    source: StructuralSourceEnvelope,
) -> super::state::SchedulerPreflightFootprint {
    reset_scheduler_preflight_footprint();
    state
        .apply_kernel_planned_delta(&insert_delta(source))
        .unwrap();
    scheduler_preflight_footprint()
}

fn assert_revert_rejected_without_mutation(
    state: &mut SchedulerState,
    delta: &TransitionDelta,
    needle: &str,
) {
    let before = state.normalized_signature();
    let error = state.revert_delta(delta).unwrap_err();
    assert!(
        error.to_string().contains(needle),
        "unexpected reverse rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
}
