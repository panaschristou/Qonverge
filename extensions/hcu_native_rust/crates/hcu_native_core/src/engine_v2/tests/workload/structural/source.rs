use super::completion_locus::{
    CompletionLocusBand, CompletionLocusTable, ContinuationShapeFormula,
};
use super::structural_family::StructuralSourceEnvelope;
use super::structural_formula::{
    ResourceBindingFormula, SelectorFormula, StructuralCoordinateFormula, StructuralDomain,
    StructuralFamilyDescriptor, StructuralLeafFormula, StructuralPathFormula,
    StructuralProgramAuthority,
};
use super::{
    BoundaryReason, ConstructionContext, ConstructionLimitKind, CursorEdit, CursorId, CursorState,
    EngineV2Error, ExecutionScope, InstanceId, InstanceIdAllocator, InstanceRange, JobId,
    MaterializationLimits, NodeTemplate, OperationIterationPartition, OperationTemplate, Program,
    SchedulerState, SequenceId, SequenceRange, SequenceTemplate, SpawnSpec, SpawnTemplate,
    StructuralFamilyEdit, StructuralFamilyKey, TemplateId, TransitionDelta, WorkAmount,
};

pub(crate) const JOB: JobId = JobId(83);
const LEAF: TemplateId = TemplateId(17);
const SPAWN: TemplateId = TemplateId(18);
const ROOT: TemplateId = TemplateId(19);
pub(crate) const CURSOR: CursorId = CursorId(83);

#[derive(Default)]
struct TestIds {
    next: u64,
}

impl InstanceIdAllocator for TestIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        let id = InstanceId(self.next);
        self.next = self
            .next
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("test instance id"))?;
        Ok(id)
    }
}

pub(crate) struct SourceFixture {
    pub(crate) program: Program,
    pub(crate) descriptor: StructuralFamilyDescriptor,
    pub(crate) completion: CompletionLocusTable,
}

impl SourceFixture {
    pub(crate) fn source(
        &self,
        cursor_id: CursorId,
        cursor: &CursorState,
    ) -> StructuralSourceEnvelope {
        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits).unwrap();
        StructuralSourceEnvelope::new(
            &self.program,
            self.descriptor.clone(),
            self.completion.clone(),
            cursor_id,
            cursor,
            &context,
        )
        .unwrap()
    }

    pub(crate) fn state(&self, cursor: Option<CursorState>) -> SchedulerState {
        let mut state = SchedulerState {
            program: self.program.clone(),
            next_sequence: SequenceId(10_000),
            next_queue_sequence: SequenceId(10_000),
            ..SchedulerState::default()
        };
        if let Some(cursor) = cursor {
            state.cursors.0.insert(CURSOR, cursor);
        }
        state
    }
}

pub(crate) fn source_fixture(domain_start: u64, first_instance: u64) -> SourceFixture {
    source_fixture_with_len(domain_start, 32, first_instance)
}

pub(crate) fn source_fixture_with_len(
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
) -> SourceFixture {
    let partition_count = domain_start.checked_add(domain_len).unwrap();
    source_fixture_with_partition_count(domain_start, domain_len, first_instance, partition_count)
}

pub(crate) fn source_fixture_with_partition_count(
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
    partition_count: u64,
) -> SourceFixture {
    let domain_end = domain_start.checked_add(domain_len).unwrap();
    assert!(partition_count >= domain_end);
    let operation = OperationTemplate::new("sealed-source", WorkAmount::new(1))
        .with_iteration_partition(OperationIterationPartition::dqc(partition_count).unwrap())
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
                        count: partition_count,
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
    source_fixture_for_program(program, domain_start, domain_len, first_instance)
}

pub(crate) fn source_fixture_for_program(
    program: Program,
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
) -> SourceFixture {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (descriptor, completion) =
        source_parts(&program, domain_start, domain_len, first_instance, &context);
    SourceFixture {
        program,
        descriptor,
        completion,
    }
}

fn source_parts(
    program: &Program,
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
    context: &ConstructionContext<'_>,
) -> (StructuralFamilyDescriptor, CompletionLocusTable) {
    let domain = StructuralDomain::new(domain_start, domain_len, context).unwrap();
    let authority = StructuralProgramAuthority::new(program, JOB, context).unwrap();
    let path = StructuralPathFormula::new(
        ROOT,
        domain.clone(),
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
        context,
    )
    .unwrap();
    let leaf = StructuralLeafFormula::new(
        LEAF,
        path,
        SelectorFormula::affine(0, 1),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        context,
    )
    .unwrap();
    let binding = ResourceBindingFormula::from_program(program, &authority, LEAF, context).unwrap();
    let descriptor = StructuralFamilyDescriptor::new(
        program,
        authority,
        leaf,
        binding,
        InstanceRange::new(InstanceId(first_instance), domain.len()).unwrap(),
        SequenceRange::new(SequenceId(first_instance + 100), domain.len()).unwrap(),
        Some((
            LEAF,
            SequenceRange::new(SequenceId(first_instance + 200), domain.len()).unwrap(),
        )),
        context,
    )
    .unwrap();
    let band =
        CompletionLocusBand::new(domain, ContinuationShapeFormula::Terminal, context).unwrap();
    let completion = CompletionLocusTable::new(program, &descriptor, vec![band], context).unwrap();
    (descriptor, completion)
}

#[test]
fn source_envelope_binds_descriptor_completion_and_cursor_seal() {
    let fixture = source_fixture(7, 1_000);
    let cursor = CursorState::at_root(ROOT);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();

    let source = StructuralSourceEnvelope::new(
        &fixture.program,
        fixture.descriptor.clone(),
        fixture.completion.clone(),
        CURSOR,
        &cursor,
        &context,
    )
    .unwrap();

    assert_eq!(source.descriptor(), &fixture.descriptor);
    assert_eq!(source.completion(), &fixture.completion);
    assert_eq!(source.cursor().id(), CURSOR);
    assert_eq!(source.cursor().job(), JOB);
    assert_eq!(source.cursor().root(), ROOT);
    assert_eq!(source.cursor().scope(), &ExecutionScope::root());
    source
        .validate_against(&fixture.program, Some(&cursor), &context)
        .unwrap();
}

#[test]
fn source_cursor_signatures_use_the_bounded_streaming_encoder() {
    let source = include_str!("../../../workload/structural/family/mod.rs");

    assert!(
        !source.contains("cursor.append_signature(&mut cursor_bytes)"),
        "source sealing must not serialize a cursor through an unbounded intermediate Vec"
    );
    assert!(
        source.matches("cursor.encode_signature(sink)").count() >= 2,
        "source creation and insertion validation must both stream through the bounded sink"
    );
}

#[test]
fn oversized_source_cursor_signature_rejects_before_allocation() {
    let fixture = source_fixture(7, 1_000);
    let scope = (0..128).fold(ExecutionScope::root(), |scope, generation| {
        scope.child(SPAWN, generation)
    });
    let cursor = CursorState::in_scope(ROOT, scope);
    let limits = MaterializationLimits {
        max_signature_bytes_per_component: 2_048,
        ..MaterializationLimits::default()
    };
    let context = ConstructionContext::new(&limits).unwrap();

    let error = StructuralSourceEnvelope::new(
        &fixture.program,
        fixture.descriptor,
        fixture.completion,
        CURSOR,
        &cursor,
        &context,
    )
    .unwrap_err();

    assert!(
        matches!(
            &error,
            EngineV2Error::ConstructionLimit {
            authority: "structural source cursor-state signature",
            kind: ConstructionLimitKind::ComponentSignatureBytes,
            requested,
            limit: 2_048,
        } if *requested > 2_048
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(context.metrics().allocation_attempts, 0);
    assert_eq!(context.metrics().signature_components, 0);
}

#[test]
fn source_envelope_rejects_a_completion_table_from_another_descriptor() {
    let fixture = source_fixture(7, 1_000);
    let other = source_fixture(17, 2_000);
    let cursor = CursorState::at_root(ROOT);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();

    let error = StructuralSourceEnvelope::new(
        &fixture.program,
        fixture.descriptor,
        other.completion,
        CURSOR,
        &cursor,
        &context,
    )
    .unwrap_err();

    assert!(
        error.to_string().contains("different structural family"),
        "unexpected rejection: {error}"
    );
}

#[test]
fn source_envelope_rejects_wrong_cursor_root_and_stale_program_revision() {
    let fixture = source_fixture(7, 1_000);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let wrong_cursor = CursorState::at_root(TemplateId(ROOT.0 + 1));
    let wrong_root = StructuralSourceEnvelope::new(
        &fixture.program,
        fixture.descriptor.clone(),
        fixture.completion.clone(),
        CURSOR,
        &wrong_cursor,
        &context,
    )
    .unwrap_err();
    assert!(
        wrong_root.to_string().contains("cursor root"),
        "unexpected rejection: {wrong_root}"
    );

    let mut changed_program = fixture.program;
    changed_program
        .insert(
            TemplateId(ROOT.0 + 1),
            NodeTemplate::Operation(OperationTemplate::new(
                "revision-change",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    let stale = StructuralSourceEnvelope::new(
        &changed_program,
        fixture.descriptor,
        fixture.completion,
        CURSOR,
        &CursorState::at_root(ROOT),
        &context,
    )
    .unwrap_err();
    assert!(
        stale.to_string().contains("program"),
        "unexpected rejection: {stale}"
    );
}

#[test]
fn source_envelope_signature_covers_every_bound_authority() {
    let fixture = source_fixture(7, 1_000);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let root_cursor = CursorState::at_root(ROOT);
    let child_cursor = CursorState::in_scope(ROOT, ExecutionScope::root().child(ROOT, 4));
    let build = |id, cursor: &CursorState| {
        StructuralSourceEnvelope::new(
            &fixture.program,
            fixture.descriptor.clone(),
            fixture.completion.clone(),
            id,
            cursor,
            &context,
        )
        .unwrap()
    };

    let baseline = build(CURSOR, &root_cursor);
    let other_id = build(CursorId(CURSOR.0 + 1), &root_cursor);
    let other_scope = build(CURSOR, &child_cursor);
    let (other_descriptor, other_descriptor_completion) =
        source_parts(&fixture.program, 0, 7, 2_000, &context);
    let other_descriptor = StructuralSourceEnvelope::new(
        &fixture.program,
        other_descriptor,
        other_descriptor_completion,
        CURSOR,
        &root_cursor,
        &context,
    )
    .unwrap();

    let domain = fixture.descriptor.domain();
    let first_half = StructuralDomain::new(domain.start(), domain.len() / 2, &context).unwrap();
    let second_half = StructuralDomain::new(
        domain.start() + first_half.len(),
        domain.len() - first_half.len(),
        &context,
    )
    .unwrap();
    let split_completion = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![
            CompletionLocusBand::new(first_half, ContinuationShapeFormula::Terminal, &context)
                .unwrap(),
            CompletionLocusBand::new(second_half, ContinuationShapeFormula::Terminal, &context)
                .unwrap(),
        ],
        &context,
    )
    .unwrap();
    let other_completion = StructuralSourceEnvelope::new(
        &fixture.program,
        fixture.descriptor.clone(),
        split_completion,
        CURSOR,
        &root_cursor,
        &context,
    )
    .unwrap();

    let mut revised_program = fixture.program.clone();
    revised_program
        .insert(
            TemplateId(ROOT.0 + 1),
            NodeTemplate::Operation(OperationTemplate::new(
                "signature-revision",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    let (revised_descriptor, revised_completion) =
        source_parts(&revised_program, 7, 32, 1_000, &context);
    let revised_source = StructuralSourceEnvelope::new(
        &revised_program,
        revised_descriptor,
        revised_completion,
        CURSOR,
        &root_cursor,
        &context,
    )
    .unwrap();

    assert_ne!(baseline.signature(), other_id.signature());
    assert_ne!(baseline.signature(), other_scope.signature());
    assert_ne!(baseline.signature(), other_descriptor.signature());
    assert_ne!(baseline.signature(), other_completion.signature());
    assert_ne!(baseline.signature(), revised_source.signature());
}

#[test]
fn scheduler_signature_binds_the_complete_source_envelope_not_only_its_key() {
    let fixture = source_fixture(7, 1_000);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let cursor = CursorState::at_root(ROOT);
    let baseline = fixture.source(CURSOR, &cursor);
    let domain = fixture.descriptor.domain();
    let first_half = StructuralDomain::new(domain.start(), domain.len() / 2, &context).unwrap();
    let second_half = StructuralDomain::new(
        domain.start() + first_half.len(),
        domain.len() - first_half.len(),
        &context,
    )
    .unwrap();
    let split_completion = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![
            CompletionLocusBand::new(first_half, ContinuationShapeFormula::Terminal, &context)
                .unwrap(),
            CompletionLocusBand::new(second_half, ContinuationShapeFormula::Terminal, &context)
                .unwrap(),
        ],
        &context,
    )
    .unwrap();
    let alternate = StructuralSourceEnvelope::new(
        &fixture.program,
        fixture.descriptor.clone(),
        split_completion,
        CURSOR,
        &cursor,
        &context,
    )
    .unwrap();
    assert_eq!(
        StructuralFamilyKey::from_descriptor(baseline.descriptor()),
        StructuralFamilyKey::from_descriptor(alternate.descriptor())
    );

    let mut baseline_state = fixture.state(Some(cursor.clone()));
    baseline_state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(baseline)],
            ..TransitionDelta::default()
        })
        .unwrap();
    let mut alternate_state = fixture.state(Some(cursor));
    alternate_state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(alternate)],
            ..TransitionDelta::default()
        })
        .unwrap();

    assert_ne!(
        baseline_state.normalized_signature(),
        alternate_state.normalized_signature()
    );
}

#[test]
fn source_envelope_rejects_corrupted_completion_and_envelope_signatures() {
    let fixture = source_fixture(7, 1_000);
    let cursor = CursorState::at_root(ROOT);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();

    let mut bad_completion = fixture.source(CURSOR, &cursor);
    bad_completion.corrupt_completion_signature_for_test();
    let completion_error = bad_completion
        .validate_against(&fixture.program, Some(&cursor), &context)
        .unwrap_err();
    assert!(
        completion_error.to_string().contains("signature"),
        "unexpected rejection: {completion_error}"
    );

    let mut bad_envelope = fixture.source(CURSOR, &cursor);
    bad_envelope.corrupt_signature_for_test();
    let envelope_error = bad_envelope
        .validate_against(&fixture.program, Some(&cursor), &context)
        .unwrap_err();
    assert!(
        envelope_error.to_string().contains("signature"),
        "unexpected rejection: {envelope_error}"
    );
}

#[test]
fn complete_source_insert_revert_reapply_is_exact_and_cursor_passive() {
    let fixture = source_fixture(7, 1_000);
    let cursor = CursorState::at_root(ROOT);
    let source = fixture.source(CURSOR, &cursor);
    let key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let delta = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(source.clone())],
        ..TransitionDelta::default()
    };
    let mut state = fixture.state(Some(cursor.clone()));
    let empty = state.normalized_signature();

    state.apply_delta(&delta).unwrap();
    let loaded = state.normalized_signature();
    assert_ne!(loaded, empty);
    assert_eq!(state.structural_families.get(&key), Some(&source));
    assert_eq!(state.cursors.0.get(&CURSOR), Some(&cursor));

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), empty);
    assert_eq!(state.cursors.0.get(&CURSOR), Some(&cursor));
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), loaded);
    assert_eq!(state.cursors.0.get(&CURSOR), Some(&cursor));
}

#[test]
fn source_insertion_requires_the_exact_live_cursor_without_mutation() {
    let fixture = source_fixture(7, 1_000);
    let cursor = CursorState::at_root(ROOT);
    let source = fixture.source(CURSOR, &cursor);
    let delta = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(source)],
        ..TransitionDelta::default()
    };
    let mut state = fixture.state(None);
    let before = state.normalized_signature();

    let error = state.apply_delta(&delta).unwrap_err();

    assert!(
        error.to_string().contains("missing cursor"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert!(state.cursors.0.is_empty());

    let wrong_id_source = fixture.source(CursorId(CURSOR.0 + 1), &cursor);
    let wrong_id_delta = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(wrong_id_source)],
        ..TransitionDelta::default()
    };
    let mut state = fixture.state(Some(cursor));
    let before = state.normalized_signature();
    let error = state.apply_delta(&wrong_id_delta).unwrap_err();
    assert!(
        error.to_string().contains("missing cursor"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn source_insertion_rejects_same_id_with_a_different_live_cursor_state() {
    let fixture = source_fixture(7, 1_000);
    let sealed_cursor = CursorState::at_root(ROOT);
    let source = fixture.source(CURSOR, &sealed_cursor);
    let delta = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(source)],
        ..TransitionDelta::default()
    };
    let mut progressed_cursor = sealed_cursor.clone();
    progressed_cursor
        .materialize_ready(&fixture.program, JOB, &mut TestIds::default())
        .unwrap();
    let mut state = fixture.state(Some(progressed_cursor));
    let before = state.normalized_signature();

    let error = state.apply_delta(&delta).unwrap_err();

    assert!(
        error.to_string().contains("live cursor state"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.structural_families.len(), 0);
}

#[test]
fn persisted_source_allows_cursor_progress_but_rejects_endpoint_replacement() {
    let fixture = source_fixture(7, 1_000);
    let sealed_cursor = CursorState::at_root(ROOT);
    let source = fixture.source(CURSOR, &sealed_cursor);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let mut progressed_cursor = sealed_cursor.clone();
    progressed_cursor
        .materialize_ready(&fixture.program, JOB, &mut TestIds::default())
        .unwrap();

    source
        .validate_persisted_for_test(&fixture.program, Some(&progressed_cursor), &context)
        .unwrap();

    let replacement = CursorState::in_scope(
        ROOT,
        ExecutionScope::root().child(SPAWN, fixture.descriptor.domain().start()),
    );
    let error = source
        .validate_persisted_for_test(&fixture.program, Some(&replacement), &context)
        .unwrap_err();
    assert!(
        error.to_string().contains("live cursor endpoint"),
        "unexpected rejection: {error}"
    );

    let insert = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(source)],
        ..TransitionDelta::default()
    };
    let progress_cursor = TransitionDelta {
        cursors: vec![CursorEdit {
            cursor: CURSOR,
            before: Some(sealed_cursor.clone()),
            after: Some(progressed_cursor.clone()),
        }],
        ..TransitionDelta::default()
    };
    let replace_cursor = TransitionDelta {
        cursors: vec![CursorEdit {
            cursor: CURSOR,
            before: Some(progressed_cursor),
            after: Some(replacement),
        }],
        ..TransitionDelta::default()
    };
    let mut state = fixture.state(Some(sealed_cursor));
    state.apply_delta(&insert).unwrap();
    let sealed = state.normalized_signature();

    state.apply_delta(&progress_cursor).unwrap();
    let progressed = state.normalized_signature();
    assert_ne!(progressed, sealed);
    state.revert_delta(&progress_cursor).unwrap();
    assert_eq!(state.normalized_signature(), sealed);
    state.apply_delta(&progress_cursor).unwrap();
    assert_eq!(state.normalized_signature(), progressed);

    let error = state.apply_delta(&replace_cursor).unwrap_err();

    assert!(
        error.to_string().contains("live cursor endpoint"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), progressed);
}

#[test]
fn cursor_dependency_index_corruption_is_detected_by_state_invariants() {
    let fixture = source_fixture(7, 1_000);
    let cursor = CursorState::at_root(ROOT);
    let source = fixture.source(CURSOR, &cursor);
    let key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let insert = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::insert(source)],
        ..TransitionDelta::default()
    };
    let mut state = fixture.state(Some(cursor));
    state.apply_delta(&insert).unwrap();
    let authoritative_signature = state.normalized_signature();
    state
        .structural_families
        .drop_cursor_dependency_for_test(CURSOR, &key);

    assert_eq!(state.normalized_signature(), authoritative_signature);

    let error = state
        .assert_invariants("source dependency corruption")
        .unwrap_err();

    assert!(
        error.to_string().contains("cursor dependency index"),
        "unexpected rejection: {error}"
    );
}

#[test]
fn cursor_removal_is_rejected_until_every_shared_source_dependency_is_removed() {
    let fixture = source_fixture(7, 1_000);
    let cursor = CursorState::at_root(ROOT);
    let source = fixture.source(CURSOR, &cursor);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (sibling_descriptor, sibling_completion) =
        source_parts(&fixture.program, 0, 7, 2_000, &context);
    let sibling = StructuralSourceEnvelope::new(
        &fixture.program,
        sibling_descriptor,
        sibling_completion,
        CURSOR,
        &cursor,
        &context,
    )
    .unwrap();
    let insert = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![
            StructuralFamilyEdit::insert(source.clone()),
            StructuralFamilyEdit::insert(sibling.clone()),
        ],
        ..TransitionDelta::default()
    };
    let remove_source = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::remove(source)],
        ..TransitionDelta::default()
    };
    let remove_sibling = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_families: vec![StructuralFamilyEdit::remove(sibling)],
        ..TransitionDelta::default()
    };
    let remove_cursor = TransitionDelta {
        cursors: vec![CursorEdit {
            cursor: CURSOR,
            before: Some(cursor),
            after: None,
        }],
        ..TransitionDelta::default()
    };
    let mut state = fixture.state(Some(CursorState::at_root(ROOT)));
    state.apply_delta(&insert).unwrap();
    let loaded = state.normalized_signature();

    let error = state.apply_delta(&remove_cursor).unwrap_err();
    assert!(
        error.to_string().contains("structural source dependency"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), loaded);

    super::structural_family_tests::apply_family_edits_direct(
        &mut state,
        &remove_source.structural_families,
        true,
    )
    .unwrap();
    let one_dependency_left = state.normalized_signature();
    let error = state.apply_delta(&remove_cursor).unwrap_err();
    assert!(
        error.to_string().contains("structural source dependency"),
        "unexpected rejection: {error}"
    );
    assert_eq!(state.normalized_signature(), one_dependency_left);

    super::structural_family_tests::apply_family_edits_direct(
        &mut state,
        &remove_sibling.structural_families,
        true,
    )
    .unwrap();
    state.apply_delta(&remove_cursor).unwrap();
    assert!(state.cursors.0.is_empty());
}
