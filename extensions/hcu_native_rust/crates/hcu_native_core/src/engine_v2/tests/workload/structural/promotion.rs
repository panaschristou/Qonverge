use super::completion_locus::CompletionLocusTable;
use super::structural_recurrence::{
    StructuralCompletionLocus, StructuralCompletionTableEdit, StructuralRecurrenceEdit,
    StructuralRecurrenceKey, StructuralRecurrencePreflight, StructuralRecurrenceState,
};
use super::structural_source_tests::{
    source_fixture_for_program, source_fixture_with_len, source_fixture_with_partition_count,
    SourceFixture, CURSOR,
};
use super::{
    BoundaryReason, ConstructionContext, CursorId, CursorState, InstanceStatus, Kernel,
    MaterializationLimits, PublicQueueOrigin, SchedulerState, StructuralFamilyEdit,
    StructuralFamilyKey, Tick, TransitionDelta,
};

struct InstalledPromotionFixture {
    fixture: SourceFixture,
    state: SchedulerState,
    source: StructuralFamilyKey,
    recurrence: StructuralRecurrenceKey,
}

fn install_fixture(
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
) -> InstalledPromotionFixture {
    install_fixture_with_exposure(domain_start, domain_len, first_instance, domain_len)
}

fn install_fixture_with_exposure(
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
    exposed: u64,
) -> InstalledPromotionFixture {
    let fixture = source_fixture_with_len(domain_start, domain_len, first_instance);
    install_source_fixture(fixture, exposed)
}

fn install_fixture_with_partition_count(
    domain_start: u64,
    domain_len: u64,
    first_instance: u64,
    partition_count: u64,
) -> InstalledPromotionFixture {
    let fixture = source_fixture_with_partition_count(
        domain_start,
        domain_len,
        first_instance,
        partition_count,
    );
    install_source_fixture(fixture, domain_len)
}

fn install_source_fixture(fixture: SourceFixture, exposed: u64) -> InstalledPromotionFixture {
    let cursor = CursorState::at_root(fixture.descriptor.authority().root());
    let source = fixture.source(CURSOR, &cursor);
    let source_key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let recurrence = StructuralRecurrenceState::new(
        StructuralCompletionLocus::new(&source, 0, &context).unwrap(),
    )
    .unwrap()
    .expose_at(exposed, Tick::ZERO)
    .unwrap();
    let recurrence_key = recurrence.key().clone();
    let mut state = fixture.state(Some(cursor));
    state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(source)],
            ..TransitionDelta::default()
        })
        .unwrap();
    install_recurrence(
        &mut state,
        source_key,
        fixture.completion.clone(),
        recurrence,
    );

    InstalledPromotionFixture {
        fixture,
        state,
        source: source_key,
        recurrence: recurrence_key,
    }
}

fn install_recurrence(
    state: &mut SchedulerState,
    source: StructuralFamilyKey,
    completion: CompletionLocusTable,
    recurrence: StructuralRecurrenceState,
) {
    let registration = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        structural_completion_tables: vec![StructuralCompletionTableEdit::insert(
            source, completion,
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
}

fn promote(
    fixture: &InstalledPromotionFixture,
    recurrence: StructuralRecurrenceKey,
    ordinal: u64,
) -> TransitionDelta {
    Kernel::promote_structural_member(&fixture.state, recurrence, ordinal).unwrap()
}

fn assert_rejected_without_mutation(state: &mut SchedulerState, delta: &TransitionDelta) {
    let before = state.normalized_signature();
    assert!(state.apply_delta(delta).is_err());
    assert_eq!(state.normalized_signature(), before);
}

fn assert_minimal_promotion_delta(delta: &TransitionDelta) {
    assert!(delta.time.is_none());
    assert!(delta.sequence.is_none());
    assert!(delta.queue_sequence.is_none());
    assert!(delta.topology_epoch.is_none());
    assert!(delta.scheduled.is_empty());
    assert!(delta.consumed.is_empty());
    assert!(delta.compact_event_sequences.is_empty());
    assert!(delta.resource_operations.is_empty());
    assert!(delta.started.is_empty());
    assert!(delta.completed.is_empty());
    assert!(delta.running.is_empty());
    assert!(delta.cursors.is_empty());
    assert!(delta.structural_families.is_empty());
    assert!(delta.structural_fallbacks.is_empty());
    assert!(delta.structural_completion_tables.is_empty());
    assert!(delta.structural_continuations.is_empty());
    assert!(delta.ownerships.is_empty());
    assert!(delta.batch_formations.is_empty());
    assert!(delta.batch_completion_anchors.is_empty());
    assert!(delta.batch_completion_issuances.is_empty());
    assert!(delta.batch_completion_dependencies.is_empty());
    assert!(delta.resource_bindings.is_empty());
    assert!(delta.instance_bindings.is_empty());
    assert_eq!(delta.accounting, Default::default());
}

#[test]
fn canonical_promotion_materializes_first_adjacent_final_and_out_of_order_members() {
    let mut installed = install_fixture(7, 4, 1_000);
    let ordinals = [7, 8, 10, 9];

    for ordinal in ordinals {
        let delta = promote(&installed, installed.recurrence.clone(), ordinal);
        assert_minimal_promotion_delta(&delta);
        installed.state.apply_delta(&delta).unwrap();
    }

    assert_eq!(installed.state.structural_recurrence.lifecycle_count(), 4);
    for offset in 0..4 {
        let instance = installed.fixture.descriptor.instances().at(offset).unwrap();
        assert_eq!(
            installed.state.instances.0.get(&instance).unwrap().status,
            InstanceStatus::Queued
        );
    }
    installed
        .state
        .assert_invariants("canonical compact promotion ordering")
        .unwrap();
}

#[test]
fn canonical_promotion_preserves_reserved_scalar_identities_and_queued_provenance() {
    let mut installed = install_fixture(7, 4, 1_000);
    let next_sequence = installed.state.next_sequence;
    let next_queue_sequence = installed.state.next_queue_sequence;
    let events = installed.state.events.iter().cloned().collect::<Vec<_>>();
    let cursors = installed.state.cursors.clone();
    let delta = promote(&installed, installed.recurrence.clone(), 9);
    let member = installed
        .fixture
        .descriptor
        .validated(
            &installed.fixture.program,
            &ConstructionContext::new(&MaterializationLimits::default()).unwrap(),
        )
        .unwrap()
        .resolve(
            9,
            &ConstructionContext::new(&MaterializationLimits::default()).unwrap(),
        )
        .unwrap();

    assert_minimal_promotion_delta(&delta);
    assert_eq!(delta.structural_recurrences.len(), 1);
    assert_eq!(delta.structural_lifecycles.len(), 1);
    assert_eq!(delta.instances.len(), 2);
    assert_eq!(delta.instances[0].instance, member.instance());
    assert!(delta.instances[0].before.is_none());
    assert_eq!(
        delta.instances[0].after.as_ref().unwrap().status,
        InstanceStatus::Ready
    );
    assert_eq!(delta.instances[1].instance, member.instance());
    assert_eq!(
        delta.instances[1].before.as_ref().unwrap().status,
        InstanceStatus::Ready
    );
    assert_eq!(
        delta.instances[1].after.as_ref().unwrap().status,
        InstanceStatus::Queued
    );

    installed.state.apply_delta(&delta).unwrap();
    let ready = installed.state.ready.0.get(&member.instance()).unwrap();
    assert_eq!(ready.queue_sequence, member.scheduler_sequence());
    let (template, public_sequence) = member.public_sequence().unwrap();
    let public = ready.public_queue.unwrap();
    assert_eq!(public.sequence, public_sequence);
    assert!(matches!(
        public.origin,
        PublicQueueOrigin::Source(origin) if origin.template == template && origin.enqueue_instance == member.instance()
    ));
    let lifecycle = installed
        .state
        .structural_recurrence
        .lifecycle(member.instance())
        .unwrap();
    assert!(lifecycle.is_queued());
    assert_eq!(lifecycle.source().recurrence(), &installed.recurrence);
    assert_eq!(lifecycle.source().structural_ordinal(), 9);
    assert_eq!(lifecycle.source().descriptor_offset(), 2);
    let recurrence = installed
        .state
        .structural_recurrence
        .get(&installed.recurrence)
        .unwrap();
    assert_eq!(recurrence.issued_len(), 1);
    assert_eq!(recurrence.retired_len(), 0);
    assert_eq!(installed.state.next_sequence, next_sequence);
    assert_eq!(installed.state.next_queue_sequence, next_queue_sequence);
    assert_eq!(
        installed.state.events.iter().cloned().collect::<Vec<_>>(),
        events
    );
    assert_eq!(installed.state.cursors, cursors);
}

#[test]
fn duplicate_unexposed_out_of_domain_wrong_recurrence_and_wrong_source_promotions_reject_atomically(
) {
    let mut installed = install_fixture_with_partition_count(7, 4, 1_000, 15);
    let first = promote(&installed, installed.recurrence.clone(), 7);
    installed.state.apply_delta(&first).unwrap();
    let before = installed.state.normalized_signature();

    assert!(
        Kernel::promote_structural_member(&installed.state, installed.recurrence.clone(), 7)
            .is_err()
    );
    assert!(
        Kernel::promote_structural_member(&installed.state, installed.recurrence.clone(), 11)
            .is_err()
    );
    assert!(Kernel::promote_structural_member(
        &installed.state,
        StructuralRecurrenceKey::new(installed.source, CursorId(9_999), 0),
        8,
    )
    .is_err());
    assert_eq!(installed.state.normalized_signature(), before);

    let source_fixture =
        source_fixture_for_program(installed.fixture.program.clone(), 11, 4, 1_004);
    let cursor = CursorState::at_root(source_fixture.descriptor.authority().root());
    let source = source_fixture.source(CURSOR, &cursor);
    let source_key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let recurrence = StructuralRecurrenceState::new(
        StructuralCompletionLocus::new(&source, 0, &context).unwrap(),
    )
    .unwrap()
    .expose_at(4, Tick::ZERO)
    .unwrap();
    installed
        .state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(source)],
            ..TransitionDelta::default()
        })
        .unwrap();
    install_recurrence(
        &mut installed.state,
        source_key,
        source_fixture.completion.clone(),
        recurrence,
    );
    let before_wrong_source = installed.state.normalized_signature();
    let second_recurrence = StructuralRecurrenceKey::new(
        StructuralFamilyKey::from_descriptor(&source_fixture.descriptor),
        CURSOR,
        0,
    );
    assert!(Kernel::promote_structural_member(&installed.state, second_recurrence, 8).is_err());
    assert_eq!(installed.state.normalized_signature(), before_wrong_source);

    let partially_exposed = install_fixture_with_exposure(23, 4, 2_000, 1);
    let before_unexposed = partially_exposed.state.normalized_signature();
    assert!(Kernel::promote_structural_member(
        &partially_exposed.state,
        partially_exposed.recurrence.clone(),
        24,
    )
    .is_err());
    assert_eq!(
        partially_exposed.state.normalized_signature(),
        before_unexposed
    );
}

#[test]
fn malformed_promotion_transcripts_reject_atomically() {
    let installed = install_fixture(7, 4, 1_000);
    let valid = promote(&installed, installed.recurrence.clone(), 7);
    let mut progress_only = valid.clone();
    progress_only.structural_lifecycles.clear();
    progress_only.instances.clear();
    progress_only.ready.clear();
    let mut scalar_only = valid.clone();
    scalar_only.structural_recurrences.clear();
    scalar_only.structural_lifecycles.clear();
    let mut provenance_only = valid.clone();
    provenance_only.structural_recurrences.clear();
    provenance_only.instances.clear();
    provenance_only.ready.clear();
    let mut partial = valid.clone();
    partial.instances.pop();

    for delta in [progress_only, scalar_only, provenance_only, partial] {
        let mut state = install_fixture(7, 4, 1_000).state;
        assert_rejected_without_mutation(&mut state, &delta);
    }

    let mut same_source = install_fixture(7, 4, 1_000);
    let seventh = promote(&same_source, same_source.recurrence.clone(), 7);
    let ninth = promote(&same_source, same_source.recurrence.clone(), 9);
    let mut cross_coordinate = seventh;
    cross_coordinate.structural_lifecycles = ninth.structural_lifecycles;
    cross_coordinate.instances = ninth.instances;
    cross_coordinate.ready = ninth.ready;
    assert_rejected_without_mutation(&mut same_source.state, &cross_coordinate);

    let mut first = install_fixture_with_partition_count(7, 4, 1_000, 15);
    let second_fixture = source_fixture_for_program(first.fixture.program.clone(), 11, 4, 1_004);
    let cursor = CursorState::at_root(second_fixture.descriptor.authority().root());
    let source = second_fixture.source(CURSOR, &cursor);
    let source_key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let recurrence = StructuralRecurrenceState::new(
        StructuralCompletionLocus::new(&source, 0, &context).unwrap(),
    )
    .unwrap()
    .expose_at(4, Tick::ZERO)
    .unwrap();
    first
        .state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(source)],
            ..TransitionDelta::default()
        })
        .unwrap();
    install_recurrence(
        &mut first.state,
        source_key,
        second_fixture.completion.clone(),
        recurrence,
    );
    let second_recurrence = StructuralRecurrenceKey::new(source_key, CURSOR, 0);
    let first_delta = promote(&first, first.recurrence.clone(), 7);
    let second_delta = promote(&first, second_recurrence, 11);
    let mut cross_source = first_delta;
    cross_source.structural_lifecycles = second_delta.structural_lifecycles;
    cross_source.instances = second_delta.instances;
    cross_source.ready = second_delta.ready;
    assert_rejected_without_mutation(&mut first.state, &cross_source);
}

#[test]
fn multiple_arbitrary_promotions_preserve_exact_admission_population() {
    let mut installed = install_fixture(7, 4, 1_000);

    for ordinal in [7, 9] {
        let delta = promote(&installed, installed.recurrence.clone(), ordinal);
        installed.state.apply_delta(&delta).unwrap();
        installed
            .state
            .assert_invariants("arbitrary structural promotion")
            .unwrap();
    }

    Kernel::prepare_single_scalar_admission_for_test(&installed.state).unwrap();
}

#[test]
fn adjacent_sources_do_not_alias_and_promotion_round_trips_exactly() {
    let mut first = install_fixture_with_partition_count(7, 4, 1_000, 15);
    let second_fixture = source_fixture_for_program(first.fixture.program.clone(), 11, 4, 1_004);
    let cursor = CursorState::at_root(second_fixture.descriptor.authority().root());
    let source = second_fixture.source(CURSOR, &cursor);
    let source_key = StructuralFamilyKey::from_descriptor(source.descriptor());
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let recurrence = StructuralRecurrenceState::new(
        StructuralCompletionLocus::new(&source, 0, &context).unwrap(),
    )
    .unwrap()
    .expose_at(4, Tick::ZERO)
    .unwrap();
    first
        .state
        .apply_delta(&TransitionDelta {
            boundary: BoundaryReason::Materialization,
            structural_families: vec![StructuralFamilyEdit::insert(source)],
            ..TransitionDelta::default()
        })
        .unwrap();
    install_recurrence(
        &mut first.state,
        source_key,
        second_fixture.completion.clone(),
        recurrence,
    );
    let second_recurrence = StructuralRecurrenceKey::new(source_key, CURSOR, 0);
    let second_before = first
        .state
        .structural_recurrence
        .get(&second_recurrence)
        .unwrap()
        .clone();
    let before = first.state.normalized_signature();
    let delta = promote(&first, first.recurrence.clone(), 10);
    first.state.apply_delta(&delta).unwrap();
    let applied = first.state.normalized_signature();

    assert_eq!(
        first
            .state
            .structural_families
            .locate_instance(first.fixture.descriptor.instances().at(3).unwrap())
            .unwrap()
            .source(),
        first.source.clone()
    );
    assert_eq!(
        first
            .state
            .structural_families
            .locate_instance(second_fixture.descriptor.instances().first())
            .unwrap()
            .source(),
        source_key.clone()
    );
    assert_eq!(
        first
            .state
            .structural_recurrence
            .get(&second_recurrence)
            .unwrap()
            .clone(),
        second_before
    );

    first.state.revert_delta(&delta).unwrap();
    assert_eq!(first.state.normalized_signature(), before);
    first.state.apply_delta(&delta).unwrap();
    assert_eq!(first.state.normalized_signature(), applied);
}
