use std::sync::Arc;

use super::{
    SparseRetirementSet, StructuralBindingProvenance, StructuralLifecyclePhase,
    StructuralLifecycleWitness, StructuralReadyExposure, StructuralReadyProjectionRun,
    StructuralReadyResourceProjection, StructuralRecurrenceEdit, StructuralRecurrenceState,
    StructuralRecurrenceStore, StructuralSourceWitness,
};
use crate::engine_v2::foundation::limits::{ConstructionContext, MaterializationLimits};
use crate::engine_v2::ir::structural::{StructuralDomain, StructuralFamilyKey};
use crate::engine_v2::workload::structural::completion_locus::{
    CompletionLocusBand, ContinuationShapeFormula,
};
use crate::engine_v2::{CursorId, InstanceId, JobId, ResourceId, TemplateId, Tick};

fn family(domain_start: u64, first_instance: u64) -> StructuralFamilyKey {
    StructuralFamilyKey::new_for_test(
        JobId(11),
        TemplateId(7),
        domain_start,
        InstanceId(first_instance),
    )
}

fn terminal_band(start: u64, len: u64) -> CompletionLocusBand {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    CompletionLocusBand::new(
        StructuralDomain::new(start, len, &context).unwrap(),
        ContinuationShapeFormula::Terminal,
        &context,
    )
    .unwrap()
}

fn lifecycle(source: StructuralSourceWitness, running: bool) -> StructuralLifecycleWitness {
    let instance = InstanceId(30_000 + source.descriptor_offset());
    StructuralLifecycleWitness {
        instance,
        enqueued_at: source.enqueued_at(),
        source,
        binding_formula_signature: Arc::from(&b"test-binding"[..]),
        phase: if running {
            StructuralLifecyclePhase::Running {
                binding: StructuralBindingProvenance::unbound(),
            }
        } else {
            StructuralLifecyclePhase::Queued
        },
    }
}

#[test]
fn sparse_retirement_is_persistent_and_logarithmic_at_billion_scale() {
    let original = SparseRetirementSet::new(1_000_000_000).unwrap();
    let retired = original.retire(500_000_000).unwrap();

    assert_eq!(original.retired_len(), 0);
    assert!(!original.is_retired(500_000_000).unwrap());
    assert_eq!(retired.retired_len(), 1);
    assert!(retired.is_retired(500_000_000).unwrap());
    assert_eq!(
        retired.first_live_at_or_after(500_000_000),
        Some(500_000_001)
    );
    assert_eq!(
        retired.last_live_at_or_before(500_000_000),
        Some(499_999_999)
    );
    assert!(retired.resident_node_count() <= 64);
}

#[test]
fn sparse_retirement_canonicalizes_out_of_order_completion() {
    let mut out_of_order = SparseRetirementSet::new(8).unwrap();
    for ordinal in [3, 0, 7, 2, 4, 1, 6, 5] {
        out_of_order = out_of_order.retire(ordinal).unwrap();
    }

    let mut ordered = SparseRetirementSet::new(8).unwrap();
    for ordinal in 0..8 {
        ordered = ordered.retire(ordinal).unwrap();
    }

    assert_eq!(out_of_order.live_len(), 0);
    assert_eq!(out_of_order.resident_node_count(), 1);
    assert_eq!(out_of_order, ordered);
    assert_eq!(
        out_of_order.normalized_signature(),
        ordered.normalized_signature()
    );
}

#[test]
fn sparse_retirement_rejects_invalid_duplicate_and_overlapping_edits_atomically() {
    assert!(SparseRetirementSet::new(0).is_err());
    let original = SparseRetirementSet::new(16).unwrap();
    assert!(original.retire(16).is_err());

    let once = original.retire(7).unwrap();
    assert!(once.retire(7).is_err());
    assert!(once.retire_range(6, 2).is_err());
    assert_eq!(once.retired_len(), 1);
    assert_eq!(once.live_len(), 15);
    assert_eq!(original.retired_len(), 0);
}

#[test]
fn sparse_retirement_ranges_slice_and_classify_without_member_expansion() {
    let before = SparseRetirementSet::new(32)
        .unwrap()
        .retire_range(4, 6)
        .unwrap();
    let after = before.retire(27).unwrap();

    assert_eq!(before.retired_in_range(0, 4).unwrap(), 0);
    assert_eq!(before.retired_in_range(4, 6).unwrap(), 6);
    assert_eq!(before.classify_single_retirement(&after).unwrap(), 27);

    let slice = after.slice(3, 10).unwrap();
    assert_eq!(slice.len(), 10);
    assert_eq!(slice.retired_len(), 6);
    assert_eq!(slice.first_live_at_or_after(0), Some(0));
    assert_eq!(slice.first_live_at_or_after(1), Some(7));
    assert_eq!(slice.last_live_at_or_before(9), Some(9));

    let two_more = after.retire_range(20, 2).unwrap();
    assert!(before.classify_single_retirement(&two_more).is_err());
    assert!(after.classify_single_retirement(&before).is_err());
}

#[test]
fn sparse_retirement_classifies_one_compact_range_and_rejects_disjoint_changes() {
    let before = SparseRetirementSet::new(1_000_000_000).unwrap();
    let after = before.retire_range(123_456_789, 700_000_000).unwrap();

    assert_eq!(
        before.classify_retirement_range(&after).unwrap(),
        (123_456_789, 700_000_000)
    );
    assert!(after.resident_node_count() <= 128);

    let disjoint = before
        .retire_range(10, 2)
        .unwrap()
        .retire_range(20, 3)
        .unwrap();
    assert!(before.classify_retirement_range(&disjoint).is_err());
    assert!(after.classify_retirement_range(&before).is_err());
}

#[test]
fn recurrence_state_binds_issued_members_to_family_cursor_and_signed_band() {
    let band = terminal_band(100, 4);
    let state =
        StructuralRecurrenceState::new_for_test(family(100, 1_000), CursorId(9), 0, &band).unwrap();

    let (state, first) = state.issue_next().unwrap();
    let (state, second) = state.issue_next().unwrap();
    let (state, third) = state.issue_next().unwrap();

    assert_eq!(first.structural_ordinal(), 100);
    assert_eq!(first.descriptor_offset(), 0);
    assert_eq!(third.structural_ordinal(), 102);
    assert_eq!(third.descriptor_offset(), 2);
    assert_eq!(
        third.completion_locus_signature(),
        state.locus().signature()
    );
    assert_eq!(state.issued_len(), 3);
    assert_eq!(state.live_witness_len(), 3);

    let state = state.retire(&third).unwrap();
    let state = state.retire(&first).unwrap();
    assert_eq!(state.retired_len(), 2);
    assert_eq!(state.live_witness_len(), 1);
    assert!(state.retire(&third).is_err());

    let state = state.retire(&second).unwrap();
    assert_eq!(state.live_witness_len(), 0);
    assert!(!state.is_exhausted());
    let (state, fourth) = state.issue_next().unwrap();
    let state = state.retire(&fourth).unwrap();
    assert!(state.is_exhausted());
    assert!(state.issue_next().is_err());
}

#[test]
fn recurrence_ready_slices_preserve_enqueue_epochs_without_member_expansion() {
    let band = terminal_band(200, 1_000_000_000);
    let initial =
        StructuralRecurrenceState::new_for_test(family(200, 4_000), CursorId(12), 0, &band)
            .unwrap();
    let first_epoch = Tick::new(5).unwrap();
    let second_epoch = Tick::new(10).unwrap();

    let exposed = initial
        .expose_at(999_999_999, first_epoch)
        .unwrap()
        .expose_at(1, first_epoch)
        .unwrap();
    assert_eq!(exposed.ready_slice_count(), 1);

    let (issued, first) = exposed.issue_next().unwrap();
    assert_eq!(first.enqueued_at(), first_epoch);
    assert_eq!(issued.ready_slice_count(), 1);

    let band = terminal_band(1_000_000_200, 1);
    let later = StructuralRecurrenceState::new_for_test(
        family(1_000_000_200, 5_000),
        CursorId(13),
        0,
        &band,
    )
    .unwrap()
    .expose_at(1, second_epoch)
    .unwrap();
    let (_, later_witness) = later.issue_next().unwrap();
    assert_eq!(later_witness.enqueued_at(), second_epoch);
}

#[test]
fn recurrence_ready_slices_retain_distinct_refill_epochs_until_consumed() {
    let band = terminal_band(300, 4);
    let first_epoch = Tick::new(5).unwrap();
    let second_epoch = Tick::new(10).unwrap();
    let state = StructuralRecurrenceState::new_for_test(family(300, 6_000), CursorId(14), 0, &band)
        .unwrap()
        .expose_at(3, first_epoch)
        .unwrap();
    let (state, first) = state.issue_next().unwrap();
    let state = state.expose_at(1, second_epoch).unwrap();

    assert_eq!(state.ready_slice_count(), 2);
    let (state, second) = state.issue_next().unwrap();
    let (state, third) = state.issue_next().unwrap();
    let (state, fourth) = state.issue_next().unwrap();

    assert_eq!(first.enqueued_at(), first_epoch);
    assert_eq!(second.enqueued_at(), first_epoch);
    assert_eq!(third.enqueued_at(), first_epoch);
    assert_eq!(fourth.enqueued_at(), second_epoch);
    assert_eq!(state.ready_slice_count(), 0);
}

#[test]
fn recurrence_issues_and_retires_compact_ranges_without_member_expansion() {
    let band = terminal_band(1_000, 1_000_000_000);
    let first_epoch = Tick::new(5).unwrap();
    let second_epoch = Tick::new(10).unwrap();
    let initial =
        StructuralRecurrenceState::new_for_test(family(1_000, 20_000), CursorId(31), 0, &band)
            .unwrap();
    let first_projection = StructuralReadyExposure::new(vec![StructuralReadyProjectionRun::new(
        999_999_998,
        StructuralReadyResourceProjection::cycle(vec![ResourceId(1), ResourceId(2)], true).unwrap(),
    )
    .unwrap()])
    .unwrap();
    let second_projection = StructuralReadyExposure::new(vec![StructuralReadyProjectionRun::new(
        2,
        StructuralReadyResourceProjection::all(vec![ResourceId(3)]).unwrap(),
    )
    .unwrap()])
    .unwrap();
    let exposed = initial
        .expose_with_projection(first_projection, first_epoch)
        .unwrap()
        .expose_with_projection(second_projection, second_epoch)
        .unwrap();

    let (issued, range) = exposed
        .issue_prefix_with_table(999_999_999, Arc::from(&b"test-table"[..]))
        .unwrap();
    assert_eq!(range.len(), 999_999_999);
    assert_eq!(range.slice_count(), 2);
    assert_eq!(range.at(0).unwrap().binding_hint(), Some(ResourceId(1)));
    assert_eq!(range.at(1).unwrap().binding_hint(), Some(ResourceId(2)));
    assert_eq!(
        range.at(999_999_997).unwrap().binding_hint(),
        Some(ResourceId(2))
    );
    assert_eq!(range.at(999_999_998).unwrap().enqueued_at(), second_epoch);
    assert_eq!(range.at(999_999_998).unwrap().binding_hint(), None);
    assert_eq!(issued.issued_len(), 999_999_999);
    assert_eq!(issued.virtual_ready_len(), 1);
    assert_eq!(issued.ready_slice_count(), 1);

    let retired = issued.retire_range(&range).unwrap();
    assert_eq!(retired.retired_len(), 999_999_999);
    assert_eq!(retired.live_witness_len(), 0);
    assert!(retired.retire_range(&range).is_err());

    StructuralRecurrenceEdit::replace(exposed, issued.clone()).unwrap();
    StructuralRecurrenceEdit::replace(issued, retired).unwrap();
}

#[test]
fn structural_source_range_slices_preserve_coordinates_epochs_and_projection_phase() {
    let band = terminal_band(10_000, 1_000_000_000);
    let first_epoch = Tick::new(5).unwrap();
    let second_epoch = Tick::new(10).unwrap();
    let initial =
        StructuralRecurrenceState::new_for_test(family(10_000, 21_000), CursorId(32), 0, &band)
            .unwrap();
    let first_projection = StructuralReadyExposure::new(vec![StructuralReadyProjectionRun::new(
        6,
        StructuralReadyResourceProjection::cycle(
            vec![ResourceId(1), ResourceId(2), ResourceId(3)],
            true,
        )
        .unwrap(),
    )
    .unwrap()])
    .unwrap();
    let second_projection = StructuralReadyExposure::new(vec![StructuralReadyProjectionRun::new(
        999_999_994,
        StructuralReadyResourceProjection::all(vec![ResourceId(4)]).unwrap(),
    )
    .unwrap()])
    .unwrap();
    let exposed = initial
        .expose_with_projection(first_projection, first_epoch)
        .unwrap()
        .expose_with_projection(second_projection, second_epoch)
        .unwrap();
    let (_, range) = exposed
        .issue_prefix_with_table(1_000_000_000, Arc::from(&b"test-table"[..]))
        .unwrap();

    let middle = range.slice(2, 6).unwrap();
    assert_eq!(middle.len(), 6);
    assert_eq!(middle.slice_count(), 2);
    assert_eq!(middle.at(0).unwrap().structural_ordinal(), 10_002);
    assert_eq!(middle.at(0).unwrap().descriptor_offset(), 2);
    assert_eq!(middle.at(0).unwrap().enqueued_at(), first_epoch);
    assert_eq!(middle.at(0).unwrap().binding_hint(), Some(ResourceId(3)));
    assert_eq!(middle.at(3).unwrap().binding_hint(), Some(ResourceId(3)));
    assert_eq!(middle.at(4).unwrap().enqueued_at(), second_epoch);
    assert_eq!(middle.at(4).unwrap().binding_hint(), None);

    let tail = range.slice(6, 999_999_994).unwrap();
    assert_eq!(tail.slice_count(), 1);
    assert_eq!(tail.at(0).unwrap().structural_ordinal(), 10_006);
    assert_eq!(
        tail.at(999_999_993).unwrap().structural_ordinal(),
        1_000_009_999
    );
    assert_eq!(tail.at(999_999_993).unwrap().enqueued_at(), second_epoch);

    assert!(range.slice(0, 0).is_err());
    assert!(range.slice(1_000_000_000, 1).is_err());
    assert!(range.slice(999_999_999, 2).is_err());
}

#[test]
fn recurrence_ready_slices_reject_time_regression_and_history_rewrite() {
    let band = terminal_band(350, 3);
    let first_epoch = Tick::new(5).unwrap();
    let later_epoch = Tick::new(10).unwrap();
    let state = StructuralRecurrenceState::new_for_test(family(350, 6_500), CursorId(15), 0, &band)
        .unwrap()
        .expose_at(2, first_epoch)
        .unwrap();
    let (state, _) = state.issue_next().unwrap();
    let (issued, second) = state.issue_next().unwrap();

    assert!(issued.expose_at(1, Tick::new(4).unwrap()).is_err());
    let mut forged = issued.retire(&second).unwrap();
    forged.last_issued_enqueued_at = Some(later_epoch);
    assert!(StructuralRecurrenceEdit::replace(issued, forged).is_err());
}

#[test]
fn recurrence_state_rejects_retirement_beyond_the_exposed_frontier() {
    let band = terminal_band(350, 3);
    let exposed =
        StructuralRecurrenceState::new_for_test(family(350, 6_500), CursorId(15), 0, &band)
            .unwrap()
            .expose_at(1, Tick::ZERO)
            .unwrap();
    let (mut forged, _) = exposed.issue_next().unwrap();

    forged.retirements = forged.retirements.retire(2).unwrap();
    assert!(forged.validate().is_err());
}

#[test]
fn recurrence_state_rejects_stale_forged_and_cross_family_witnesses() {
    let band = terminal_band(50, 2);
    let state =
        StructuralRecurrenceState::new_for_test(family(50, 2_000), CursorId(3), 4, &band).unwrap();
    let (state, witness) = state.issue_next().unwrap();

    let mut cross_family = witness.clone();
    cross_family.recurrence.family = family(50, 3_000);
    assert!(state.retire(&cross_family).is_err());

    let mut wrong_cursor = witness.clone();
    wrong_cursor.recurrence.cursor = CursorId(99);
    assert!(state.retire(&wrong_cursor).is_err());

    let mut wrong_offset = witness.clone();
    wrong_offset.descriptor_offset = 1;
    assert!(state.retire(&wrong_offset).is_err());

    let mut wrong_signature = witness.clone();
    wrong_signature.completion_locus_signature = vec![0xff].into();
    assert!(state.retire(&wrong_signature).is_err());

    assert_eq!(state.retired_len(), 0);
    assert_eq!(state.live_witness_len(), 1);
}

#[test]
fn recurrence_store_edits_apply_revert_and_reapply_exactly() {
    let band = terminal_band(400, 1);
    let initial =
        StructuralRecurrenceState::new_for_test(family(400, 9_000), CursorId(21), 0, &band)
            .unwrap();
    let exposed = initial.expose_at(1, Tick::ZERO).unwrap();
    let (issued, witness) = exposed.issue_next().unwrap();
    let retired = issued.retire(&witness).unwrap();
    let insert = StructuralRecurrenceEdit::insert(initial.clone());
    let expose = StructuralRecurrenceEdit::replace(initial.clone(), exposed).unwrap();
    let issue =
        StructuralRecurrenceEdit::replace(expose.after.clone().unwrap(), issued.clone()).unwrap();
    let retire = StructuralRecurrenceEdit::replace(issued, retired.clone()).unwrap();
    let remove = StructuralRecurrenceEdit::remove(retired);
    let mut store = StructuralRecurrenceStore::default();
    let empty = store.normalized_signature();

    store.apply(&insert).unwrap();
    let inserted = store.normalized_signature();
    store.apply(&expose).unwrap();
    let exposed = store.normalized_signature();
    store.apply(&issue).unwrap();
    let issued = store.normalized_signature();
    store.apply(&retire).unwrap();
    let retired = store.normalized_signature();
    store.apply(&remove).unwrap();
    assert_eq!(store.normalized_signature(), empty);

    for edit in [&remove, &retire, &issue, &expose, &insert] {
        store.revert(edit).unwrap();
    }
    assert_eq!(store.normalized_signature(), empty);
    store.apply(&insert).unwrap();
    assert_eq!(store.normalized_signature(), inserted);
    store.apply(&expose).unwrap();
    assert_eq!(store.normalized_signature(), exposed);
    store.apply(&issue).unwrap();
    assert_eq!(store.normalized_signature(), issued);
    store.apply(&retire).unwrap();
    assert_eq!(store.normalized_signature(), retired);
}

#[test]
fn recurrence_store_rejects_stale_duplicate_and_wrong_key_edits_atomically() {
    let band = terminal_band(800, 2);
    let initial =
        StructuralRecurrenceState::new_for_test(family(800, 12_000), CursorId(8), 1, &band)
            .unwrap();
    let exposed = initial.expose_at(1, Tick::ZERO).unwrap();
    let (issued, _) = exposed.issue_next().unwrap();
    let insert = StructuralRecurrenceEdit::insert(initial.clone());
    let mut store = StructuralRecurrenceStore::default();
    store.apply(&insert).unwrap();
    let before = store.normalized_signature();

    assert!(store.apply(&insert).is_err());
    assert_eq!(store.normalized_signature(), before);

    let mut wrong_key = StructuralRecurrenceEdit::replace(exposed, issued).unwrap();
    wrong_key.key.cursor = CursorId(999);
    assert!(store.apply(&wrong_key).is_err());
    assert_eq!(store.normalized_signature(), before);
}
