use std::collections::BTreeMap;

use super::prepared_admission_tests::prepared_scalar_state;
use super::{
    CompactResourceAdvanceTransaction, Kernel, ReusableKernelExecution, SegmentedBoundaryJournal,
};
use crate::engine_v2::{ResourceId, SchedulerState, TraceSink, ValueChange};

fn running_resource_state() -> SchedulerState {
    let mut state = prepared_scalar_state();
    let admission = Kernel::prepare_single_scalar_admission_for_test(&state).unwrap();
    Kernel::commit_prepared_scalar_admission_for_test(&mut state, admission).unwrap();
    state
}

#[test]
fn compact_resource_advance_materializes_the_exact_canonical_boundary() {
    let mut canonical = running_resource_state();
    let boundary = Kernel::peek_next_boundary(&canonical).unwrap();
    let mut canonical_execution = ReusableKernelExecution::default();
    let canonical_delta =
        Kernel::apply_boundary_reusing(&mut canonical, boundary, &mut canonical_execution)
            .unwrap()
            .clone();

    let mut compact = running_resource_state();
    let mut compact_execution = ReusableKernelExecution::default();
    let mut compact_journal = SegmentedBoundaryJournal::default();
    let projected_active_wall = {
        let applied = Kernel::apply_boundary_segmented_reusing(
            &mut compact,
            boundary,
            &mut compact_execution,
            &mut compact_journal,
        )
        .unwrap();
        applied.active_resource_wall().fold(
            BTreeMap::<Vec<ResourceId>, i128>::new(),
            |mut projected, (resources, elapsed)| {
                let current = projected.get(resources).copied().unwrap_or_default();
                projected.insert(resources.to_vec(), current.checked_add(elapsed).unwrap());
                projected
            },
        )
    };

    assert_eq!(
        compact_journal.compact_resource_advance_segment_count_for_test(),
        1
    );
    assert_eq!(
        compact_journal.merged_for_test(&compact).unwrap(),
        canonical_delta
    );
    assert_eq!(
        projected_active_wall,
        canonical_delta.accounting.active_resource_wall
    );
    assert_eq!(
        compact.normalized_signature(),
        canonical.normalized_signature()
    );
    assert_eq!(
        compact.resources.normalized_signature(),
        canonical.resources.normalized_signature()
    );
    assert_eq!(compact.accounting, canonical.accounting);
    assert_eq!(
        compact
            .trace
            .expand_range(crate::engine_v2::Tick::ZERO..crate::engine_v2::Tick::MAX)
            .unwrap(),
        canonical
            .trace
            .expand_range(crate::engine_v2::Tick::ZERO..crate::engine_v2::Tick::MAX)
            .unwrap()
    );

    let mut rich_control = running_resource_state();
    let mut control_execution = ReusableKernelExecution::default();
    let mut control_journal =
        SegmentedBoundaryJournal::with_compact_resource_advance_control_for_test(true);
    Kernel::apply_boundary_segmented_reusing(
        &mut rich_control,
        boundary,
        &mut control_execution,
        &mut control_journal,
    )
    .unwrap();
    assert_eq!(
        control_journal.compact_resource_advance_segment_count_for_test(),
        0
    );
    assert_eq!(
        control_journal.merged_for_test(&rich_control).unwrap(),
        canonical_delta
    );
    assert_eq!(
        rich_control.normalized_signature(),
        canonical.normalized_signature()
    );
    assert_eq!(
        rich_control.resources.normalized_signature(),
        canonical.resources.normalized_signature()
    );
    assert_eq!(rich_control.accounting, canonical.accounting);
}

#[test]
fn compact_resource_advance_rolls_back_exactly_after_a_late_segment_failure() {
    let mut state = running_resource_state();
    state.validate_program_if_changed().unwrap();
    let before_signature = state.normalized_signature();
    let before_resources = state.resources.normalized_signature();
    let before_accounting = state.accounting.clone();
    let before_trace = state
        .trace
        .expand_range(crate::engine_v2::Tick::ZERO..crate::engine_v2::Tick::MAX)
        .unwrap();
    let boundary = Kernel::peek_next_boundary(&state).unwrap();
    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();
    journal.fail_before_segment_for_test(Some(1));

    assert!(Kernel::apply_boundary_segmented_reusing(
        &mut state,
        boundary,
        &mut execution,
        &mut journal,
    )
    .is_err());
    assert_eq!(state.normalized_signature(), before_signature);
    assert_eq!(state.resources.normalized_signature(), before_resources);
    assert_eq!(state.accounting, before_accounting);
    assert_eq!(
        state
            .trace
            .expand_range(crate::engine_v2::Tick::ZERO..crate::engine_v2::Tick::MAX)
            .unwrap(),
        before_trace
    );
}

#[test]
fn compact_resource_advance_rejects_equal_content_storage_replacement_atomically() {
    let mut state = running_resource_state();
    let boundary = Kernel::peek_next_boundary(&state).unwrap();
    let elapsed = boundary.at.checked_duration_since(state.now).unwrap();
    let prepared = state
        .resources
        .plan_prepared_advance_to(boundary.at)
        .unwrap();
    state
        .resources
        .replace_resource_entry_with_equal_clone_for_test(ResourceId(1))
        .unwrap();
    let transaction = CompactResourceAdvanceTransaction::new(
        prepared,
        ValueChange::new(state.now, boundary.at),
        elapsed,
    )
    .unwrap();
    let before_signature = state.normalized_signature();
    let before_resources = state.resources.normalized_signature();
    let before_accounting = state.accounting.clone();

    assert!(state.apply_compact_resource_advance(transaction).is_err());
    assert_eq!(state.normalized_signature(), before_signature);
    assert_eq!(state.resources.normalized_signature(), before_resources);
    assert_eq!(state.accounting, before_accounting);
}
