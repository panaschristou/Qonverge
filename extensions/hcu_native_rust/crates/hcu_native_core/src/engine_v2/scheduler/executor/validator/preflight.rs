use std::collections::BTreeMap;

use super::snapshot::CanonicalEffectSnapshot;
use super::validation_error;
use crate::engine_v2::foundation::EngineV2Error;
use crate::engine_v2::scheduler::{CursorId, CursorState, SchedulerState};
use crate::engine_v2::workload::structural::family::{
    preflight_structural_authority_edits, StructuralAuthorityPreflight,
};
use crate::engine_v2::workload::structural::recurrence::StructuralRecurrencePreflight;

pub(super) fn preflight_effects(
    state: &SchedulerState,
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    preflight_resources(state, snapshot)?;
    preflight_events(state, snapshot)?;
    preflight_structural(state, snapshot)?;
    preflight_qec(state, snapshot)?;
    preflight_observability(state, snapshot)
}

fn preflight_resources(
    state: &SchedulerState,
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    let operations = snapshot.resource_operations.iter().collect::<Vec<_>>();
    state
        .resources
        .preflight_bundle_operation_chain(&operations, false, false)
        .map_err(|error| validation_error(format!("resource before-value guard mismatch: {error}")))
}

fn preflight_events(
    state: &SchedulerState,
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    if let Some(change) = &snapshot.topology_epoch {
        if change.before.checked_add(1) != Some(change.after) {
            return Err(validation_error(
                "topology epoch effect does not advance exactly one generation",
            ));
        }
    }
    state
        .events
        .preflight_transition(&snapshot.scheduled, &snapshot.consumed, true)
        .map_err(|error| validation_error(format!("event before-value guard mismatch: {error}")))
}

fn preflight_structural(
    state: &SchedulerState,
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    if snapshot.structural_families.is_empty()
        && snapshot.structural_fallbacks.is_empty()
        && snapshot.structural_completion_tables.is_empty()
        && snapshot.structural_recurrences.is_empty()
        && snapshot.structural_lifecycles.is_empty()
        && snapshot.structural_continuations.is_empty()
        && snapshot.structural_sticky_bindings.is_empty()
    {
        return Ok(());
    }
    let mut projected_cursors = BTreeMap::<CursorId, Option<CursorState>>::new();
    let mut cursor_checkpoints = BTreeMap::<CursorId, Vec<CursorState>>::new();
    for edit in &snapshot.cursors {
        if let Some(after) = edit.after.as_ref() {
            cursor_checkpoints
                .entry(edit.cursor)
                .or_default()
                .push(after.clone());
        }
        projected_cursors.insert(edit.cursor, edit.after.clone());
    }
    preflight_structural_authority_edits(StructuralAuthorityPreflight::new(
        (&state.structural_families, &state.structural_fallbacks),
        (
            &snapshot.structural_families,
            &snapshot.structural_fallbacks,
        ),
        true,
        &state.program,
        &state.cursors.0,
        &projected_cursors,
        &cursor_checkpoints,
    ))
    .map_err(|error| {
        validation_error(format!(
            "structural family before-value guard mismatch: {error}"
        ))
    })?;
    state
        .structural_recurrence
        .preflight_edits(StructuralRecurrencePreflight::new(
            (
                &snapshot.structural_completion_tables,
                &snapshot.structural_recurrences,
                &snapshot.structural_lifecycles,
                &snapshot.structural_continuations,
            ),
            (
                &snapshot.structural_families,
                &snapshot.structural_fallbacks,
            ),
            true,
            (
                &state.structural_families,
                &state.structural_fallbacks,
                &state.program,
            ),
        ))
        .map_err(|error| {
            validation_error(format!(
                "structural recurrence before-value guard mismatch: {error}"
            ))
        })?;
    state
        .structural_sticky_bindings
        .preflight_edits(
            &snapshot.structural_sticky_bindings,
            &snapshot.structural_recurrences,
            true,
            &state.program,
            &state.resources,
        )
        .map_err(|error| {
            validation_error(format!(
                "structural binding before-value guard mismatch: {error}"
            ))
        })
}

fn preflight_qec(
    state: &SchedulerState,
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    state
        .qec
        .preflight_edits(&state.program, &snapshot.qec_processes, true)
        .map_err(|error| validation_error(format!("QEC before-value guard mismatch: {error}")))?;
    state
        .qec
        .preflight_buffer_token_edits(&state.program, &snapshot.qec_buffer_tokens, true)
        .map_err(|error| {
            validation_error(format!("QEC buffer before-value guard mismatch: {error}"))
        })
}

fn preflight_observability(
    state: &SchedulerState,
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    match (&snapshot.accounting, &snapshot.trace) {
        (None, None) => Ok(()),
        (Some(accounting), Some(trace)) if accounting == trace => {
            accounting
                .validate()
                .map_err(|error| validation_error(format!("accounting effect invalid: {error}")))?;
            state
                .accounting
                .preflight_apply_known_valid(accounting)
                .map_err(|error| {
                    validation_error(format!("accounting before-value guard mismatch: {error}"))
                })?;
            state
                .trace
                .plan_known_valid_delta(trace, true)
                .map(|_| ())
                .map_err(|error| {
                    validation_error(format!("trace before-value guard mismatch: {error}"))
                })
        }
        _ => Err(validation_error(
            "accounting and trace effects do not carry the same canonical delta",
        )),
    }
}
