//! Test-only counters that prove hot-path optimizations without widening production APIs.

use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Default)]
pub(in crate::engine_v2) struct TraceExpansionPeak(AtomicUsize);

impl Clone for TraceExpansionPeak {
    fn clone(&self) -> Self {
        Self(AtomicUsize::new(self.get()))
    }
}

impl TraceExpansionPeak {
    pub(in crate::engine_v2) fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    pub(in crate::engine_v2) fn set(&self, value: usize) {
        self.0.store(value, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub(in crate::engine_v2) struct PerformanceFootprint {
    pub(in crate::engine_v2) accounting_delta_validations: usize,
    pub(in crate::engine_v2) cursor_frame_detaches: usize,
    pub(in crate::engine_v2) cursor_frame_detaches_len_0: usize,
    pub(in crate::engine_v2) cursor_frame_detaches_len_1: usize,
    pub(in crate::engine_v2) cursor_frame_detaches_len_2: usize,
    pub(in crate::engine_v2) cursor_frame_detaches_len_3_plus: usize,
    pub(in crate::engine_v2) cursor_frames_detached: usize,
    pub(in crate::engine_v2) cursor_snapshot_clones: usize,
    pub(in crate::engine_v2) materialization_transaction_clones: usize,
    pub(in crate::engine_v2) program_reachability_traversals: usize,
    pub(in crate::engine_v2) qec_recurrence_secondary_identity_indexes: usize,
    pub(in crate::engine_v2) qec_recurrence_affine_advances: usize,
    pub(in crate::engine_v2) qec_recurrence_affine_snapshots: usize,
    pub(in crate::engine_v2) qec_recurrence_context_builds: usize,
    pub(in crate::engine_v2) qec_recurrence_fallback_scalar_steps: usize,
    pub(in crate::engine_v2) qec_recurrence_iteration_anchor_heap_growths: usize,
    pub(in crate::engine_v2) qec_recurrence_key_builds: usize,
    pub(in crate::engine_v2) qec_recurrence_scalar_steps: usize,
    pub(in crate::engine_v2) qec_recurrence_seeded_fallback_observations: usize,
    pub(in crate::engine_v2) qec_recurrence_translated_scalar_steps: usize,
    pub(in crate::engine_v2) qec_buffer_projections: usize,
    pub(in crate::engine_v2) qec_process_projections: usize,
    pub(in crate::engine_v2) qec_window_atomic_clones: usize,
    pub(in crate::engine_v2) qec_window_validations: usize,
    pub(in crate::engine_v2) structural_authority_projections: usize,
    pub(in crate::engine_v2) transition_delta_validations: usize,
}

/// Exact test-only accounting for canonical transition-delta accumulation.
///
/// These counters measure element movement implied by the concrete `Vec`
/// representation. They deliberately exclude wall time so repeated captures
/// can be compared byte-for-byte.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub(in crate::engine_v2) struct DeltaMergeFootprint {
    pub(in crate::engine_v2) journal_apply_and_append_commits: u64,
    pub(in crate::engine_v2) journal_prepared_and_append_commits: u64,
    pub(in crate::engine_v2) journal_append_applied_commits: u64,
    pub(in crate::engine_v2) journal_first_assignments: u64,
    pub(in crate::engine_v2) journal_merge_appends: u64,
    pub(in crate::engine_v2) journal_nested_merge_appends: u64,
    pub(in crate::engine_v2) known_sequential_preflights: u64,
    pub(in crate::engine_v2) merge_calls: u64,
    pub(in crate::engine_v2) reusing_first_assignments: u64,
    pub(in crate::engine_v2) reusing_merge_calls: u64,
    pub(in crate::engine_v2) vector_append_sites: u64,
    pub(in crate::engine_v2) nonempty_vector_appends: u64,
    pub(in crate::engine_v2) empty_receiver_nonempty_appends: u64,
    pub(in crate::engine_v2) empty_receiver_appended_elements: u64,
    pub(in crate::engine_v2) empty_receiver_appended_bytes: u64,
    pub(in crate::engine_v2) empty_receiver_incoming_capacity_bytes: u64,
    pub(in crate::engine_v2) empty_receiver_buffer_transfers: u64,
    pub(in crate::engine_v2) transferred_incoming_capacity_bytes: u64,
    pub(in crate::engine_v2) appended_elements: u64,
    pub(in crate::engine_v2) appended_bytes: u64,
    pub(in crate::engine_v2) receiver_growth_events: u64,
    pub(in crate::engine_v2) receiver_capacity_growth_bytes: u64,
    pub(in crate::engine_v2) receiver_relocated_elements: u64,
    pub(in crate::engine_v2) receiver_relocated_bytes: u64,
    pub(in crate::engine_v2) incoming_capacity_bytes_released: u64,
    pub(in crate::engine_v2) reused_incoming_vector_buffers: u64,
    pub(in crate::engine_v2) reused_incoming_capacity_bytes: u64,
    pub(in crate::engine_v2) synthetic_receiver_lifecycle_spans: u64,
    pub(in crate::engine_v2) synthetic_incoming_lifecycle_spans: u64,
    pub(in crate::engine_v2) synthetic_incoming_lifecycle_direct_pushes: u64,
    pub(in crate::engine_v2) maximum_receiver_len: u64,
    pub(in crate::engine_v2) maximum_incoming_len: u64,
}

/// Stable, test-only counters for the event-driven execution engine.
///
/// Every field is an exact integer. Timing stays in the surrounding benchmark
/// record so equality never turns machine noise into a semantic difference.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub(in crate::engine_v2) struct CceeTelemetrySnapshot {
    pub(in crate::engine_v2) typed_programs_lowered: u64,
    pub(in crate::engine_v2) typed_programs_validated: u64,
    pub(in crate::engine_v2) declared_effects: u64,
    pub(in crate::engine_v2) opaque_effects: u64,
    pub(in crate::engine_v2) instruction_inline_bytes: u64,
    pub(in crate::engine_v2) declaration_inline_bytes: u64,
    pub(in crate::engine_v2) interner_hits: u64,
    pub(in crate::engine_v2) interner_misses: u64,
    pub(in crate::engine_v2) interner_bytes: u64,
    pub(in crate::engine_v2) dense_slot_hits: u64,
    pub(in crate::engine_v2) dense_slot_spills: u64,
    pub(in crate::engine_v2) dense_slot_stale_generations: u64,
    pub(in crate::engine_v2) dense_value_hits: u64,
    pub(in crate::engine_v2) dense_value_updates: u64,
    pub(in crate::engine_v2) dense_value_materializations: u64,
    pub(in crate::engine_v2) dense_sidecar_reconciliations: u64,
    pub(in crate::engine_v2) tapes_compiled: u64,
    pub(in crate::engine_v2) tapes_validated: u64,
    pub(in crate::engine_v2) tape_opcodes: u64,
    pub(in crate::engine_v2) tape_spills: u64,
    pub(in crate::engine_v2) proof_token_hits: u64,
    pub(in crate::engine_v2) proof_token_misses: u64,
    pub(in crate::engine_v2) proof_token_audits: u64,
    pub(in crate::engine_v2) proof_token_updates: u64,
    pub(in crate::engine_v2) proof_partition_checks: u64,
    pub(in crate::engine_v2) proof_audit_entries_visited: u64,
    pub(in crate::engine_v2) proof_audit_mismatches: u64,
    pub(in crate::engine_v2) accounting_column_updates: u64,
    pub(in crate::engine_v2) accounting_materializations: u64,
    pub(in crate::engine_v2) compiled_policy_calls: u64,
    pub(in crate::engine_v2) compiled_policy_spills: u64,
    pub(in crate::engine_v2) compiled_resource_calls: u64,
    pub(in crate::engine_v2) compiled_resource_spills: u64,
    pub(in crate::engine_v2) probe_steps_planned: u64,
    pub(in crate::engine_v2) probe_steps_promoted: u64,
    pub(in crate::engine_v2) probe_steps_recomputed: u64,
    pub(in crate::engine_v2) negative_contract_hits: u64,
    pub(in crate::engine_v2) negative_contract_expiries: u64,
    pub(in crate::engine_v2) dependency_closure_entries: u64,
    pub(in crate::engine_v2) dependency_closure_peak: u64,
    pub(in crate::engine_v2) symbolic_attempts: u64,
    pub(in crate::engine_v2) symbolic_fences: u64,
    pub(in crate::engine_v2) symbolic_certificates: u64,
    pub(in crate::engine_v2) symbolic_covered_logical_boundaries: u64,
    pub(in crate::engine_v2) grammar_attempts: u64,
    pub(in crate::engine_v2) grammar_fences: u64,
    pub(in crate::engine_v2) grammar_certificates: u64,
    pub(in crate::engine_v2) grammar_covered_logical_boundaries: u64,
    pub(in crate::engine_v2) bisimulation_attempts: u64,
    pub(in crate::engine_v2) bisimulation_fences: u64,
    pub(in crate::engine_v2) bisimulation_certificates: u64,
    pub(in crate::engine_v2) bisimulation_covered_logical_boundaries: u64,
    pub(in crate::engine_v2) supercompiler_attempts: u64,
    pub(in crate::engine_v2) supercompiler_fences: u64,
    pub(in crate::engine_v2) supercompiler_certificates: u64,
    pub(in crate::engine_v2) supercompiler_covered_logical_boundaries: u64,
    pub(in crate::engine_v2) tile_attempts: u64,
    pub(in crate::engine_v2) tile_fences: u64,
    pub(in crate::engine_v2) tile_certificates: u64,
    pub(in crate::engine_v2) tile_covered_logical_boundaries: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::engine_v2) struct CceeShadowTimingSnapshot {
    pub(in crate::engine_v2) lowering_calls: u64,
    pub(in crate::engine_v2) checking_calls: u64,
    pub(in crate::engine_v2) lowering_ns: u128,
    pub(in crate::engine_v2) checking_ns: u128,
}

impl CceeTelemetrySnapshot {
    pub(in crate::engine_v2) fn stable_json(self) -> String {
        serde_json::to_string(&serde_json::json!({
            "schema": "hybridqc.ccee_telemetry.v6",
            "counters": self,
        }))
        .expect("integer-only CCEE telemetry must serialize")
    }
}

thread_local! {
    static PERFORMANCE_FOOTPRINT: std::cell::Cell<PerformanceFootprint> =
        const { std::cell::Cell::new(PerformanceFootprint {
            accounting_delta_validations: 0,
            cursor_frame_detaches: 0,
            cursor_frame_detaches_len_0: 0,
            cursor_frame_detaches_len_1: 0,
            cursor_frame_detaches_len_2: 0,
            cursor_frame_detaches_len_3_plus: 0,
            cursor_frames_detached: 0,
            cursor_snapshot_clones: 0,
            materialization_transaction_clones: 0,
            program_reachability_traversals: 0,
            qec_recurrence_secondary_identity_indexes: 0,
            qec_recurrence_affine_advances: 0,
            qec_recurrence_affine_snapshots: 0,
            qec_recurrence_context_builds: 0,
            qec_recurrence_fallback_scalar_steps: 0,
            qec_recurrence_iteration_anchor_heap_growths: 0,
            qec_recurrence_key_builds: 0,
            qec_recurrence_scalar_steps: 0,
            qec_recurrence_seeded_fallback_observations: 0,
            qec_recurrence_translated_scalar_steps: 0,
            qec_buffer_projections: 0,
            qec_process_projections: 0,
            qec_window_atomic_clones: 0,
            qec_window_validations: 0,
            structural_authority_projections: 0,
            transition_delta_validations: 0,
        }) };
}

thread_local! {
    static CCEE_TELEMETRY: std::cell::Cell<CceeTelemetrySnapshot> =
        const { std::cell::Cell::new(CceeTelemetrySnapshot {
            typed_programs_lowered: 0,
            typed_programs_validated: 0,
            declared_effects: 0,
            opaque_effects: 0,
            instruction_inline_bytes: 0,
            declaration_inline_bytes: 0,
            interner_hits: 0,
            interner_misses: 0,
            interner_bytes: 0,
            dense_slot_hits: 0,
            dense_slot_spills: 0,
            dense_slot_stale_generations: 0,
            dense_value_hits: 0,
            dense_value_updates: 0,
            dense_value_materializations: 0,
            dense_sidecar_reconciliations: 0,
            tapes_compiled: 0,
            tapes_validated: 0,
            tape_opcodes: 0,
            tape_spills: 0,
            proof_token_hits: 0,
            proof_token_misses: 0,
            proof_token_audits: 0,
            proof_token_updates: 0,
            proof_partition_checks: 0,
            proof_audit_entries_visited: 0,
            proof_audit_mismatches: 0,
            accounting_column_updates: 0,
            accounting_materializations: 0,
            compiled_policy_calls: 0,
            compiled_policy_spills: 0,
            compiled_resource_calls: 0,
            compiled_resource_spills: 0,
            probe_steps_planned: 0,
            probe_steps_promoted: 0,
            probe_steps_recomputed: 0,
            negative_contract_hits: 0,
            negative_contract_expiries: 0,
            dependency_closure_entries: 0,
            dependency_closure_peak: 0,
            symbolic_attempts: 0,
            symbolic_fences: 0,
            symbolic_certificates: 0,
            symbolic_covered_logical_boundaries: 0,
            grammar_attempts: 0,
            grammar_fences: 0,
            grammar_certificates: 0,
            grammar_covered_logical_boundaries: 0,
            bisimulation_attempts: 0,
            bisimulation_fences: 0,
            bisimulation_certificates: 0,
            bisimulation_covered_logical_boundaries: 0,
            supercompiler_attempts: 0,
            supercompiler_fences: 0,
            supercompiler_certificates: 0,
            supercompiler_covered_logical_boundaries: 0,
            tile_attempts: 0,
            tile_fences: 0,
            tile_certificates: 0,
            tile_covered_logical_boundaries: 0,
        }) };
}

thread_local! {
    static CCEE_SHADOW_TIMING_ENABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CCEE_SHADOW_TIMING: std::cell::Cell<CceeShadowTimingSnapshot> =
        const { std::cell::Cell::new(CceeShadowTimingSnapshot {
            lowering_calls: 0,
            checking_calls: 0,
            lowering_ns: 0,
            checking_ns: 0,
        }) };
}

thread_local! {
    static DELTA_MERGE_FOOTPRINT: std::cell::Cell<DeltaMergeFootprint> =
        const { std::cell::Cell::new(DeltaMergeFootprint {
            journal_apply_and_append_commits: 0,
            journal_prepared_and_append_commits: 0,
            journal_append_applied_commits: 0,
            journal_first_assignments: 0,
            journal_merge_appends: 0,
            journal_nested_merge_appends: 0,
            known_sequential_preflights: 0,
            merge_calls: 0,
            reusing_first_assignments: 0,
            reusing_merge_calls: 0,
            vector_append_sites: 0,
            nonempty_vector_appends: 0,
            empty_receiver_nonempty_appends: 0,
            empty_receiver_appended_elements: 0,
            empty_receiver_appended_bytes: 0,
            empty_receiver_incoming_capacity_bytes: 0,
            empty_receiver_buffer_transfers: 0,
            transferred_incoming_capacity_bytes: 0,
            appended_elements: 0,
            appended_bytes: 0,
            receiver_growth_events: 0,
            receiver_capacity_growth_bytes: 0,
            receiver_relocated_elements: 0,
            receiver_relocated_bytes: 0,
            incoming_capacity_bytes_released: 0,
            reused_incoming_vector_buffers: 0,
            reused_incoming_capacity_bytes: 0,
            synthetic_receiver_lifecycle_spans: 0,
            synthetic_incoming_lifecycle_spans: 0,
            synthetic_incoming_lifecycle_direct_pushes: 0,
            maximum_receiver_len: 0,
            maximum_incoming_len: 0,
        }) };
}

pub(in crate::engine_v2) fn reset_performance_footprint() {
    PERFORMANCE_FOOTPRINT.set(PerformanceFootprint::default());
}

pub(in crate::engine_v2) fn performance_footprint() -> PerformanceFootprint {
    PERFORMANCE_FOOTPRINT.get()
}

pub(in crate::engine_v2) fn restore_performance_footprint(footprint: PerformanceFootprint) {
    PERFORMANCE_FOOTPRINT.set(footprint);
}

pub(in crate::engine_v2) fn reset_delta_merge_footprint() {
    DELTA_MERGE_FOOTPRINT.set(DeltaMergeFootprint::default());
}

pub(in crate::engine_v2) fn delta_merge_footprint() -> DeltaMergeFootprint {
    DELTA_MERGE_FOOTPRINT.get()
}

pub(in crate::engine_v2) fn record_delta_merge_footprint(sample: DeltaMergeFootprint) {
    DELTA_MERGE_FOOTPRINT.set(DELTA_MERGE_FOOTPRINT.get().accumulated(sample));
}

pub(in crate::engine_v2) fn reset_ccee_telemetry() {
    CCEE_TELEMETRY.set(CceeTelemetrySnapshot::default());
}

pub(in crate::engine_v2) fn ccee_telemetry_snapshot() -> CceeTelemetrySnapshot {
    CCEE_TELEMETRY.get()
}

pub(in crate::engine_v2) fn record_ccee_telemetry(update: impl FnOnce(&mut CceeTelemetrySnapshot)) {
    let mut telemetry = CCEE_TELEMETRY.get();
    update(&mut telemetry);
    CCEE_TELEMETRY.set(telemetry);
}

pub(in crate::engine_v2) fn reset_and_enable_ccee_shadow_timing() {
    CCEE_SHADOW_TIMING.set(CceeShadowTimingSnapshot::default());
    CCEE_SHADOW_TIMING_ENABLED.set(true);
}

pub(in crate::engine_v2) fn disable_ccee_shadow_timing() {
    CCEE_SHADOW_TIMING_ENABLED.set(false);
}

pub(in crate::engine_v2) fn ccee_shadow_timing_enabled() -> bool {
    CCEE_SHADOW_TIMING_ENABLED.get()
}

pub(in crate::engine_v2) fn ccee_shadow_timing_snapshot() -> CceeShadowTimingSnapshot {
    CCEE_SHADOW_TIMING.get()
}

pub(in crate::engine_v2) fn record_ccee_shadow_timing(lowering: bool, elapsed_ns: u128) {
    if !CCEE_SHADOW_TIMING_ENABLED.get() {
        return;
    }
    let mut timing = CCEE_SHADOW_TIMING.get();
    if lowering {
        timing.lowering_calls = timing
            .lowering_calls
            .checked_add(1)
            .expect("CCEE lowering-call timing overflowed");
        timing.lowering_ns = timing
            .lowering_ns
            .checked_add(elapsed_ns)
            .expect("CCEE lowering timing overflowed");
    } else {
        timing.checking_calls = timing
            .checking_calls
            .checked_add(1)
            .expect("CCEE checking-call timing overflowed");
        timing.checking_ns = timing
            .checking_ns
            .checked_add(elapsed_ns)
            .expect("CCEE checking timing overflowed");
    }
    CCEE_SHADOW_TIMING.set(timing);
}

pub(in crate::engine_v2) fn record_performance_footprint(
    update: impl FnOnce(&mut PerformanceFootprint),
) {
    let mut footprint = PERFORMANCE_FOOTPRINT.get();
    update(&mut footprint);
    PERFORMANCE_FOOTPRINT.set(footprint);
}

impl DeltaMergeFootprint {
    fn accumulated(mut self, sample: Self) -> Self {
        macro_rules! add {
            ($field:ident) => {
                self.$field = self
                    .$field
                    .checked_add(sample.$field)
                    .expect("delta merge telemetry overflowed");
            };
        }
        add!(journal_apply_and_append_commits);
        add!(journal_prepared_and_append_commits);
        add!(journal_append_applied_commits);
        add!(journal_first_assignments);
        add!(journal_merge_appends);
        add!(journal_nested_merge_appends);
        add!(known_sequential_preflights);
        add!(merge_calls);
        add!(reusing_first_assignments);
        add!(reusing_merge_calls);
        add!(vector_append_sites);
        add!(nonempty_vector_appends);
        add!(empty_receiver_nonempty_appends);
        add!(empty_receiver_appended_elements);
        add!(empty_receiver_appended_bytes);
        add!(empty_receiver_incoming_capacity_bytes);
        add!(empty_receiver_buffer_transfers);
        add!(transferred_incoming_capacity_bytes);
        add!(appended_elements);
        add!(appended_bytes);
        add!(receiver_growth_events);
        add!(receiver_capacity_growth_bytes);
        add!(receiver_relocated_elements);
        add!(receiver_relocated_bytes);
        add!(incoming_capacity_bytes_released);
        add!(reused_incoming_vector_buffers);
        add!(reused_incoming_capacity_bytes);
        add!(synthetic_receiver_lifecycle_spans);
        add!(synthetic_incoming_lifecycle_spans);
        add!(synthetic_incoming_lifecycle_direct_pushes);
        self.maximum_receiver_len = self.maximum_receiver_len.max(sample.maximum_receiver_len);
        self.maximum_incoming_len = self.maximum_incoming_len.max(sample.maximum_incoming_len);
        self
    }
}

#[test]
fn ccee_telemetry_resets_without_leaking_between_runs() {
    reset_ccee_telemetry();
    record_ccee_telemetry(|telemetry| {
        telemetry.typed_programs_lowered = 3;
        telemetry.typed_programs_validated = 3;
        telemetry.declared_effects = 11;
        telemetry.instruction_inline_bytes = 704;
        telemetry.probe_steps_planned = 17;
    });
    assert_eq!(ccee_telemetry_snapshot().typed_programs_lowered, 3);

    reset_ccee_telemetry();

    assert_eq!(ccee_telemetry_snapshot(), CceeTelemetrySnapshot::default());
}

#[test]
fn ccee_telemetry_snapshot_is_deterministic() {
    fn capture() -> (CceeTelemetrySnapshot, String) {
        reset_ccee_telemetry();
        record_ccee_telemetry(|telemetry| {
            telemetry.typed_programs_lowered = 2;
            telemetry.typed_programs_validated = 2;
            telemetry.declared_effects = 7;
            telemetry.instruction_inline_bytes = 448;
            telemetry.declaration_inline_bytes = 896;
            telemetry.interner_hits = 5;
            telemetry.probe_steps_planned = 13;
            telemetry.probe_steps_promoted = 13;
            telemetry.symbolic_attempts = 1;
            telemetry.symbolic_fences = 1;
        });
        let snapshot = ccee_telemetry_snapshot();
        let json = snapshot.stable_json();
        (snapshot, json)
    }

    let first = capture();
    let second = capture();

    assert_eq!(first, second);
    assert!(!first.1.contains("elapsed"));
    assert!(!first.1.contains("wall"));
}

#[test]
fn ccee_shadow_timing_is_opt_in_and_resettable() {
    disable_ccee_shadow_timing();
    record_ccee_shadow_timing(true, 11);
    assert_eq!(
        ccee_shadow_timing_snapshot(),
        CceeShadowTimingSnapshot::default()
    );

    reset_and_enable_ccee_shadow_timing();
    record_ccee_shadow_timing(true, 13);
    record_ccee_shadow_timing(false, 17);
    assert_eq!(
        ccee_shadow_timing_snapshot(),
        CceeShadowTimingSnapshot {
            lowering_calls: 1,
            checking_calls: 1,
            lowering_ns: 13,
            checking_ns: 17,
        }
    );
    disable_ccee_shadow_timing();
}

#[test]
fn delta_merge_footprint_accumulates_counts_and_maxima_exactly() {
    reset_delta_merge_footprint();
    record_delta_merge_footprint(DeltaMergeFootprint {
        merge_calls: 1,
        appended_bytes: 17,
        maximum_receiver_len: 3,
        maximum_incoming_len: 5,
        ..DeltaMergeFootprint::default()
    });
    record_delta_merge_footprint(DeltaMergeFootprint {
        merge_calls: 1,
        appended_bytes: 19,
        maximum_receiver_len: 7,
        maximum_incoming_len: 2,
        ..DeltaMergeFootprint::default()
    });
    assert_eq!(
        delta_merge_footprint(),
        DeltaMergeFootprint {
            merge_calls: 2,
            appended_bytes: 36,
            maximum_receiver_len: 7,
            maximum_incoming_len: 5,
            ..DeltaMergeFootprint::default()
        }
    );
    reset_delta_merge_footprint();
    assert_eq!(delta_merge_footprint(), DeltaMergeFootprint::default());
}
