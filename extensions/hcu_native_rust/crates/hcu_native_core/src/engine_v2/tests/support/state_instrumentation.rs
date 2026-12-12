#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SchedulerPreflightFootprint {
    pub generic_delta_preflights: usize,
    pub compiled_resource_advance_preflights: usize,
    pub prepared_completion_preflights: usize,
    pub prepared_completion_consumed_events: usize,
    pub prepared_completion_scheduled_events: usize,
    pub prepared_completion_scheduled_batch_timeouts: usize,
    pub prepared_completion_scheduled_materializations: usize,
    pub prepared_completion_resource_operations: usize,
    pub prepared_completion_qec_process_edits: usize,
    pub prepared_completion_qec_buffer_token_edits: usize,
    pub prepared_completion_qec_generic_recomputations: usize,
    pub prepared_completion_qec_authority_hits: usize,
    pub prepared_completion_structural_edits: usize,
    pub prepared_completion_batch_edits: usize,
    pub prepared_completion_ownership_edits: usize,
    pub prepared_completion_instance_binding_edits: usize,
    pub prepared_completion_accounting_trace_spans: usize,
    pub prepared_completion_direct_receipts: usize,
    pub prepared_completion_direct_commits: usize,
    pub prepared_completion_executable_index_plan_compilations: usize,
    pub prepared_materialization_preflights: usize,
    pub compact_materialization_preflights: usize,
    pub prepared_materialization_direct_commits: usize,
    pub compact_materialization_segments: usize,
    pub structural_family_preflights: usize,
    pub full_invariant_entries: usize,
    pub program_validation_entries: usize,
    pub event_preflight_entries: usize,
    pub projected_invariant_entries: usize,
    pub sequence_domain_entries: usize,
    pub event_store_visits: usize,
    pub instance_store_visits: usize,
    pub ready_store_visits: usize,
    pub running_store_visits: usize,
    pub ownership_store_visits: usize,
    pub resource_binding_store_visits: usize,
    pub instance_binding_store_visits: usize,
    pub instance_range_probes: usize,
    pub event_sequence_range_probes: usize,
    pub scheduler_sequence_range_probes: usize,
    pub public_sequence_range_probes: usize,
    pub scalar_claim_projection_calls: usize,
    pub scalar_claim_heap_projections: usize,
    pub scalar_claim_key_heap_indexes: usize,
    pub executable_index_plan_compilations: usize,
    pub prepared_admission_executable_index_plan_compilations: usize,
    pub executable_index_commit_rescans: usize,
    pub compact_scalar_admission_candidates: usize,
    pub compact_scalar_admission_internally_timed: usize,
    pub compact_scalar_admission_zero_duration: usize,
    pub compact_scalar_admission_non_admit: usize,
    pub compact_scalar_admission_non_service: usize,
    pub compact_scalar_admission_ownership_guarded: usize,
    pub compact_scalar_admission_batch_timeouts: usize,
    pub compact_scalar_admission_qec_edits: usize,
    pub compact_scalar_admission_structural_starts: usize,
    pub compact_scalar_admission_deferred_boundaries: usize,
    pub compact_scalar_admission_receipt_unsupported: usize,
    pub compact_scalar_admission_shape_masks: [usize; 32],
    pub compact_scalar_admission_commits: usize,
    pub compact_scalar_admission_qec_commits: usize,
    pub compact_scalar_admission_qec_generic_recomputations: usize,
    pub compact_scalar_admission_qec_authority_hits: usize,
    pub compact_scalar_admission_eager_instance_endpoint_clones: usize,
    pub compact_scalar_admission_eager_allocation_bundle_clones: usize,
    pub compact_scalar_admission_eager_structural_binding_projections: usize,
    pub prepared_admission_direct_commits: usize,
    pub prepared_admission_generic_commit_controls: usize,
    pub projected_allocation_heap_indexes: usize,
    pub running_allocation_projections: usize,
    pub ownership_allocation_projections: usize,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CompactAdmissionPhaseProfile {
    pub calls: u64,
    pub operand_formation_ns: u128,
    pub qec_prefix_formation_ns: u128,
    pub resource_authority_formation_ns: u128,
    pub transaction_formation_ns: u128,
    pub receipt_proof_ns: u128,
    pub lifecycle_proof_ns: u128,
    pub ownership_proof_ns: u128,
    pub qec_proof_ns: u128,
    pub resource_chain_proof_ns: u128,
    pub event_proof_ns: u128,
    pub index_accounting_proof_ns: u128,
    pub snapshot_ns: u128,
    pub resource_commit_ns: u128,
    pub qec_commit_ns: u128,
    pub executable_commit_ns: u128,
    pub state_commit_ns: u128,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CompactAdmissionProfilePhase {
    OperandFormation,
    QecPrefixFormation,
    ResourceAuthorityFormation,
    TransactionFormation,
    ReceiptProof,
    LifecycleProof,
    OwnershipProof,
    QecProof,
    ResourceChainProof,
    EventProof,
    IndexAccountingProof,
    Snapshot,
    ResourceCommit,
    QecCommit,
    ExecutableCommit,
    StateCommit,
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct GenericDeltaPreflightShape {
    pub boundary: crate::engine_v2::BoundaryReason,
    pub diagnostic_boundaries: Vec<crate::engine_v2::BoundaryReason>,
    pub fields: Vec<&'static str>,
    pub resource_kinds: Vec<&'static str>,
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GenericDeltaPreflightMeasurement {
    pub shape: GenericDeltaPreflightShape,
    pub calls: u64,
    pub inclusive_ns: u128,
    pub minimum_ns: u128,
    pub maximum_ns: u128,
    pub delta_items: u64,
    pub maximum_delta_items: u64,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct GenericDeltaPreflightAggregate {
    calls: u64,
    inclusive_ns: u128,
    minimum_ns: u128,
    maximum_ns: u128,
    delta_items: u64,
    maximum_delta_items: u64,
}

#[cfg(test)]
pub(super) struct GenericDeltaPreflightTimer {
    shape: GenericDeltaPreflightShape,
    delta_items: u64,
    started: std::time::Instant,
}

#[cfg(test)]
thread_local! {
    static SCHEDULER_PREFLIGHT_FOOTPRINT: std::cell::Cell<SchedulerPreflightFootprint> =
        const { std::cell::Cell::new(SchedulerPreflightFootprint {
            generic_delta_preflights: 0,
            compiled_resource_advance_preflights: 0,
            prepared_completion_preflights: 0,
            prepared_completion_consumed_events: 0,
            prepared_completion_scheduled_events: 0,
            prepared_completion_scheduled_batch_timeouts: 0,
            prepared_completion_scheduled_materializations: 0,
            prepared_completion_resource_operations: 0,
            prepared_completion_qec_process_edits: 0,
            prepared_completion_qec_buffer_token_edits: 0,
            prepared_completion_qec_generic_recomputations: 0,
            prepared_completion_qec_authority_hits: 0,
            prepared_completion_structural_edits: 0,
            prepared_completion_batch_edits: 0,
            prepared_completion_ownership_edits: 0,
            prepared_completion_instance_binding_edits: 0,
            prepared_completion_accounting_trace_spans: 0,
            prepared_completion_direct_receipts: 0,
            prepared_completion_direct_commits: 0,
            prepared_completion_executable_index_plan_compilations: 0,
            prepared_materialization_preflights: 0,
            compact_materialization_preflights: 0,
            prepared_materialization_direct_commits: 0,
            compact_materialization_segments: 0,
            structural_family_preflights: 0,
            full_invariant_entries: 0,
            program_validation_entries: 0,
            event_preflight_entries: 0,
            projected_invariant_entries: 0,
            sequence_domain_entries: 0,
            event_store_visits: 0,
            instance_store_visits: 0,
            ready_store_visits: 0,
            running_store_visits: 0,
            ownership_store_visits: 0,
            resource_binding_store_visits: 0,
            instance_binding_store_visits: 0,
            instance_range_probes: 0,
            event_sequence_range_probes: 0,
            scheduler_sequence_range_probes: 0,
            public_sequence_range_probes: 0,
            scalar_claim_projection_calls: 0,
            scalar_claim_heap_projections: 0,
            scalar_claim_key_heap_indexes: 0,
            executable_index_plan_compilations: 0,
            prepared_admission_executable_index_plan_compilations: 0,
            executable_index_commit_rescans: 0,
            compact_scalar_admission_candidates: 0,
            compact_scalar_admission_internally_timed: 0,
            compact_scalar_admission_zero_duration: 0,
            compact_scalar_admission_non_admit: 0,
            compact_scalar_admission_non_service: 0,
            compact_scalar_admission_ownership_guarded: 0,
            compact_scalar_admission_batch_timeouts: 0,
            compact_scalar_admission_qec_edits: 0,
            compact_scalar_admission_structural_starts: 0,
            compact_scalar_admission_deferred_boundaries: 0,
            compact_scalar_admission_receipt_unsupported: 0,
            compact_scalar_admission_shape_masks: [0; 32],
            compact_scalar_admission_commits: 0,
            compact_scalar_admission_qec_commits: 0,
            compact_scalar_admission_qec_generic_recomputations: 0,
            compact_scalar_admission_qec_authority_hits: 0,
            compact_scalar_admission_eager_instance_endpoint_clones: 0,
            compact_scalar_admission_eager_allocation_bundle_clones: 0,
            compact_scalar_admission_eager_structural_binding_projections: 0,
            prepared_admission_direct_commits: 0,
            prepared_admission_generic_commit_controls: 0,
            projected_allocation_heap_indexes: 0,
            running_allocation_projections: 0,
            ownership_allocation_projections: 0,
        }) };
    static TRACK_SCALAR_CLAIM_PROJECTIONS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static TRACK_GENERIC_DELTA_PREFLIGHT_PROFILE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static TRACK_COMPACT_ADMISSION_PHASE_PROFILE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static COMPACT_ADMISSION_PHASE_PROFILE: std::cell::Cell<CompactAdmissionPhaseProfile> =
        const { std::cell::Cell::new(CompactAdmissionPhaseProfile {
            calls: 0,
            operand_formation_ns: 0,
            qec_prefix_formation_ns: 0,
            resource_authority_formation_ns: 0,
            transaction_formation_ns: 0,
            receipt_proof_ns: 0,
            lifecycle_proof_ns: 0,
            ownership_proof_ns: 0,
            qec_proof_ns: 0,
            resource_chain_proof_ns: 0,
            event_proof_ns: 0,
            index_accounting_proof_ns: 0,
            snapshot_ns: 0,
            resource_commit_ns: 0,
            qec_commit_ns: 0,
            executable_commit_ns: 0,
            state_commit_ns: 0,
        }) };
    static GENERIC_DELTA_PREFLIGHT_PROFILE:
        std::cell::RefCell<std::collections::BTreeMap<
            GenericDeltaPreflightShape,
            GenericDeltaPreflightAggregate,
        >> = const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
}

#[cfg(test)]
thread_local! {
    pub(super) static SCHEDULER_SIGNATURE_CALL_COUNT: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_scheduler_signature_call_count() {
    SCHEDULER_SIGNATURE_CALL_COUNT.set(0);
}

#[cfg(test)]
pub(crate) fn scheduler_signature_call_count() -> usize {
    SCHEDULER_SIGNATURE_CALL_COUNT.get()
}

#[cfg(test)]
pub(crate) fn reset_scheduler_preflight_footprint() {
    SCHEDULER_PREFLIGHT_FOOTPRINT.set(SchedulerPreflightFootprint::default());
}

#[cfg(test)]
pub(crate) fn scheduler_preflight_footprint() -> SchedulerPreflightFootprint {
    SCHEDULER_PREFLIGHT_FOOTPRINT.get()
}

#[cfg(test)]
pub(crate) fn reset_compact_admission_phase_profile() {
    COMPACT_ADMISSION_PHASE_PROFILE.set(CompactAdmissionPhaseProfile::default());
}

#[cfg(test)]
pub(crate) fn set_compact_admission_phase_profile_tracking(enabled: bool) {
    TRACK_COMPACT_ADMISSION_PHASE_PROFILE.set(enabled);
}

#[cfg(test)]
pub(crate) fn compact_admission_phase_profile() -> CompactAdmissionPhaseProfile {
    COMPACT_ADMISSION_PHASE_PROFILE.get()
}

#[cfg(test)]
pub(crate) fn begin_compact_admission_phase_profile() -> Option<std::time::Instant> {
    TRACK_COMPACT_ADMISSION_PHASE_PROFILE
        .get()
        .then(std::time::Instant::now)
}

#[cfg(test)]
pub(crate) fn finish_compact_admission_phase_profile(
    started: Option<std::time::Instant>,
    phase: CompactAdmissionProfilePhase,
) {
    let Some(started) = started else {
        return;
    };
    let elapsed_ns = started.elapsed().as_nanos();
    let mut profile = COMPACT_ADMISSION_PHASE_PROFILE.get();
    match phase {
        CompactAdmissionProfilePhase::OperandFormation => {
            profile.operand_formation_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::QecPrefixFormation => {
            profile.qec_prefix_formation_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::ResourceAuthorityFormation => {
            profile.resource_authority_formation_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::TransactionFormation => {
            profile.transaction_formation_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::ReceiptProof => {
            profile.calls += 1;
            profile.receipt_proof_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::LifecycleProof => profile.lifecycle_proof_ns += elapsed_ns,
        CompactAdmissionProfilePhase::OwnershipProof => profile.ownership_proof_ns += elapsed_ns,
        CompactAdmissionProfilePhase::QecProof => profile.qec_proof_ns += elapsed_ns,
        CompactAdmissionProfilePhase::ResourceChainProof => {
            profile.resource_chain_proof_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::EventProof => profile.event_proof_ns += elapsed_ns,
        CompactAdmissionProfilePhase::IndexAccountingProof => {
            profile.index_accounting_proof_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::Snapshot => profile.snapshot_ns += elapsed_ns,
        CompactAdmissionProfilePhase::ResourceCommit => profile.resource_commit_ns += elapsed_ns,
        CompactAdmissionProfilePhase::QecCommit => profile.qec_commit_ns += elapsed_ns,
        CompactAdmissionProfilePhase::ExecutableCommit => {
            profile.executable_commit_ns += elapsed_ns;
        }
        CompactAdmissionProfilePhase::StateCommit => profile.state_commit_ns += elapsed_ns,
    }
    COMPACT_ADMISSION_PHASE_PROFILE.set(profile);
}

#[cfg(test)]
pub(crate) fn set_scalar_claim_projection_tracking(enabled: bool) {
    TRACK_SCALAR_CLAIM_PROJECTIONS.set(enabled);
}

#[cfg(test)]
pub(crate) fn reset_generic_delta_preflight_profile() {
    TRACK_GENERIC_DELTA_PREFLIGHT_PROFILE.set(false);
    GENERIC_DELTA_PREFLIGHT_PROFILE.with_borrow_mut(std::collections::BTreeMap::clear);
}

#[cfg(test)]
pub(crate) fn set_generic_delta_preflight_profile_tracking(enabled: bool) {
    TRACK_GENERIC_DELTA_PREFLIGHT_PROFILE.set(enabled);
}

#[cfg(test)]
pub(crate) fn generic_delta_preflight_profile() -> Vec<GenericDeltaPreflightMeasurement> {
    GENERIC_DELTA_PREFLIGHT_PROFILE.with_borrow(|profile| {
        profile
            .iter()
            .map(|(shape, aggregate)| GenericDeltaPreflightMeasurement {
                shape: shape.clone(),
                calls: aggregate.calls,
                inclusive_ns: aggregate.inclusive_ns,
                minimum_ns: aggregate.minimum_ns,
                maximum_ns: aggregate.maximum_ns,
                delta_items: aggregate.delta_items,
                maximum_delta_items: aggregate.maximum_delta_items,
            })
            .collect()
    })
}

#[cfg(test)]
pub(super) fn begin_generic_delta_preflight_profile(
    delta: &crate::engine_v2::TransitionDelta,
) -> Option<GenericDeltaPreflightTimer> {
    if !TRACK_GENERIC_DELTA_PREFLIGHT_PROFILE.get() {
        return None;
    }

    let mut fields = Vec::new();
    let mut delta_items = 0_u64;
    macro_rules! record_field {
        ($name:literal, $count:expr) => {{
            let count = u64::try_from($count).unwrap_or(u64::MAX);
            if count != 0 {
                fields.push($name);
                delta_items = delta_items.saturating_add(count);
            }
        }};
    }
    record_field!("diagnostic_boundaries", delta.diagnostic_boundaries.len());
    record_field!(
        "canonical_lifecycle_spans",
        delta.canonical_lifecycle_spans.len()
    );
    record_field!(
        "scheduler_choice_authority",
        usize::from(
            delta
                .scheduler_choice_authority_steps()
                .unwrap_or(u128::MAX)
                != 0
        )
    );
    record_field!("time", usize::from(delta.time.is_some()));
    record_field!(
        "instance_frontier",
        usize::from(delta.instance_frontier.is_some())
    );
    record_field!("sequence", usize::from(delta.sequence.is_some()));
    record_field!(
        "queue_sequence",
        usize::from(delta.queue_sequence.is_some())
    );
    record_field!(
        "topology_epoch",
        usize::from(delta.topology_epoch.is_some())
    );
    record_field!("scheduled", delta.scheduled.len());
    record_field!("consumed", delta.consumed.len());
    record_field!(
        "compact_event_sequences",
        delta.compact_event_sequences.len()
    );
    record_field!("resource_operations", delta.resource_operations.len());
    record_field!("started", delta.started.len());
    record_field!("completed", delta.completed.len());
    record_field!("instances", delta.instances.len());
    record_field!("ready", delta.ready.len());
    record_field!("running", delta.running.len());
    record_field!("cursors", delta.cursors.len());
    record_field!("structural_families", delta.structural_families.len());
    record_field!("structural_fallbacks", delta.structural_fallbacks.len());
    record_field!(
        "structural_completion_tables",
        delta.structural_completion_tables.len()
    );
    record_field!("structural_recurrences", delta.structural_recurrences.len());
    record_field!("structural_lifecycles", delta.structural_lifecycles.len());
    record_field!(
        "structural_continuations",
        delta.structural_continuations.len()
    );
    record_field!(
        "structural_sticky_bindings",
        delta.structural_sticky_bindings.len()
    );
    record_field!("ownerships", delta.ownerships.len());
    record_field!("batch_formations", delta.batch_formations.len());
    record_field!(
        "batch_completion_anchors",
        delta.batch_completion_anchors.len()
    );
    record_field!(
        "batch_completion_issuances",
        delta.batch_completion_issuances.len()
    );
    record_field!(
        "batch_completion_dependencies",
        delta.batch_completion_dependencies.len()
    );
    record_field!("resource_bindings", delta.resource_bindings.len());
    record_field!("instance_bindings", delta.instance_bindings.len());
    record_field!("qec_processes", delta.qec_processes.len());
    record_field!("qec_buffer_tokens", delta.qec_buffer_tokens.len());
    record_field!(
        "accounting_elapsed",
        usize::from(delta.accounting.elapsed.raw() != 0)
    );
    record_field!(
        "accounting_stage_service",
        delta.accounting.stage_service.len()
    );
    record_field!("accounting_stage_wait", delta.accounting.stage_wait.len());
    record_field!(
        "accounting_resource_busy",
        delta.accounting.resource_busy.len()
    );
    record_field!("accounting_queue_area", delta.accounting.queue_area.len());
    record_field!(
        "accounting_active_resource_wall",
        delta.accounting.active_resource_wall.len()
    );
    record_field!(
        "accounting_base_busy_wall",
        delta.accounting.base_busy_wall.len()
    );
    record_field!("accounting_stage_count", delta.accounting.stage_count.len());
    record_field!("accounting_batch_count", delta.accounting.batch_count.len());
    record_field!("accounting_trace_spans", delta.accounting.trace_spans.len());

    let resource_kinds = delta
        .resource_operations
        .iter()
        .map(|operation| {
            if operation.advance_frontier().is_some() {
                "advance"
            } else if operation.is_preemption() {
                "preemption"
            } else if operation.is_admission() {
                "admission"
            } else if operation.is_resume() {
                "resume"
            } else if operation.is_topology() {
                "topology"
            } else if operation.is_completion() {
                "completion"
            } else if operation.is_cancellation() {
                "cancellation"
            } else if operation.is_buffer_claim() {
                "buffer_claim"
            } else {
                "other"
            }
        })
        .collect();
    let shape = GenericDeltaPreflightShape {
        boundary: delta.boundary.clone(),
        diagnostic_boundaries: delta.diagnostic_boundaries.clone(),
        fields,
        resource_kinds,
    };
    Some(GenericDeltaPreflightTimer {
        shape,
        delta_items,
        started: std::time::Instant::now(),
    })
}

#[cfg(test)]
pub(super) fn finish_generic_delta_preflight_profile(timer: Option<GenericDeltaPreflightTimer>) {
    let Some(timer) = timer else {
        return;
    };
    let elapsed_ns = timer.started.elapsed().as_nanos();
    GENERIC_DELTA_PREFLIGHT_PROFILE.with_borrow_mut(|profile| {
        let aggregate = profile.entry(timer.shape).or_default();
        aggregate.calls = aggregate.calls.saturating_add(1);
        aggregate.inclusive_ns = aggregate.inclusive_ns.saturating_add(elapsed_ns);
        aggregate.minimum_ns = if aggregate.calls == 1 {
            elapsed_ns
        } else {
            aggregate.minimum_ns.min(elapsed_ns)
        };
        aggregate.maximum_ns = aggregate.maximum_ns.max(elapsed_ns);
        aggregate.delta_items = aggregate.delta_items.saturating_add(timer.delta_items);
        aggregate.maximum_delta_items = aggregate.maximum_delta_items.max(timer.delta_items);
    });
}

#[cfg(test)]
pub(super) fn record_scalar_claim_projection() {
    if TRACK_SCALAR_CLAIM_PROJECTIONS.get() {
        record_scheduler_preflight_footprint(|footprint| {
            footprint.scalar_claim_projection_calls += 1;
        });
    }
}

#[cfg(test)]
pub(crate) fn record_scheduler_preflight_footprint(
    update: impl FnOnce(&mut SchedulerPreflightFootprint),
) {
    let mut footprint = SCHEDULER_PREFLIGHT_FOOTPRINT.get();
    update(&mut footprint);
    SCHEDULER_PREFLIGHT_FOOTPRINT.set(footprint);
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SchedulerLookupFootprint {
    pub complete_instance_scans: usize,
    pub complete_ready_scans: usize,
    pub complete_ownership_scans: usize,
    pub job_frontier_visits: usize,
    pub policy_ready_visits: usize,
    pub ready_resource_index_visits: usize,
    pub ownership_index_visits: usize,
    pub public_lane_index_visits: usize,
}

#[cfg(test)]
thread_local! {
    static SCHEDULER_LOOKUP_FOOTPRINT: std::cell::Cell<SchedulerLookupFootprint> =
        const { std::cell::Cell::new(SchedulerLookupFootprint {
            complete_instance_scans: 0,
            complete_ready_scans: 0,
            complete_ownership_scans: 0,
            job_frontier_visits: 0,
            policy_ready_visits: 0,
            ready_resource_index_visits: 0,
            ownership_index_visits: 0,
            public_lane_index_visits: 0,
        }) };
}

#[cfg(test)]
pub(crate) fn reset_scheduler_lookup_footprint() {
    SCHEDULER_LOOKUP_FOOTPRINT.set(SchedulerLookupFootprint::default());
}

#[cfg(test)]
pub(crate) fn scheduler_lookup_footprint() -> SchedulerLookupFootprint {
    SCHEDULER_LOOKUP_FOOTPRINT.get()
}

#[cfg(test)]
pub(super) fn record_scheduler_lookup_footprint(
    update: impl FnOnce(&mut SchedulerLookupFootprint),
) {
    let mut footprint = SCHEDULER_LOOKUP_FOOTPRINT.get();
    update(&mut footprint);
    SCHEDULER_LOOKUP_FOOTPRINT.set(footprint);
}

#[cfg(test)]
// Test-only dormant sentinel for detecting future accidental full instance scans.
#[allow(dead_code)]
pub(crate) fn record_complete_instance_scan() {
    record_scheduler_lookup_footprint(|footprint| footprint.complete_instance_scans += 1);
}

#[cfg(test)]
// Test-only dormant sentinel for detecting future accidental full ready-queue scans.
#[allow(dead_code)]
pub(crate) fn record_complete_ready_scan() {
    record_scheduler_lookup_footprint(|footprint| footprint.complete_ready_scans += 1);
}

#[cfg(test)]
// Test-only dormant sentinel for detecting future accidental full ownership scans.
#[allow(dead_code)]
pub(crate) fn record_complete_ownership_scan() {
    record_scheduler_lookup_footprint(|footprint| footprint.complete_ownership_scans += 1);
}

#[cfg(test)]
pub(crate) fn record_policy_ready_visits(visits: usize) {
    record_scheduler_lookup_footprint(|footprint| footprint.policy_ready_visits += visits);
}
