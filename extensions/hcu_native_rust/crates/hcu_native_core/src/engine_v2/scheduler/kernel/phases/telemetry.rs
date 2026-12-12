#[cfg(test)]
use super::{EventPayload, ScheduledEvent};

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::engine_v2) struct BoundaryExecutionPhaseMeasurement {
    pub(in crate::engine_v2) calls: u64,
    pub(in crate::engine_v2) elapsed_ns: u128,
    pub(in crate::engine_v2) allocated_bytes: u64,
    pub(in crate::engine_v2) allocation_calls: u64,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::engine_v2) struct BoundaryExecutionProfile {
    pub(in crate::engine_v2) resource_advance: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) batch_formations: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) boundary_completions: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) topology_events: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) completion_events: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_events: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_cursor_prepare: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_action: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_projection: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_reclamation: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_seal: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_reconcile: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_receipt: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_extract: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_journal_prepare: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_preflight: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_commit: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) materialization_journal_append: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) other_events: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_setup: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_setup_candidates: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_setup_qec_index: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_candidate_projection: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_candidate_operation: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_candidate_transfer: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_candidate_acquire: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_candidate_release: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_candidate_other: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_setup_population_rank: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_setup_liveness: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_setup_authority: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_selection: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_behavior_probe: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_resource_plan: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_resource_operation: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_admission_receipt: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_plan_assembly: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_selected_operands: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_compact_commit: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_immediate_completion: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) dispatch_continuation: BoundaryExecutionPhaseMeasurement,
    pub(in crate::engine_v2) accounting_events: BoundaryExecutionPhaseMeasurement,
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(in crate::engine_v2::scheduler::kernel) enum BoundaryExecutionPhase {
    ResourceAdvance,
    BatchFormations,
    BoundaryCompletions,
    TopologyEvents,
    CompletionEvents,
    MaterializationEvents,
    MaterializationCursorPrepare,
    MaterializationAction,
    MaterializationProjection,
    MaterializationReclamation,
    MaterializationSeal,
    MaterializationReconcile,
    MaterializationReceipt,
    MaterializationExtract,
    MaterializationJournalPrepare,
    MaterializationPreflight,
    MaterializationCommit,
    MaterializationJournalAppend,
    OtherEvents,
    Dispatch,
    DispatchSetup,
    DispatchSetupCandidates,
    DispatchSetupQecIndex,
    DispatchCandidateProjection,
    DispatchCandidateOperation,
    DispatchCandidateTransfer,
    DispatchCandidateAcquire,
    DispatchCandidateRelease,
    DispatchCandidateOther,
    DispatchSetupPopulationRank,
    DispatchSetupLiveness,
    DispatchSetupAuthority,
    DispatchSelection,
    DispatchBehaviorProbe,
    DispatchResourcePlan,
    DispatchResourceOperation,
    DispatchAdmissionReceipt,
    DispatchPlanAssembly,
    DispatchSelectedOperands,
    DispatchCompactCommit,
    DispatchImmediateCompletion,
    DispatchContinuation,
    AccountingEvents,
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) struct BoundaryExecutionPhaseTimer {
    phase: BoundaryExecutionPhase,
    started: std::time::Instant,
    allocation: crate::test_allocator::AllocationSnapshot,
}

#[cfg(test)]
thread_local! {
    static BOUNDARY_EXECUTION_PROFILE_ENABLED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static BOUNDARY_EXECUTION_PROFILE: std::cell::Cell<BoundaryExecutionProfile> =
        const { std::cell::Cell::new(BoundaryExecutionProfile {
            resource_advance: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            batch_formations: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            boundary_completions: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            topology_events: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            completion_events: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_events: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_cursor_prepare: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_action: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_projection: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_reclamation: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_seal: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_reconcile: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_receipt: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_extract: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_journal_prepare: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_preflight: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_commit: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            materialization_journal_append: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            other_events: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_setup: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_setup_candidates: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_setup_qec_index: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_candidate_projection: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_candidate_operation: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_candidate_transfer: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_candidate_acquire: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_candidate_release: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_candidate_other: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_setup_population_rank: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_setup_liveness: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_setup_authority: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_selection: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_behavior_probe: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_resource_plan: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_resource_operation: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_admission_receipt: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_plan_assembly: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_selected_operands: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_compact_commit: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_immediate_completion: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            dispatch_continuation: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
            accounting_events: BoundaryExecutionPhaseMeasurement {
                calls: 0,
                elapsed_ns: 0,
                allocated_bytes: 0,
                allocation_calls: 0,
            },
        }) };
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_boundary_execution_profile_tracking_for_test(enabled: bool) {
    BOUNDARY_EXECUTION_PROFILE_ENABLED.set(enabled);
}

#[cfg(test)]
pub(in crate::engine_v2) fn reset_boundary_execution_profile_for_test() {
    BOUNDARY_EXECUTION_PROFILE.set(BoundaryExecutionProfile::default());
}

#[cfg(test)]
pub(in crate::engine_v2) fn boundary_execution_profile_for_test() -> BoundaryExecutionProfile {
    BOUNDARY_EXECUTION_PROFILE.get()
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) fn begin_boundary_execution_phase(
    phase: BoundaryExecutionPhase,
) -> Option<BoundaryExecutionPhaseTimer> {
    BOUNDARY_EXECUTION_PROFILE_ENABLED
        .get()
        .then(|| BoundaryExecutionPhaseTimer {
            phase,
            started: std::time::Instant::now(),
            allocation: crate::test_allocator::snapshot(),
        })
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) fn finish_boundary_execution_phase(
    timer: Option<BoundaryExecutionPhaseTimer>,
) {
    let Some(timer) = timer else {
        return;
    };
    let elapsed_ns = timer.started.elapsed().as_nanos();
    let allocation = crate::test_allocator::snapshot().delta_since(timer.allocation);
    BOUNDARY_EXECUTION_PROFILE.with(|profile_cell| {
        let mut profile = profile_cell.get();
        let measurement = match timer.phase {
            BoundaryExecutionPhase::ResourceAdvance => &mut profile.resource_advance,
            BoundaryExecutionPhase::BatchFormations => &mut profile.batch_formations,
            BoundaryExecutionPhase::BoundaryCompletions => &mut profile.boundary_completions,
            BoundaryExecutionPhase::TopologyEvents => &mut profile.topology_events,
            BoundaryExecutionPhase::CompletionEvents => &mut profile.completion_events,
            BoundaryExecutionPhase::MaterializationEvents => &mut profile.materialization_events,
            BoundaryExecutionPhase::MaterializationCursorPrepare => {
                &mut profile.materialization_cursor_prepare
            }
            BoundaryExecutionPhase::MaterializationAction => &mut profile.materialization_action,
            BoundaryExecutionPhase::MaterializationProjection => {
                &mut profile.materialization_projection
            }
            BoundaryExecutionPhase::MaterializationReclamation => {
                &mut profile.materialization_reclamation
            }
            BoundaryExecutionPhase::MaterializationSeal => &mut profile.materialization_seal,
            BoundaryExecutionPhase::MaterializationReconcile => {
                &mut profile.materialization_reconcile
            }
            BoundaryExecutionPhase::MaterializationReceipt => &mut profile.materialization_receipt,
            BoundaryExecutionPhase::MaterializationExtract => &mut profile.materialization_extract,
            BoundaryExecutionPhase::MaterializationJournalPrepare => {
                &mut profile.materialization_journal_prepare
            }
            BoundaryExecutionPhase::MaterializationPreflight => {
                &mut profile.materialization_preflight
            }
            BoundaryExecutionPhase::MaterializationCommit => &mut profile.materialization_commit,
            BoundaryExecutionPhase::MaterializationJournalAppend => {
                &mut profile.materialization_journal_append
            }
            BoundaryExecutionPhase::OtherEvents => &mut profile.other_events,
            BoundaryExecutionPhase::Dispatch => &mut profile.dispatch,
            BoundaryExecutionPhase::DispatchSetup => &mut profile.dispatch_setup,
            BoundaryExecutionPhase::DispatchSetupCandidates => {
                &mut profile.dispatch_setup_candidates
            }
            BoundaryExecutionPhase::DispatchSetupQecIndex => &mut profile.dispatch_setup_qec_index,
            BoundaryExecutionPhase::DispatchCandidateProjection => {
                &mut profile.dispatch_candidate_projection
            }
            BoundaryExecutionPhase::DispatchCandidateOperation => {
                &mut profile.dispatch_candidate_operation
            }
            BoundaryExecutionPhase::DispatchCandidateTransfer => {
                &mut profile.dispatch_candidate_transfer
            }
            BoundaryExecutionPhase::DispatchCandidateAcquire => {
                &mut profile.dispatch_candidate_acquire
            }
            BoundaryExecutionPhase::DispatchCandidateRelease => {
                &mut profile.dispatch_candidate_release
            }
            BoundaryExecutionPhase::DispatchCandidateOther => &mut profile.dispatch_candidate_other,
            BoundaryExecutionPhase::DispatchSetupPopulationRank => {
                &mut profile.dispatch_setup_population_rank
            }
            BoundaryExecutionPhase::DispatchSetupLiveness => &mut profile.dispatch_setup_liveness,
            BoundaryExecutionPhase::DispatchSetupAuthority => &mut profile.dispatch_setup_authority,
            BoundaryExecutionPhase::DispatchSelection => &mut profile.dispatch_selection,
            BoundaryExecutionPhase::DispatchBehaviorProbe => &mut profile.dispatch_behavior_probe,
            BoundaryExecutionPhase::DispatchResourcePlan => &mut profile.dispatch_resource_plan,
            BoundaryExecutionPhase::DispatchResourceOperation => {
                &mut profile.dispatch_resource_operation
            }
            BoundaryExecutionPhase::DispatchAdmissionReceipt => {
                &mut profile.dispatch_admission_receipt
            }
            BoundaryExecutionPhase::DispatchPlanAssembly => &mut profile.dispatch_plan_assembly,
            BoundaryExecutionPhase::DispatchSelectedOperands => {
                &mut profile.dispatch_selected_operands
            }
            BoundaryExecutionPhase::DispatchCompactCommit => &mut profile.dispatch_compact_commit,
            BoundaryExecutionPhase::DispatchImmediateCompletion => {
                &mut profile.dispatch_immediate_completion
            }
            BoundaryExecutionPhase::DispatchContinuation => &mut profile.dispatch_continuation,
            BoundaryExecutionPhase::AccountingEvents => &mut profile.accounting_events,
        };
        measurement.calls = measurement
            .calls
            .checked_add(1)
            .expect("boundary execution profile call count fits u64");
        measurement.elapsed_ns = measurement
            .elapsed_ns
            .checked_add(elapsed_ns)
            .expect("boundary execution profile duration fits u128");
        measurement.allocated_bytes = measurement
            .allocated_bytes
            .checked_add(allocation.allocated_bytes)
            .expect("boundary execution profile allocation bytes fit u64");
        measurement.allocation_calls = measurement
            .allocation_calls
            .checked_add(allocation.allocation_calls)
            .expect("boundary execution profile allocation calls fit u64");
        profile_cell.set(profile);
    });
}

#[cfg(test)]
pub(super) fn event_execution_phase(event: &ScheduledEvent) -> BoundaryExecutionPhase {
    match event.payload {
        EventPayload::Complete(_) => BoundaryExecutionPhase::CompletionEvents,
        EventPayload::Materialize(_) => BoundaryExecutionPhase::MaterializationEvents,
        EventPayload::Topology(_) => BoundaryExecutionPhase::TopologyEvents,
        _ => BoundaryExecutionPhase::OtherEvents,
    }
}
