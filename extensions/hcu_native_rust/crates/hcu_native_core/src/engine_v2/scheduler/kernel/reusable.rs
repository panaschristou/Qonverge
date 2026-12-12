use super::super::state::PreparedKernelTransactionKind;
use super::super::{CompactResourceAdmission, EngineV2Error, SchedulerState, TransitionDelta};
use super::{
    admission::AdmissionOrderStorage,
    apply_completion_and_append as apply_owned_completion_and_append,
    apply_materialization_and_append as apply_owned_materialization_and_append,
    apply_prepared_and_append as apply_owned_admission_and_append, has_effects,
    prepared_admission_invariant, prepared_completion_path, prepared_kernel_transaction_invariant,
    prepared_materialization_receipt, BoundaryJournal, CompactCompletionFrame,
    CompactCompletionInstanceEndpoint, CompactCompletionRunningEndpoint,
    CompactCompletionTransaction, CompactMaterializationFrame, CompactMaterializationTransaction,
    PreparedAdmissionReceipt, PreparedCompletionPath,
};
use crate::engine_v2::accounting::CompletedRecordAccounting;
use crate::engine_v2::ir::MaterializationAction;
use crate::engine_v2::qec::PreparedQecProcessEdit;

#[cfg(test)]
use super::phases::{
    begin_boundary_execution_phase, finish_boundary_execution_phase, BoundaryExecutionPhase,
};
#[cfg(test)]
use super::{record_journal_commit, JournalCommitKind};

#[cfg(test)]
thread_local! {
    static ADMISSION_CONTROL: std::cell::Cell<bool> = std::cell::Cell::new(
        std::env::var_os("HYBRIDQC_TEST_REUSABLE_ADMISSION_CONTROL")
            .is_some_and(|value| value == "1"),
    );
    static COMPLETION_CONTROL: std::cell::Cell<bool> = std::cell::Cell::new(
        std::env::var_os("HYBRIDQC_TEST_REUSABLE_COMPLETION_CONTROL")
            .is_some_and(|value| value == "1"),
    );
    static QEC_COMPLETION_AUTHORITY_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static MATERIALIZATION_ACTION_REUSE_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[derive(Debug, Default)]
pub(in crate::engine_v2) struct ReusableKernelExecution {
    pub(super) admission_intents: super::admission::AdmissionIntentCache,
    pub(super) admission_order: AdmissionOrderStorage,
    pub(super) compact_resource_admissions: Vec<CompactResourceAdmission>,
    pub(super) admission: TransitionDelta,
    pub(super) boundary: TransitionDelta,
    pub(super) completion: TransitionDelta,
    pub(super) completion_instance: Option<CompactCompletionInstanceEndpoint>,
    pub(super) completion_running: Option<CompactCompletionRunningEndpoint>,
    pub(super) completion_accounting: Option<CompletedRecordAccounting>,
    pub(super) completion_qec_process: Option<PreparedQecProcessEdit>,
    pub(super) compact_completion: CompactCompletionFrame,
    pub(super) materialization: TransitionDelta,
    pub(super) materialization_action: MaterializationAction,
    pub(super) compact_materialization: CompactMaterializationFrame,
}

impl ReusableKernelExecution {
    #[cfg(test)]
    pub(in crate::engine_v2) fn set_admission_control_for_test(enabled: bool) {
        ADMISSION_CONTROL.with(|control| control.set(enabled));
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn set_completion_control_for_test(enabled: bool) {
        COMPLETION_CONTROL.with(|control| control.set(enabled));
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn set_qec_completion_authority_control_for_test(enabled: bool) {
        QEC_COMPLETION_AUTHORITY_CONTROL.with(|control| control.set(enabled));
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn set_materialization_action_reuse_control_for_test(enabled: bool) {
        MATERIALIZATION_ACTION_REUSE_CONTROL.with(|control| control.set(enabled));
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn set_sealed_completion_receipt_control_for_test(enabled: bool) {
        super::set_sealed_completion_receipt_control_for_test(enabled);
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn set_admission_liveness_control_for_test(enabled: bool) {
        super::admission::set_compact_admission_liveness_control_for_test(enabled);
    }

    #[cfg(test)]
    pub(super) fn admission_storage_identity_for_test(&self) -> [(usize, usize); 7] {
        [
            (
                self.admission.diagnostic_boundaries.as_ptr() as usize,
                self.admission.diagnostic_boundaries.capacity(),
            ),
            (
                self.admission.scheduled.as_ptr() as usize,
                self.admission.scheduled.capacity(),
            ),
            (
                self.admission.resource_operations.as_ptr() as usize,
                self.admission.resource_operations.capacity(),
            ),
            (
                self.admission.started.as_ptr() as usize,
                self.admission.started.capacity(),
            ),
            (
                self.admission.instances.as_ptr() as usize,
                self.admission.instances.capacity(),
            ),
            (
                self.admission.ready.as_ptr() as usize,
                self.admission.ready.capacity(),
            ),
            (
                self.admission.running.as_ptr() as usize,
                self.admission.running.capacity(),
            ),
        ]
    }

    #[cfg(test)]
    pub(super) fn completion_storage_identity_for_test(&self) -> [(usize, usize); 6] {
        [
            (
                self.completion.diagnostic_boundaries.as_ptr() as usize,
                self.completion.diagnostic_boundaries.capacity(),
            ),
            (
                self.completion.consumed.as_ptr() as usize,
                self.completion.consumed.capacity(),
            ),
            (
                self.completion.resource_operations.as_ptr() as usize,
                self.completion.resource_operations.capacity(),
            ),
            (
                self.completion.completed.as_ptr() as usize,
                self.completion.completed.capacity(),
            ),
            (
                self.completion.instances.as_ptr() as usize,
                self.completion.instances.capacity(),
            ),
            (
                self.completion.running.as_ptr() as usize,
                self.completion.running.capacity(),
            ),
        ]
    }

    #[cfg(test)]
    pub(super) fn materialization_storage_identity_for_test(&self) -> [(usize, usize); 5] {
        [
            (
                self.materialization.diagnostic_boundaries.as_ptr() as usize,
                self.materialization.diagnostic_boundaries.capacity(),
            ),
            (
                self.materialization.consumed.as_ptr() as usize,
                self.materialization.consumed.capacity(),
            ),
            (
                self.materialization.instances.as_ptr() as usize,
                self.materialization.instances.capacity(),
            ),
            (
                self.materialization.ready.as_ptr() as usize,
                self.materialization.ready.capacity(),
            ),
            (
                self.materialization.cursors.as_ptr() as usize,
                self.materialization.cursors.capacity(),
            ),
        ]
    }

    #[cfg(test)]
    pub(super) fn materialization_action_storage_identity_for_test(&self) -> [(usize, usize); 3] {
        [
            (
                self.materialization_action.instances.as_ptr() as usize,
                self.materialization_action.instances.capacity(),
            ),
            (
                self.materialization_action.chunks.as_ptr() as usize,
                self.materialization_action.chunks.capacity(),
            ),
            (
                self.materialization_action.exact_fallbacks.as_ptr() as usize,
                self.materialization_action.exact_fallbacks.capacity(),
            ),
        ]
    }

    #[cfg(test)]
    pub(super) fn boundary_storage_identity_for_test(&self) -> [(usize, usize); 7] {
        [
            (
                self.boundary.diagnostic_boundaries.as_ptr() as usize,
                self.boundary.diagnostic_boundaries.capacity(),
            ),
            (
                self.boundary.canonical_lifecycle_spans.as_ptr() as usize,
                self.boundary.canonical_lifecycle_spans.capacity(),
            ),
            (
                self.boundary.resource_operations.as_ptr() as usize,
                self.boundary.resource_operations.capacity(),
            ),
            (
                self.boundary.consumed.as_ptr() as usize,
                self.boundary.consumed.capacity(),
            ),
            (
                self.boundary.instances.as_ptr() as usize,
                self.boundary.instances.capacity(),
            ),
            (
                self.boundary.ready.as_ptr() as usize,
                self.boundary.ready.capacity(),
            ),
            (
                self.boundary.cursors.as_ptr() as usize,
                self.boundary.cursors.capacity(),
            ),
        ]
    }
}

pub(super) fn apply_admission_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: &mut TransitionDelta,
    receipt: PreparedAdmissionReceipt,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    if admission_control_enabled() {
        let owned = std::mem::take(delta);
        return apply_owned_admission_and_append(state, journal, receipt.seal(owned)?);
    }
    if journal.is_empty() {
        let owned = std::mem::take(delta);
        return apply_owned_admission_and_append(state, journal, receipt.seal(owned)?);
    }
    let receipt = receipt.seal_reusing(delta)?;
    if !has_effects(delta) {
        return Err(prepared_admission_invariant(
            "prepared admission delta has no effects",
        ));
    }
    let token = journal.prepare_append(delta)?;
    state.apply_prepared_admission(delta, receipt)?;
    journal.append_reusing(delta, token);
    #[cfg(test)]
    record_journal_commit(JournalCommitKind::Prepared, true);
    Ok(())
}

pub(super) fn apply_completion_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: &mut TransitionDelta,
    completion_instance: &mut Option<CompactCompletionInstanceEndpoint>,
    completion_running: &mut Option<CompactCompletionRunningEndpoint>,
    completion_accounting: &mut Option<CompletedRecordAccounting>,
    completion_qec_process: &mut Option<PreparedQecProcessEdit>,
    compact: &mut CompactCompletionFrame,
) -> Result<(), EngineV2Error> {
    state.reconcile_batch_timeout_tokens(delta)?;
    #[cfg(test)]
    if journal.compact_completion_instance_control_enabled() {
        materialize_planned_completion_instance(state, delta, completion_instance)?;
    }
    #[cfg(test)]
    if completion_control_enabled() {
        materialize_planned_completion_authority(
            state,
            delta,
            completion_instance,
            completion_running,
            completion_accounting,
            completion_qec_process,
        )?;
        let owned = std::mem::take(delta);
        return apply_owned_completion_and_append(state, journal, owned);
    }
    if journal.is_empty() {
        materialize_planned_completion_authority(
            state,
            delta,
            completion_instance,
            completion_running,
            completion_accounting,
            completion_qec_process,
        )?;
        let owned = std::mem::take(delta);
        return apply_owned_completion_and_append(state, journal, owned);
    }
    let Some(path) = prepared_completion_path(
        state,
        delta,
        completion_instance.as_ref(),
        completion_running.as_ref(),
    ) else {
        materialize_planned_completion_authority(
            state,
            delta,
            completion_instance,
            completion_running,
            completion_accounting,
            completion_qec_process,
        )?;
        let owned = std::mem::take(delta);
        return apply_owned_completion_and_append(state, journal, owned);
    };
    if !has_effects(delta) {
        return Err(prepared_kernel_transaction_invariant(
            "prepared completion delta has no effects",
        ));
    }
    if let PreparedCompletionPath::Sealed(receipt) = path {
        if journal.supports_compact_completion() {
            journal.acquire_compact_completion_storage(compact)?;
            if let Err(error) = CompactCompletionFrame::take_from_reusing_delta(
                delta,
                &receipt,
                completion_instance,
                completion_running,
                completion_accounting,
                completion_qec_process,
                compact,
            ) {
                compact.reset_reusing_storage();
                return Err(error);
            }
            if let Err(error) = journal.prepare_compact_completion(compact) {
                compact.reset_reusing_storage();
                return Err(error);
            }
            let commit =
                match state.prepare_planner_issued_compact_completion_commit(compact, &receipt) {
                    Ok(commit) => commit,
                    Err(error) => {
                        compact.reset_reusing_storage();
                        return Err(error);
                    }
                };
            if let Err(error) = state.apply_compact_completion(CompactCompletionTransaction {
                frame: compact,
                commit,
            }) {
                compact.reset_reusing_storage();
                return Err(error);
            }
            journal.append_compact_completion(compact);
            #[cfg(test)]
            record_journal_commit(JournalCommitKind::Prepared, true);
            return Ok(());
        }
        materialize_planned_completion_authority(
            state,
            delta,
            completion_instance,
            completion_running,
            completion_accounting,
            completion_qec_process,
        )?;
        let commit = state.prepare_sealed_completion_commit(delta, &receipt)?;
        let token = journal.prepare_append(delta)?;
        state.apply_prepared_kernel_transaction(delta, commit)?;
        journal.append_reusing(delta, token);
        #[cfg(test)]
        record_journal_commit(JournalCommitKind::Prepared, true);
        return Ok(());
    }
    materialize_planned_completion_authority(
        state,
        delta,
        completion_instance,
        completion_running,
        completion_accounting,
        completion_qec_process,
    )?;
    let commit = state
        .prepare_kernel_transaction_commit(delta, PreparedKernelTransactionKind::Completion)?;
    let token = journal.prepare_append(delta)?;
    state.apply_prepared_kernel_transaction(delta, commit)?;
    journal.append_reusing(delta, token);
    #[cfg(test)]
    record_journal_commit(JournalCommitKind::Prepared, true);
    Ok(())
}

fn materialize_planned_completion_authority(
    state: &SchedulerState,
    delta: &mut TransitionDelta,
    completion_instance: &mut Option<CompactCompletionInstanceEndpoint>,
    completion_running: &mut Option<CompactCompletionRunningEndpoint>,
    completion_accounting: &mut Option<CompletedRecordAccounting>,
    completion_qec_process: &mut Option<PreparedQecProcessEdit>,
) -> Result<(), EngineV2Error> {
    materialize_planned_completion_instance(state, delta, completion_instance)?;
    if let Some(running) = completion_running.take() {
        if !delta.running.is_empty() {
            return Err(prepared_kernel_transaction_invariant(
                "completion planner produced both compact and rich running authority",
            ));
        }
        delta.running.push(running.materialize_edit(state)?);
    }
    if let Some(completed) = completion_accounting.take() {
        if delta.accounting != Default::default() {
            return Err(prepared_kernel_transaction_invariant(
                "completion planner produced both compact and rich accounting authority",
            ));
        }
        delta.accounting = completed.materialize_delta();
    }
    if let Some(prepared) = completion_qec_process.take() {
        if !delta.qec_processes.is_empty() {
            return Err(prepared_kernel_transaction_invariant(
                "completion planner produced both opaque and rich QEC authority",
            ));
        }
        delta.qec_processes.push(prepared.into_edit());
    }
    Ok(())
}

fn materialize_planned_completion_instance(
    state: &SchedulerState,
    delta: &mut TransitionDelta,
    completion_instance: &mut Option<CompactCompletionInstanceEndpoint>,
) -> Result<(), EngineV2Error> {
    if let Some(instance) = completion_instance.take() {
        if !delta.instances.is_empty() {
            return Err(prepared_kernel_transaction_invariant(
                "completion planner produced both compact and rich runtime-instance authority",
            ));
        }
        delta.instances.push(instance.materialize_edit(state)?);
    }
    Ok(())
}

pub(super) fn apply_materialization_and_append(
    state: &mut SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    delta: &mut TransitionDelta,
    compact: &mut CompactMaterializationFrame,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    let materialization_reconcile =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationReconcile);
    state.reconcile_batch_timeout_tokens(delta)?;
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_reconcile);
    #[cfg(test)]
    if materialization_control_enabled() {
        let owned = std::mem::take(delta);
        return apply_owned_materialization_and_append(state, journal, owned);
    }
    if journal.is_empty() {
        let owned = std::mem::take(delta);
        return apply_owned_materialization_and_append(state, journal, owned);
    }
    #[cfg(test)]
    let materialization_receipt =
        begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationReceipt);
    let receipt = prepared_materialization_receipt(state, delta);
    #[cfg(test)]
    finish_boundary_execution_phase(materialization_receipt);
    let Some(receipt) = receipt else {
        let owned = std::mem::take(delta);
        return apply_owned_materialization_and_append(state, journal, owned);
    };
    if !has_effects(delta) {
        return Err(prepared_kernel_transaction_invariant(
            "prepared materialization delta has no effects",
        ));
    }
    if journal.supports_compact_materialization() {
        #[cfg(test)]
        let materialization_extract =
            begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationExtract);
        journal.acquire_compact_materialization_storage(compact)?;
        if let Err(error) =
            CompactMaterializationFrame::take_from_reusing_delta(delta, receipt, compact)
        {
            compact.reset_reusing_storage();
            return Err(error);
        }
        #[cfg(test)]
        finish_boundary_execution_phase(materialization_extract);

        #[cfg(test)]
        let materialization_journal_prepare =
            begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationJournalPrepare);
        if let Err(error) = journal.prepare_compact_materialization() {
            compact.reset_reusing_storage();
            return Err(error);
        }
        #[cfg(test)]
        finish_boundary_execution_phase(materialization_journal_prepare);

        #[cfg(test)]
        let materialization_preflight =
            begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationPreflight);
        let commit =
            match state.prepare_planner_issued_compact_materialization_commit(compact, receipt) {
                Ok(commit) => commit,
                Err(error) => {
                    compact.reset_reusing_storage();
                    return Err(error);
                }
            };
        #[cfg(test)]
        finish_boundary_execution_phase(materialization_preflight);

        #[cfg(test)]
        let materialization_commit =
            begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationCommit);
        if let Err(error) = state.apply_compact_materialization(CompactMaterializationTransaction {
            frame: compact,
            commit,
        }) {
            compact.reset_reusing_storage();
            return Err(error);
        }
        #[cfg(test)]
        finish_boundary_execution_phase(materialization_commit);

        #[cfg(test)]
        let materialization_journal_append =
            begin_boundary_execution_phase(BoundaryExecutionPhase::MaterializationJournalAppend);
        journal.append_compact_materialization(compact);
        #[cfg(test)]
        finish_boundary_execution_phase(materialization_journal_append);
        #[cfg(test)]
        record_journal_commit(JournalCommitKind::Prepared, true);
        return Ok(());
    }
    let commit = state
        .prepare_kernel_transaction_commit(delta, PreparedKernelTransactionKind::Materialization)?;
    let token = journal.prepare_append(delta)?;
    state.apply_prepared_kernel_transaction(delta, commit)?;
    journal.append_reusing(delta, token);
    #[cfg(test)]
    record_journal_commit(JournalCommitKind::Prepared, true);
    Ok(())
}

#[cfg(test)]
pub(super) fn boundary_control_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_REUSABLE_BOUNDARY_CONTROL")
            .is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
fn admission_control_enabled() -> bool {
    ADMISSION_CONTROL.with(std::cell::Cell::get)
}

#[cfg(test)]
fn completion_control_enabled() -> bool {
    COMPLETION_CONTROL.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn qec_completion_authority_control_enabled() -> bool {
    QEC_COMPLETION_AUTHORITY_CONTROL.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn materialization_action_reuse_control_enabled() -> bool {
    MATERIALIZATION_ACTION_REUSE_CONTROL.with(std::cell::Cell::get)
}

#[cfg(test)]
fn materialization_control_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_REUSABLE_MATERIALIZATION_CONTROL")
            .is_some_and(|value| value == "1")
    })
}
