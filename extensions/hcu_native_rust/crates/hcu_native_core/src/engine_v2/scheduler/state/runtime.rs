mod admission;
mod resource_advance;
#[cfg(test)]
mod test_support;

use super::{
    executable_index_invariant, BatchCompletionAnchorStore,
    BatchCompletionDependencyStore, BatchCompletionIssuanceStore, BatchFormationStore, CursorStore,
    EngineV2Error, EventFrontier, InstanceId, InstanceStatus, InstanceStore, JobId, LogicalOpId,
    OwnershipRecord, OwnershipStore, PlanningAuthority,
    PreparedAdmissionReceipt, PreparedKernelCommit, PreparedKernelExecutor,
    ProgramReachabilityCache, QueueIdentity, ReadyStore, ResourceId, RunningStore,
    SchedulerChoiceFrontierAuthority, SchedulerState, TemplateId, Tick, TraceSink, TransitionDelta,
    ValueChange,
};
#[cfg(test)]
use super::{
    generic_prepared_admission_executable_index_control_enabled, record_scheduler_lookup_footprint,
    record_scheduler_preflight_footprint, BTreeSet, PreflightedStateDelta,
};
use crate::engine_v2::scheduler::kernel::{
    CompactCompletionTransaction, CompactMaterializationTransaction,
};
#[cfg(test)]
use test_support::{
    legacy_ownership_presence_control_enabled, production_commit_ablation_enabled, CheckedTapePlan,
    PreflightedKernelCommitProfile, PreflightedKernelDeltaForTest,
};

impl SchedulerState {
    pub(in crate::engine_v2) fn validate_program_if_changed(
        &mut self,
    ) -> Result<(), EngineV2Error> {
        let revision = self.program.revision();
        if self.validated_program_revision == Some(revision)
            && self
                .validated_program_reachability
                .as_ref()
                .is_some_and(|cache| cache.is_for_revision(revision))
        {
            return Ok(());
        }
        self.program.validate()?;
        let reachability = ProgramReachabilityCache::build(&self.program)?;
        self.validated_program_reachability = Some(reachability);
        self.validated_program_revision = Some(revision);
        Ok(())
    }

    pub fn planning_authority(&self) -> &PlanningAuthority {
        &self.planning_authority
    }

    pub(crate) fn preflight_planned_delta(
        &self,
        delta: &TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        self.preflight_delta(delta, true).map(|_| ())
    }

    pub fn register_dqc_cohort_resource(
        &mut self,
        device: ResourceId,
        cohort: ResourceId,
    ) -> Result<(), EngineV2Error> {
        if self.resources.cohort_resource(device)? != cohort {
            return Err(EngineV2Error::ModelValidation(format!(
                "resource {} is not the canonical cohort arbiter for DQC {}",
                cohort.0, device.0
            )));
        }
        Ok(())
    }

    pub fn advance_to(&mut self, target: Tick) -> Result<(), EngineV2Error> {
        target.checked_duration_since(self.now)?;
        let operation = self.resources.plan_advance_to(target)?;
        self.resources.apply_bundle_operation(&operation)?;
        self.now = target;
        self.scheduler_choice_frontier.advance();
        Ok(())
    }

    pub(crate) fn scheduler_choice_frontier_authority(&self) -> SchedulerChoiceFrontierAuthority {
        self.scheduler_choice_frontier.authority()
    }

    pub(crate) const fn scheduler_choice_frontier_generation(&self) -> u128 {
        self.scheduler_choice_frontier.generation()
    }

    pub(crate) fn scheduler_choice_frontier_matches(
        &self,
        authority: &SchedulerChoiceFrontierAuthority,
        generation: u128,
    ) -> bool {
        self.scheduler_choice_frontier
            .matches(authority, generation)
    }

    pub(super) fn scheduler_choice_authority_edit(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<ValueChange<u128>, EngineV2Error> {
        self.scheduler_choice_frontier
            .edit(delta.scheduler_choice_authority_steps()?, applying)
    }

    /// Applies an externally supplied administrative delta through exhaustive state auditing.
    /// Kernel execution uses the bounded, prepared path below after producing the delta itself.
    pub fn apply_delta(&mut self, delta: &TransitionDelta) -> Result<(), EngineV2Error> {
        let preflighted = self.preflight_delta(delta, true)?;
        #[cfg(test)]
        let dense_plan = self.prepare_dense_shadow_plan(delta, true)?;
        let (trace_plan, scalar_commit) = preflighted.into_parts(true);
        self.trace.commit_plan(trace_plan);
        self.accounting.commit_apply(&delta.accounting);
        self.commit_preflighted_delta(delta, true, true, scalar_commit);
        #[cfg(test)]
        self.commit_dense_shadow_plan(delta, true, dense_plan);
        Ok(())
    }

    pub(in crate::engine_v2) fn apply_prepared_admission(
        &mut self,
        delta: &TransitionDelta,
        receipt: PreparedAdmissionReceipt,
    ) -> Result<(), EngineV2Error> {
        let operation_index = receipt.validate(self, delta)?;
        let preflighted =
            self.preflight_prepared_admission_delta(delta, &receipt, operation_index)?;
        receipt.validate_scheduler_choice(self)?;
        #[cfg(test)]
        let dense_plan = if production_commit_ablation_enabled() {
            None
        } else {
            Some(self.validate_typed_shadow_delta(delta, true)?)
        };
        if delta.resource_operations.len() == 1 {
            self.resources.commit_sealed_preflighted_bundle_operation(
                receipt.operation_for_commit(delta, operation_index),
            )?;
        } else {
            self.resources
                .commit_prepared_bundle_operation_chain(&delta.resource_operations)?;
        }
        let (trace_plan, scalar_commit) = preflighted.into_parts(true);
        self.trace.commit_plan(trace_plan);
        self.accounting.commit_apply(&delta.accounting);
        let scalar_commit =
            scalar_commit.expect("prepared admission preflight always returns scalar state");
        #[cfg(test)]
        if generic_prepared_admission_executable_index_control_enabled() {
            record_scheduler_preflight_footprint(|footprint| {
                footprint.prepared_admission_generic_commit_controls += 1;
            });
            self.commit_preflighted_delta(delta, true, false, Some(scalar_commit));
        } else {
            record_scheduler_preflight_footprint(|footprint| {
                footprint.prepared_admission_direct_commits += 1;
            });
            self.commit_preflighted_prepared_admission_delta(delta, scalar_commit);
        }
        #[cfg(not(test))]
        self.commit_preflighted_prepared_admission_delta(delta, scalar_commit);
        #[cfg(test)]
        if let Some(dense_plan) = dense_plan {
            self.commit_dense_shadow_plan(delta, true, dense_plan);
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn apply_compact_completion(
        &mut self,
        transaction: CompactCompletionTransaction<'_>,
    ) -> Result<(), EngineV2Error> {
        let CompactCompletionTransaction { frame, commit } = transaction;
        commit.validate(self)?;
        let planner_issued = matches!(
            commit.executor,
            PreparedKernelExecutor::PlannerIssuedCompletion
        );
        #[cfg(test)]
        let dense_plan = if production_commit_ablation_enabled() {
            None
        } else {
            let delta = frame.materialize_delta(self)?;
            let plan = self.validate_typed_shadow_delta(&delta, true)?;
            Some((delta, plan))
        };
        if !frame.resource_operations.is_empty() {
            if planner_issued {
                self.resources
                    .commit_planner_issued_resource_chain(&frame.resource_operations)?;
            } else {
                self.resources
                    .commit_prepared_bundle_operation_chain(&frame.resource_operations)?;
            }
        }
        let (preflighted, executor) = commit.into_parts();
        let (trace_plan, scalar_commit) = preflighted.into_parts(true);
        self.trace.commit_plan(trace_plan);
        if let Some(completed) = frame.completed_record.as_ref() {
            self.accounting.commit_completed_record(completed, true);
        }
        match executor {
            PreparedKernelExecutor::SealedCompletion
            | PreparedKernelExecutor::PlannerIssuedCompletion => {
                self.commit_preflighted_compact_completion_frame(
                    frame,
                    scalar_commit.expect("sealed completion preflight always returns scalar state"),
                );
            }
            PreparedKernelExecutor::Generic | PreparedKernelExecutor::SealedMaterialization => {
                return Err(super::delta_invariant(
                    "compact completion received a generic prepared executor",
                ));
            }
        }
        #[cfg(test)]
        if let Some((delta, dense_plan)) = dense_plan {
            self.commit_dense_shadow_plan(&delta, true, dense_plan);
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn apply_compact_materialization(
        &mut self,
        transaction: CompactMaterializationTransaction<'_>,
    ) -> Result<(), EngineV2Error> {
        let CompactMaterializationTransaction { frame, commit } = transaction;
        commit.validate(self)?;
        #[cfg(test)]
        let dense_plan = if production_commit_ablation_enabled() {
            None
        } else {
            let delta = frame.materialize_delta();
            let plan = self.validate_typed_shadow_delta(&delta, true)?;
            Some((delta, plan))
        };
        let (preflighted, executor) = commit.into_parts();
        let (trace_plan, scalar_commit) = preflighted.into_parts(true);
        self.trace.commit_plan(trace_plan);
        match executor {
            PreparedKernelExecutor::SealedMaterialization => {
                self.commit_preflighted_compact_materialization_frame(
                    frame,
                    scalar_commit
                        .expect("sealed materialization preflight always returns scalar state"),
                );
            }
            PreparedKernelExecutor::Generic
            | PreparedKernelExecutor::SealedCompletion
            | PreparedKernelExecutor::PlannerIssuedCompletion => {
                return Err(super::delta_invariant(
                    "compact materialization received a non-materialization prepared executor",
                ));
            }
        }
        #[cfg(test)]
        if let Some((delta, dense_plan)) = dense_plan {
            self.commit_dense_shadow_plan(&delta, true, dense_plan);
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler) fn apply_prepared_kernel_transaction(
        &mut self,
        delta: &TransitionDelta,
        prepared: PreparedKernelCommit,
    ) -> Result<(), EngineV2Error> {
        prepared.validate(self)?;
        #[cfg(test)]
        let dense_plan = if production_commit_ablation_enabled() {
            None
        } else {
            Some(self.validate_typed_shadow_delta(delta, true)?)
        };
        if !delta.resource_operations.is_empty() {
            self.resources
                .commit_prepared_bundle_operation_chain(&delta.resource_operations)?;
        }
        let (preflighted, executor) = prepared.into_parts();
        let (trace_plan, scalar_commit) = preflighted.into_parts(true);
        self.trace.commit_plan(trace_plan);
        if delta.accounting != Default::default() {
            self.accounting.commit_apply(&delta.accounting);
        }
        match executor {
            PreparedKernelExecutor::Generic => {
                self.commit_preflighted_delta(delta, true, false, scalar_commit);
            }
            PreparedKernelExecutor::SealedCompletion
            | PreparedKernelExecutor::PlannerIssuedCompletion => {
                self.commit_preflighted_sealed_completion_delta(
                    delta,
                    scalar_commit.expect("sealed completion preflight always returns scalar state"),
                );
            }
            PreparedKernelExecutor::SealedMaterialization => {
                self.commit_preflighted_sealed_materialization_delta(
                    delta,
                    scalar_commit
                        .expect("sealed materialization preflight always returns scalar state"),
                );
            }
        }
        #[cfg(test)]
        if let Some(dense_plan) = dense_plan {
            self.commit_dense_shadow_plan(delta, true, dense_plan);
        }
        Ok(())
    }

    /// Applies a kernel-produced delta using touched-state preflight only.
    ///
    /// Indexed canonical stores are crate-private so this path can rely on the commit funnel as
    /// their sole mutation authority instead of rescanning all resident state at every boundary.
    pub(in crate::engine_v2) fn apply_kernel_planned_delta(
        &mut self,
        delta: &TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        let preflighted = self.preflight_kernel_planned_delta(delta)?;
        #[cfg(test)]
        {
            if !production_commit_ablation_enabled() {
                let checked = self.preflight_checked_tape(delta, true, preflighted)?;
                return self.apply_checked_tape(delta, checked);
            }
        }
        let (trace_plan, scalar_commit) = preflighted.into_parts(true);
        self.resources
            .commit_prepared_bundle_operation_chain(&delta.resource_operations)?;
        self.trace.commit_plan(trace_plan);
        self.accounting.commit_apply(&delta.accounting);
        self.commit_preflighted_delta(delta, true, false, scalar_commit);
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn preflight_kernel_delta_for_test(
        &self,
        delta: &TransitionDelta,
    ) -> Result<PreflightedKernelDeltaForTest, EngineV2Error> {
        self.preflight_kernel_planned_delta(delta)
            .map(PreflightedKernelDeltaForTest)
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn commit_preflighted_kernel_delta_for_test(
        &mut self,
        delta: &TransitionDelta,
        preflighted: PreflightedKernelDeltaForTest,
    ) -> Result<PreflightedKernelCommitProfile, EngineV2Error> {
        let resources_allocation_before = crate::test_allocator::snapshot();
        let resources_started = std::time::Instant::now();
        self.resources
            .commit_prepared_bundle_operation_chain(&delta.resource_operations)?;
        let resources_ns = resources_started.elapsed().as_nanos();
        let resources_allocation =
            crate::test_allocator::snapshot().delta_since(resources_allocation_before);
        let (trace_plan, scalar_commit) = preflighted.0.into_parts(true);
        let trace_allocation_before = crate::test_allocator::snapshot();
        let trace_started = std::time::Instant::now();
        self.trace.commit_plan(trace_plan);
        let trace_ns = trace_started.elapsed().as_nanos();
        let trace_allocation =
            crate::test_allocator::snapshot().delta_since(trace_allocation_before);
        let accounting_allocation_before = crate::test_allocator::snapshot();
        let accounting_started = std::time::Instant::now();
        self.accounting.commit_apply(&delta.accounting);
        let accounting_ns = accounting_started.elapsed().as_nanos();
        let accounting_allocation =
            crate::test_allocator::snapshot().delta_since(accounting_allocation_before);
        let state_allocation_before = crate::test_allocator::snapshot();
        let state_started = std::time::Instant::now();
        self.commit_preflighted_delta(delta, true, false, scalar_commit);
        let state_ns = state_started.elapsed().as_nanos();
        let state_allocation =
            crate::test_allocator::snapshot().delta_since(state_allocation_before);
        Ok((
            [resources_ns, trace_ns, accounting_ns, state_ns],
            [
                resources_allocation.allocated_bytes,
                trace_allocation.allocated_bytes,
                accounting_allocation.allocated_bytes,
                state_allocation.allocated_bytes,
            ],
            [
                resources_allocation.allocation_calls,
                trace_allocation.allocation_calls,
                accounting_allocation.allocation_calls,
                state_allocation.allocation_calls,
            ],
        ))
    }

    #[cfg(test)]
    fn preflight_checked_tape(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        state_delta: PreflightedStateDelta,
    ) -> Result<CheckedTapePlan, EngineV2Error> {
        let dense_plan = self.validate_typed_shadow_delta(delta, applying)?;
        Ok(CheckedTapePlan {
            state_delta,
            dense_plan,
        })
    }

    #[cfg(test)]
    fn apply_checked_tape(
        &mut self,
        delta: &TransitionDelta,
        checked: CheckedTapePlan,
    ) -> Result<(), EngineV2Error> {
        let (trace_plan, scalar_commit) = checked.state_delta.into_parts(true);
        // This is the only fallible commit operation, and it is itself atomic.
        // Every scheduler, accounting, trace, and dense mutation remains after it.
        self.resources
            .commit_prepared_bundle_operation_chain(&delta.resource_operations)?;
        self.trace.commit_plan(trace_plan);
        self.accounting.commit_apply(&delta.accounting);
        self.commit_preflighted_delta(delta, true, false, scalar_commit);
        self.commit_dense_shadow_plan(delta, true, checked.dense_plan);
        Ok(())
    }

    #[cfg(test)]
    fn validate_typed_shadow_delta(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<crate::engine_v2::scheduler::executor::DenseDeltaPlan, EngineV2Error> {
        use crate::engine_v2::foundation::performance_instrumentation::{
            ccee_shadow_timing_enabled, record_ccee_shadow_timing,
        };

        let performance_footprint =
            crate::engine_v2::foundation::performance_instrumentation::performance_footprint();
        let batch_validation_footprint =
            crate::engine_v2::resource::exchange_batch_validation_footprint(None);
        let capture_timing = ccee_shadow_timing_enabled();
        let mut executor = std::mem::take(&mut self.kernel_executor);
        let result = (|| {
            let lowering_started = capture_timing.then(std::time::Instant::now);
            let dense_plan = self.prepare_dense_shadow_plan(delta, applying)?;
            let tape = executor.compile_shadow_tape(delta);
            if let Some(started) = lowering_started {
                record_ccee_shadow_timing(true, started.elapsed().as_nanos());
            }
            let tape = tape?;
            let checking_started = capture_timing.then(std::time::Instant::now);
            let mut indexes = std::mem::take(&mut self.dense_indexes);
            let checked = crate::engine_v2::scheduler::executor::validate_shadow_tape_with_dense(
                self,
                delta,
                tape,
                &mut indexes,
                &self.dense_columns,
                &dense_plan,
                applying,
            );
            self.dense_indexes = indexes;
            if let Some(started) = checking_started {
                record_ccee_shadow_timing(false, started.elapsed().as_nanos());
            }
            checked?;
            Ok(dense_plan)
        })();
        self.kernel_executor = executor;
        crate::engine_v2::foundation::performance_instrumentation::restore_performance_footprint(
            performance_footprint,
        );
        crate::engine_v2::resource::exchange_batch_validation_footprint(Some(
            batch_validation_footprint,
        ));
        result
    }

    #[cfg(test)]
    fn prepare_dense_shadow_plan(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<crate::engine_v2::scheduler::executor::DenseDeltaPlan, EngineV2Error> {
        let mut indexes = std::mem::take(&mut self.dense_indexes);
        let mut columns = std::mem::take(&mut self.dense_columns);
        let mut proofs = std::mem::take(&mut self.dense_invariant_proofs);
        let result = (|| {
            if !proofs.proves_dense_mirror(self, &indexes, &columns) {
                let initialized = indexes.initialized();
                let (identities_match, identity_entries) = if initialized {
                    indexes.audit_exactly_matches_state(self)
                } else {
                    (false, 0)
                };
                let (column_match, value_entries) = if initialized {
                    columns.audit_exactly_matches_state(&indexes, self)
                } else {
                    (false, 0)
                };
                let values_match = identities_match && column_match;
                crate::engine_v2::scheduler::executor::record_dense_mirror_audit(
                    identity_entries
                        .checked_add(value_entries)
                        .expect("dense proof audit footprint overflowed"),
                    initialized && (!identities_match || !values_match),
                );
                if initialized && (!identities_match || !values_match) {
                    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(
                        |telemetry| {
                            telemetry.dense_sidecar_reconciliations = telemetry
                                .dense_sidecar_reconciliations
                                .checked_add(1)
                                .expect("dense sidecar reconciliation telemetry overflowed");
                        },
                    );
                }
                if !identities_match {
                    indexes.synchronize_from_state(self)?;
                }
                if !values_match {
                    columns.synchronize_from_state(&indexes, self)?;
                }
                proofs.certify_dense_mirror(self, &indexes, &columns);
            }
            indexes.plan_delta(delta, applying)
        })();
        self.dense_indexes = indexes;
        self.dense_columns = columns;
        self.dense_invariant_proofs = proofs;
        result
    }

    #[cfg(test)]
    fn commit_dense_shadow_plan(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        plan: crate::engine_v2::scheduler::executor::DenseDeltaPlan,
    ) {
        let (bindings, _) = plan.into_parts();
        let mut columns = std::mem::take(&mut self.dense_columns);
        self.dense_indexes
            .commit_planned_delta(delta, applying, &bindings);
        columns.commit_delta(delta, applying, &bindings);
        self.dense_columns = columns;
        let mut proofs = std::mem::take(&mut self.dense_invariant_proofs);
        proofs.refresh_after_checked_commit(
            self,
            &self.dense_indexes,
            &self.dense_columns,
            &bindings,
            false,
        );
        self.dense_invariant_proofs = proofs;
        debug_assert!(self.dense_indexes.exactly_matches_state(self));
        debug_assert!(self
            .dense_columns
            .exactly_matches_state(&self.dense_indexes, self));
    }

    /// Reverts an externally supplied administrative delta through exhaustive state auditing.
    pub fn revert_delta(&mut self, delta: &TransitionDelta) -> Result<(), EngineV2Error> {
        let preflighted = self.preflight_delta(delta, false)?;
        #[cfg(test)]
        let dense_plan = self.prepare_dense_shadow_plan(delta, false)?;
        let (trace_plan, scalar_commit) = preflighted.into_parts(false);
        self.trace.commit_plan(trace_plan);
        self.accounting.commit_revert(&delta.accounting);
        self.commit_preflighted_delta(delta, false, true, scalar_commit);
        #[cfg(test)]
        self.commit_dense_shadow_plan(delta, false, dense_plan);
        Ok(())
    }

    pub(in crate::engine_v2) fn revert_known_applied_delta(
        &mut self,
        delta: &TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        let preflighted = self.preflight_known_applied_rollback(delta)?;
        #[cfg(test)]
        {
            let checked = self.preflight_checked_tape(delta, false, preflighted)?;
            self.revert_checked_tape(delta, checked)
        }
        #[cfg(not(test))]
        {
            let (trace_plan, scalar_commit) = preflighted.into_parts(false);
            self.trace.commit_plan(trace_plan);
            self.accounting.commit_revert(&delta.accounting);
            self.commit_preflighted_delta(delta, false, true, scalar_commit);
            Ok(())
        }
    }

    #[cfg(test)]
    fn revert_checked_tape(
        &mut self,
        delta: &TransitionDelta,
        checked: CheckedTapePlan,
    ) -> Result<(), EngineV2Error> {
        let (trace_plan, scalar_commit) = checked.state_delta.into_parts(false);
        self.trace.commit_plan(trace_plan);
        self.accounting.commit_revert(&delta.accounting);
        self.commit_preflighted_delta(delta, false, true, scalar_commit);
        self.commit_dense_shadow_plan(delta, false, checked.dense_plan);
        Ok(())
    }

    pub fn flush_committed_trace(&mut self) -> Result<(), EngineV2Error> {
        self.trace.flush_committed()
    }

    pub(in crate::engine_v2) fn seal_committed_transition(&mut self) {
        self.trace.seal_committed_history();
    }

    pub fn ready_len(&self, resource: ResourceId) -> u64 {
        self.ready_len_checked(resource)
            .expect("validated scheduler state has a bounded logical ready-resource index")
    }

    pub(crate) fn ready_len_checked(&self, resource: ResourceId) -> Result<u64, EngineV2Error> {
        #[cfg(test)]
        record_scheduler_lookup_footprint(|footprint| footprint.ready_resource_index_visits += 1);
        let materialized = u64::try_from(self.ready_resources.len(resource))
            .map_err(|_| EngineV2Error::IdentityOverflow("materialized resource queue length"))?;
        materialized
            .checked_add(
                self.structural_recurrence
                    .virtual_ready_resource_len(resource)?,
            )
            .ok_or(EngineV2Error::IdentityOverflow(
                "logical resource queue length",
            ))
    }

    pub(crate) fn materialized_ready_instances(
        &self,
        job: JobId,
    ) -> Result<Vec<InstanceId>, EngineV2Error> {
        let instances = self
            .instance_frontiers
            .materialized_ready_by_job
            .get(&job)
            .cloned()
            .unwrap_or_default();
        #[cfg(test)]
        record_scheduler_lookup_footprint(|footprint| {
            footprint.job_frontier_visits += instances.len()
        });
        for instance in &instances {
            let runtime = self.instances.0.get(instance).ok_or_else(|| {
                executable_index_invariant("instance frontier references a missing instance")
            })?;
            if runtime.identity.job != job || runtime.status != InstanceStatus::Ready {
                return Err(executable_index_invariant(
                    "instance frontier references the wrong job or status",
                ));
            }
        }
        Ok(instances.iter().copied().collect())
    }

    pub(crate) fn ownership_records_for_identity(
        &self,
        identity: &LogicalOpId,
    ) -> Result<Vec<&OwnershipRecord>, EngineV2Error> {
        let keys = self
            .ownership_lookup
            .by_scope
            .get(&(identity.job, identity.scope.clone()))
            .cloned()
            .unwrap_or_default();
        #[cfg(test)]
        record_scheduler_lookup_footprint(|footprint| {
            footprint.ownership_index_visits += keys.len()
        });
        keys.iter()
            .map(|key| {
                let record = self.ownerships.0.get(key).ok_or_else(|| {
                    executable_index_invariant("ownership index references a missing record")
                })?;
                if &record.key != key || !record.key.matches_identity(identity) {
                    return Err(executable_index_invariant(
                        "ownership index references the wrong identity",
                    ));
                }
                Ok(record)
            })
            .collect()
    }

    pub(crate) fn ownership_records_for_service(
        &self,
        identity: &LogicalOpId,
        service: TemplateId,
    ) -> Result<Vec<&OwnershipRecord>, EngineV2Error> {
        let mut keys = Vec::new();
        if let Some(root) = self
            .ownership_lookup
            .by_service
            .get(&(identity.job, service))
        {
            keys.extend(root.keys.iter());
            let mut node = root;
            for coordinate in identity.scope.coordinates() {
                let Some(child) = node.children.get(coordinate) else {
                    break;
                };
                keys.extend(child.keys.iter());
                node = child;
            }
        }
        #[cfg(test)]
        record_scheduler_lookup_footprint(|footprint| {
            footprint.ownership_index_visits += keys.len()
        });
        keys.into_iter()
            .map(|key| {
                let record = self.ownerships.0.get(key).ok_or_else(|| {
                    executable_index_invariant(
                        "ownership service index references a missing record",
                    )
                })?;
                if &record.key != key
                    || !record.key.authorizes_service_identity(identity)
                    || !record.service_templates.contains(&service)
                {
                    return Err(executable_index_invariant(
                        "ownership service index references the wrong lifecycle",
                    ));
                }
                Ok(record)
            })
            .collect()
    }

    pub(crate) fn has_ownership_for_identity(
        &self,
        identity: &LogicalOpId,
    ) -> Result<bool, EngineV2Error> {
        #[cfg(test)]
        if legacy_ownership_presence_control_enabled() {
            return Ok(!self.ownership_records_for_identity(identity)?.is_empty());
        }

        let Some(keys) = self
            .ownership_lookup
            .by_scope
            .get(&(identity.job, identity.scope.clone()))
        else {
            return Ok(false);
        };
        #[cfg(test)]
        record_scheduler_lookup_footprint(|footprint| {
            footprint.ownership_index_visits += keys.len()
        });
        for key in keys {
            let record = self.ownerships.0.get(key).ok_or_else(|| {
                executable_index_invariant("ownership index references a missing record")
            })?;
            if &record.key != key || !record.key.matches_identity(identity) {
                return Err(executable_index_invariant(
                    "ownership index references the wrong identity",
                ));
            }
        }
        Ok(!keys.is_empty())
    }

    pub(crate) fn public_queue_is_running(&self, queue: QueueIdentity) -> bool {
        self.running_public_queues.is_occupied(queue)
    }

    pub(crate) fn next_public_ownership_lane(
        &self,
        device: ResourceId,
    ) -> Result<crate::engine_v2::LaneId, EngineV2Error> {
        let used = self.ownership_lookup.public_lanes_by_device.get(&device);
        #[cfg(test)]
        record_scheduler_lookup_footprint(|footprint| {
            footprint.public_lane_index_visits += used.map_or(0, BTreeSet::len)
        });
        (0..=u16::MAX)
            .map(crate::engine_v2::LaneId)
            .find(|lane| used.is_none_or(|lanes| !lanes.contains(lane)))
            .ok_or(EngineV2Error::IdentityOverflow("public ownership lane"))
    }

    pub const fn events(&self) -> &EventFrontier {
        &self.events
    }

    pub const fn cursors(&self) -> &CursorStore {
        &self.cursors
    }

    pub const fn instances(&self) -> &InstanceStore {
        &self.instances
    }

    pub const fn ready(&self) -> &ReadyStore {
        &self.ready
    }

    pub const fn running(&self) -> &RunningStore {
        &self.running
    }

    pub const fn ownerships(&self) -> &OwnershipStore {
        &self.ownerships
    }

    pub const fn batch_formations(&self) -> &BatchFormationStore {
        &self.batch_formations
    }

    pub const fn batch_completion_anchors(&self) -> &BatchCompletionAnchorStore {
        &self.batch_completion_anchors
    }

    pub const fn batch_completion_issuances(&self) -> &BatchCompletionIssuanceStore {
        &self.batch_completion_issuances
    }

    pub const fn batch_completion_dependencies(&self) -> &BatchCompletionDependencyStore {
        &self.batch_completion_dependencies
    }
}
