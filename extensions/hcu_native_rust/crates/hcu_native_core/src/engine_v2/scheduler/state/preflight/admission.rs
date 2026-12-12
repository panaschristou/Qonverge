#[cfg(test)]
use super::super::{
    begin_compact_admission_phase_profile, finish_compact_admission_phase_profile,
    CompactAdmissionProfilePhase,
};
use super::super::{
    delta_invariant, CompactScalarAdmissionTransaction, EngineV2Error, InstanceStatus,
    PreflightedScalarState, PreparedAdmissionResource, SchedulerState,
};

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_compact_scalar_admission(
        &self,
        transaction: &CompactScalarAdmissionTransaction,
    ) -> Result<PreflightedScalarState, EngineV2Error> {
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        match &transaction.resource {
            PreparedAdmissionResource::Rich { operation, .. } => {
                transaction.receipt.validate_compact_scalar(
                    self,
                    operation,
                    &transaction.ready,
                    &transaction.running,
                    transaction.scheduled.as_ref(),
                    transaction.sequence.as_ref(),
                )?
            }
            PreparedAdmissionResource::Compact(operation) => {
                transaction.receipt.validate_flat_compact_scalar(
                    self,
                    operation.matches_admission(transaction.instance),
                    operation.allocations(),
                    &transaction.ready,
                    &transaction.running,
                    transaction.scheduled.as_ref(),
                    transaction.sequence.as_ref(),
                )?
            }
        }
        transaction.receipt.validate_scheduler_choice(self)?;
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::ReceiptProof,
        );

        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        let instance = self
            .instances
            .0
            .get(&transaction.instance)
            .ok_or(EngineV2Error::UnknownInstance(transaction.instance.0))?;
        if transaction
            .qec_process
            .as_ref()
            .is_some_and(|prepared| prepared.edit().identity != instance.identity)
            || matches!(
                self.program.qec_phase(instance.template),
                Some((_, crate::engine_v2::QecPhase::Decode))
            ) != transaction.qec_process.is_some()
        {
            return Err(delta_invariant(
                "compact scalar admission QEC identity is noncanonical",
            ));
        }
        if instance.status != InstanceStatus::Queued
            || self.ready.0.get(&transaction.instance) != Some(&transaction.ready)
            || self.running.0.contains_key(&transaction.instance)
            || transaction.running.instance != transaction.instance
            || transaction.running.allocations != transaction.resource.allocations()
            || transaction.running.service_started_at != Some(self.now)
            || transaction.running.active_since != Some(self.now)
            || transaction.running.active_service_ticks.raw() != 0
            || transaction.running.batch.is_some()
            || transaction.running.batch_leader
            || transaction.running.batch_resource.is_some()
            || transaction.running.batch_formation.is_some()
            || transaction.running.batch_trace.is_some()
            || transaction
                .running
                .allocations
                .iter()
                .any(|allocation| allocation.instance != transaction.instance)
        {
            return Err(delta_invariant(
                "compact scalar admission lifecycle endpoints are noncanonical",
            ));
        }
        self.validate_runtime_instance(transaction.instance, instance)?;
        let binding = self.instance_bindings.get(&transaction.instance).copied();
        self.validate_instance_binding(instance, binding, |identity, base| {
            self.bound_resource_in_scope(identity.job, &identity.scope, base)
        })?;
        self.preflight_prepared_ready_endpoint(instance, &transaction.ready)?;
        if transaction
            .ownership
            .as_ref()
            .is_some_and(|edit| self.ownerships.0.get(&edit.key) != edit.before.as_ref())
        {
            return Err(delta_invariant(
                "compact scalar admission ownership endpoint is stale",
            ));
        }
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::LifecycleProof,
        );

        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        self.preflight_prepared_ownership_operands(
            transaction.ownership.as_slice(),
            &[],
            &transaction.receipt,
            instance,
            &transaction.ready,
            &transaction.running,
            transaction.resource.allocations(),
        )?;
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::OwnershipProof,
        );
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        if let Some(prepared) = transaction.prepared_qec_process() {
            #[cfg(test)]
            if crate::engine_v2::scheduler::kernel::compact_qec_admission_authority_control_enabled(
            ) {
                super::super::record_scheduler_preflight_footprint(|footprint| {
                    footprint.compact_scalar_admission_qec_generic_recomputations += 1;
                });
                self.qec.preflight_edits(
                    &self.program,
                    std::slice::from_ref(prepared.edit()),
                    true,
                )?;
            } else {
                self.qec.preflight_prepared_edit(
                    &self.program,
                    self.program.revision(),
                    prepared,
                    true,
                )?;
                super::super::record_scheduler_preflight_footprint(|footprint| {
                    footprint.compact_scalar_admission_qec_authority_hits += 1;
                });
            }
            #[cfg(not(test))]
            self.qec.preflight_prepared_edit(
                &self.program,
                self.program.revision(),
                prepared,
                true,
            )?;
        }
        self.qec.preflight_buffer_token_edits(
            &self.program,
            transaction.qec_buffer_token_edits(),
            true,
        )?;
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::QecProof,
        );
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        if let Some(prefix) = transaction.qec_buffer_prefix.as_ref() {
            let operation = transaction.resource.materialize_operation();
            self.resources.preflight_bundle_operation_chain(
                &[&prefix.operation, &operation],
                false,
                true,
            )?;
        }
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::ResourceChainProof,
        );
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        if transaction
            .scheduled
            .as_ref()
            .is_some_and(|scheduled| self.events.contains(scheduled))
            || self.events.completion_keys(transaction.instance).is_some()
        {
            return Err(delta_invariant(
                "compact scalar admission completion event is already resident",
            ));
        }
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::EventProof,
        );

        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        let executable_indexes = self.preflight_compact_scalar_admission_executable_indexes(
            instance,
            &transaction.ready,
            &transaction.running,
            transaction.ownership.as_ref(),
            true,
        )?;
        let running_allocations = self
            .running_allocation_count
            .checked_add(transaction.running.allocations.len())
            .ok_or(EngineV2Error::IdentityOverflow(
                "compact scalar running allocation count",
            ))?;
        let ownership_allocations =
            transaction
                .ownership
                .as_ref()
                .map_or(Ok(self.ownership_allocation_count), |edit| {
                    self.ownership_allocation_count
                        .checked_sub(
                            edit.before
                                .as_ref()
                                .map_or(0, |record| record.allocations.len()),
                        )
                        .and_then(|count| {
                            count.checked_add(
                                edit.after
                                    .as_ref()
                                    .map_or(0, |record| record.allocations.len()),
                            )
                        })
                        .ok_or_else(|| {
                            delta_invariant(
                                "compact scalar admission ownership allocation count overflowed",
                            )
                        })
                })?;
        let qec_buffer_allocations = self.qec.projected_buffer_allocation_count(
            &self.program,
            transaction.qec_buffer_token_edits(),
            true,
        )?;
        let resource_allocations = transaction.qec_buffer_prefix.as_ref().map_or(
            Ok(self.resources.allocation_count()),
            |prefix| {
                prefix
                    .operation
                    .update_allocation_count(self.resources.allocation_count(), true)
            },
        )?;
        let resource_allocations = transaction
            .resource
            .update_allocation_count(resource_allocations)?;
        if resource_allocations
            != running_allocations
                .checked_add(ownership_allocations)
                .and_then(|count| count.checked_add(qec_buffer_allocations))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "compact scalar admission allocation count",
                ))?
        {
            return Err(delta_invariant(
                "compact scalar admission resource allocations diverge from runtime ownership",
            ));
        }
        let diagnostic_count = self
            .diagnostics
            .boundary_reasons
            .get(&crate::engine_v2::BoundaryReason::PolicyDecision)
            .copied()
            .unwrap_or_default();
        diagnostic_count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        let scheduler_choice_authority = self.scheduler_choice_frontier.edit(1, true)?;
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::IndexAccountingProof,
        );
        Ok(PreflightedScalarState::new(
            executable_indexes,
            scheduler_choice_authority,
            running_allocations,
            ownership_allocations,
        ))
    }

    /// Produces the commit receipt for a compact scalar transaction emitted by
    /// the canonical admission planner in the current mutation epoch.
    ///
    /// The opaque admission and resource authorities retain the stale-state
    /// guards. This path projects only the derived indexes and counters needed
    /// by commit instead of repeating lifecycle, QEC, resource-chain, and
    /// event proofs that the private planners already completed.
    pub(in crate::engine_v2::scheduler::state) fn preflight_planner_issued_compact_scalar_admission(
        &self,
        transaction: &CompactScalarAdmissionTransaction,
    ) -> Result<PreflightedScalarState, EngineV2Error> {
        #[cfg(test)]
        if super::planner_issued_shadow_validation_enabled() {
            self.preflight_compact_scalar_admission(transaction)?;
        }

        match &transaction.resource {
            PreparedAdmissionResource::Rich { operation, .. } => {
                transaction.receipt.validate_compact_scalar(
                    self,
                    operation,
                    &transaction.ready,
                    &transaction.running,
                    transaction.scheduled.as_ref(),
                    transaction.sequence.as_ref(),
                )?
            }
            PreparedAdmissionResource::Compact(operation) => {
                transaction.receipt.validate_flat_compact_scalar(
                    self,
                    operation.matches_admission(transaction.instance),
                    operation.allocations(),
                    &transaction.ready,
                    &transaction.running,
                    transaction.scheduled.as_ref(),
                    transaction.sequence.as_ref(),
                )?
            }
        }
        transaction.receipt.validate_scheduler_choice(self)?;
        let instance = self
            .instances
            .0
            .get(&transaction.instance)
            .ok_or(EngineV2Error::UnknownInstance(transaction.instance.0))?;
        if instance.status != InstanceStatus::Queued
            || self.ready.0.get(&transaction.instance) != Some(&transaction.ready)
            || self.running.0.contains_key(&transaction.instance)
            || transaction.running.instance != transaction.instance
        {
            return Err(delta_invariant(
                "planner-issued compact admission lifecycle endpoint is stale",
            ));
        }
        let executable_indexes = self.preflight_compact_scalar_admission_executable_indexes(
            instance,
            &transaction.ready,
            &transaction.running,
            transaction.ownership.as_ref(),
            true,
        )?;
        let running_allocations = self
            .running_allocation_count
            .checked_add(transaction.running.allocations.len())
            .ok_or(EngineV2Error::IdentityOverflow(
                "planner-issued compact admission running allocation count",
            ))?;
        let ownership_allocations =
            transaction
                .ownership
                .as_ref()
                .map_or(Ok(self.ownership_allocation_count), |edit| {
                    self.ownership_allocation_count
                        .checked_sub(
                            edit.before
                                .as_ref()
                                .map_or(0, |record| record.allocations.len()),
                        )
                        .and_then(|count| {
                            count.checked_add(
                                edit.after
                                    .as_ref()
                                    .map_or(0, |record| record.allocations.len()),
                            )
                        })
                        .ok_or_else(|| {
                            delta_invariant(
                                "planner-issued compact admission ownership count overflowed",
                            )
                        })
                })?;
        self.diagnostics
            .boundary_reasons
            .get(&crate::engine_v2::BoundaryReason::PolicyDecision)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        let scheduler_choice_authority = self.scheduler_choice_frontier.edit(1, true)?;
        Ok(PreflightedScalarState::new(
            executable_indexes,
            scheduler_choice_authority,
            running_allocations,
            ownership_allocations,
        ))
    }
}
