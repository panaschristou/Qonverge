#[cfg(test)]
use super::super::{
    begin_compact_admission_phase_profile, finish_compact_admission_phase_profile,
    CompactAdmissionProfilePhase,
};
#[cfg(test)]
use super::{production_commit_ablation_enabled, record_scheduler_preflight_footprint};
use super::{EngineV2Error, InstanceStatus, SchedulerState};
use crate::engine_v2::scheduler::kernel::{
    AppliedAdmissionResource, AppliedCompactScalarAdmission, CompactAdmissionMaterialization,
    CompactScalarAdmissionTransaction, PreparedAdmissionResource,
};
use crate::engine_v2::scheduler::state::PreflightedScalarState;

impl SchedulerState {
    pub(in crate::engine_v2::scheduler) fn apply_compact_scalar_admission(
        &mut self,
        transaction: CompactScalarAdmissionTransaction,
    ) -> Result<AppliedCompactScalarAdmission, EngineV2Error> {
        self.apply_compact_scalar_admission_with_authority(transaction, false)
    }

    pub(in crate::engine_v2::scheduler) fn apply_planner_issued_compact_scalar_admission(
        &mut self,
        transaction: CompactScalarAdmissionTransaction,
    ) -> Result<AppliedCompactScalarAdmission, EngineV2Error> {
        self.apply_compact_scalar_admission_with_authority(transaction, true)
    }

    fn apply_compact_scalar_admission_with_authority(
        &mut self,
        transaction: CompactScalarAdmissionTransaction,
        planner_issued: bool,
    ) -> Result<AppliedCompactScalarAdmission, EngineV2Error> {
        let scalar_commit = if planner_issued {
            self.preflight_planner_issued_compact_scalar_admission(&transaction)?
        } else {
            self.preflight_compact_scalar_admission(&transaction)?
        };
        #[cfg(test)]
        let qec_admission = transaction.qec_process.is_some();
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        let materialization_before = if transaction.retain_materialization_endpoints {
            Some(
                self.instances
                    .0
                    .get(&transaction.instance)
                    .cloned()
                    .expect("compact admission materialization endpoint was preflighted"),
            )
        } else {
            None
        };
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::Snapshot,
        );
        #[cfg(test)]
        let dense_plan = if production_commit_ablation_enabled() {
            None
        } else {
            let delta = transaction.materialize_planned_delta(self)?;
            let plan = self.validate_typed_shadow_delta(&delta, true)?;
            Some((delta, plan))
        };

        let CompactScalarAdmissionTransaction {
            receipt,
            resource,
            instance,
            ready,
            running,
            scheduled,
            sequence,
            qec_process,
            qec_buffer_prefix,
            ownership,
            retain_materialization_endpoints: _,
        } = transaction;
        drop(receipt);
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        let resource = match resource {
            PreparedAdmissionResource::Rich {
                authority: resource_authority,
                operation,
            } => {
                if let Some(prefix) = qec_buffer_prefix.as_ref() {
                    self.resources
                        .validate_resource_admission_authority(&operation, &resource_authority)?;
                    drop(resource_authority);
                    self.resources
                        .commit_certified_preflighted_resource_admission_chain(&[
                            &prefix.operation,
                            &operation,
                        ])?;
                } else {
                    self.resources
                        .commit_certified_resource_admission(&operation, resource_authority)?;
                }
                AppliedAdmissionResource::Rich(operation)
            }
            PreparedAdmissionResource::Compact(prepared) => {
                let applied = self.resources.commit_prepared_compact_resource_admission(
                    prepared,
                    qec_buffer_prefix.as_ref().map(|prefix| &prefix.operation),
                )?;
                AppliedAdmissionResource::Compact(applied)
            }
        };
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::ResourceCommit,
        );
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        if let Some(prepared) = qec_process.as_ref() {
            self.qec
                .commit_preflighted(std::slice::from_ref(prepared.edit()), true);
        }
        self.qec.commit_buffer_token_preflighted(
            qec_buffer_prefix
                .as_ref()
                .map_or(&[], |prefix| prefix.token_edits.as_slice()),
            true,
        );
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::QecCommit,
        );
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit;
        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        self.commit_compact_scalar_admission_executable_indexes(
            instance,
            &running,
            ownership.as_ref(),
            true,
            executable_indexes.into_owned(),
        );
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::ExecutableCommit,
        );

        #[cfg(test)]
        let phase_started = begin_compact_admission_phase_profile();
        let runtime = self
            .instances
            .0
            .get_mut(&instance)
            .expect("compact admission instance endpoint was preflighted");
        debug_assert_eq!(runtime.status, InstanceStatus::Queued);
        runtime.status = InstanceStatus::Running;
        let removed_ready = self
            .ready
            .0
            .remove(&instance)
            .expect("compact admission ready endpoint was preflighted");
        debug_assert_eq!(removed_ready, ready);
        let materialization = match materialization_before {
            Some(before) => CompactAdmissionMaterialization::Owned {
                before,
                running: running.clone(),
            },
            None => CompactAdmissionMaterialization::Resident,
        };
        let replaced = self.running.0.insert(instance, running);
        debug_assert!(replaced.is_none());
        if let Some(edit) = ownership.as_ref() {
            let replaced = self.ownerships.0.insert(
                edit.key.clone(),
                edit.after
                    .clone()
                    .expect("compact service ownership replacement was preflighted"),
            );
            debug_assert_eq!(replaced.as_ref(), edit.before.as_ref());
        }
        if let Some(scheduled) = scheduled.as_ref() {
            self.events.push(scheduled.clone());
        }
        if let Some(sequence) = sequence.as_ref() {
            self.next_sequence = sequence.after;
        }
        let diagnostic = self
            .diagnostics
            .boundary_reasons
            .entry(crate::engine_v2::scheduler::delta::BoundaryReason::PolicyDecision)
            .or_default();
        *diagnostic = diagnostic
            .checked_add(1)
            .expect("compact admission diagnostic addition was preflighted");
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);
        #[cfg(test)]
        finish_compact_admission_phase_profile(
            phase_started,
            CompactAdmissionProfilePhase::StateCommit,
        );

        #[cfg(test)]
        if let Some((delta, dense_plan)) = dense_plan {
            self.commit_dense_shadow_plan(&delta, true, dense_plan);
        }
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.compact_scalar_admission_commits += 1;
            footprint.compact_scalar_admission_qec_commits += usize::from(qec_admission);
        });
        Ok(AppliedCompactScalarAdmission {
            resource,
            instance,
            ready: removed_ready,
            scheduled,
            sequence,
            qec_process,
            qec_buffer_prefix,
            ownership,
            materialization,
        })
    }
}
