use super::{
    append_scalar_claim_transition, commit_claim_counts, executable_index_invariant,
    final_edit_ordinals, projected_compiled_ref, sorted_unique_claim_keys, target_endpoint,
    EngineV2Error, ExecutableIndexPlan, PreflightedExecutableIndexes, ReadyResourceMembership,
    ReadyResourceMemberships, ScalarSequenceClaims, SchedulerState,
};
#[cfg(test)]
use super::{executable_index_plan_control_enabled, record_scheduler_preflight_footprint};
use crate::engine_v2::scheduler::kernel::CompactMaterializationFrame;

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_compact_materialization_executable_indexes(
        &self,
        frame: &CompactMaterializationFrame,
    ) -> Result<PreflightedExecutableIndexes, EngineV2Error> {
        #[cfg(test)]
        if executable_index_plan_control_enabled() {
            let delta = frame.materialize_delta();
            return self.preflight_executable_indexes(&delta, true);
        }

        let instance_ordinals = final_edit_ordinals(&frame.instances, true, |edit| &edit.instance);
        let ready_ordinals = final_edit_ordinals(&frame.ready, true, |edit| &edit.instance);

        let mut outgoing = ScalarSequenceClaims::default();
        let mut incoming = ScalarSequenceClaims::default();
        for ordinal in &ready_ordinals {
            let edit = &frame.ready[*ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.ready.0.get(&edit.instance),
                target_endpoint(&edit.before, &edit.after, true),
                true,
                ScalarSequenceClaims::ready,
            );
        }
        let scalar_sequence_claims = self.scalar_sequence_occupancy.projected_transition_claims(
            &outgoing.scheduler,
            &incoming.scheduler,
            &outgoing.public,
            &incoming.public,
        )?;

        let touched_ready = sorted_unique_claim_keys(
            instance_ordinals
                .iter()
                .map(|ordinal| &frame.instances[*ordinal].instance)
                .chain(
                    ready_ordinals
                        .iter()
                        .map(|ordinal| &frame.ready[*ordinal].instance),
                ),
        );
        let mut ready_resource_memberships = ReadyResourceMemberships::new();
        for instance in touched_ready {
            let before = self.ready_resources_for_endpoint(
                *instance,
                self.instances.0.get(instance),
                self.ready.0.get(instance),
                self.instance_bindings.get(instance).copied(),
            )?;
            let runtime = projected_compiled_ref(
                &self.instances.0,
                &frame.instances,
                &instance_ordinals,
                instance,
                true,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let ready = projected_compiled_ref(
                &self.ready.0,
                &frame.ready,
                &ready_ordinals,
                instance,
                true,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let after = self.ready_resources_for_endpoint(
                *instance,
                runtime,
                ready,
                self.instance_bindings.get(instance).copied(),
            )?;
            ready_resource_memberships.extend(before.difference(&after).copied().map(|resource| {
                ReadyResourceMembership {
                    instance: *instance,
                    resource,
                    present: false,
                }
            }));
            ready_resource_memberships.extend(after.difference(&before).copied().map(|resource| {
                ReadyResourceMembership {
                    instance: *instance,
                    resource,
                    present: true,
                }
            }));
        }

        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.executable_index_plan_compilations += 1;
        });
        Ok(PreflightedExecutableIndexes::Compiled(
            ExecutableIndexPlan {
                scalar_sequence_claims,
                instance_ordinals,
                ready_resource_memberships,
                ..ExecutableIndexPlan::default()
            },
        ))
    }

    pub(in crate::engine_v2::scheduler::state) fn commit_preflighted_compact_materialization_executable_indexes(
        &mut self,
        frame: &CompactMaterializationFrame,
        executable_indexes: PreflightedExecutableIndexes,
    ) -> Result<(), EngineV2Error> {
        match executable_indexes {
            PreflightedExecutableIndexes::Compiled(plan) => {
                let ExecutableIndexPlan {
                    scalar_sequence_claims,
                    instance_ordinals,
                    ready_resource_memberships,
                    running_ordinals,
                    ownership_ordinals,
                } = plan;
                if !running_ordinals.is_empty() || !ownership_ordinals.is_empty() {
                    return Err(executable_index_invariant(
                        "compact materialization executable-index plan has forbidden endpoints",
                    ));
                }
                if instance_ordinals
                    .iter()
                    .any(|ordinal| *ordinal >= frame.instances.len())
                {
                    return Err(executable_index_invariant(
                        "compact materialization executable-index plan lost an instance endpoint",
                    ));
                }

                for ordinal in instance_ordinals {
                    let edit = &frame.instances[ordinal];
                    self.instance_frontiers.transition(
                        self.instances.0.get(&edit.instance),
                        target_endpoint(&edit.before, &edit.after, true),
                    );
                }
                for membership in ready_resource_memberships {
                    self.ready_resources.transition_membership(
                        membership.instance,
                        membership.resource,
                        membership.present,
                    );
                }
                let (scheduler_claims, public_claims) = scalar_sequence_claims;
                commit_claim_counts(
                    &mut self.scalar_sequence_occupancy.scheduler,
                    scheduler_claims,
                );
                commit_claim_counts(&mut self.scalar_sequence_occupancy.public, public_claims);
                Ok(())
            }
            #[cfg(test)]
            PreflightedExecutableIndexes::Legacy(claims) => {
                let delta = frame.materialize_delta();
                self.commit_preflighted_executable_indexes(
                    &delta,
                    true,
                    PreflightedExecutableIndexes::Legacy(claims),
                )
            }
        }
    }
}
