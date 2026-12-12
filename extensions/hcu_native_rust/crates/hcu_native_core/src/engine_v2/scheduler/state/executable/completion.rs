#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    append_scalar_claim_transition, commit_claim_counts, executable_index_invariant, EditOrdinals,
    EngineV2Error, ExecutableIndexPlan, PreflightedExecutableIndexes, ReadyResourceMemberships,
    RunningEntry, ScalarSequenceClaims, SchedulerState,
};
use crate::engine_v2::scheduler::kernel::CompactCompletionFrame;

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_sealed_completion_executable_indexes(
        &self,
        running: &RunningEntry,
    ) -> Result<PreflightedExecutableIndexes, EngineV2Error> {
        let mut outgoing = ScalarSequenceClaims::default();
        let mut incoming = ScalarSequenceClaims::default();
        append_scalar_claim_transition(
            &mut outgoing,
            &mut incoming,
            Some(running),
            None,
            true,
            ScalarSequenceClaims::running,
        );
        let scalar_sequence_claims = self.scalar_sequence_occupancy.projected_transition_claims(
            &outgoing.scheduler,
            &incoming.scheduler,
            &outgoing.public,
            &incoming.public,
        )?;

        let mut instance_ordinals = EditOrdinals::new();
        instance_ordinals.push(0);
        let mut running_ordinals = EditOrdinals::new();
        running_ordinals.push(0);

        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_completion_executable_index_plan_compilations += 1;
        });
        Ok(PreflightedExecutableIndexes::Compiled(
            ExecutableIndexPlan {
                scalar_sequence_claims,
                instance_ordinals,
                ready_resource_memberships: ReadyResourceMemberships::new(),
                running_ordinals,
                ownership_ordinals: EditOrdinals::new(),
            },
        ))
    }

    pub(in crate::engine_v2::scheduler::state) fn commit_preflighted_compact_completion_executable_indexes(
        &mut self,
        frame: &CompactCompletionFrame,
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
                if instance_ordinals.as_slice() != [0]
                    || !ready_resource_memberships.is_empty()
                    || running_ordinals.as_slice() != [0]
                    || !ownership_ordinals.is_empty()
                {
                    return Err(executable_index_invariant(
                        "compact completion executable-index plan is noncanonical",
                    ));
                }
                let instance = frame.instance.as_ref().ok_or_else(|| {
                    executable_index_invariant(
                        "compact completion executable-index plan lost its instance endpoint",
                    )
                })?;
                let running = frame.running.as_ref().ok_or_else(|| {
                    executable_index_invariant(
                        "compact completion executable-index plan lost its running endpoint",
                    )
                })?;
                self.instance_frontiers
                    .transition(self.instances.0.get(&instance.instance), None);
                self.running_public_queues.transition(
                    running.instance,
                    self.running.0.get(&running.instance),
                    None,
                );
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
                let delta = frame.materialize_delta(self)?;
                self.commit_preflighted_executable_indexes(
                    &delta,
                    true,
                    PreflightedExecutableIndexes::Legacy(claims),
                )
            }
        }
    }
}
