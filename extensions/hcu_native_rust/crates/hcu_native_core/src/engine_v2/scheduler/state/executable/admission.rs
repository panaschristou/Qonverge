#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    append_scalar_claim_transition, commit_claim_counts, EditOrdinals, EngineV2Error,
    ExecutableIndexPlan, InstanceId, PreflightedExecutableIndexes, ReadyEntry,
    ReadyResourceMembership, ReadyResourceMemberships, RunningEntry, RuntimeInstance,
    ScalarSequenceClaims, SchedulerState,
};
use crate::engine_v2::scheduler::delta::OwnershipEdit;

impl SchedulerState {
    pub(in crate::engine_v2::scheduler::state) fn preflight_compact_scalar_admission_executable_indexes(
        &self,
        instance: &RuntimeInstance,
        ready: &ReadyEntry,
        running: &RunningEntry,
        ownership: Option<&OwnershipEdit>,
        applying: bool,
    ) -> Result<PreflightedExecutableIndexes, EngineV2Error> {
        let mut outgoing = ScalarSequenceClaims::default();
        let mut incoming = ScalarSequenceClaims::default();
        append_scalar_claim_transition(
            &mut outgoing,
            &mut incoming,
            Some(ready),
            None,
            applying,
            ScalarSequenceClaims::ready,
        );
        append_scalar_claim_transition(
            &mut outgoing,
            &mut incoming,
            None,
            Some(running),
            applying,
            ScalarSequenceClaims::running,
        );
        if let Some(edit) = ownership {
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                edit.before.as_ref(),
                edit.after.as_ref(),
                applying,
                ScalarSequenceClaims::ownership,
            );
        }
        let scalar_sequence_claims = self.scalar_sequence_occupancy.projected_transition_claims(
            &outgoing.scheduler,
            &incoming.scheduler,
            &outgoing.public,
            &incoming.public,
        )?;

        let binding = self.instance_bindings.get(&instance.id).copied();
        let ready_resources =
            self.ready_resources_for_endpoint(instance.id, Some(instance), Some(ready), binding)?;
        let mut ready_resource_memberships = ReadyResourceMemberships::new();
        ready_resource_memberships.extend(ready_resources.into_iter().map(|resource| {
            ReadyResourceMembership {
                instance: instance.id,
                resource,
                present: !applying,
            }
        }));

        let mut instance_ordinals = EditOrdinals::new();
        instance_ordinals.push(0);
        let mut running_ordinals = EditOrdinals::new();
        running_ordinals.push(0);
        let mut ownership_ordinals = EditOrdinals::new();
        if ownership.is_some() {
            ownership_ordinals.push(0);
        }
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_admission_executable_index_plan_compilations += 1;
        });
        Ok(PreflightedExecutableIndexes::Compiled(
            ExecutableIndexPlan {
                scalar_sequence_claims,
                instance_ordinals,
                ready_resource_memberships,
                running_ordinals,
                ownership_ordinals,
            },
        ))
    }

    pub(in crate::engine_v2::scheduler::state) fn commit_compact_scalar_admission_executable_indexes(
        &mut self,
        instance: InstanceId,
        running: &RunningEntry,
        ownership: Option<&OwnershipEdit>,
        applying: bool,
        executable_indexes: PreflightedExecutableIndexes,
    ) {
        let plan = match executable_indexes {
            PreflightedExecutableIndexes::Compiled(plan) => plan,
            #[cfg(test)]
            PreflightedExecutableIndexes::Legacy(_) => {
                panic!("compact scalar admission received a legacy executable-index plan")
            }
        };
        let ExecutableIndexPlan {
            scalar_sequence_claims,
            instance_ordinals,
            ready_resource_memberships,
            running_ordinals,
            ownership_ordinals,
        } = plan;
        assert_eq!(
            instance_ordinals.as_slice(),
            [0],
            "compact scalar admission instance-index shape was preflighted"
        );
        assert_eq!(
            running_ordinals.as_slice(),
            [0],
            "compact scalar admission running-index shape was preflighted"
        );
        assert_eq!(
            ownership_ordinals.len(),
            usize::from(ownership.is_some()),
            "compact scalar admission ownership-index shape was preflighted"
        );
        for membership in ready_resource_memberships {
            self.ready_resources.transition_membership(
                membership.instance,
                membership.resource,
                membership.present,
            );
        }
        let (before, after) = if applying {
            (None, Some(running))
        } else {
            (Some(running), None)
        };
        self.running_public_queues
            .transition(instance, before, after);
        if let Some(edit) = ownership {
            self.ownership_lookup
                .transition(self.ownerships.0.get(&edit.key), None);
            self.ownership_lookup.transition(
                None,
                if applying {
                    edit.after.as_ref()
                } else {
                    edit.before.as_ref()
                },
            );
        }
        let (scheduler_claims, public_claims) = scalar_sequence_claims;
        commit_claim_counts(
            &mut self.scalar_sequence_occupancy.scheduler,
            scheduler_claims,
        );
        commit_claim_counts(&mut self.scalar_sequence_occupancy.public, public_claims);
    }
}
