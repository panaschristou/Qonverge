use super::{SchedulerChoiceFrontier, SchedulerState};
use std::sync::Arc;
impl SchedulerState {
    #[cfg(test)]
    pub(crate) fn snapshot_fork_for_test(&self) -> Self {
        self.snapshot_fork()
    }

    pub(in crate::engine_v2) fn snapshot_fork(&self) -> Self {
        Self {
            now: self.now,
            next_instance: self.next_instance,
            next_sequence: self.next_sequence,
            next_queue_sequence: self.next_queue_sequence,
            topology_epoch: self.topology_epoch,
            random_seed_authority: self.random_seed_authority,
            events: self.events.clone(),
            program: self.program.clone(),
            qec: self.qec.clone(),
            validated_program_revision: self.validated_program_revision,
            validated_program_reachability: self.validated_program_reachability.clone(),
            planning_authority: self.planning_authority.clone(),
            cursors: self.cursors.clone(),
            instances: self.instances.clone(),
            structural_families: self.structural_families.clone(),
            structural_fallbacks: self.structural_fallbacks.clone(),
            structural_recurrence: self.structural_recurrence.clone(),
            instance_frontiers: self.instance_frontiers.clone(),
            scheduler_choice_frontier: SchedulerChoiceFrontier {
                authority: Arc::clone(&self.scheduler_choice_frontier.authority),
                generation: self.scheduler_choice_frontier.generation,
            },
            ready: self.ready.clone(),
            ready_resources: self.ready_resources.clone(),
            running: self.running.clone(),
            running_public_queues: self.running_public_queues.clone(),
            ownerships: self.ownerships.clone(),
            ownership_lookup: self.ownership_lookup.clone(),
            scalar_sequence_occupancy: self.scalar_sequence_occupancy.clone(),
            batch_formations: self.batch_formations.clone(),
            batch_completion_anchors: self.batch_completion_anchors.clone(),
            batch_completion_issuances: self.batch_completion_issuances.clone(),
            batch_completion_dependencies: self.batch_completion_dependencies.clone(),
            #[cfg(test)]
            dense_indexes: Default::default(),
            #[cfg(test)]
            dense_columns: Default::default(),
            #[cfg(test)]
            dense_invariant_proofs: Default::default(),
            #[cfg(test)]
            kernel_executor: Default::default(),
            resource_bindings: self.resource_bindings.clone(),
            structural_sticky_bindings: self.structural_sticky_bindings.clone(),
            instance_bindings: self.instance_bindings.clone(),
            running_allocation_count: self.running_allocation_count,
            ownership_allocation_count: self.ownership_allocation_count,
            resources: self.resources.clone(),
            policy: self.policy.clone(),
            diagnostics: self.diagnostics.clone(),
            accounting: self.accounting.clone(),
            trace: self.trace.snapshot_fork(),
        }
    }
}
