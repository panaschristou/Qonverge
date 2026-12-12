#[cfg(test)]
use super::super::record_scheduler_preflight_footprint;
use super::super::{
    delta_invariant, preflight_change, EngineV2Error, PreflightedScalarState,
    PreflightedStateDelta, PreparedKernelCommit, SchedulerState, TracePlan,
};
use crate::engine_v2::scheduler::delta::BoundaryReason;
use crate::engine_v2::scheduler::kernel::{
    CompactMaterializationFrame, SealedMaterializationReceipt,
};

impl SchedulerState {
    pub(in crate::engine_v2::scheduler) fn prepare_compact_materialization_commit(
        &self,
        frame: &CompactMaterializationFrame,
        receipt: SealedMaterializationReceipt,
    ) -> Result<PreparedKernelCommit, EngineV2Error> {
        let instance_frontier = frame
            .instance_frontier
            .as_ref()
            .ok_or_else(|| delta_invariant("compact materialization lost its instance frontier"))?;
        if instance_frontier.after < instance_frontier.before {
            return Err(delta_invariant("instance frontier change regresses"));
        }
        preflight_change(
            &self.next_instance,
            instance_frontier,
            true,
            "instance frontier",
        )?;

        let consumed = frame
            .consumed
            .as_ref()
            .ok_or_else(|| delta_invariant("compact materialization lost its consumed event"))?;
        if consumed.key.phase != crate::engine_v2::EventPhase::Materialization
            || consumed.key.at != self.now
            || frame.ready.is_empty()
            || frame.cursors.is_empty()
        {
            return Err(delta_invariant(
                "compact materialization receipt has noncanonical scalar operands",
            ));
        }
        self.events
            .preflight_sealed_materialization_transition(consumed, receipt.completion())?;

        let sequence = frame
            .sequence
            .as_ref()
            .ok_or_else(|| delta_invariant("compact materialization lost its sequence"))?;
        preflight_change(&self.next_sequence, sequence, true, "sequence")?;
        if let Some(queue_sequence) = frame.queue_sequence.as_ref() {
            preflight_change(
                &self.next_queue_sequence,
                queue_sequence,
                true,
                "queue sequence",
            )?;
        }

        let executable_indexes =
            self.preflight_compact_materialization_executable_indexes(frame)?;
        self.diagnostics
            .boundary_reasons
            .get(&BoundaryReason::Event(
                crate::engine_v2::EventPhase::Materialization,
            ))
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        let scheduler_choice_authority = self.scheduler_choice_frontier.edit(1, true)?;
        let preflighted = PreflightedStateDelta::scalar(
            TracePlan::default(),
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                self.running_allocation_count,
                self.ownership_allocation_count,
            ),
            true,
        );
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.compact_materialization_preflights += 1;
        });
        Ok(PreparedKernelCommit::sealed_materialization(
            self,
            preflighted,
        ))
    }

    /// Seals operands that were just emitted by the canonical materialization
    /// planner and exhaustively checked by `SealedMaterializationReceipt`.
    ///
    /// Only the derived executable indexes remain to be projected. Rechecking
    /// every rich before/after endpoint here would duplicate the planner and
    /// extraction guards without increasing failure atomicity.
    pub(in crate::engine_v2::scheduler) fn prepare_planner_issued_compact_materialization_commit(
        &self,
        frame: &CompactMaterializationFrame,
        receipt: SealedMaterializationReceipt,
    ) -> Result<PreparedKernelCommit, EngineV2Error> {
        #[cfg(test)]
        if super::planner_issued_shadow_validation_enabled() {
            self.prepare_compact_materialization_commit(frame, receipt)?;
        }
        let _completion = receipt.completion();

        let executable_indexes =
            self.preflight_compact_materialization_executable_indexes(frame)?;
        let scheduler_choice_authority = self.scheduler_choice_frontier.edit(1, true)?;
        let preflighted = PreflightedStateDelta::scalar(
            TracePlan::default(),
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                self.running_allocation_count,
                self.ownership_allocation_count,
            ),
            true,
        );
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.compact_materialization_preflights += 1;
        });
        Ok(PreparedKernelCommit::sealed_materialization(
            self,
            preflighted,
        ))
    }
}
