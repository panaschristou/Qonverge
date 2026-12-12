use super::super::{EngineV2Error, SchedulerState};
#[cfg(test)]
use super::production_commit_ablation_enabled;
use crate::engine_v2::scheduler::kernel::{
    AppliedCompactResourceAdvance, CompactResourceAdvanceTransaction,
};

impl SchedulerState {
    pub(in crate::engine_v2::scheduler) fn apply_compact_resource_advance(
        &mut self,
        transaction: CompactResourceAdvanceTransaction,
    ) -> Result<AppliedCompactResourceAdvance, EngineV2Error> {
        let scheduler_choice_authority = self.preflight_compact_resource_advance(&transaction)?;
        #[cfg(test)]
        let dense_plan = if production_commit_ablation_enabled() {
            None
        } else {
            let delta = transaction.materialize_planned_delta();
            let plan = self.validate_typed_shadow_delta(&delta, true)?;
            Some((delta, plan))
        };

        let CompactResourceAdvanceTransaction {
            prepared,
            time,
            elapsed,
        } = transaction;
        let (operation, active_resources) = self
            .resources
            .commit_preflighted_resource_advance(prepared)?;
        self.accounting.commit_resource_advance(elapsed, true);
        self.now = time.after;
        let diagnostic = self
            .diagnostics
            .boundary_reasons
            .entry(crate::engine_v2::BoundaryReason::ResourceInternal)
            .or_default();
        *diagnostic = diagnostic
            .checked_add(1)
            .expect("compact resource-advance diagnostic was preflighted");
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);

        #[cfg(test)]
        if let Some((delta, dense_plan)) = dense_plan {
            self.commit_dense_shadow_plan(&delta, true, dense_plan);
        }
        Ok(AppliedCompactResourceAdvance {
            operation,
            time,
            elapsed,
            active_resources,
        })
    }
}
