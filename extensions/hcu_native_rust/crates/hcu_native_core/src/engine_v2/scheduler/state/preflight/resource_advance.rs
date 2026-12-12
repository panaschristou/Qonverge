use super::super::{delta_invariant, EngineV2Error, SchedulerState, ValueChange};
use crate::engine_v2::scheduler::kernel::CompactResourceAdvanceTransaction;

impl SchedulerState {
    /// Preflights one B8/B14 resource-advance transaction without first
    /// constructing its rich scheduler delta or tree-backed accounting map.
    pub(in crate::engine_v2::scheduler::state) fn preflight_compact_resource_advance(
        &self,
        transaction: &CompactResourceAdvanceTransaction,
    ) -> Result<ValueChange<u128>, EngineV2Error> {
        if self.now != transaction.time.before
            || transaction.operation().advance_frontier()
                != Some((transaction.time.before, transaction.time.after))
            || transaction
                .time
                .after
                .checked_duration_since(transaction.time.before)?
                != transaction.elapsed
        {
            return Err(delta_invariant(
                "compact resource advance scheduler and resource clocks diverge",
            ));
        }

        self.resources
            .validate_prepared_resource_advance(&transaction.prepared)?;
        let resource_allocations = transaction.prepared.allocation_count();
        let runtime_allocations = self.checked_scalar_allocation_count(
            self.running_allocation_count,
            self.ownership_allocation_count,
            self.qec.buffer_allocation_count(),
        )?;
        if resource_allocations != runtime_allocations {
            return Err(delta_invariant(
                "compact resource advance allocations diverge from runtime ownership",
            ));
        }

        self.accounting
            .preflight_resource_advance(transaction.elapsed, true)?;
        self.diagnostics
            .boundary_reasons
            .get(&crate::engine_v2::BoundaryReason::ResourceInternal)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        self.scheduler_choice_frontier.edit(1, true)
    }
}
