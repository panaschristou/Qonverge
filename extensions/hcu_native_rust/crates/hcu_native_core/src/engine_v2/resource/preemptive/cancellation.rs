use super::{
    AllocationId, EngineV2Error, PreemptiveAllocationEdit, PreemptiveCompletionPlan,
    PreemptivePendingCompletionEdit, PreemptiveRecordEdit, PreemptiveServer, PreemptiveTransition,
    Tick,
};

impl PreemptiveServer {
    pub(in crate::engine_v2::resource) fn plan_cancellation(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<PreemptiveCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let released = self
            .planning_allocation(allocation)
            .cloned()
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-cancellation",
                message: format!("unknown allocation id {}", allocation.0),
            })?;
        let record = self
            .planning_record(released.instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(released.instance.0))?;
        if record.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-cancellation",
                message: format!(
                    "instance {} diverges from allocation {}",
                    released.instance.0, allocation.0
                ),
            });
        }

        let pending_before = self.pending_completions.contains(&allocation);
        let pending_completions = pending_before
            .then_some(PreemptivePendingCompletionEdit {
                allocation,
                before: true,
                after: false,
            })
            .into_iter()
            .collect();
        let pending_remains = self.pending_completions.len() > usize::from(pending_before);
        let running_after = (self.running != Some(released.instance))
            .then_some(self.running)
            .flatten();
        let running_record = match running_after {
            Some(instance) => Some(
                self.planning_record(instance)
                    .ok_or(EngineV2Error::UnknownInstance(instance.0))?,
            ),
            None => None,
        };
        let next_boundary = Self::boundary_for(now, self.rate, running_record, pending_remains)?;
        Ok(PreemptiveCompletionPlan {
            released: released.clone(),
            next_boundary,
            transition: PreemptiveTransition {
                resource: self.resource,
                rate_before: self.rate,
                rate_after: self.rate,
                now_before: self.now,
                now_after: self.now,
                allocations: vec![PreemptiveAllocationEdit {
                    allocation,
                    before: Some(released),
                    after: None,
                }],
                pending_completions,
                records: vec![PreemptiveRecordEdit {
                    instance: record.request.instance,
                    before: Some(record),
                    after: None,
                }],
                running_before: self.running,
                running_after,
                next_boundary_before: self.next_boundary,
                next_boundary_after: next_boundary,
            },
        })
    }
}
