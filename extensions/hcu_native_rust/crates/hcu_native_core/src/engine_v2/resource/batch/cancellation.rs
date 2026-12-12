use super::{
    AllocationId, BatchCompletionPlan, BatchMemberStatus, BatchServer, BatchTransitionBuilder,
    EngineV2Error, Tick,
};

impl BatchServer {
    pub(in crate::engine_v2::resource) fn plan_cancellation(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<BatchCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let record = self.records.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-cancellation",
                message: format!("allocation {} has no batch member", allocation.0),
            }
        })?;
        let mut builder = BatchTransitionBuilder::new(self);
        if record.status == BatchMemberStatus::Queued {
            let position = self.records.queued_position(allocation).ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "resource-cancellation",
                    message: format!(
                        "queued allocation {} has no canonical batch position",
                        allocation.0
                    ),
                }
            })?;
            builder.removed_queue.insert(allocation, position);
        }
        builder.set_record(allocation, None);
        if let Some(batch) = self.active_member_batches.get(&allocation).copied() {
            let receipt =
                self.active_receipts
                    .get(&batch)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "resource-cancellation",
                        message: "batch member index has no active receipt".to_string(),
                    })?;
            if receipt.members.iter().all(|member| {
                member.allocation == allocation || !self.records.contains_key(&member.allocation)
            }) {
                self.formation_witnesses.get(&batch).ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "resource-cancellation",
                        message: "active receipt has no formation witness".to_string(),
                    }
                })?;
                self.completion_anchors.get(&batch).ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "resource-cancellation",
                        message: "active receipt has no completion anchor".to_string(),
                    }
                })?;
                builder.active_receipts.insert(batch, None);
                builder.formation_witnesses.insert(batch, None);
                builder.completion_anchors.insert(batch, None);
            }
        }
        builder.recalculate_boundary()?;
        let next_boundary = builder.next_boundary_after;

        Ok(BatchCompletionPlan {
            released: record.allocation.clone(),
            next_boundary,
            transition: builder.transition(),
        })
    }
}

#[cfg(test)]
#[path = "../../tests/resource/batch/cancellation.rs"]
mod tests;
