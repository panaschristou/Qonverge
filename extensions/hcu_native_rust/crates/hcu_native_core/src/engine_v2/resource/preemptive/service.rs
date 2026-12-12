use super::{
    record_pending_completion_visit, AdmissionRejection, AllocationId, EngineV2Error,
    PreemptiveAdvancePlan, PreemptiveAllocationEdit, PreemptiveCompletionPlan,
    PreemptivePendingCompletionEdit, PreemptiveRecordEdit, PreemptiveServer, PreemptiveTransition,
    ServiceStatus, Tick,
};

impl PreemptiveServer {
    pub(in crate::engine_v2::resource) fn plan_completion(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<PreemptiveCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        if self.pending_completions.contains(&allocation) {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::TimingUnavailable {
                    resource: self.resource,
                    current: now,
                    requested: self.next_boundary.unwrap_or(now),
                },
            ));
        }
        let released = self
            .planning_allocation(allocation)
            .cloned()
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("unknown allocation id {}", allocation.0),
            })?;
        let instance = released.instance;
        let record = self
            .planning_record(instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
        if record.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!(
                    "instance {} diverges from allocation {}",
                    released.instance.0, allocation.0
                ),
            });
        }
        if record.status != ServiceStatus::Completed {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::TimingUnavailable {
                    resource: self.resource,
                    current: now,
                    requested: self.next_boundary.unwrap_or(now),
                },
            ));
        }
        if self.running == Some(released.instance) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!(
                    "completed instance {} remains the running service",
                    released.instance.0
                ),
            });
        }
        Ok(PreemptiveCompletionPlan {
            released: released.clone(),
            next_boundary: self.next_boundary,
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
                pending_completions: Vec::new(),
                records: vec![PreemptiveRecordEdit {
                    instance,
                    before: Some(record),
                    after: None,
                }],
                running_before: self.running,
                running_after: self.running,
                next_boundary_before: self.next_boundary,
                next_boundary_after: self.next_boundary,
            },
        })
    }

    pub(in crate::engine_v2::resource) fn plan_advance_to(
        &self,
        target: Tick,
    ) -> Result<PreemptiveAdvancePlan, EngineV2Error> {
        let elapsed = target.checked_duration_since(self.now)?;
        if let Some(boundary) = self.next_boundary {
            if target > boundary {
                return Err(EngineV2Error::BoundaryCrossed {
                    boundary: boundary.raw(),
                    requested: target.raw(),
                });
            }
        }
        let mut completed = Vec::new();
        let mut records = Vec::new();
        let mut projected_running = None;
        let mut running_after = self.running;
        if let Some(instance) = self.running {
            let before = self
                .planning_record(instance)
                .cloned()
                .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
            if before.status != ServiceStatus::Running {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "resource-progress",
                    message: format!("running instance {} is not marked running", instance.0),
                });
            }
            let allocation = self.planning_allocation(before.allocation).ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "resource-progress",
                    message: format!(
                        "running instance {} has no allocation {}",
                        instance.0, before.allocation.0
                    ),
                }
            })?;
            if allocation.instance != instance {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "resource-progress",
                    message: format!(
                        "running allocation {} diverges from instance {}",
                        allocation.id.0, instance.0
                    ),
                });
            }
            let mut after = before.clone();
            if elapsed != crate::engine_v2::DurationTick::ZERO {
                let (remaining, finished) = before.remaining.consume(self.rate, elapsed)?;
                after.remaining = remaining;
                if finished {
                    after.status = ServiceStatus::Completed;
                    running_after = None;
                    completed.push(before.allocation);
                }
            }
            if running_after.is_some() {
                projected_running = Some(after.clone());
            }
            if before != after {
                records.push(PreemptiveRecordEdit {
                    instance,
                    before: Some(before),
                    after: Some(after),
                });
            }
        }
        let mut pending_completions = Vec::with_capacity(self.pending_completions.len());
        for allocation in &self.pending_completions {
            record_pending_completion_visit();
            completed.push(*allocation);
            pending_completions.push(PreemptivePendingCompletionEdit {
                allocation: *allocation,
                before: true,
                after: false,
            });
        }
        completed.sort_unstable();
        completed.dedup();
        let next_boundary =
            Self::boundary_for(target, self.rate, projected_running.as_ref(), false)?;
        Ok(PreemptiveAdvancePlan {
            completed,
            next_boundary,
            transition: PreemptiveTransition {
                resource: self.resource,
                rate_before: self.rate,
                rate_after: self.rate,
                now_before: self.now,
                now_after: target,
                allocations: Vec::new(),
                pending_completions,
                records,
                running_before: self.running,
                running_after,
                next_boundary_before: self.next_boundary,
                next_boundary_after: next_boundary,
            },
        })
    }
}
