use super::{
    AdmissionRejection, Allocation, AllocationId, Arbiter, EngineV2Error, ExactWork, InstanceId,
    PreemptionDelta, PreemptiveAdmissionPlan, PreemptiveAllocationEdit,
    PreemptivePendingCompletionEdit, PreemptivePreemptionPlan, PreemptiveRecord,
    PreemptiveRecordEdit, PreemptiveResumePlan, PreemptiveServer, PreemptiveTransition,
    ResourceDemand, ResumeDelta, ServiceRequest, ServiceStatus, Tick, WorkAmount,
};

impl PreemptiveServer {
    // Staged priority scheduling computes the reversible preempt-and-admit transition.
    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn preempt_and_admit(
        &mut self,
        preempted: AllocationId,
        started: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<PreemptionDelta, EngineV2Error> {
        let plan = self.plan_preempt_and_admit(preempted, started, instance, demand, now)?;
        plan.transition.apply(self)?;
        Ok(PreemptionDelta {
            preempted: vec![plan.preempted],
            started: vec![plan.started],
        })
    }

    // Staged priority scheduling computes exact resumption after preemption.
    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn resume_preempted(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResumeDelta, EngineV2Error> {
        let plan = self.plan_resume_preempted(allocation, now)?;
        plan.transition.apply(self)?;
        Ok(ResumeDelta {
            resumed: plan.resumed,
        })
    }

    pub(in crate::engine_v2::resource) fn plan_preempt_and_admit(
        &self,
        preempted: AllocationId,
        started: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<PreemptivePreemptionPlan, EngineV2Error> {
        let service = self.validated_service(demand, true)?;
        if now != self.now {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::TimingUnavailable {
                    resource: self.resource,
                    current: self.now,
                    requested: now,
                },
            ));
        }
        let victim_allocation = self.planning_allocation(preempted).cloned();
        let Some(victim_allocation) = victim_allocation else {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        };
        if self.running != Some(victim_allocation.instance) {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        }
        let victim_before = self
            .planning_record(victim_allocation.instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(victim_allocation.instance.0))?;
        if victim_before.allocation != preempted || victim_before.status != ServiceStatus::Running {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-preemption",
                message: format!(
                    "running instance {} diverges from victim allocation {}",
                    victim_allocation.instance.0, preempted.0
                ),
            });
        }
        if self.planning_allocation(started).is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-preemption",
                message: format!("duplicate allocation id {}", started.0),
            });
        }
        let rate_after = self.rate.normalized()?;
        if rate_after.is_zero() && service.work != WorkAmount::ZERO {
            return Err(EngineV2Error::InvalidRate(
                "preemptive server rate must be positive".to_string(),
            ));
        }
        if self.planning_record(instance).is_some() {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        }
        let request = ServiceRequest {
            instance,
            identity: service.identity.clone(),
            work: service.work,
            capacity: demand.capacity,
            priority: service.priority,
            weight: service.weight,
        };
        let allocation = Allocation {
            id: started,
            resource: self.resource,
            instance,
            capacity: demand.capacity,
            lane: None,
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        };
        if self.pending_completions.contains(&started) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-preemption",
                message: format!("allocation {} already has a pending completion", started.0),
            });
        }
        let status = if service.work == WorkAmount::ZERO {
            ServiceStatus::Completed
        } else {
            ServiceStatus::Running
        };
        let started_record = PreemptiveRecord {
            allocation: started,
            remaining: ExactWork::from_amount(service.work),
            request,
            status,
        };
        let mut victim_after = victim_before.clone();
        victim_after.status = ServiceStatus::Paused;
        let running_after = (status == ServiceStatus::Running).then_some(instance);
        let has_pending_after =
            !self.pending_completions.is_empty() || service.work == WorkAmount::ZERO;
        let next_boundary_after = Self::boundary_for(
            now,
            rate_after,
            running_after.map(|_| &started_record),
            has_pending_after,
        )?;
        let pending_completions = (service.work == WorkAmount::ZERO)
            .then_some(PreemptivePendingCompletionEdit {
                allocation: started,
                before: false,
                after: true,
            })
            .into_iter()
            .collect();
        Ok(PreemptivePreemptionPlan {
            preempted,
            started: allocation.clone(),
            transition: PreemptiveTransition {
                resource: self.resource,
                rate_before: self.rate,
                rate_after,
                now_before: self.now,
                now_after: self.now,
                allocations: vec![PreemptiveAllocationEdit {
                    allocation: started,
                    before: None,
                    after: Some(allocation),
                }],
                pending_completions,
                records: vec![
                    PreemptiveRecordEdit {
                        instance: victim_allocation.instance,
                        before: Some(victim_before),
                        after: Some(victim_after),
                    },
                    PreemptiveRecordEdit {
                        instance,
                        before: None,
                        after: Some(started_record),
                    },
                ],
                running_before: self.running,
                running_after,
                next_boundary_before: self.next_boundary,
                next_boundary_after,
            },
        })
    }

    pub(in crate::engine_v2::resource) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<PreemptiveAdmissionPlan, EngineV2Error> {
        if self.planning_allocation(id).is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let service = demand.service.as_ref().ok_or_else(|| {
            EngineV2Error::ModelValidation("service metadata is required".to_string())
        })?;
        let rate_after = self.rate.normalized()?;
        if rate_after.is_zero() && service.work != WorkAmount::ZERO {
            return Err(EngineV2Error::InvalidRate(
                "preemptive server rate must be positive".to_string(),
            ));
        }
        if self.planning_record(instance).is_some() {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        }
        if self.pending_completions.contains(&id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("allocation {} already has a pending completion", id.0),
            });
        }
        let allocation = Allocation {
            id,
            resource: self.resource,
            instance,
            capacity: demand.capacity,
            lane: None,
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        };
        let status = if service.work == WorkAmount::ZERO {
            ServiceStatus::Completed
        } else {
            ServiceStatus::Running
        };
        let record = PreemptiveRecord {
            allocation: id,
            request: ServiceRequest {
                instance,
                identity: service.identity.clone(),
                work: service.work,
                capacity: demand.capacity,
                priority: service.priority,
                weight: service.weight,
            },
            remaining: ExactWork::from_amount(service.work),
            status,
        };
        let running_after = (status == ServiceStatus::Running).then_some(instance);
        let has_pending_after =
            !self.pending_completions.is_empty() || service.work == WorkAmount::ZERO;
        let next_boundary_after = Self::boundary_for(
            now,
            rate_after,
            running_after.map(|_| &record),
            has_pending_after,
        )?;
        let pending_completions = (service.work == WorkAmount::ZERO)
            .then_some(PreemptivePendingCompletionEdit {
                allocation: id,
                before: false,
                after: true,
            })
            .into_iter()
            .collect();
        Ok(PreemptiveAdmissionPlan {
            allocation: allocation.clone(),
            transition: PreemptiveTransition {
                resource: self.resource,
                rate_before: self.rate,
                rate_after,
                now_before: self.now,
                now_after: self.now,
                allocations: vec![PreemptiveAllocationEdit {
                    allocation: id,
                    before: None,
                    after: Some(allocation),
                }],
                pending_completions,
                records: vec![PreemptiveRecordEdit {
                    instance,
                    before: None,
                    after: Some(record),
                }],
                running_before: self.running,
                running_after,
                next_boundary_before: self.next_boundary,
                next_boundary_after,
            },
        })
    }

    pub(in crate::engine_v2::resource) fn plan_resume_preempted(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<PreemptiveResumePlan, EngineV2Error> {
        let allocation_record = self
            .planning_allocation(allocation)
            .cloned()
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-resume",
                message: format!("unknown allocation id {}", allocation.0),
            })?;
        self.require_current_tick(now)?;
        if self.running.is_some() {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        }
        let before = self
            .planning_record(allocation_record.instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(allocation_record.instance.0))?;
        if before.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-resume",
                message: format!(
                    "instance {} diverges from allocation {}",
                    allocation_record.instance.0, allocation.0
                ),
            });
        }
        if before.status != ServiceStatus::Paused {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        }
        let mut after = before.clone();
        after.status = ServiceStatus::Running;
        let next_boundary_after = Self::boundary_for(
            now,
            self.rate,
            Some(&after),
            !self.pending_completions.is_empty(),
        )?;
        Ok(PreemptiveResumePlan {
            resumed: allocation,
            next_boundary: next_boundary_after,
            transition: PreemptiveTransition {
                resource: self.resource,
                rate_before: self.rate,
                rate_after: self.rate,
                now_before: self.now,
                now_after: self.now,
                allocations: Vec::new(),
                pending_completions: Vec::new(),
                records: vec![PreemptiveRecordEdit {
                    instance: allocation_record.instance,
                    before: Some(before),
                    after: Some(after),
                }],
                running_before: self.running,
                running_after: Some(allocation_record.instance),
                next_boundary_before: self.next_boundary,
                next_boundary_after,
            },
        })
    }
}
