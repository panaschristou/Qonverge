use super::{
    AdmissionRejection, Allocation, AllocationId, Arbiter, BTreeMap, DivisibleAdmissionPlan,
    DivisibleAdvancePlan, DivisibleAllocationEdit, DivisibleCompletionPlan,
    DivisiblePendingCompletionEdit, DivisibleRecordEdit, DivisibleServer, DivisibleTransition,
    DurationTick, EngineV2Error, ExactWork, InstanceId, ResourceDemand, ServiceModel,
    ServiceRecord, ServiceRequest, ServiceStatus, Tick, WorkAmount, WorkRate,
};

impl DivisibleServer {
    pub(in crate::engine_v2::resource) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<DivisibleAdmissionPlan, EngineV2Error> {
        if self.allocations.contains_key(&id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        if self.records.contains_key(&instance) {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                },
            ));
        }
        let service = demand.service.as_ref().ok_or_else(|| {
            EngineV2Error::ModelValidation("service metadata is required".to_string())
        })?;
        let request = ServiceRequest {
            instance,
            identity: service.identity.clone(),
            work: service.work,
            capacity: demand.capacity,
            priority: service.priority,
            weight: service.weight,
        };
        let status = if request.work == WorkAmount::ZERO {
            ServiceStatus::Completed
        } else {
            ServiceStatus::Running
        };
        let mut incoming = ServiceRecord {
            allocation: id,
            remaining: ExactWork::from_amount(request.work),
            request,
            rate: WorkRate::ZERO,
            status,
        };
        let (records, rate_boundary) = match &self.model {
            ServiceModel::ReservedCapacity(rate) => {
                let incoming_boundary = if status == ServiceStatus::Running {
                    let rate = rate.normalized()?;
                    if rate.is_zero() {
                        return Err(EngineV2Error::InvalidRate(format!(
                            "instance {} received zero service rate",
                            instance.0
                        )));
                    }
                    incoming.rate = rate;
                    let duration = incoming.remaining.ticks_to_complete(rate)?;
                    Some(now.checked_add(duration)?)
                } else {
                    None
                };
                let rate_boundary = match (self.next_boundary, incoming_boundary) {
                    (Some(existing), Some(incoming)) => Some(existing.min(incoming)),
                    (Some(existing), None) => Some(existing),
                    (None, incoming) => incoming,
                };
                (
                    vec![DivisibleRecordEdit {
                        instance,
                        before: None,
                        after: Some(incoming),
                    }],
                    rate_boundary,
                )
            }
            ServiceModel::RateShared(_) => {
                let mut running = self.running_records();
                if status == ServiceStatus::Running {
                    running.insert(instance, incoming.clone());
                }
                let (rates, rate_boundary) = self.project_rates(now, &running)?;
                if let Some(rate) = rates.get(&instance) {
                    incoming.rate = *rate;
                }

                let mut records = rates
                    .iter()
                    .filter_map(|(active_instance, rate)| {
                        if *active_instance == instance {
                            return None;
                        }
                        let before = self
                            .records
                            .get(active_instance)
                            .expect("projected running record exists")
                            .clone();
                        let mut after = before.clone();
                        after.rate = *rate;
                        (before != after).then_some(DivisibleRecordEdit {
                            instance: *active_instance,
                            before: Some(before),
                            after: Some(after),
                        })
                    })
                    .collect::<Vec<_>>();
                records.push(DivisibleRecordEdit {
                    instance,
                    before: None,
                    after: Some(incoming),
                });
                records.sort_by_key(|edit| edit.instance);
                (records, rate_boundary)
            }
        };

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
        let pending_after = status == ServiceStatus::Completed;
        let pending_before = self.pending_completions.contains(&id);
        let pending_completions = (pending_after && !pending_before)
            .then_some(DivisiblePendingCompletionEdit {
                allocation: id,
                before: pending_before,
                after: true,
            })
            .into_iter()
            .collect();
        let next_boundary_after = if pending_after || !self.pending_completions.is_empty() {
            Some(now)
        } else {
            rate_boundary
        };
        Ok(DivisibleAdmissionPlan {
            allocation: allocation.clone(),
            transition: DivisibleTransition {
                resource: self.resource,
                now_before: self.now,
                now_after: self.now,
                allocations: vec![DivisibleAllocationEdit {
                    allocation: id,
                    before: None,
                    after: Some(allocation),
                }],
                pending_completions,
                records,
                next_boundary_before: self.next_boundary,
                next_boundary_after,
            },
        })
    }

    pub(in crate::engine_v2::resource) fn plan_completion(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<DivisibleCompletionPlan, EngineV2Error> {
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
        let released = self.allocations.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-service",
                message: format!(
                    "allocation {} is not active on resource {}",
                    allocation.0, self.resource.0
                ),
            }
        })?;
        let record = self
            .records
            .get(&released.instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(released.instance.0))?;
        if record.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!(
                    "allocation {} diverges from service record {}",
                    allocation.0, record.allocation.0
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
        let released_instance = released.instance;
        Ok(DivisibleCompletionPlan {
            released: released.clone(),
            next_boundary: self.next_boundary,
            transition: DivisibleTransition {
                resource: self.resource,
                now_before: self.now,
                now_after: self.now,
                allocations: vec![DivisibleAllocationEdit {
                    allocation,
                    before: Some(released),
                    after: None,
                }],
                pending_completions: Vec::new(),
                records: vec![DivisibleRecordEdit {
                    instance: released_instance,
                    before: Some(record),
                    after: None,
                }],
                next_boundary_before: self.next_boundary,
                next_boundary_after: self.next_boundary,
            },
        })
    }

    pub(in crate::engine_v2::resource) fn plan_cancellation(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<DivisibleCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let released = self.allocations.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-cancellation",
                message: format!(
                    "allocation {} is not active on resource {}",
                    allocation.0, self.resource.0
                ),
            }
        })?;
        let record = self
            .records
            .get(&released.instance)
            .cloned()
            .ok_or(EngineV2Error::UnknownInstance(released.instance.0))?;
        if record.allocation != allocation {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-cancellation",
                message: format!(
                    "allocation {} diverges from service record {}",
                    allocation.0, record.allocation.0
                ),
            });
        }

        let mut running = self.running_records();
        running.remove(&released.instance);
        let (rates, running_boundary) = self.project_rates(now, &running)?;
        let mut records = Vec::with_capacity(rates.len().saturating_add(1));
        for (instance, rate) in rates {
            let before = self
                .records
                .get(&instance)
                .cloned()
                .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
            let mut after = before.clone();
            after.rate = rate;
            if before != after {
                records.push(DivisibleRecordEdit {
                    instance,
                    before: Some(before),
                    after: Some(after),
                });
            }
        }
        records.push(DivisibleRecordEdit {
            instance: released.instance,
            before: Some(record),
            after: None,
        });
        records.sort_by_key(|edit| edit.instance);

        let pending_before = self.pending_completions.contains(&allocation);
        let pending_completions = pending_before
            .then_some(DivisiblePendingCompletionEdit {
                allocation,
                before: true,
                after: false,
            })
            .into_iter()
            .collect();
        let pending_remains = self.pending_completions.len() > usize::from(pending_before);
        let next_boundary = if pending_remains {
            Some(now)
        } else {
            running_boundary
        };
        Ok(DivisibleCompletionPlan {
            released: released.clone(),
            next_boundary,
            transition: DivisibleTransition {
                resource: self.resource,
                now_before: self.now,
                now_after: self.now,
                allocations: vec![DivisibleAllocationEdit {
                    allocation,
                    before: Some(released),
                    after: None,
                }],
                pending_completions,
                records,
                next_boundary_before: self.next_boundary,
                next_boundary_after: next_boundary,
            },
        })
    }

    pub(in crate::engine_v2::resource) fn plan_advance_to(
        &self,
        target: Tick,
    ) -> Result<DivisibleAdvancePlan, EngineV2Error> {
        let elapsed = target.checked_duration_since(self.now)?;
        if let Some(boundary) = self.next_boundary {
            if target > boundary {
                return Err(EngineV2Error::BoundaryCrossed {
                    boundary: boundary.raw(),
                    requested: target.raw(),
                });
            }
        }

        let before_records = self.running_records();
        let mut after_records = before_records.clone();
        let mut completed_instances = Vec::new();
        if elapsed != DurationTick::ZERO {
            for (instance, record) in &mut after_records {
                let (remaining, finished) = record.remaining.consume(record.rate, elapsed)?;
                record.remaining = remaining;
                if finished {
                    record.status = ServiceStatus::Completed;
                    completed_instances.push(*instance);
                }
            }
        }
        let running_after = after_records
            .iter()
            .filter_map(|(instance, record)| {
                (record.status == ServiceStatus::Running).then_some((*instance, record.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        let (rates, next_boundary_after) = self.project_rates(target, &running_after)?;
        for (instance, rate) in rates {
            after_records
                .get_mut(&instance)
                .ok_or(EngineV2Error::UnknownInstance(instance.0))?
                .rate = rate;
        }
        let records = before_records
            .into_iter()
            .filter_map(|(instance, before)| {
                let after = after_records
                    .get(&instance)
                    .expect("projected active record exists")
                    .clone();
                (before != after).then_some(DivisibleRecordEdit {
                    instance,
                    before: Some(before),
                    after: Some(after),
                })
            })
            .collect();

        let mut completed = self.pending_completions.iter().copied().collect::<Vec<_>>();
        for instance in completed_instances {
            let record = after_records
                .get(&instance)
                .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
            let allocation = self.allocations.get(&record.allocation).ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "resource-progress",
                    message: format!("completed instance {} has no allocation", instance.0),
                }
            })?;
            if allocation.instance != instance {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "resource-progress",
                    message: format!(
                        "completed instance {} diverges from allocation {}",
                        instance.0, record.allocation.0
                    ),
                });
            }
            completed.push(record.allocation);
        }
        completed.sort_unstable();
        completed.dedup();

        Ok(DivisibleAdvancePlan {
            completed,
            next_boundary: next_boundary_after,
            transition: DivisibleTransition {
                resource: self.resource,
                now_before: self.now,
                now_after: target,
                allocations: Vec::new(),
                pending_completions: self
                    .pending_completions
                    .iter()
                    .copied()
                    .map(|allocation| DivisiblePendingCompletionEdit {
                        allocation,
                        before: true,
                        after: false,
                    })
                    .collect(),
                records,
                next_boundary_before: self.next_boundary,
                next_boundary_after,
            },
        })
    }
}
