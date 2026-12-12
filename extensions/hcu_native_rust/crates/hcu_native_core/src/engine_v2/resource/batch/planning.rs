#[cfg(test)]
use super::record_receipt_discovery_visit;
use super::{
    ActiveBatchReceipt, AdmissionRejection, Allocation, AllocationId, Arbiter, BTreeMap, BTreeSet,
    BatchAdmissionPlan, BatchAdvancePlan, BatchCompletionAnchor, BatchCompletionPlan,
    BatchCostFunction, BatchDiscipline, BatchFormation, BatchFormationEvidence,
    BatchFormationReason, BatchFormationWitness, BatchMemberRecord, BatchMemberStatus,
    BatchMemberView, BatchReceiptAttachmentPlan, BatchRecordStore, BatchServer, BatchTimeoutEvent,
    BatchTimeoutFormationPlan, BatchTransitionBuilder, CapacityVector, DurationTick, EngineV2Error,
    InstanceId, ResourceDemand, ResourceId, Tick, VecDeque, WindowId,
};

impl BatchServer {
    pub fn new(
        resource: ResourceId,
        max_size: usize,
        timeout: DurationTick,
        cost: Box<dyn BatchCostFunction>,
    ) -> Result<Self, EngineV2Error> {
        Self::with_discipline(
            resource,
            max_size,
            timeout,
            cost,
            BatchDiscipline::Independent,
        )
    }

    pub fn with_discipline(
        resource: ResourceId,
        max_size: usize,
        timeout: DurationTick,
        cost: Box<dyn BatchCostFunction>,
        discipline: BatchDiscipline,
    ) -> Result<Self, EngineV2Error> {
        if max_size == 0 {
            return Err(EngineV2Error::ModelValidation(format!(
                "batch resource {} must have positive capacity",
                resource.0
            )));
        }
        Ok(Self {
            resource,
            max_size,
            timeout,
            cost,
            discipline,
            now: Tick::ZERO,
            queue: VecDeque::new(),
            records: BatchRecordStore::new(max_size),
            next_boundary: None,
            next_batch: 0,
            issued_timeouts: BTreeSet::new(),
            active_receipts: BTreeMap::new(),
            active_member_batches: BTreeMap::new(),
            formation_witnesses: BTreeMap::new(),
            completion_anchors: BTreeMap::new(),
        })
    }

    pub fn status(&self, allocation: AllocationId) -> Result<BatchMemberStatus, EngineV2Error> {
        self.records
            .get(&allocation)
            .map(|record| record.status)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-query",
                message: format!("allocation {} has no batch member", allocation.0),
            })
    }

    pub(in crate::engine_v2::resource) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<BatchAdmissionPlan, EngineV2Error> {
        if self.records.contains_key(&id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let batch = self
            .validate_demand(demand)
            .map_err(EngineV2Error::ModelValidation)?;
        let allocation = Allocation {
            id,
            resource: self.resource,
            instance,
            capacity: CapacityVector::ZERO,
            lane: None,
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        };
        let mut builder = BatchTransitionBuilder::new(self);
        builder.inserted_queue.push((id, self.queue.len()));
        builder.set_record(
            id,
            Some(BatchMemberRecord {
                allocation: allocation.clone(),
                compatibility: batch.compatibility,
                enqueued_at: now,
                work: batch.work,
                status: BatchMemberStatus::Queued,
            }),
        );
        builder.recalculate_boundary()?;
        Ok(BatchAdmissionPlan {
            allocation,
            transition: builder.transition(),
        })
    }

    pub(in crate::engine_v2::resource) fn plan_advance_to(
        &self,
        target: Tick,
    ) -> Result<BatchAdvancePlan, EngineV2Error> {
        if target < self.now {
            return Err(EngineV2Error::TimeRegression {
                current: self.now.raw(),
                requested: target.raw(),
            });
        }
        if let Some(boundary) = self
            .next_boundary
            .filter(|_| !self.discipline.is_event_driven())
        {
            if target > boundary {
                return Err(EngineV2Error::BoundaryCrossed {
                    boundary: boundary.raw(),
                    requested: target.raw(),
                });
            }
        }
        let mut builder = BatchTransitionBuilder::new(self);
        builder.now_after = target;
        let mut formed_batches = Vec::new();
        if !self.discipline.is_event_driven() {
            while let Some((group, reason)) = builder.next_due_group()? {
                let evidence = match reason {
                    BatchFormationReason::Capacity => BatchFormationEvidence::Capacity {
                        eligible_count: u64::try_from(group.len)
                            .map_err(|_| EngineV2Error::IdentityOverflow("batch eligible count"))?,
                        max_size: u64::try_from(self.max_size)
                            .map_err(|_| EngineV2Error::IdentityOverflow("batch max size"))?,
                    },
                    BatchFormationReason::Timeout => {
                        BatchFormationEvidence::Timeout(BatchTimeoutEvent {
                            resource: self.resource,
                            compatibility: group.compatibility,
                            head: group.head,
                            at: target,
                        })
                    }
                };
                formed_batches.push(builder.form_batch(group.compatibility, reason, evidence)?);
            }
        }
        builder.recalculate_boundary()?;
        Ok(BatchAdvancePlan {
            formed_batches,
            transition: builder.transition(),
        })
    }

    pub(in crate::engine_v2::resource) fn plan_timeout_formation(
        &self,
        expected: BatchTimeoutEvent,
        now: Tick,
    ) -> Result<BatchTimeoutFormationPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let mut builder = BatchTransitionBuilder::new(self);
        if builder.timeout_event()? != Some(expected) {
            return Ok(BatchTimeoutFormationPlan {
                formation: None,
                transition: builder.transition(),
            });
        }
        let formation = match builder.next_due_group()? {
            Some((group, reason)) => {
                let evidence = match reason {
                    BatchFormationReason::Capacity => BatchFormationEvidence::Capacity {
                        eligible_count: u64::try_from(group.len)
                            .map_err(|_| EngineV2Error::IdentityOverflow("batch eligible count"))?,
                        max_size: u64::try_from(self.max_size)
                            .map_err(|_| EngineV2Error::IdentityOverflow("batch max size"))?,
                    },
                    BatchFormationReason::Timeout => BatchFormationEvidence::Timeout(expected),
                };
                Some(builder.form_batch(group.compatibility, reason, evidence)?)
            }
            None => None,
        };
        builder.recalculate_boundary()?;
        Ok(BatchTimeoutFormationPlan {
            formation,
            transition: builder.transition(),
        })
    }

    pub(in crate::engine_v2::resource) fn plan_completion(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<BatchCompletionPlan, EngineV2Error> {
        let batch = self.active_receipts.iter().find_map(|(batch, receipt)| {
            #[cfg(test)]
            record_receipt_discovery_visit();
            receipt
                .members
                .iter()
                .any(|member| member.allocation == allocation)
                .then_some(*batch)
        });
        self.plan_completion_with_authority(allocation, batch, now)
    }

    pub(in crate::engine_v2::resource) fn plan_active_batch_member_completion(
        &self,
        allocation: AllocationId,
        batch: WindowId,
        now: Tick,
    ) -> Result<BatchCompletionPlan, EngineV2Error> {
        self.plan_completion_with_authority(allocation, Some(batch), now)
    }

    pub(super) fn plan_completion_with_authority(
        &self,
        allocation: AllocationId,
        batch: Option<WindowId>,
        now: Tick,
    ) -> Result<BatchCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let record = self.records.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} has no batch member", allocation.0),
            }
        })?;
        if record.status != BatchMemberStatus::Ready {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::BatchUnavailable {
                    resource: self.resource,
                },
            ));
        }
        let mut builder = BatchTransitionBuilder::new(self);
        builder.set_record(allocation, None);
        if let Some(batch) = batch {
            let receipt =
                self.active_receipts
                    .get(&batch)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "resource-completion",
                        message: "batch completion authority has no active receipt".to_string(),
                    })?;
            self.validate_active_receipt(receipt)?;
            if !receipt
                .members
                .iter()
                .any(|member| member.allocation == allocation)
            {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "resource-completion",
                    message: "batch completion authority omits the allocation".to_string(),
                });
            }
            if receipt.members.iter().all(|member| {
                member.allocation == allocation || !self.records.contains_key(&member.allocation)
            }) {
                builder.active_receipts.insert(batch, None);
                builder.formation_witnesses.insert(batch, None);
                builder.completion_anchors.insert(batch, None);
            }
        }
        builder.recalculate_boundary()?;
        let next_boundary = builder.next_boundary_after;
        Ok(BatchCompletionPlan {
            released: record.allocation,
            next_boundary,
            transition: builder.transition(),
        })
    }

    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn plan_receipt_attachment(
        &self,
        receipt: ActiveBatchReceipt,
        witness: BatchFormationWitness,
    ) -> Result<BatchReceiptAttachmentPlan, EngineV2Error> {
        self.validate_receipt(&receipt)?;
        self.validate_witness(&receipt, &witness)?;
        self.validate_witness_server_closure(&receipt, &witness)?;
        if self.active_receipts.contains_key(&receipt.batch)
            || self.formation_witnesses.contains_key(&receipt.batch)
            || self.completion_anchors.contains_key(&receipt.batch)
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "batch-receipt",
                message: format!(
                    "batch {} already has active formation authority",
                    receipt.batch.0
                ),
            });
        }
        let batch = receipt.batch;
        let anchor = BatchCompletionAnchor {
            resource: receipt.resource,
            batch,
            eligible_count: witness.eligibility_authority.eligible_count,
            members: receipt
                .members
                .iter()
                .map(|member| member.instance)
                .collect(),
            events: receipt.completion_events.clone(),
        };
        let mut builder = BatchTransitionBuilder::new(self);
        builder.active_receipts.insert(batch, Some(receipt));
        builder.formation_witnesses.insert(batch, Some(witness));
        builder.completion_anchors.insert(batch, Some(anchor));
        Ok(BatchReceiptAttachmentPlan {
            transition: builder.transition(),
        })
    }

    pub(in crate::engine_v2::resource) fn plan_formation_receipt_attachment(
        &self,
        formation: &BatchFormation,
        mut receipt: ActiveBatchReceipt,
        eligible_members: Vec<BatchMemberView>,
    ) -> Result<BatchReceiptAttachmentPlan, EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-receipt",
            message: message.to_string(),
        };
        let selected_count = u64::try_from(formation.member_views.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("batch selected count"))?;
        let max_size = u64::try_from(self.max_size)
            .map_err(|_| EngineV2Error::IdentityOverflow("batch max size"))?;
        let eligible_count = self
            .records
            .queued_group(formation.compatibility)
            .map_or(0, BTreeSet::len);
        if formation.resource != self.resource
            || formation.discipline != self.discipline
            || formation.formed_at != self.now
            || formation.id.0 != self.next_batch
            || formation.reason != formation.evidence.reason()
            || formation.members
                != formation
                    .member_views
                    .iter()
                    .map(|member| member.instance)
                    .collect::<Vec<_>>()
            || formation.allocations
                != formation
                    .member_views
                    .iter()
                    .map(|member| member.allocation)
                    .collect::<Vec<_>>()
            || eligible_members != formation.eligible_member_views
            || formation.member_views.is_empty()
            || formation.eligible_member_views != formation.member_views
            || !self.records.has_authority(&formation.eligibility_authority)
            || formation.eligibility_authority.compatibility != formation.compatibility
            || formation.eligibility_authority.eligible_count
                != u64::try_from(eligible_count)
                    .map_err(|_| EngineV2Error::IdentityOverflow("batch eligible count"))?
            || !self
                .records
                .queued_group(formation.compatibility)
                .into_iter()
                .flatten()
                .take(formation.member_views.len())
                .filter_map(|allocation| self.records.get(allocation))
                .map(BatchMemberRecord::view)
                .eq(formation.member_views.iter().cloned())
            || formation
                .eligible_member_views
                .iter()
                .any(|member| member.compatibility != formation.compatibility)
            || self.cost.cost(&formation.member_views)? != formation.cost
        {
            return Err(invalid(
                "formation receipt authority diverges from the planned batch",
            ));
        }
        match formation.evidence {
            BatchFormationEvidence::Capacity {
                eligible_count: evidence_count,
                max_size: evidence_max_size,
            } if evidence_count
                == u64::try_from(eligible_count)
                    .map_err(|_| EngineV2Error::IdentityOverflow("batch eligible count"))?
                && evidence_max_size == max_size
                && selected_count == max_size => {}
            BatchFormationEvidence::Timeout(timeout)
                if self.discipline.is_event_driven()
                    && self.issued_timeouts.contains(&timeout)
                    && timeout.resource == formation.resource
                    && timeout.compatibility == formation.compatibility
                    && timeout.head == formation.member_views[0].allocation
                    && timeout.at == formation.formed_at
                    && selected_count
                        == u64::try_from(eligible_count).map_err(|_| {
                            EngineV2Error::IdentityOverflow("batch eligible count")
                        })?
                    && selected_count < max_size => {}
            _ => {
                return Err(invalid(
                    "formation receipt evidence is not exact for the planned batch",
                ))
            }
        }
        receipt.cost_function_version = self.cost.version();
        receipt.cost_function_signature = self.cost.normalized_signature();
        if receipt.resource != formation.resource
            || receipt.batch != formation.id
            || receipt.formed_at != formation.formed_at
            || receipt.evidence != formation.evidence
            || receipt.compatibility != formation.compatibility
            || receipt.leader != formation.members[0]
            || receipt.members != formation.member_views
            || receipt.formed_work != formation.cost
        {
            return Err(invalid(
                "active receipt diverges from its direct formation authority",
            ));
        }
        self.validate_receipt_intrinsic(&receipt)?;
        if self.active_receipts.contains_key(&receipt.batch)
            || self.formation_witnesses.contains_key(&receipt.batch)
            || self.completion_anchors.contains_key(&receipt.batch)
        {
            return Err(invalid(
                "planned batch already has active formation authority",
            ));
        }
        let witness = BatchFormationWitness {
            resource: receipt.resource,
            batch: receipt.batch,
            formed_at: receipt.formed_at,
            compatibility: receipt.compatibility,
            evidence: receipt.evidence,
            max_size,
            timeout: self.timeout,
            eligible_members,
            selected_count,
            cost_function_version: self.cost.version(),
            cost_function_signature: self.cost.normalized_signature(),
            formed_work: receipt.formed_work,
            completion_events: receipt.completion_events.clone(),
            eligibility_authority: formation.eligibility_authority.clone(),
        };
        let anchor = BatchCompletionAnchor {
            resource: receipt.resource,
            batch: receipt.batch,
            eligible_count: witness.eligibility_authority.eligible_count,
            members: receipt
                .members
                .iter()
                .map(|member| member.instance)
                .collect(),
            events: receipt.completion_events.clone(),
        };
        let mut builder = BatchTransitionBuilder::new(self);
        builder.active_receipts.insert(receipt.batch, Some(receipt));
        builder
            .formation_witnesses
            .insert(witness.batch, Some(witness));
        builder
            .completion_anchors
            .insert(anchor.batch, Some(anchor));
        Ok(BatchReceiptAttachmentPlan {
            transition: builder.transition(),
        })
    }
}
