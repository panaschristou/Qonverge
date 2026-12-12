use super::{
    append_allocation_signature, AdmissionDecision, AdmissionRejection, Allocation, AllocationId,
    Arbiter, BatchDiscipline, BatchFormationEvidence, BatchMemberStatus, BatchServer,
    EngineV2Error, InstanceId, ResourceDelta, ResourceDemand, ResourceId, ResourceSignature, Tick,
};

impl Arbiter for BatchServer {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        if let Err(reason) = self.validate_demand(demand) {
            return AdmissionDecision::Fault(EngineV2Error::ModelValidation(reason));
        }
        if self.discipline.is_cohort()
            && self
                .records
                .values()
                .any(|record| record.status == BatchMemberStatus::Ready)
        {
            return AdmissionDecision::Rejected(AdmissionRejection::BatchUnavailable {
                resource: self.resource,
            });
        }
        AdmissionDecision::Prepared(())
    }

    fn prepare_admission(
        &self,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> AdmissionDecision {
        let outcome = self.can_admit(demand);
        if matches!(&outcome, AdmissionDecision::Fault(_)) {
            return outcome;
        }
        if now != self.now {
            return AdmissionDecision::Rejected(AdmissionRejection::TimingUnavailable {
                resource: self.resource,
                current: self.now,
                requested: now,
            });
        }
        match outcome {
            AdmissionDecision::Prepared(())
                if self
                    .records
                    .values()
                    .any(|record| record.allocation.instance == instance) =>
            {
                AdmissionDecision::Rejected(AdmissionRejection::OwnershipUnavailable {
                    resource: self.resource,
                })
            }
            outcome => outcome,
        }
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        let plan = self.plan_admission(id, instance, demand, now)?;
        plan.transition.apply(self)?;
        Ok(plan.allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        let plan = self.plan_completion(allocation, now)?;
        plan.transition.apply(self)?;
        Ok(ResourceDelta {
            released: vec![plan.released],
            next_boundary: plan.next_boundary,
            ..ResourceDelta::default()
        })
    }

    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        let plan = self.plan_advance_to(target)?;
        plan.transition.apply(self)?;
        Ok(ResourceDelta {
            formed_batches: plan.formed_batches,
            next_boundary: plan.transition.next_boundary_after,
            ..ResourceDelta::default()
        })
    }

    fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        if self.discipline.is_event_driven() {
            None
        } else {
            self.next_boundary
        }
    }

    fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        bytes.extend_from_slice(&(self.max_size as u64).to_le_bytes());
        bytes.extend_from_slice(&self.timeout.raw().to_le_bytes());
        bytes.extend_from_slice(&self.cost.version().to_le_bytes());
        let cost_signature = self.cost.normalized_signature();
        bytes.extend_from_slice(&(cost_signature.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&cost_signature);
        match self.discipline {
            BatchDiscipline::Independent => bytes.push(0),
            BatchDiscipline::EventDrivenIndependent => bytes.push(2),
            BatchDiscipline::DrainBeforeRefill { device } => {
                bytes.push(1);
                bytes.extend_from_slice(&device.0.to_le_bytes());
            }
        }
        bytes.extend_from_slice(&self.now.raw().to_le_bytes());
        match self.next_boundary {
            Some(boundary) => {
                bytes.push(1);
                bytes.extend_from_slice(&boundary.raw().to_le_bytes());
            }
            None => bytes.push(0),
        }
        bytes.extend_from_slice(&self.next_batch.to_le_bytes());
        bytes.extend_from_slice(&(self.issued_timeouts.len() as u64).to_le_bytes());
        for timeout in &self.issued_timeouts {
            bytes.extend_from_slice(&timeout.resource.0.to_le_bytes());
            bytes.extend_from_slice(&timeout.compatibility.0.to_le_bytes());
            bytes.extend_from_slice(&timeout.head.0.to_le_bytes());
            bytes.extend_from_slice(&timeout.at.raw().to_le_bytes());
        }
        bytes.extend_from_slice(&(self.queue.len() as u64).to_le_bytes());
        for allocation in &self.queue {
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
        }
        bytes.extend_from_slice(&(self.records.len() as u64).to_le_bytes());
        for record in self.records.values() {
            append_allocation_signature(&record.allocation, &mut bytes);
            bytes.extend_from_slice(&record.compatibility.0.to_le_bytes());
            bytes.extend_from_slice(&record.enqueued_at.raw().to_le_bytes());
            bytes.extend_from_slice(&record.work.raw().to_le_bytes());
            bytes.push(match record.status {
                BatchMemberStatus::Queued => 0,
                BatchMemberStatus::Ready => 1,
            });
        }
        bytes.extend_from_slice(&(self.active_receipts.len() as u64).to_le_bytes());
        for (batch, receipt) in &self.active_receipts {
            bytes.extend_from_slice(&batch.0.to_le_bytes());
            bytes.extend_from_slice(&receipt.resource.0.to_le_bytes());
            bytes.extend_from_slice(&receipt.formed_at.raw().to_le_bytes());
            match receipt.evidence {
                BatchFormationEvidence::Capacity {
                    eligible_count,
                    max_size,
                } => {
                    bytes.push(0);
                    bytes.extend_from_slice(&eligible_count.to_le_bytes());
                    bytes.extend_from_slice(&max_size.to_le_bytes());
                }
                BatchFormationEvidence::Timeout(timeout) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&timeout.resource.0.to_le_bytes());
                    bytes.extend_from_slice(&timeout.compatibility.0.to_le_bytes());
                    bytes.extend_from_slice(&timeout.head.0.to_le_bytes());
                    bytes.extend_from_slice(&timeout.at.raw().to_le_bytes());
                }
            }
            bytes.extend_from_slice(&receipt.compatibility.0.to_le_bytes());
            bytes.extend_from_slice(&receipt.leader.0.to_le_bytes());
            bytes.extend_from_slice(&(receipt.members.len() as u64).to_le_bytes());
            for member in &receipt.members {
                bytes.extend_from_slice(&member.allocation.0.to_le_bytes());
                bytes.extend_from_slice(&member.instance.0.to_le_bytes());
                bytes.extend_from_slice(&member.compatibility.0.to_le_bytes());
                bytes.extend_from_slice(&member.enqueued_at.raw().to_le_bytes());
                bytes.extend_from_slice(&member.work.raw().to_le_bytes());
            }
            bytes.extend_from_slice(&receipt.cost_function_version.to_le_bytes());
            bytes.extend_from_slice(&(receipt.cost_function_signature.len() as u64).to_le_bytes());
            bytes.extend_from_slice(&receipt.cost_function_signature);
            bytes.extend_from_slice(&receipt.formed_work.raw().to_le_bytes());
            bytes.extend_from_slice(&receipt.controller.0.to_le_bytes());
            append_allocation_signature(&receipt.physical_allocation, &mut bytes);
            receipt.descriptor.append_signature(&mut bytes);
            bytes.extend_from_slice(&(receipt.completion_events.len() as u64).to_le_bytes());
            for event in &receipt.completion_events {
                event.append_signature(&mut bytes);
            }
        }
        bytes.extend_from_slice(&(self.formation_witnesses.len() as u64).to_le_bytes());
        for (batch, witness) in &self.formation_witnesses {
            bytes.extend_from_slice(&batch.0.to_le_bytes());
            bytes.extend_from_slice(&witness.resource.0.to_le_bytes());
            bytes.extend_from_slice(&witness.formed_at.raw().to_le_bytes());
            bytes.extend_from_slice(&witness.compatibility.0.to_le_bytes());
            match witness.evidence {
                BatchFormationEvidence::Capacity {
                    eligible_count,
                    max_size,
                } => {
                    bytes.push(0);
                    bytes.extend_from_slice(&eligible_count.to_le_bytes());
                    bytes.extend_from_slice(&max_size.to_le_bytes());
                }
                BatchFormationEvidence::Timeout(timeout) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&timeout.resource.0.to_le_bytes());
                    bytes.extend_from_slice(&timeout.compatibility.0.to_le_bytes());
                    bytes.extend_from_slice(&timeout.head.0.to_le_bytes());
                    bytes.extend_from_slice(&timeout.at.raw().to_le_bytes());
                }
            }
            bytes.extend_from_slice(&witness.max_size.to_le_bytes());
            bytes.extend_from_slice(&witness.timeout.raw().to_le_bytes());
            bytes.extend_from_slice(&witness.eligibility_authority.compatibility.0.to_le_bytes());
            bytes.extend_from_slice(&witness.eligibility_authority.eligible_count.to_le_bytes());
            bytes.extend_from_slice(&(witness.eligible_members.len() as u64).to_le_bytes());
            for member in &witness.eligible_members {
                bytes.extend_from_slice(&member.allocation.0.to_le_bytes());
                bytes.extend_from_slice(&member.instance.0.to_le_bytes());
                bytes.extend_from_slice(&member.compatibility.0.to_le_bytes());
                bytes.extend_from_slice(&member.enqueued_at.raw().to_le_bytes());
                bytes.extend_from_slice(&member.work.raw().to_le_bytes());
            }
            bytes.extend_from_slice(&witness.selected_count.to_le_bytes());
            bytes.extend_from_slice(&witness.cost_function_version.to_le_bytes());
            bytes.extend_from_slice(&(witness.cost_function_signature.len() as u64).to_le_bytes());
            bytes.extend_from_slice(&witness.cost_function_signature);
            bytes.extend_from_slice(&witness.formed_work.raw().to_le_bytes());
            bytes.extend_from_slice(&(witness.completion_events.len() as u64).to_le_bytes());
            for event in &witness.completion_events {
                event.append_signature(&mut bytes);
            }
        }
        bytes.extend_from_slice(&(self.completion_anchors.len() as u64).to_le_bytes());
        for (batch, anchor) in &self.completion_anchors {
            bytes.extend_from_slice(&batch.0.to_le_bytes());
            bytes.extend_from_slice(&anchor.resource.0.to_le_bytes());
            bytes.extend_from_slice(&anchor.batch.0.to_le_bytes());
            bytes.extend_from_slice(&anchor.eligible_count.to_le_bytes());
            bytes.extend_from_slice(&(anchor.members.len() as u64).to_le_bytes());
            for member in &anchor.members {
                bytes.extend_from_slice(&member.0.to_le_bytes());
            }
            bytes.extend_from_slice(&(anchor.events.len() as u64).to_le_bytes());
            for event in &anchor.events {
                event.append_signature(&mut bytes);
            }
        }
        ResourceSignature(bytes)
    }
}
