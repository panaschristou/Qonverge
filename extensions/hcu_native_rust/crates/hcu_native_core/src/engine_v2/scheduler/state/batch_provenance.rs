use std::collections::BTreeMap;

use super::super::{BatchFormationEvidence, BatchFormationReason, EventPayload};
use super::{
    append_allocation_signature, append_bytes, delta_invariant, signature_len, ActiveBatchReceipt,
    Allocation, AllocationId, BatchMemberView, CohortId, DurationTick, EngineV2Error, InstanceId,
    LogicalOpId, QueueIdentity, ResourceId, ScheduledEvent, SequenceId, Tick, WindowId, WorkAmount,
};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchFormationKey {
    pub resource: ResourceId,
    pub batch: WindowId,
}

impl BatchFormationKey {
    pub const fn new(resource: ResourceId, batch: WindowId) -> Self {
        Self { resource, batch }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchFormationProvenance {
    pub key: BatchFormationKey,
    pub compatibility: CohortId,
    pub reason: BatchFormationReason,
    pub evidence: BatchFormationEvidence,
    pub leader: InstanceId,
    pub members: Vec<InstanceId>,
    pub member_allocations: Vec<AllocationId>,
    pub controller: ResourceId,
    pub physical_allocation: Allocation,
    pub formed_at: Tick,
    pub formed_work: WorkAmount,
    pub duration: DurationTick,
    pub completion_at: Tick,
    pub completion_sequences: BTreeMap<InstanceId, SequenceId>,
    pub queue: QueueIdentity,
    pub resource_label: String,
    pub capacity_units: u128,
}

impl BatchFormationProvenance {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.key.resource.0.to_le_bytes());
        bytes.extend_from_slice(&self.key.batch.0.to_le_bytes());
        bytes.extend_from_slice(&self.compatibility.0.to_le_bytes());
        bytes.push(match self.reason {
            BatchFormationReason::Capacity => 0,
            BatchFormationReason::Timeout => 1,
        });
        match self.evidence {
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
        bytes.extend_from_slice(&self.leader.0.to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.members.len()).to_le_bytes());
        for member in &self.members {
            bytes.extend_from_slice(&member.0.to_le_bytes());
        }
        bytes.extend_from_slice(&signature_len(self.member_allocations.len()).to_le_bytes());
        for allocation in &self.member_allocations {
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
        }
        bytes.extend_from_slice(&self.controller.0.to_le_bytes());
        append_allocation_signature(bytes, &self.physical_allocation);
        bytes.extend_from_slice(&self.formed_at.raw().to_le_bytes());
        bytes.extend_from_slice(&self.formed_work.raw().to_le_bytes());
        bytes.extend_from_slice(&self.duration.raw().to_le_bytes());
        bytes.extend_from_slice(&self.completion_at.raw().to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.completion_sequences.len()).to_le_bytes());
        for (member, sequence) in &self.completion_sequences {
            bytes.extend_from_slice(&member.0.to_le_bytes());
            bytes.extend_from_slice(&sequence.0.to_le_bytes());
        }
        self.queue.append_signature(bytes);
        append_bytes(bytes, self.resource_label.as_bytes());
        bytes.extend_from_slice(&self.capacity_units.to_le_bytes());
    }
}

pub(super) fn validate_batch_receipt_closure(
    provenance: &BatchFormationProvenance,
    receipt: &ActiveBatchReceipt,
) -> Result<(), EngineV2Error> {
    let member_instances = receipt
        .members
        .iter()
        .map(|member| member.instance)
        .collect::<Vec<_>>();
    let member_allocations = receipt
        .members
        .iter()
        .map(|member| member.allocation)
        .collect::<Vec<_>>();
    let completion_at = receipt.formed_at.checked_add(receipt.descriptor.duration)?;
    let completion_sequences = receipt
        .members
        .iter()
        .zip(&receipt.completion_events)
        .map(|(member, event)| {
            let canonical = ScheduledEvent::new(
                completion_at,
                event.key.sequence,
                EventPayload::Complete(member.instance),
            );
            if *event != canonical {
                return Err(delta_invariant(
                    "active batch receipt contains a noncanonical completion event",
                ));
            }
            Ok((member.instance, event.key.sequence))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let expected_enqueue = match receipt.evidence.reason() {
        BatchFormationReason::Capacity => receipt
            .members
            .iter()
            .map(|member| member.enqueued_at)
            .min()
            .ok_or_else(|| delta_invariant("active batch receipt has no member enqueue"))?,
        BatchFormationReason::Timeout => receipt.formed_at,
    };
    if provenance.key != BatchFormationKey::new(receipt.resource, receipt.batch)
        || provenance.compatibility != receipt.compatibility
        || provenance.reason != receipt.evidence.reason()
        || provenance.evidence != receipt.evidence
        || provenance.leader != receipt.leader
        || provenance.members != member_instances
        || provenance.member_allocations != member_allocations
        || provenance.controller != receipt.controller
        || provenance.physical_allocation != receipt.physical_allocation
        || provenance.formed_at != receipt.formed_at
        || provenance.formed_work != receipt.formed_work
        || provenance.duration != receipt.descriptor.duration
        || provenance.completion_at != completion_at
        || provenance.completion_sequences != completion_sequences
        || provenance.queue != receipt.descriptor.queue
        || provenance.resource_label != receipt.descriptor.resource_label
        || provenance.capacity_units != receipt.descriptor.capacity_units
        || receipt.descriptor.source != "batch"
        || receipt.descriptor.stage_signature != "batch:DQC_BATCH"
        || receipt.descriptor.queue_area_ticks != 0
        || receipt.descriptor.queue.enqueued_at != expected_enqueue
    {
        return Err(delta_invariant(
            "active batch provenance diverges from its resource receipt",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionIssuanceMember {
    pub member: BatchMemberView,
    pub logical: LogicalOpId,
    pub event: ScheduledEvent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionIssuance {
    pub key: BatchFormationKey,
    pub members: Vec<BatchCompletionIssuanceMember>,
}

impl BatchCompletionIssuance {
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.key.resource.0.to_le_bytes());
        bytes.extend_from_slice(&self.key.batch.0.to_le_bytes());
        bytes.extend_from_slice(&signature_len(self.members.len()).to_le_bytes());
        for issued in &self.members {
            bytes.extend_from_slice(&issued.member.allocation.0.to_le_bytes());
            bytes.extend_from_slice(&issued.member.instance.0.to_le_bytes());
            bytes.extend_from_slice(&issued.member.compatibility.0.to_le_bytes());
            bytes.extend_from_slice(&issued.member.enqueued_at.raw().to_le_bytes());
            bytes.extend_from_slice(&issued.member.work.raw().to_le_bytes());
            bytes.extend_from_slice(&issued.logical.job.0.to_le_bytes());
            bytes.extend_from_slice(&issued.logical.template.0.to_le_bytes());
            bytes.extend_from_slice(&issued.logical.iteration.to_le_bytes());
            bytes.extend_from_slice(&issued.logical.branch.to_le_bytes());
            bytes.extend_from_slice(&issued.logical.attempt.to_le_bytes());
            bytes.extend_from_slice(&issued.logical.instance.to_le_bytes());
            issued.event.append_signature(bytes);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchCompletionDependencyKey {
    pub witness: BatchFormationKey,
    pub witness_index: u64,
    pub allocation: AllocationId,
}

impl BatchCompletionDependencyKey {
    pub const fn new(
        witness: BatchFormationKey,
        witness_index: u64,
        allocation: AllocationId,
    ) -> Self {
        Self {
            witness,
            witness_index,
            allocation,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionDependency {
    pub key: BatchCompletionDependencyKey,
    pub member: BatchMemberView,
    pub logical: LogicalOpId,
    pub event: ScheduledEvent,
}
