use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

#[cfg(test)]
use std::cell::Cell;

use crate::engine_v2::foundation::queue::{PublicQueueOrigin, QueueIdentity};
use crate::engine_v2::foundation::{
    AdmissionRejection, AllocationId, BatchTimeoutEvent, CohortId, DurationTick, EngineV2Error,
    EventPayload, InstanceId, ResourceId, ScheduledEvent, Tick, WindowId,
};

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, ResourceDelta,
    ResourceSignature,
};
use super::demand::{BatchDemand, CapacityVector, ResourceDemand, WorkAmount};

mod cancellation;
mod execution;
mod planning;
mod projection;
mod store;
mod transition;
mod validation;

use projection::{BatchTransitionBuilder, QueuedGroupSummary};
pub(super) use store::{BatchMemberRecord, BatchRecordStore};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchTraceDescriptor {
    pub source: String,
    pub stage_signature: String,
    pub resource_label: String,
    pub queue: QueueIdentity,
    pub started_at: Tick,
    pub duration: DurationTick,
    pub capacity_units: u128,
    pub queue_area_ticks: i128,
}

impl BatchTraceDescriptor {
    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        append_bytes(bytes, self.source.as_bytes());
        append_bytes(bytes, self.stage_signature.as_bytes());
        append_bytes(bytes, self.resource_label.as_bytes());
        self.queue.append_signature(bytes);
        bytes.extend_from_slice(&self.started_at.raw().to_le_bytes());
        bytes.extend_from_slice(&self.duration.raw().to_le_bytes());
        bytes.extend_from_slice(&self.capacity_units.to_le_bytes());
        bytes.extend_from_slice(&self.queue_area_ticks.to_le_bytes());
    }
}

fn append_bytes(bytes: &mut Vec<u8>, value: &[u8]) {
    let len =
        u64::try_from(value.len()).expect("usize is representable in the u64 signature schema");
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(value);
}

#[cfg(test)]
thread_local! {
    static BATCH_GROUPING_RECORD_VISITS: Cell<usize> = const { Cell::new(0) };
    static BATCH_POSITION_RECOVERY_VISITS: Cell<usize> = const { Cell::new(0) };
    static BATCH_VALIDATION_FOOTPRINT: Cell<BatchValidationFootprint> =
        const { Cell::new(BatchValidationFootprint {
            global_active_receipt_visits: 0,
            post_formation_tail_visits: 0,
            receipt_discovery_visits: 0,
        }) };
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct BatchValidationFootprint {
    pub global_active_receipt_visits: usize,
    pub post_formation_tail_visits: usize,
    pub receipt_discovery_visits: usize,
}

#[cfg(test)]
fn record_batch_grouping_record_visit() {
    BATCH_GROUPING_RECORD_VISITS.set(BATCH_GROUPING_RECORD_VISITS.get() + 1);
}

#[cfg(test)]
fn reset_batch_grouping_record_visits() {
    BATCH_GROUPING_RECORD_VISITS.set(0);
}

#[cfg(test)]
fn batch_grouping_record_visits() -> usize {
    BATCH_GROUPING_RECORD_VISITS.get()
}

#[cfg(test)]
fn record_batch_position_recovery_visit() {
    BATCH_POSITION_RECOVERY_VISITS.set(BATCH_POSITION_RECOVERY_VISITS.get() + 1);
}

#[cfg(test)]
fn reset_batch_position_recovery_visits() {
    BATCH_POSITION_RECOVERY_VISITS.set(0);
}

#[cfg(test)]
fn batch_position_recovery_visits() -> usize {
    BATCH_POSITION_RECOVERY_VISITS.get()
}

#[cfg(test)]
pub(crate) fn reset_batch_validation_footprint() {
    BATCH_VALIDATION_FOOTPRINT.set(BatchValidationFootprint::default());
}

#[cfg(test)]
pub(crate) fn exchange_batch_validation_footprint(
    replacement: Option<BatchValidationFootprint>,
) -> BatchValidationFootprint {
    let current = BATCH_VALIDATION_FOOTPRINT.get();
    if let Some(replacement) = replacement {
        BATCH_VALIDATION_FOOTPRINT.set(replacement);
    }
    current
}

#[cfg(test)]
fn record_global_active_receipt_visit() {
    let mut footprint = BATCH_VALIDATION_FOOTPRINT.get();
    footprint.global_active_receipt_visits += 1;
    BATCH_VALIDATION_FOOTPRINT.set(footprint);
}

#[cfg(test)]
fn record_post_formation_tail_visit() {
    let mut footprint = BATCH_VALIDATION_FOOTPRINT.get();
    footprint.post_formation_tail_visits += 1;
    BATCH_VALIDATION_FOOTPRINT.set(footprint);
}

#[cfg(test)]
fn record_receipt_discovery_visit() {
    let mut footprint = BATCH_VALIDATION_FOOTPRINT.get();
    footprint.receipt_discovery_visits += 1;
    BATCH_VALIDATION_FOOTPRINT.set(footprint);
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BatchMemberStatus {
    Queued,
    Ready,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BatchFormationReason {
    Capacity,
    Timeout,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BatchDiscipline {
    Independent,
    EventDrivenIndependent,
    DrainBeforeRefill { device: ResourceId },
}

impl BatchDiscipline {
    pub const fn is_cohort(self) -> bool {
        matches!(self, Self::DrainBeforeRefill { .. })
    }

    pub const fn is_event_driven(self) -> bool {
        matches!(self, Self::EventDrivenIndependent)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct BatchMemberView {
    pub allocation: AllocationId,
    pub instance: InstanceId,
    pub compatibility: CohortId,
    pub enqueued_at: Tick,
    pub work: WorkAmount,
}

pub trait BatchCostFunction: Send + Sync + fmt::Debug + std::any::Any {
    fn cost(&self, members: &[BatchMemberView]) -> Result<WorkAmount, EngineV2Error>;
    fn version(&self) -> u64;
    fn normalized_signature(&self) -> Vec<u8>;
    fn clone_box(&self) -> Box<dyn BatchCostFunction>;
}

impl Clone for Box<dyn BatchCostFunction> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct LinearBatchCost {
    fixed: WorkAmount,
    per_member: WorkAmount,
    version: u64,
}

impl LinearBatchCost {
    pub const fn new(fixed: WorkAmount, per_member: WorkAmount, version: u64) -> Self {
        Self {
            fixed,
            per_member,
            version,
        }
    }
}

impl BatchCostFunction for LinearBatchCost {
    fn cost(&self, members: &[BatchMemberView]) -> Result<WorkAmount, EngineV2Error> {
        let count = u128::try_from(members.len()).map_err(|_| EngineV2Error::WorkOverflow)?;
        let variable = self
            .per_member
            .0
            .checked_mul(count)
            .ok_or(EngineV2Error::WorkOverflow)?;
        Ok(WorkAmount(
            self.fixed
                .0
                .checked_add(variable)
                .ok_or(EngineV2Error::WorkOverflow)?,
        ))
    }

    fn version(&self) -> u64 {
        self.version
    }

    fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = self.fixed.0.to_le_bytes().to_vec();
        bytes.extend_from_slice(&self.per_member.0.to_le_bytes());
        bytes
    }

    fn clone_box(&self) -> Box<dyn BatchCostFunction> {
        Box::new(*self)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct AdditiveBatchCost;

impl BatchCostFunction for AdditiveBatchCost {
    fn cost(&self, members: &[BatchMemberView]) -> Result<WorkAmount, EngineV2Error> {
        members.iter().try_fold(WorkAmount::ZERO, |total, member| {
            total
                .raw()
                .checked_add(member.work.raw())
                .map(WorkAmount::new)
                .ok_or(EngineV2Error::WorkOverflow)
        })
    }

    fn version(&self) -> u64 {
        1
    }

    fn normalized_signature(&self) -> Vec<u8> {
        b"additive-member-work-v1".to_vec()
    }

    fn clone_box(&self) -> Box<dyn BatchCostFunction> {
        Box::new(*self)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct BatchFormation {
    pub id: WindowId,
    pub resource: ResourceId,
    pub compatibility: CohortId,
    pub allocations: Vec<AllocationId>,
    pub members: Vec<InstanceId>,
    pub formed_at: Tick,
    pub reason: BatchFormationReason,
    pub cost: WorkAmount,
    pub discipline: BatchDiscipline,
    pub member_views: Vec<BatchMemberView>,
    pub eligible_member_views: Vec<BatchMemberView>,
    pub evidence: BatchFormationEvidence,
    pub(crate) eligibility_authority: BatchEligibilityAuthority,
}

impl BatchFormation {
    pub(crate) const fn eligible_count(&self) -> u64 {
        self.eligibility_authority.eligible_count
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum BatchFormationEvidence {
    Capacity { eligible_count: u64, max_size: u64 },
    Timeout(BatchTimeoutEvent),
}

impl BatchFormationEvidence {
    pub const fn reason(self) -> BatchFormationReason {
        match self {
            Self::Capacity { .. } => BatchFormationReason::Capacity,
            Self::Timeout(_) => BatchFormationReason::Timeout,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveBatchReceipt {
    pub resource: ResourceId,
    pub batch: WindowId,
    pub formed_at: Tick,
    pub evidence: BatchFormationEvidence,
    pub compatibility: CohortId,
    pub leader: InstanceId,
    pub members: Vec<BatchMemberView>,
    pub cost_function_version: u64,
    pub cost_function_signature: Vec<u8>,
    pub formed_work: WorkAmount,
    pub controller: ResourceId,
    pub physical_allocation: Allocation,
    pub descriptor: BatchTraceDescriptor,
    pub completion_events: Vec<ScheduledEvent>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchFormationWitness {
    pub resource: ResourceId,
    pub batch: WindowId,
    pub formed_at: Tick,
    pub compatibility: CohortId,
    pub evidence: BatchFormationEvidence,
    pub max_size: u64,
    pub timeout: DurationTick,
    /// The exact selected FIFO prefix. The aggregate eligible population is
    /// retained separately by `eligibility_authority`.
    pub eligible_members: Vec<BatchMemberView>,
    pub selected_count: u64,
    pub cost_function_version: u64,
    pub cost_function_signature: Vec<u8>,
    pub formed_work: WorkAmount,
    pub completion_events: Vec<ScheduledEvent>,
    pub(crate) eligibility_authority: BatchEligibilityAuthority,
}

#[derive(Clone, Debug)]
pub(crate) struct BatchEligibilityAuthority {
    frontier: Arc<()>,
    compatibility: CohortId,
    eligible_count: u64,
}

impl PartialEq for BatchEligibilityAuthority {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.frontier, &other.frontier)
            && self.compatibility == other.compatibility
            && self.eligible_count == other.eligible_count
    }
}

impl Eq for BatchEligibilityAuthority {}

impl std::hash::Hash for BatchEligibilityAuthority {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.compatibility.hash(state);
        self.eligible_count.hash(state);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchCompletionAnchor {
    pub resource: ResourceId,
    pub batch: WindowId,
    pub eligible_count: u64,
    pub members: Vec<InstanceId>,
    pub events: Vec<ScheduledEvent>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchQueueEdit {
    pub(super) allocation: AllocationId,
    pub(super) before_position: Option<usize>,
    pub(super) after_position: Option<usize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchRecordEdit {
    pub(super) allocation: AllocationId,
    pub(super) before: Option<BatchMemberRecord>,
    pub(super) after: Option<BatchMemberRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchTimeoutEdit {
    pub(super) timeout: BatchTimeoutEvent,
    pub(super) before: bool,
    pub(super) after: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchReceiptEdit {
    pub(super) batch: WindowId,
    pub(super) before: Option<ActiveBatchReceipt>,
    pub(super) after: Option<ActiveBatchReceipt>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchWitnessEdit {
    pub(super) batch: WindowId,
    pub(super) before: Option<BatchFormationWitness>,
    pub(super) after: Option<BatchFormationWitness>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchCompletionAnchorEdit {
    pub(super) batch: WindowId,
    pub(super) before: Option<BatchCompletionAnchor>,
    pub(super) after: Option<BatchCompletionAnchor>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchTransition {
    pub(super) discipline: BatchDiscipline,
    pub(super) now_before: Tick,
    pub(super) now_after: Tick,
    pub(super) queue: Vec<BatchQueueEdit>,
    pub(super) records: Vec<BatchRecordEdit>,
    pub(super) next_boundary_before: Option<Tick>,
    pub(super) next_boundary_after: Option<Tick>,
    pub(super) next_batch_before: u64,
    pub(super) next_batch_after: u64,
    pub(super) issued_timeouts: Vec<BatchTimeoutEdit>,
    pub(super) active_receipts: Vec<BatchReceiptEdit>,
    pub(super) formation_witnesses: Vec<BatchWitnessEdit>,
    pub(super) completion_anchors: Vec<BatchCompletionAnchorEdit>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchAdmissionPlan {
    pub(super) allocation: Allocation,
    pub(super) transition: BatchTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchAdvancePlan {
    pub(super) formed_batches: Vec<BatchFormation>,
    pub(super) transition: BatchTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchTimeoutFormationPlan {
    pub(super) formation: Option<BatchFormation>,
    pub(super) transition: BatchTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchCompletionPlan {
    pub(super) released: Allocation,
    pub(super) next_boundary: Option<Tick>,
    pub(super) transition: BatchTransition,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BatchReceiptAttachmentPlan {
    pub(super) transition: BatchTransition,
}

#[derive(Clone)]
pub struct BatchServer {
    pub(super) resource: ResourceId,
    pub(super) max_size: usize,
    pub(super) timeout: DurationTick,
    pub(super) cost: Box<dyn BatchCostFunction>,
    pub(super) discipline: BatchDiscipline,
    pub(super) now: Tick,
    pub(super) queue: VecDeque<AllocationId>,
    pub(super) records: BatchRecordStore,
    pub(super) next_boundary: Option<Tick>,
    pub(super) next_batch: u64,
    pub(super) issued_timeouts: BTreeSet<BatchTimeoutEvent>,
    pub(super) active_receipts: BTreeMap<WindowId, ActiveBatchReceipt>,
    pub(super) active_member_batches: BTreeMap<AllocationId, WindowId>,
    pub(super) formation_witnesses: BTreeMap<WindowId, BatchFormationWitness>,
    pub(super) completion_anchors: BTreeMap<WindowId, BatchCompletionAnchor>,
}

impl fmt::Debug for BatchServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BatchServer")
            .field("resource", &self.resource)
            .field("max_size", &self.max_size)
            .field("timeout", &self.timeout)
            .field("cost_version", &self.cost.version())
            .field("discipline", &self.discipline)
            .field("now", &self.now)
            .field("queue", &self.queue)
            .field("records", &self.records)
            .field("next_boundary", &self.next_boundary)
            .field("next_batch", &self.next_batch)
            .field("issued_timeouts", &self.issued_timeouts)
            .field("active_receipts", &self.active_receipts)
            .field("active_member_batches", &self.active_member_batches)
            .field("formation_witnesses", &self.formation_witnesses)
            .field("completion_anchors", &self.completion_anchors)
            .finish()
    }
}

impl PartialEq for BatchServer {
    fn eq(&self, other: &Self) -> bool {
        self.normalized_signature() == other.normalized_signature()
    }
}

impl Eq for BatchServer {}

#[cfg(test)]
#[path = "../tests/resource/batch/receipts.rs"]
mod receipt_tests;
