//! Cardinality-independent structural trace authority.
//!
//! Compact and periodic formulas reconstruct canonical scalar records, projections, order proofs,
//! and composable digests without expanding every recurrence member. The compact range remains an
//! immutable accounting value; scheduler rollback restores it through the enclosing trace edit.

use super::{
    checked_aggregate_add, checked_projection_add_i128, checked_projection_add_u128,
    trace_invariant, trace_record_authority_value, trace_record_digest_token, wrapping_sum_first_n,
    wrapping_sum_squares_first_n, AllocationId, Arc, Debug, DurationTick, EngineV2Error,
    InstanceRange, JobId, LaneId, QueueIdentity, ResourceId, RouteLinkId, SequenceId,
    SequenceRange, Tick, TraceAggregate, TraceAggregation, TraceMetricProjection, TraceOrderProof,
    TraceRecord, TRACE_AUTHORITY_ROW_SCHEMA, TRACE_DIGEST_ALGORITHM, TRACE_DIGEST_SCHEMA,
};

mod compact;
mod digest;
mod formula;
mod periodic;
mod range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralTraceRange {
    row_count: u64,
    prefix: Arc<[TraceRecord]>,
    periodic: Option<StructuralPeriodicTraceRange>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactTraceRange {
    pub(in crate::engine_v2::accounting::trace) commit_start: u64,
    authority: CompactTraceAuthority,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum CompactTraceAuthority {
    Structural(StructuralTraceRange),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TraceRangeDigest {
    pub(in crate::engine_v2::accounting::trace) row_count: u64,
    pub(in crate::engine_v2::accounting::trace) ordered: u128,
    pub(in crate::engine_v2::accounting::trace) order_insensitive: u128,
}

pub type TraceDigest = TraceRangeDigest;

#[derive(Clone, Debug, Eq, PartialEq)]
struct StructuralPeriodicTraceRange {
    row_count: u64,
    completion_bases: Arc<[Tick]>,
    service_duration: DurationTick,
    first_descriptor_offset: u64,
    descriptor_stride: u64,
    instances: InstanceRange,
    public_sequences: Option<SequenceRange>,
    generated_sequences: Option<SequenceRange>,
    batch_prefetch_batches: Option<u64>,
    retained_queue: Option<QueueIdentity>,
    job: JobId,
    allocation_frontier: u64,
    cycle_allocation_count: u64,
    lanes: Arc<[StructuralTraceLaneFormula]>,
    queued_enqueued_at: Tick,
    source: String,
    stage_signature: String,
    stage: String,
    task_index: Option<u64>,
    queue_area_override: Option<i128>,
    batch: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralTraceLaneFormula {
    allocation_prefix: u64,
    allocation_count: u64,
    allocation: Option<StructuralTraceAllocationFormula>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralTraceAllocationFormula {
    retained_allocation: Option<AllocationId>,
    resource: ResourceId,
    resource_label: String,
    lane: Option<LaneId>,
    route_path: Arc<[RouteLinkId]>,
    capacity_units: u128,
    capacity_scale: u128,
}
