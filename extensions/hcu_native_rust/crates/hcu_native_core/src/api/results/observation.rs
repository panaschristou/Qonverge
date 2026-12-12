use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::NativeSchedulerDiagnostics;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeObservationPosition {
    Before,
    After,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeObservationPhase {
    Topology,
    Completion,
    Materialization,
    Arrival,
    Admission,
    Dispatch,
    Accounting,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeObservationEventKey {
    pub tick: String,
    pub phase: NativeObservationPhase,
    pub sequence: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NativeObservationTarget {
    BoundaryOrdinal {
        ordinal: u64,
    },
    Event {
        key: NativeObservationEventKey,
        position: NativeObservationPosition,
    },
    TimePhase {
        tick: String,
        phase: NativeObservationPhase,
        occurrence: u64,
        position: NativeObservationPosition,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeSessionStep {
    pub schema: String,
    pub logical_boundaries: u64,
    pub boundary_ordinal: u64,
    pub tick: String,
    pub tick_seconds: f64,
    pub terminal: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeSessionStop {
    pub schema: String,
    pub target: NativeObservationTarget,
    pub boundary_ordinal: u64,
    pub tick: String,
    pub tick_seconds: f64,
    pub terminal: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeObservationSnapshot {
    pub schema: String,
    pub execution: String,
    pub boundary_ordinal: u64,
    pub tick: String,
    pub tick_seconds: f64,
    pub canonical_state_fnv1a64: String,
    pub canonical_signature_bytes: u64,
    pub next_boundary: Option<NativeBoundaryDescriptor>,
    pub terminal: bool,
    pub jobs_submitted: usize,
    pub jobs_completed: usize,
    pub events: Vec<NativeEventView>,
    pub cursors: Vec<NativeCursorView>,
    pub instances: Vec<NativeInstanceView>,
    pub ready: Vec<NativeReadyView>,
    pub running: Vec<NativeRunningView>,
    pub ownerships: Vec<NativeOwnershipView>,
    pub allocations: Vec<NativeAllocationView>,
    pub resources: Vec<NativeResourceView>,
    pub qec: Vec<NativeQecProcessView>,
    pub qec_buffer_tokens: Vec<NativeQecBufferTokenView>,
    pub accounting: NativeObservationAccounting,
    pub trace: NativeObservationTrace,
    pub diagnostics: NativeSchedulerDiagnostics,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeBoundaryDescriptor {
    pub tick: String,
    pub continuation: bool,
    pub resource_internal: bool,
    pub events: Vec<NativeObservationEventKey>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeEventView {
    pub key: NativeObservationEventKey,
    pub payload_kind: String,
    pub payload: Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeSpawnCoordinate {
    pub template: u32,
    pub generation: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeLogicalIdentityView {
    pub job: i64,
    pub template: u32,
    pub scope: Vec<NativeSpawnCoordinate>,
    pub iteration: u64,
    pub branch: u32,
    pub attempt: u32,
    pub instance: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeCursorView {
    pub cursor: u64,
    pub job: Option<i64>,
    pub root_template: u32,
    pub scope: Vec<NativeSpawnCoordinate>,
    pub complete: bool,
    pub loop_iteration: Option<u64>,
    pub retry_attempt: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeInstanceView {
    pub instance: u64,
    pub identity: NativeLogicalIdentityView,
    pub template: u32,
    pub status: String,
    pub remaining_work: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeQueueIdentityView {
    pub enqueued_tick: String,
    pub sequence: u64,
    pub origin_kind: String,
    pub origin: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeReadyView {
    pub instance: u64,
    pub enqueued_tick: String,
    pub queue_sequence: u64,
    pub public_queue: Option<NativeQueueIdentityView>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeCapacityView {
    pub lanes: u32,
    pub compute_milli: u32,
    pub memory_bytes: u64,
    pub bandwidth_bytes_per_s: u64,
    pub qubits: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeAllocationView {
    pub allocation: u64,
    pub resource: u64,
    pub instance: u64,
    pub capacity: NativeCapacityView,
    pub lane: Option<u16>,
    pub lock: Option<u64>,
    pub affinity: Option<NativeLogicalIdentityView>,
    pub started_tick: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeRunningView {
    pub instance: u64,
    pub allocations: Vec<NativeAllocationView>,
    pub service_started_tick: Option<String>,
    pub active_service_ticks: String,
    pub active_since_tick: Option<String>,
    pub batch: Option<String>,
    pub batch_leader: bool,
    pub batch_resource: Option<u64>,
    pub public_queue: Option<NativeQueueIdentityView>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeOwnershipView {
    pub job: i64,
    pub scope: Vec<NativeSpawnCoordinate>,
    pub device: u64,
    pub owner_instance: u64,
    pub acquire_template: u32,
    pub service_templates: Vec<u32>,
    pub release_template: u32,
    pub public_lane: u16,
    pub allocations: Vec<NativeAllocationView>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeResourceView {
    pub resource: u64,
    pub device: String,
    pub base: String,
    pub public: bool,
    pub public_capacity: String,
    pub capacity_scale: String,
    pub used: NativeCapacityView,
    pub allocation_count: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeQecProcessView {
    pub job: i64,
    pub process: u32,
    pub produced: u64,
    pub transferred: u64,
    pub admitted: u64,
    pub decoded: u64,
    pub feedback_transferred: u64,
    pub applied: u64,
    pub committed: u64,
    pub attempt: u32,
    pub decoder_warm: bool,
    pub logical_errors: u64,
    pub detected_losses: u64,
    pub erasure_hints: u64,
    pub total_rounds: u64,
    pub window_count: u64,
    pub active_windows: usize,
    pub active_decoders: usize,
    pub syndrome_tokens: usize,
    pub feedback_tokens: usize,
    pub retained_round_detections: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeQecBufferTokenView {
    pub job: i64,
    pub process: u32,
    pub attempt: u32,
    pub role: String,
    pub index: u64,
    pub token: u64,
    pub producer: NativeLogicalIdentityView,
    pub allocation: NativeAllocationView,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeObservationAccounting {
    pub elapsed_ticks: String,
    pub stage_service_ticks: BTreeMap<String, String>,
    pub stage_wait_ticks: BTreeMap<String, String>,
    pub resource_busy_capacity_ticks: BTreeMap<String, String>,
    pub queue_area_ticks: BTreeMap<String, String>,
    pub base_busy_wall_ticks: BTreeMap<String, String>,
    pub stage_count: BTreeMap<String, u64>,
    pub batch_count: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeObservationTrace {
    pub mode: String,
    pub row_count: u64,
    pub authority_digest: Value,
    pub ordered_fnv1a64: Option<String>,
    pub order_insensitive_fnv1a64: Option<String>,
    pub digest_complete: bool,
    pub coverage: String,
    pub compact_range_count: usize,
    pub min_start_tick: Option<String>,
    pub max_done_tick: Option<String>,
    pub service_ticks: String,
    pub wait_ticks: String,
    pub busy_capacity_ticks: String,
    pub queue_area_ticks: String,
    pub by_resource: BTreeMap<String, NativeObservationTraceAggregate>,
    pub by_stage: BTreeMap<String, NativeObservationTraceAggregate>,
    pub by_source: BTreeMap<String, NativeObservationTraceAggregate>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NativeObservationTraceAggregate {
    pub count: u64,
    pub service_ticks: String,
    pub wait_ticks: String,
    pub busy_capacity_ticks: String,
    pub queue_area_ticks: String,
}
