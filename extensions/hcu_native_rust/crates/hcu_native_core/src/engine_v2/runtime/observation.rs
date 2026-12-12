use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::api::{
    NativeAllocationView, NativeBoundaryDescriptor, NativeCapacityView, NativeCursorView,
    NativeEventView, NativeInstanceView, NativeLogicalIdentityView, NativeObservationAccounting,
    NativeObservationEventKey, NativeObservationPhase, NativeObservationPosition,
    NativeObservationSnapshot, NativeObservationTarget, NativeObservationTrace,
    NativeObservationTraceAggregate, NativeOwnershipView, NativeQecBufferTokenView,
    NativeQecProcessView, NativeQueueIdentityView, NativeReadyView, NativeResourceView,
    NativeRunningView, NativeSessionStop,
};
use crate::engine_v2::accounting::{
    expanded_legacy_trace_hashes, ResourceSummaryMetadata, TraceAggregate, TraceSink,
};
use crate::engine_v2::foundation::error::EngineV2Error;
use crate::engine_v2::foundation::ids::{
    CursorId, ExecutionScope, JobId, LogicalOpId, ResourceId, SequenceId,
};
use crate::engine_v2::foundation::time::Tick;
use crate::engine_v2::ir::{CursorState, InstanceStatus};
use crate::engine_v2::qec::{DecoderWarmState, QecBufferTokenRole};
use crate::engine_v2::resource::{Allocation, CapacityVector};
use crate::engine_v2::scheduler::event::{EventKey, EventPhase};
use crate::engine_v2::scheduler::{
    EventPayload, Kernel, PublicQueueOrigin, QueueIdentity, SchedulerState, TopologyChange,
};

use super::executor::{native_diagnostics, ExecutionMode};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationPosition {
    Before,
    After,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ObservationTarget {
    BoundaryOrdinal(u64),
    Event {
        key: EventKey,
        position: ObservationPosition,
    },
    TimePhase {
        tick: Tick,
        phase: EventPhase,
        occurrence: u64,
        position: ObservationPosition,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionStop {
    pub(super) target: ObservationTarget,
    pub(super) boundary_ordinal: u64,
    pub(super) now: Tick,
    pub(super) terminal: bool,
}

pub(super) struct StateView<'a> {
    state: &'a SchedulerState,
    resource_metadata: &'a BTreeMap<ResourceId, ResourceSummaryMetadata>,
    cursor_jobs: &'a BTreeMap<CursorId, JobId>,
    job_end: &'a BTreeMap<JobId, Tick>,
    base_busy_wall: &'a BTreeMap<String, i128>,
    jobs_submitted: usize,
    boundary_ordinal: u64,
    partial_boundary: Option<Tick>,
    mode: ExecutionMode,
}

impl<'a> StateView<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) const fn new(
        state: &'a SchedulerState,
        resource_metadata: &'a BTreeMap<ResourceId, ResourceSummaryMetadata>,
        cursor_jobs: &'a BTreeMap<CursorId, JobId>,
        job_end: &'a BTreeMap<JobId, Tick>,
        base_busy_wall: &'a BTreeMap<String, i128>,
        jobs_submitted: usize,
        boundary_ordinal: u64,
        partial_boundary: Option<Tick>,
        mode: ExecutionMode,
    ) -> Self {
        Self {
            state,
            resource_metadata,
            cursor_jobs,
            job_end,
            base_busy_wall,
            jobs_submitted,
            boundary_ordinal,
            partial_boundary,
            mode,
        }
    }

    pub(super) fn snapshot(&self) -> Result<NativeObservationSnapshot, EngineV2Error> {
        let canonical_signature = self.state.normalized_signature();
        let canonical_signature_bytes = u64::try_from(canonical_signature.len()).map_err(|_| {
            EngineV2Error::IdentityOverflow("observation canonical signature byte count")
        })?;
        let canonical_state_fnv1a64 = format!("{:016x}", fnv1a64(&canonical_signature));
        let next_boundary = next_boundary_descriptor(self.state, self.partial_boundary);
        let terminal = next_boundary.is_none();
        let allocation_records = self.state.resources.allocation_records()?;
        let allocations = allocation_records
            .iter()
            .map(|allocation| allocation_view(allocation))
            .collect::<Vec<_>>();
        let mut allocation_counts = BTreeMap::<ResourceId, usize>::new();
        for allocation in &allocation_records {
            let count = allocation_counts.entry(allocation.resource).or_default();
            *count = count.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
                "observation resource allocation count",
            ))?;
        }

        let events = self
            .state
            .events()
            .iter()
            .map(event_view)
            .collect::<Vec<_>>();
        let cursors = self
            .state
            .cursors()
            .0
            .iter()
            .map(|(id, cursor)| cursor_view(*id, cursor, self.cursor_jobs.get(id).copied()))
            .collect();
        let instances = self
            .state
            .instances()
            .0
            .values()
            .map(|instance| NativeInstanceView {
                instance: instance.id.0,
                identity: logical_identity_view(&instance.identity),
                template: instance.template.0,
                status: instance_status_name(instance.status).to_string(),
                remaining_work: instance.remaining_work.raw().to_string(),
            })
            .collect();
        let ready = self
            .state
            .ready()
            .0
            .values()
            .map(|entry| NativeReadyView {
                instance: entry.instance.0,
                enqueued_tick: entry.enqueued_at.raw().to_string(),
                queue_sequence: entry.queue_sequence.0,
                public_queue: entry.public_queue.map(queue_view),
            })
            .collect();
        let running = self
            .state
            .running()
            .0
            .values()
            .map(|entry| NativeRunningView {
                instance: entry.instance.0,
                allocations: entry.allocations.iter().map(allocation_view).collect(),
                service_started_tick: entry.service_started_at.map(|tick| tick.raw().to_string()),
                active_service_ticks: entry.active_service_ticks.raw().to_string(),
                active_since_tick: entry.active_since.map(|tick| tick.raw().to_string()),
                batch: entry.batch.clone(),
                batch_leader: entry.batch_leader,
                batch_resource: entry.batch_resource.map(|resource| u64::from(resource.0)),
                public_queue: entry.public_queue.map(queue_view),
            })
            .collect();
        let ownerships = self
            .state
            .ownerships()
            .0
            .values()
            .map(|record| NativeOwnershipView {
                job: record.key.job.0,
                scope: scope_view(&record.key.scope),
                device: u64::from(record.key.device.0),
                owner_instance: record.owner_instance.0,
                acquire_template: record.acquire_template.0,
                service_templates: record
                    .service_templates
                    .iter()
                    .map(|template| template.0)
                    .collect(),
                release_template: record.release_template.0,
                public_lane: record.public_lane.0,
                allocations: record.allocations.iter().map(allocation_view).collect(),
            })
            .collect();
        let resources = self
            .state
            .resources
            .resource_ids()
            .map(|resource| {
                let metadata = self.resource_metadata.get(&resource).ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "observation metadata is missing resource {}",
                        resource.0
                    ))
                })?;
                Ok(NativeResourceView {
                    resource: u64::from(resource.0),
                    device: metadata.device.clone(),
                    base: metadata.base.clone(),
                    public: metadata.public,
                    public_capacity: metadata.capacity.to_string(),
                    capacity_scale: metadata.capacity_scale.to_string(),
                    used: capacity_view(self.state.resources.used(resource)?),
                    allocation_count: allocation_counts
                        .get(&resource)
                        .copied()
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        let qec = self
            .state
            .qec
            .process_states()
            .map(|(job, process)| {
                let window = process.window();
                NativeQecProcessView {
                    job: job.0,
                    process: process.process.0,
                    produced: process.produced,
                    transferred: process.transferred,
                    admitted: process.admitted,
                    decoded: process.decoded,
                    feedback_transferred: process.feedback_transferred,
                    applied: process.applied,
                    committed: process.committed,
                    attempt: process.attempt,
                    decoder_warm: process.warm_state == DecoderWarmState::Warm,
                    logical_errors: process.detection.logical_errors,
                    detected_losses: process.detection.detected_losses,
                    erasure_hints: process.detection.erasure_hints,
                    total_rounds: window.total_rounds(),
                    window_count: window.window_count(),
                    active_windows: window.active_window_count(),
                    active_decoders: window.active_decoder_count(),
                    syndrome_tokens: window.syndrome_token_count(),
                    feedback_tokens: window.feedback_token_count(),
                    retained_round_detections: process.round_detection_count(),
                }
            })
            .collect();
        let qec_buffer_tokens = self
            .state
            .qec
            .active_buffer_tokens()
            .map(|token| {
                let key = token.key();
                let (role, index) = match key.role {
                    QecBufferTokenRole::SyndromeRound(round) => ("syndrome_round", round),
                    QecBufferTokenRole::FeedbackWindow(window) => ("feedback_window", window),
                };
                NativeQecBufferTokenView {
                    job: key.stream.job.0,
                    process: key.stream.process.0,
                    attempt: key.stream.attempt,
                    role: role.to_string(),
                    index,
                    token: token.token().0,
                    producer: logical_identity_view(token.producer()),
                    allocation: allocation_view(token.allocation()),
                }
            })
            .collect();

        Ok(NativeObservationSnapshot {
            schema: "hybridqc.observation_snapshot.v1".to_string(),
            execution: self.mode.name().to_string(),
            boundary_ordinal: self.boundary_ordinal,
            tick: self.state.now.raw().to_string(),
            tick_seconds: self.state.now.to_seconds(),
            canonical_state_fnv1a64,
            canonical_signature_bytes,
            next_boundary,
            terminal,
            jobs_submitted: self.jobs_submitted,
            jobs_completed: self.job_end.len(),
            events,
            cursors,
            instances,
            ready,
            running,
            ownerships,
            allocations,
            resources,
            qec,
            qec_buffer_tokens,
            accounting: accounting_view(self.state, self.base_busy_wall)?,
            trace: trace_view(self.state)?,
            diagnostics: native_diagnostics(self.state, self.mode),
        })
    }
}

impl SessionStop {
    pub const fn target(&self) -> &ObservationTarget {
        &self.target
    }

    pub const fn boundary_ordinal(&self) -> u64 {
        self.boundary_ordinal
    }

    pub const fn tick(&self) -> Tick {
        self.now
    }

    pub const fn terminal(&self) -> bool {
        self.terminal
    }
}

impl TryFrom<NativeObservationTarget> for ObservationTarget {
    type Error = EngineV2Error;

    fn try_from(target: NativeObservationTarget) -> Result<Self, Self::Error> {
        match target {
            NativeObservationTarget::BoundaryOrdinal { ordinal } => {
                Ok(Self::BoundaryOrdinal(ordinal))
            }
            NativeObservationTarget::Event { key, position } => Ok(Self::Event {
                key: EventKey::new(
                    parse_observation_tick(&key.tick)?,
                    observation_phase_from_native(key.phase),
                    SequenceId(key.sequence),
                ),
                position: observation_position_from_native(position),
            }),
            NativeObservationTarget::TimePhase {
                tick,
                phase,
                occurrence,
                position,
            } => Ok(Self::TimePhase {
                tick: parse_observation_tick(&tick)?,
                phase: observation_phase_from_native(phase),
                occurrence,
                position: observation_position_from_native(position),
            }),
        }
    }
}

impl From<&ObservationTarget> for NativeObservationTarget {
    fn from(target: &ObservationTarget) -> Self {
        match target {
            ObservationTarget::BoundaryOrdinal(ordinal) => {
                Self::BoundaryOrdinal { ordinal: *ordinal }
            }
            ObservationTarget::Event { key, position } => Self::Event {
                key: event_key_view(*key),
                position: observation_position_to_native(*position),
            },
            ObservationTarget::TimePhase {
                tick,
                phase,
                occurrence,
                position,
            } => Self::TimePhase {
                tick: tick.raw().to_string(),
                phase: observation_phase_to_native(*phase),
                occurrence: *occurrence,
                position: observation_position_to_native(*position),
            },
        }
    }
}

impl From<&SessionStop> for NativeSessionStop {
    fn from(stop: &SessionStop) -> Self {
        Self {
            schema: "hybridqc.session_stop.v1".to_string(),
            target: NativeObservationTarget::from(&stop.target),
            boundary_ordinal: stop.boundary_ordinal,
            tick: stop.now.raw().to_string(),
            tick_seconds: stop.now.to_seconds(),
            terminal: stop.terminal,
        }
    }
}

fn parse_observation_tick(raw: &str) -> Result<Tick, EngineV2Error> {
    let parsed = raw.parse::<i128>().map_err(|_| {
        EngineV2Error::ModelValidation(format!(
            "observation target tick must be an exact nonnegative decimal i128; got '{raw}'"
        ))
    })?;
    Tick::new(parsed)
}

const fn observation_position_from_native(
    position: NativeObservationPosition,
) -> ObservationPosition {
    match position {
        NativeObservationPosition::Before => ObservationPosition::Before,
        NativeObservationPosition::After => ObservationPosition::After,
    }
}

const fn observation_position_to_native(
    position: ObservationPosition,
) -> NativeObservationPosition {
    match position {
        ObservationPosition::Before => NativeObservationPosition::Before,
        ObservationPosition::After => NativeObservationPosition::After,
    }
}

const fn observation_phase_from_native(phase: NativeObservationPhase) -> EventPhase {
    match phase {
        NativeObservationPhase::Topology => EventPhase::Topology,
        NativeObservationPhase::Completion => EventPhase::Completion,
        NativeObservationPhase::Materialization => EventPhase::Materialization,
        NativeObservationPhase::Arrival => EventPhase::Arrival,
        NativeObservationPhase::Admission => EventPhase::Admission,
        NativeObservationPhase::Dispatch => EventPhase::Dispatch,
        NativeObservationPhase::Accounting => EventPhase::Accounting,
    }
}

const fn observation_phase_to_native(phase: EventPhase) -> NativeObservationPhase {
    match phase {
        EventPhase::Topology => NativeObservationPhase::Topology,
        EventPhase::Completion => NativeObservationPhase::Completion,
        EventPhase::Materialization => NativeObservationPhase::Materialization,
        EventPhase::Arrival => NativeObservationPhase::Arrival,
        EventPhase::Admission => NativeObservationPhase::Admission,
        EventPhase::Dispatch => NativeObservationPhase::Dispatch,
        EventPhase::Accounting => NativeObservationPhase::Accounting,
    }
}

pub(super) fn next_boundary_descriptor(
    state: &SchedulerState,
    partial_boundary: Option<Tick>,
) -> Option<NativeBoundaryDescriptor> {
    let (boundary, continuation) = match partial_boundary {
        Some(at) => (crate::engine_v2::Boundary { at }, true),
        None => (Kernel::peek_next_boundary(state)?, false),
    };
    let events = state
        .events()
        .iter()
        .filter(|event| event.key.at == boundary.at)
        .map(|event| event_key_view(event.key))
        .collect();
    Some(NativeBoundaryDescriptor {
        tick: boundary.at.raw().to_string(),
        continuation,
        resource_internal: state.resources.next_internal_boundary(state.now) == Some(boundary.at),
        events,
    })
}

fn event_view(event: &crate::engine_v2::ScheduledEvent) -> NativeEventView {
    let (payload_kind, payload) = match &event.payload {
        EventPayload::Topology(topology) => {
            let (previous_epoch, next_epoch) = topology.observation_epoch();
            let changes = topology
                .changes
                .iter()
                .map(|change| match change {
                    TopologyChange::DrainResource {
                        resource,
                        recovery_at,
                    } => json!({
                        "kind": "drain_resource",
                        "resource": resource.0,
                        "recovery_tick": recovery_at.map(|tick| tick.raw().to_string()),
                    }),
                    TopologyChange::RecoverResource { resource } => json!({
                        "kind": "recover_resource",
                        "resource": resource.0,
                    }),
                })
                .collect::<Vec<_>>();
            (
                "topology",
                json!({
                    "epoch_authority": if previous_epoch.is_some() { "exact" } else { "increment_current" },
                    "previous_epoch": previous_epoch,
                    "next_epoch": next_epoch,
                    "changes": changes,
                }),
            )
        }
        EventPayload::Complete(instance) => ("complete", json!({ "instance": instance.0 })),
        EventPayload::Materialize(instance) => ("materialize", json!({ "instance": instance.0 })),
        EventPayload::Retry(job) => ("retry", json!({ "job": job.0 })),
        EventPayload::Arrive(job) => ("arrive", json!({ "job": job.0 })),
        EventPayload::BatchTimeout(timeout) => (
            "batch_timeout",
            json!({
                "resource": timeout.resource.0,
                "compatibility": timeout.compatibility.0,
                "head_allocation": timeout.head.0,
                "timeout_tick": timeout.at.raw().to_string(),
            }),
        ),
        EventPayload::Dispatch(resource) => ("dispatch", json!({ "resource": resource.0 })),
        EventPayload::AccountingCheckpoint => ("accounting_checkpoint", Value::Null),
    };
    NativeEventView {
        key: event_key_view(event.key),
        payload_kind: payload_kind.to_string(),
        payload,
    }
}

fn event_key_view(key: EventKey) -> NativeObservationEventKey {
    NativeObservationEventKey {
        tick: key.at.raw().to_string(),
        phase: phase_view(key.phase),
        sequence: key.sequence.0,
    }
}

const fn phase_view(phase: EventPhase) -> NativeObservationPhase {
    match phase {
        EventPhase::Topology => NativeObservationPhase::Topology,
        EventPhase::Completion => NativeObservationPhase::Completion,
        EventPhase::Materialization => NativeObservationPhase::Materialization,
        EventPhase::Arrival => NativeObservationPhase::Arrival,
        EventPhase::Admission => NativeObservationPhase::Admission,
        EventPhase::Dispatch => NativeObservationPhase::Dispatch,
        EventPhase::Accounting => NativeObservationPhase::Accounting,
    }
}

fn cursor_view(id: CursorId, cursor: &CursorState, job: Option<JobId>) -> NativeCursorView {
    NativeCursorView {
        cursor: id.0,
        job: job.map(|job| job.0),
        root_template: cursor.root().0,
        scope: scope_view(cursor.scope()),
        complete: cursor.is_complete(),
        loop_iteration: cursor.loop_iteration(),
        retry_attempt: cursor.retry_attempt(),
    }
}

fn logical_identity_view(identity: &LogicalOpId) -> NativeLogicalIdentityView {
    NativeLogicalIdentityView {
        job: identity.job.0,
        template: identity.template.0,
        scope: scope_view(&identity.scope),
        iteration: identity.iteration,
        branch: identity.branch,
        attempt: identity.attempt,
        instance: identity.instance,
    }
}

fn scope_view(scope: &ExecutionScope) -> Vec<crate::api::NativeSpawnCoordinate> {
    scope
        .coordinates()
        .iter()
        .map(|coordinate| crate::api::NativeSpawnCoordinate {
            template: coordinate.spawn.0,
            generation: coordinate.generation,
        })
        .collect()
}

fn queue_view(queue: QueueIdentity) -> NativeQueueIdentityView {
    let (origin_kind, origin) = match queue.origin {
        PublicQueueOrigin::Source(source) => (
            "source",
            json!({
                "job": source.job.0,
                "template": source.template.0,
                "iteration": source.iteration,
                "branch": source.branch,
                "attempt": source.attempt,
                "enqueue_instance": source.enqueue_instance.0,
            }),
        ),
        PublicQueueOrigin::Batch(batch) => (
            "batch",
            json!({
                "resource": batch.resource.0,
                "batch": batch.batch.0,
                "leader": batch.leader.0,
                "compatibility": batch.compatibility.0,
            }),
        ),
    };
    NativeQueueIdentityView {
        enqueued_tick: queue.enqueued_at.raw().to_string(),
        sequence: queue.sequence.0,
        origin_kind: origin_kind.to_string(),
        origin,
    }
}

fn allocation_view(allocation: &Allocation) -> NativeAllocationView {
    NativeAllocationView {
        allocation: allocation.id.0,
        resource: u64::from(allocation.resource.0),
        instance: allocation.instance.0,
        capacity: capacity_view(allocation.capacity),
        lane: allocation.lane.map(|lane| lane.0),
        lock: allocation.lock.map(|lock| u64::from(lock.0)),
        affinity: allocation.affinity.as_ref().map(logical_identity_view),
        started_tick: allocation.started_at.raw().to_string(),
    }
}

const fn capacity_view(capacity: CapacityVector) -> NativeCapacityView {
    NativeCapacityView {
        lanes: capacity.lanes,
        compute_milli: capacity.compute_milli,
        memory_bytes: capacity.memory_bytes,
        bandwidth_bytes_per_s: capacity.bandwidth_bytes_per_s,
        qubits: capacity.qubits,
    }
}

const fn instance_status_name(status: InstanceStatus) -> &'static str {
    match status {
        InstanceStatus::Ready => "ready",
        InstanceStatus::Queued => "queued",
        InstanceStatus::Running => "running",
        InstanceStatus::Blocked => "blocked",
        InstanceStatus::Completed => "completed",
        InstanceStatus::Cancelled => "cancelled",
        InstanceStatus::Failed => "failed",
    }
}

pub(super) fn accounting_view(
    state: &SchedulerState,
    pending_base_busy_wall: &BTreeMap<String, i128>,
) -> Result<NativeObservationAccounting, EngineV2Error> {
    let ledger = &state.accounting;
    let mut base_busy_wall_ticks = ledger
        .base_busy_wall()
        .iter()
        .map(|(key, value)| (key.clone(), value.to_string()))
        .collect::<BTreeMap<_, _>>();
    for (base, pending) in pending_base_busy_wall {
        let committed = ledger
            .base_busy_wall()
            .get(base)
            .copied()
            .unwrap_or_default();
        let total = committed
            .checked_add(*pending)
            .ok_or(EngineV2Error::TickOverflow)?;
        base_busy_wall_ticks.insert(base.clone(), total.to_string());
    }
    Ok(NativeObservationAccounting {
        elapsed_ticks: ledger.elapsed_ticks().to_string(),
        stage_service_ticks: stringify_map(ledger.stage_service()),
        stage_wait_ticks: stringify_map(ledger.stage_wait()),
        resource_busy_capacity_ticks: ledger
            .resource_busy()
            .iter()
            .map(|(resource, value)| (resource.0.to_string(), value.to_string()))
            .collect(),
        queue_area_ticks: ledger
            .queue_area()
            .iter()
            .map(|(resource, value)| (resource.0.to_string(), value.to_string()))
            .collect(),
        base_busy_wall_ticks,
        stage_count: ledger.stage_count().clone(),
        batch_count: ledger.batch_count().clone(),
    })
}

fn stringify_map(values: &BTreeMap<String, i128>) -> BTreeMap<String, String> {
    values
        .iter()
        .map(|(key, value)| (key.clone(), value.to_string()))
        .collect()
}

fn trace_view(state: &SchedulerState) -> Result<NativeObservationTrace, EngineV2Error> {
    let metadata = state.trace.metadata();
    let (ordered_fnv1a64, order_insensitive_fnv1a64, digest_complete, compact_range_count) =
        if metadata.compact_ranges.is_empty() {
            (
                metadata.ordered_fnv1a64,
                metadata.order_insensitive_fnv1a64,
                metadata.digest_complete,
                0,
            )
        } else {
            let records = state.trace.expand_index_range(0..metadata.row_count)?;
            let (ordered, unordered) = expanded_legacy_trace_hashes(&records)?;
            (Some(ordered), Some(unordered), true, 0)
        };
    Ok(NativeObservationTrace {
        mode: metadata.mode.as_str().to_string(),
        row_count: metadata.row_count,
        authority_digest: metadata.authority_digest.metadata_value(),
        ordered_fnv1a64,
        order_insensitive_fnv1a64,
        digest_complete,
        coverage: metadata.trace_coverage.as_str().to_string(),
        compact_range_count,
        min_start_tick: metadata.min_start_tick.map(|tick| tick.raw().to_string()),
        max_done_tick: metadata.max_done_tick.map(|tick| tick.raw().to_string()),
        service_ticks: metadata.service_ticks.to_string(),
        wait_ticks: metadata.wait_ticks.to_string(),
        busy_capacity_ticks: metadata.busy_capacity_ticks.to_string(),
        queue_area_ticks: metadata.queue_area_ticks.to_string(),
        by_resource: aggregate_map_view(metadata.by_resource),
        by_stage: aggregate_map_view(metadata.by_stage),
        by_source: aggregate_map_view(metadata.by_source),
    })
}

fn aggregate_map_view(
    values: BTreeMap<String, TraceAggregate>,
) -> BTreeMap<String, NativeObservationTraceAggregate> {
    values
        .into_iter()
        .map(|(key, aggregate)| {
            (
                key,
                NativeObservationTraceAggregate {
                    count: aggregate.count,
                    service_ticks: aggregate.service_ticks.to_string(),
                    wait_ticks: aggregate.wait_ticks.to_string(),
                    busy_capacity_ticks: aggregate.busy_capacity_ticks.to_string(),
                    queue_area_ticks: aggregate.queue_area_ticks.to_string(),
                },
            )
        })
        .collect()
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
