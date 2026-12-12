use serde::Serialize;

use super::{
    append_time_range_in_range, fnv1a64_update, trace_invariant, trace_io, AllocationId, Debug,
    DurationTick, EngineV2Error, InstanceId, JobId, LaneId, NativeReservationTraceRow, PathBuf,
    Range, ResourceId, RouteLinkId, SequenceId, StructuralTraceRange, Tick, TraceMetricProjection,
    TraceOrderProof, FNV_OFFSET,
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TraceMode {
    Off,
    #[default]
    Memory,
    Streaming,
    Sampled,
    Digest,
}

impl TraceMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "0" | "false" | "no" | "off" | "none" => Self::Off,
            "stream" | "streaming" | "jsonl" | "disk" => Self::Streaming,
            "sample" | "sampled" | "samples" => Self::Sampled,
            "digest" | "hash" | "hashed" => Self::Digest,
            "1" | "true" | "yes" | "memory" | "in_memory" => Self::Memory,
            _ => Self::Memory,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Memory => "memory",
            Self::Streaming => "streaming",
            Self::Sampled => "sampled",
            Self::Digest => "digest",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceConfig {
    pub mode: TraceMode,
    pub sample_rows: usize,
    pub expansion_limit: u64,
    pub stream_dir: Option<PathBuf>,
    pub stream_shard_rows: usize,
}

impl Default for TraceConfig {
    fn default() -> Self {
        Self::new(TraceMode::Memory)
    }
}

impl TraceConfig {
    pub fn new(mode: TraceMode) -> Self {
        Self {
            mode,
            sample_rows: 10,
            expansion_limit: u64::MAX,
            stream_dir: None,
            stream_shard_rows: 1_000_000,
        }
    }

    pub fn from_env() -> Self {
        let mode = std::env::var("HYBRIDQC_RESERVATION_TRACE_MODE")
            .ok()
            .map(|raw| TraceMode::parse(&raw))
            .or_else(|| {
                std::env::var("HYBRIDQC_RETAIN_RESERVATION_TRACE")
                    .ok()
                    .map(|raw| TraceMode::parse(&raw))
            })
            .unwrap_or(TraceMode::Memory);
        let mut config = Self::new(mode);
        config.stream_dir = std::env::var("HYBRIDQC_RESERVATION_TRACE_DIR")
            .ok()
            .map(|raw| PathBuf::from(raw.trim()));
        config.sample_rows = std::env::var("HYBRIDQC_RESERVATION_TRACE_SAMPLE_ROWS")
            .ok()
            .and_then(|raw| raw.trim().parse().ok())
            .unwrap_or(config.sample_rows);
        config.stream_shard_rows = std::env::var("HYBRIDQC_RESERVATION_TRACE_SHARD_ROWS")
            .ok()
            .and_then(|raw| raw.trim().parse().ok())
            .filter(|rows| *rows > 0)
            .unwrap_or(config.stream_shard_rows);
        config
    }

    pub fn with_sample_rows(mut self, rows: usize) -> Self {
        self.sample_rows = rows;
        self
    }

    pub fn with_expansion_limit(mut self, limit: u64) -> Self {
        self.expansion_limit = limit;
        self
    }

    pub fn with_stream_dir(mut self, dir: PathBuf) -> Self {
        self.stream_dir = Some(dir);
        self
    }

    pub fn with_stream_shard_rows(mut self, rows: usize) -> Self {
        self.stream_shard_rows = rows.max(1);
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceRecord {
    pub source: String,
    pub stage_signature: String,
    pub allocation: AllocationId,
    pub instance: InstanceId,
    pub job: JobId,
    pub task_index: Option<u64>,
    pub resource: ResourceId,
    pub resource_label: String,
    pub stage: String,
    pub batch: Option<String>,
    pub sequence: SequenceId,
    pub enqueued_at: Tick,
    pub started_at: Tick,
    pub completed_at: Tick,
    pub active_service_ticks: Option<DurationTick>,
    pub lane: Option<LaneId>,
    pub route_path: Vec<RouteLinkId>,
    pub capacity_units: u128,
    pub capacity_scale: u128,
    pub queue_area_ticks: i128,
    pub(super) queue_area_tracks_wait: bool,
}

#[derive(Serialize)]
pub(super) struct BorrowedNativeReservationTraceRow<'a> {
    commit_idx: usize,
    source: &'a str,
    stage_signature: &'a str,
    resource: &'a str,
    stage: &'a str,
    job_id: i64,
    task_idx: Option<usize>,
    seq: u64,
    enqueued_s: f64,
    start_s: f64,
    done_s: f64,
    wait_s: f64,
    duration_s: f64,
    lane: usize,
    demand: f64,
    queue_area_s: f64,
}

impl BorrowedNativeReservationTraceRow<'_> {
    fn to_owned(&self) -> NativeReservationTraceRow {
        NativeReservationTraceRow {
            commit_idx: self.commit_idx,
            source: self.source.to_string(),
            stage_signature: self.stage_signature.to_string(),
            resource: self.resource.to_string(),
            stage: self.stage.to_string(),
            job_id: self.job_id,
            task_idx: self.task_idx,
            seq: self.seq,
            enqueued_s: self.enqueued_s,
            start_s: self.start_s,
            done_s: self.done_s,
            wait_s: self.wait_s,
            duration_s: self.duration_s,
            lane: self.lane,
            demand: self.demand,
            queue_area_s: self.queue_area_s,
        }
    }
}

impl TraceRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        allocation: AllocationId,
        instance: InstanceId,
        job: JobId,
        resource: ResourceId,
        stage: impl Into<String>,
        sequence: SequenceId,
        enqueued_at: Tick,
        started_at: Tick,
        completed_at: Tick,
        capacity_units: u128,
    ) -> Result<Self, EngineV2Error> {
        let stage = stage.into();
        let wait = started_at.checked_duration_since(enqueued_at)?.raw();
        let record = Self {
            source: "kernel".to_string(),
            stage_signature: stage.clone(),
            allocation,
            instance,
            job,
            task_index: None,
            resource,
            resource_label: format!("resource_{}", resource.0),
            stage,
            batch: None,
            sequence,
            enqueued_at,
            started_at,
            completed_at,
            active_service_ticks: None,
            lane: None,
            route_path: Vec::new(),
            capacity_units,
            capacity_scale: 1,
            queue_area_ticks: wait,
            queue_area_tracks_wait: true,
        };
        record.validate()?;
        Ok(record)
    }

    pub fn service_ticks(&self) -> Result<i128, EngineV2Error> {
        Ok(self
            .active_service_ticks
            .map_or(self.wall_service_ticks()?, DurationTick::raw))
    }

    pub fn wall_service_ticks(&self) -> Result<i128, EngineV2Error> {
        Ok(self
            .completed_at
            .checked_duration_since(self.started_at)?
            .raw())
    }

    pub fn with_active_service_ticks(
        mut self,
        active_service_ticks: DurationTick,
    ) -> Result<Self, EngineV2Error> {
        self.active_service_ticks = Some(active_service_ticks);
        self.validate()?;
        Ok(self)
    }

    pub fn with_batch(mut self, batch: impl Into<String>) -> Self {
        self.batch = Some(batch.into());
        self
    }

    pub fn with_capacity_scale(mut self, capacity_scale: u128) -> Result<Self, EngineV2Error> {
        self.capacity_scale = capacity_scale;
        self.validate()?;
        Ok(self)
    }

    pub(crate) fn with_queue_area_ticks(
        mut self,
        queue_area_ticks: i128,
    ) -> Result<Self, EngineV2Error> {
        self.queue_area_ticks = queue_area_ticks;
        self.queue_area_tracks_wait = false;
        self.validate()?;
        Ok(self)
    }

    pub(crate) const fn queue_area_tracks_wait(&self) -> bool {
        self.queue_area_tracks_wait
    }

    pub fn wait_ticks(&self) -> Result<i128, EngineV2Error> {
        Ok(self
            .started_at
            .checked_duration_since(self.enqueued_at)?
            .raw())
    }

    pub fn busy_capacity_ticks(&self) -> Result<u128, EngineV2Error> {
        let service =
            u128::try_from(self.service_ticks()?).map_err(|_| EngineV2Error::CapacityOverflow)?;
        service
            .checked_mul(self.capacity_units)
            .ok_or(EngineV2Error::CapacityOverflow)
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        self.wait_ticks()?;
        self.service_ticks()?;
        if self.service_ticks()? > self.wall_service_ticks()? {
            return Err(EngineV2Error::ModelValidation(
                "active service duration exceeds its wall-clock interval".to_string(),
            ));
        }
        self.busy_capacity_ticks()?;
        if self.capacity_scale == 0 {
            return Err(EngineV2Error::ModelValidation(
                "trace capacity scale must be positive".to_string(),
            ));
        }
        if self.queue_area_ticks < 0 {
            return Err(EngineV2Error::NegativeTick(self.queue_area_ticks));
        }
        Ok(())
    }

    pub(crate) fn to_native_row(
        &self,
        commit_idx: u64,
    ) -> Result<NativeReservationTraceRow, EngineV2Error> {
        Ok(self.borrowed_native_row(commit_idx)?.to_owned())
    }

    pub(super) fn borrowed_native_row(
        &self,
        commit_idx: u64,
    ) -> Result<BorrowedNativeReservationTraceRow<'_>, EngineV2Error> {
        let commit_idx = usize::try_from(commit_idx)
            .map_err(|_| EngineV2Error::IdentityOverflow("trace commit index"))?;
        let task_idx = self
            .task_index
            .map(usize::try_from)
            .transpose()
            .map_err(|_| EngineV2Error::IdentityOverflow("trace task index"))?;
        let lane = usize::from(self.lane.unwrap_or(LaneId(0)).0);
        Ok(BorrowedNativeReservationTraceRow {
            commit_idx,
            source: &self.source,
            stage_signature: &self.stage_signature,
            resource: &self.resource_label,
            stage: &self.stage,
            job_id: self.job.0,
            task_idx,
            seq: self.sequence.0,
            enqueued_s: self.enqueued_at.to_seconds(),
            start_s: self.started_at.to_seconds(),
            done_s: self.completed_at.to_seconds(),
            wait_s: self.wait_ticks()? as f64 / crate::engine_v2::TICKS_PER_SECOND as f64,
            duration_s: self.service_ticks()? as f64 / crate::engine_v2::TICKS_PER_SECOND as f64,
            lane,
            demand: self.capacity_units as f64 / self.capacity_scale as f64,
            queue_area_s: self.queue_area_ticks as f64 / crate::engine_v2::TICKS_PER_SECOND as f64,
        })
    }

    pub(super) fn legacy_row_hash(&self, commit_idx: u64) -> Result<u64, EngineV2Error> {
        struct FnvWriter(u64);

        impl std::io::Write for FnvWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 = fnv1a64_update(self.0, bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let row = self.borrowed_native_row(commit_idx)?;
        let mut writer = FnvWriter(FNV_OFFSET);
        serde_json::to_writer(&mut writer, &row).map_err(trace_io)?;
        Ok(writer.0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TraceSpan {
    Record(TraceRecord),
    Structural(StructuralTraceRange),
}

impl TraceSpan {
    pub fn row_count(&self) -> u64 {
        match self {
            Self::Record(_) => 1,
            Self::Structural(range) => range.row_count(),
        }
    }

    pub fn record_at(&self, index: u64) -> Result<TraceRecord, EngineV2Error> {
        match self {
            Self::Record(record) if index == 0 => Ok(record.clone()),
            Self::Record(_) => Err(trace_invariant("trace-record span index is out of bounds")),
            Self::Structural(range) => range.record_at(index),
        }
    }

    pub fn is_compact(&self) -> bool {
        matches!(self, Self::Structural(_))
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::Record(record) => record.validate(),
            Self::Structural(range) => range.validate(),
        }
    }

    pub(crate) fn projection(&self) -> Result<TraceMetricProjection, EngineV2Error> {
        match self {
            Self::Record(record) => {
                let mut projection = TraceMetricProjection::default();
                projection.checked_record(record)?;
                Ok(projection)
            }
            Self::Structural(range) => range.projection(),
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn query_order_proof(
        &self,
    ) -> Result<Option<TraceOrderProof>, EngineV2Error> {
        match self {
            Self::Record(record) => Ok(Some(TraceOrderProof::from_record(record)?)),
            Self::Structural(range) => range.query_order_proof(),
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn has_resource_lane(
        &self,
        resource: ResourceId,
        lane: Option<LaneId>,
    ) -> bool {
        match self {
            Self::Record(record) => {
                record.resource == resource && lane.is_none_or(|lane| record.lane == Some(lane))
            }
            Self::Structural(range) => range.has_resource_lane(resource, lane),
        }
    }

    pub(super) fn append_overlapping(
        &self,
        range: &Range<Tick>,
        expansion_limit: u64,
        matching: &mut Vec<TraceRecord>,
    ) -> Result<(), EngineV2Error> {
        append_time_range_in_range(
            self.row_count(),
            range,
            expansion_limit,
            matching,
            self.query_order_proof()?,
            |index| self.record_at(index),
        )
    }
}
