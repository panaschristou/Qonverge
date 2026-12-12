use super::{
    BTreeMap, CompactTraceRange, Debug, EngineV2Error, JobId, PathBuf, ResourceId, Tick,
    TraceCoverage, TraceDigest, TraceMode, TraceRecord,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceMetadata {
    pub mode: TraceMode,
    pub row_count: u64,
    pub authority_digest: TraceDigest,
    pub ordered_fnv1a64: Option<String>,
    pub order_insensitive_fnv1a64: Option<String>,
    pub digest_complete: bool,
    pub compact_ranges: Vec<CompactTraceRange>,
    pub min_start_tick: Option<Tick>,
    pub max_done_tick: Option<Tick>,
    pub service_ticks: i128,
    pub wait_ticks: i128,
    pub busy_capacity_ticks: u128,
    pub queue_area_ticks: i128,
    pub trace_coverage: TraceCoverage,
    pub first_rows: Vec<TraceRecord>,
    pub last_rows: Vec<TraceRecord>,
    pub sample_rows: usize,
    pub by_resource: BTreeMap<String, TraceAggregate>,
    pub by_stage: BTreeMap<String, TraceAggregate>,
    pub by_source: BTreeMap<String, TraceAggregate>,
    pub qec_start: BTreeMap<String, Tick>,
    pub qec_final_apply: BTreeMap<String, Tick>,
    pub streamed_rows: u64,
    pub stream_shards: u64,
    pub stream_dir: Option<PathBuf>,
    pub stream_shard_rows: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TraceAggregate {
    pub count: u64,
    pub service_ticks: i128,
    pub wait_ticks: i128,
    pub busy_capacity_ticks: u128,
    pub queue_area_ticks: i128,
}

impl TraceAggregate {
    fn checked_record(&mut self, record: &TraceRecord) -> Result<(), EngineV2Error> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("trace aggregate"))?;
        self.service_ticks = self
            .service_ticks
            .checked_add(record.service_ticks()?)
            .ok_or(EngineV2Error::TickOverflow)?;
        self.wait_ticks = self
            .wait_ticks
            .checked_add(record.wait_ticks()?)
            .ok_or(EngineV2Error::TickOverflow)?;
        self.busy_capacity_ticks = self
            .busy_capacity_ticks
            .checked_add(record.busy_capacity_ticks()?)
            .ok_or(EngineV2Error::CapacityOverflow)?;
        self.queue_area_ticks = self
            .queue_area_ticks
            .checked_add(record.queue_area_ticks)
            .ok_or(EngineV2Error::TickOverflow)?;
        Ok(())
    }

    pub(super) fn checked_add(&mut self, other: &Self) -> Result<(), EngineV2Error> {
        self.count = self
            .count
            .checked_add(other.count)
            .ok_or(EngineV2Error::IdentityOverflow("trace aggregate"))?;
        self.service_ticks = self
            .service_ticks
            .checked_add(other.service_ticks)
            .ok_or(EngineV2Error::TickOverflow)?;
        self.wait_ticks = self
            .wait_ticks
            .checked_add(other.wait_ticks)
            .ok_or(EngineV2Error::TickOverflow)?;
        self.busy_capacity_ticks = self
            .busy_capacity_ticks
            .checked_add(other.busy_capacity_ticks)
            .ok_or(EngineV2Error::CapacityOverflow)?;
        self.queue_area_ticks = self
            .queue_area_ticks
            .checked_add(other.queue_area_ticks)
            .ok_or(EngineV2Error::TickOverflow)?;
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct TraceMetricProjection {
    pub(crate) row_count: u64,
    pub(crate) stage_service: BTreeMap<String, i128>,
    pub(crate) stage_wait: BTreeMap<String, i128>,
    pub(crate) resource_service: BTreeMap<ResourceId, i128>,
    pub(crate) resource_wait: BTreeMap<ResourceId, i128>,
    pub(crate) resource_busy: BTreeMap<ResourceId, u128>,
    pub(crate) queue_area: BTreeMap<ResourceId, i128>,
    pub(crate) stage_count: BTreeMap<String, u64>,
    pub(crate) batch_count: BTreeMap<String, u64>,
    pub(crate) min_start: Option<Tick>,
    pub(crate) max_done: Option<Tick>,
    pub(crate) by_resource: BTreeMap<String, TraceAggregate>,
    pub(crate) by_stage: BTreeMap<String, TraceAggregate>,
    pub(crate) by_source: BTreeMap<String, TraceAggregate>,
    pub(crate) qec_start: BTreeMap<String, Tick>,
    pub(crate) qec_final_apply: BTreeMap<String, Tick>,
}

impl TraceMetricProjection {
    pub(super) fn checked_record(&mut self, record: &TraceRecord) -> Result<(), EngineV2Error> {
        record.validate()?;
        let service = record.service_ticks()?;
        let wait = record.wait_ticks()?;
        let busy = record.busy_capacity_ticks()?;
        self.row_count = self
            .row_count
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
        checked_projection_add_i128(&mut self.stage_service, record.stage.clone(), service)?;
        checked_projection_add_i128(&mut self.stage_wait, record.stage.clone(), wait)?;
        checked_projection_add_i128(&mut self.resource_service, record.resource, service)?;
        checked_projection_add_i128(&mut self.resource_wait, record.resource, wait)?;
        checked_projection_add_u128(&mut self.resource_busy, record.resource, busy)?;
        checked_projection_add_i128(
            &mut self.queue_area,
            record.resource,
            record.queue_area_ticks,
        )?;
        checked_projection_add_u64(&mut self.stage_count, record.stage.clone(), 1)?;
        if let Some(batch) = &record.batch {
            checked_projection_add_u64(&mut self.batch_count, batch.clone(), 1)?;
        }
        self.min_start = Some(
            self.min_start
                .map_or(record.started_at, |current| current.min(record.started_at)),
        );
        self.max_done = Some(self.max_done.map_or(record.completed_at, |current| {
            current.max(record.completed_at)
        }));
        checked_aggregate_record(&mut self.by_resource, record.resource_label.clone(), record)?;
        checked_aggregate_record(&mut self.by_stage, record.stage.clone(), record)?;
        checked_aggregate_record(&mut self.by_source, record.source.clone(), record)?;
        self.record_qec_boundary(
            &record.source,
            &record.stage,
            record.job,
            record.task_index,
            record.started_at,
            record.completed_at,
        );
        Ok(())
    }

    pub(crate) fn checked_merge(&mut self, other: Self) -> Result<(), EngineV2Error> {
        self.row_count = self
            .row_count
            .checked_add(other.row_count)
            .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
        checked_projection_merge_i128(&mut self.stage_service, other.stage_service)?;
        checked_projection_merge_i128(&mut self.stage_wait, other.stage_wait)?;
        checked_projection_merge_i128(&mut self.resource_service, other.resource_service)?;
        checked_projection_merge_i128(&mut self.resource_wait, other.resource_wait)?;
        checked_projection_merge_u128(&mut self.resource_busy, other.resource_busy)?;
        checked_projection_merge_i128(&mut self.queue_area, other.queue_area)?;
        checked_projection_merge_u64(&mut self.stage_count, other.stage_count)?;
        checked_projection_merge_u64(&mut self.batch_count, other.batch_count)?;
        self.min_start = match (self.min_start, other.min_start) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (left, right) => left.or(right),
        };
        self.max_done = match (self.max_done, other.max_done) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (left, right) => left.or(right),
        };
        checked_aggregate_merge(&mut self.by_resource, other.by_resource)?;
        checked_aggregate_merge(&mut self.by_stage, other.by_stage)?;
        checked_aggregate_merge(&mut self.by_source, other.by_source)?;
        merge_tick_extrema(&mut self.qec_start, other.qec_start, Tick::min);
        merge_tick_extrema(&mut self.qec_final_apply, other.qec_final_apply, Tick::max);
        Ok(())
    }

    pub(crate) fn record_qec_boundary(
        &mut self,
        source: &str,
        stage: &str,
        job: JobId,
        task_index: Option<u64>,
        started_at: Tick,
        completed_at: Tick,
    ) {
        if source != "qec" {
            return;
        }
        let Some(task_index) = task_index else {
            return;
        };
        let key = format!("{}:{}:0", job.0, task_index);
        match stage {
            "QEC_READOUT" => {
                let boundary = self.qec_start.entry(key).or_insert(started_at);
                *boundary = (*boundary).min(started_at);
            }
            "QEC_CTRL_APPLY" => {
                let boundary = self.qec_final_apply.entry(key).or_insert(completed_at);
                *boundary = (*boundary).max(completed_at);
            }
            _ => {}
        }
    }
}

fn merge_tick_extrema(
    values: &mut BTreeMap<String, Tick>,
    other: BTreeMap<String, Tick>,
    merge: impl Fn(Tick, Tick) -> Tick,
) {
    for (key, tick) in other {
        let endpoint = values.entry(key).or_insert(tick);
        *endpoint = merge(*endpoint, tick);
    }
}

pub(super) fn checked_projection_add_i128<K: Ord>(
    values: &mut BTreeMap<K, i128>,
    key: K,
    value: i128,
) -> Result<(), EngineV2Error> {
    let next = values
        .get(&key)
        .copied()
        .unwrap_or_default()
        .checked_add(value)
        .ok_or(EngineV2Error::TickOverflow)?;
    values.insert(key, next);
    Ok(())
}

pub(super) fn checked_projection_add_u128<K: Ord>(
    values: &mut BTreeMap<K, u128>,
    key: K,
    value: u128,
) -> Result<(), EngineV2Error> {
    let next = values
        .get(&key)
        .copied()
        .unwrap_or_default()
        .checked_add(value)
        .ok_or(EngineV2Error::CapacityOverflow)?;
    values.insert(key, next);
    Ok(())
}

pub(super) fn checked_projection_add_u64<K: Ord>(
    values: &mut BTreeMap<K, u64>,
    key: K,
    value: u64,
) -> Result<(), EngineV2Error> {
    let next = values
        .get(&key)
        .copied()
        .unwrap_or_default()
        .checked_add(value)
        .ok_or(EngineV2Error::IdentityOverflow("trace aggregate"))?;
    values.insert(key, next);
    Ok(())
}

fn checked_projection_merge_i128<K: Ord>(
    target: &mut BTreeMap<K, i128>,
    source: BTreeMap<K, i128>,
) -> Result<(), EngineV2Error> {
    for (key, value) in source {
        checked_projection_add_i128(target, key, value)?;
    }
    Ok(())
}

fn checked_projection_merge_u128<K: Ord>(
    target: &mut BTreeMap<K, u128>,
    source: BTreeMap<K, u128>,
) -> Result<(), EngineV2Error> {
    for (key, value) in source {
        checked_projection_add_u128(target, key, value)?;
    }
    Ok(())
}

fn checked_projection_merge_u64<K: Ord>(
    target: &mut BTreeMap<K, u64>,
    source: BTreeMap<K, u64>,
) -> Result<(), EngineV2Error> {
    for (key, value) in source {
        checked_projection_add_u64(target, key, value)?;
    }
    Ok(())
}

fn checked_aggregate_record(
    values: &mut BTreeMap<String, TraceAggregate>,
    key: String,
    record: &TraceRecord,
) -> Result<(), EngineV2Error> {
    values.entry(key).or_default().checked_record(record)
}

pub(super) fn checked_aggregate_add(
    values: &mut BTreeMap<String, TraceAggregate>,
    key: String,
    value: TraceAggregate,
) -> Result<(), EngineV2Error> {
    values.entry(key).or_default().checked_add(&value)
}

fn checked_aggregate_merge(
    target: &mut BTreeMap<String, TraceAggregate>,
    source: BTreeMap<String, TraceAggregate>,
) -> Result<(), EngineV2Error> {
    for (key, value) in source {
        checked_aggregate_add(target, key, value)?;
    }
    Ok(())
}
