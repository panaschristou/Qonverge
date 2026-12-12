use smallvec::SmallVec;

use super::{
    enforce_expansion_limit, first_conflict_in_span, fnv1a64_update, trace_invariant,
    validate_index_range, validate_time_range, AccountingDelta, Arc, BTreeMap, CompactTraceRange,
    Debug, EngineV2Error, JobId, Range, ResourceId, StructuralTraceRange, Tick, TraceAggregate,
    TraceAggregation, TraceConfig, TraceConflict, TraceConflictQuery, TraceCoverage, TraceDigest,
    TraceMetadata, TraceMetricProjection, TraceMode, TraceRecord, TraceSpan, VecDeque, FNV_OFFSET,
};

mod completed_record;
mod facade;
mod off;
mod transaction;

use transaction::{
    accumulate_borrowed_aggregate, accumulate_qec_tick, checked_projection_i128_total,
    checked_projection_u128_total, commit_endpoints, commit_tick_endpoints, materialize_trace_map,
    merge_trace_coverage, project_aggregate_additions, project_borrowed_aggregate_additions,
    project_qec_tick_extrema, project_tick_extrema, receipt_metric_map, restore_endpoints,
    restore_tick_endpoints, subtract_map, trace_span_prefix, trace_span_suffix,
};

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::TraceExpansionPeak;

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::accounting::trace) enum TraceFlushFailure {
    PartialShard(usize),
    PublishShard(usize),
    PublishManifest,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TraceCheckpointShape {
    pub(crate) receipts: usize,
    pub(crate) aggregate_endpoint_units: usize,
    pub(crate) record_units: usize,
    pub(crate) sample_units: usize,
}

mod sealed {
    pub trait Sealed {}
}

pub trait TraceSink: sealed::Sealed + Debug + Send {
    fn record(&mut self, record: TraceRecord) -> Result<(), EngineV2Error>;
    fn record_delta(&mut self, delta: &AccountingDelta) -> Result<(), EngineV2Error>;
    fn revert_delta(&mut self, delta: &AccountingDelta) -> Result<(), EngineV2Error>;
    fn expand_range(&self, range: Range<Tick>) -> Result<Vec<TraceRecord>, EngineV2Error>;
    fn expand_index_range(&self, range: Range<u64>) -> Result<Vec<TraceRecord>, EngineV2Error>;
    fn first_conflict(
        &self,
        query: &TraceConflictQuery,
    ) -> Result<Option<TraceConflict>, EngineV2Error>;
    fn aggregation(&self) -> TraceAggregation;
    fn authority_digest(&self) -> TraceDigest;
    fn metadata(&self) -> TraceMetadata;
    fn retained_records(&self) -> &[TraceRecord];
    fn flush_committed(&mut self) -> Result<(), EngineV2Error>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TraceScalars {
    row_count: u64,
    authority_digest: TraceDigest,
    ordered_hash: u64,
    unordered_hash: u64,
    digest_complete: bool,
    min_start: Option<Tick>,
    max_done: Option<Tick>,
    service_ticks: i128,
    wait_ticks: i128,
    busy_capacity_ticks: u128,
    queue_area_ticks: i128,
    trace_coverage: TraceCoverage,
    has_accounting_population: bool,
}

impl Default for TraceScalars {
    fn default() -> Self {
        Self {
            row_count: 0,
            authority_digest: TraceDigest::default(),
            ordered_hash: FNV_OFFSET,
            unordered_hash: 0,
            digest_complete: true,
            min_start: None,
            max_done: None,
            service_ticks: 0,
            wait_ticks: 0,
            busy_capacity_ticks: 0,
            queue_area_ticks: 0,
            trace_coverage: TraceCoverage::AggregateOnly,
            has_accounting_population: false,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct TraceAccumulator {
    scalars: TraceScalars,
    by_resource: TraceAggregateMap,
    by_stage: TraceAggregateMap,
    by_source: TraceAggregateMap,
    qec_start: TraceTickMap,
    qec_final_apply: TraceTickMap,
}

#[derive(Clone, Debug)]
struct AggregateEndpoint {
    key: Arc<str>,
    before: Option<TraceAggregate>,
    after: TraceAggregate,
}

#[derive(Clone, Debug)]
struct TickEndpoint {
    key: Arc<str>,
    before: Option<Tick>,
    after: Tick,
}

type TraceAggregateMap = BTreeMap<Arc<str>, TraceAggregate>;
type TraceTickMap = BTreeMap<Arc<str>, Tick>;
type AggregateEndpoints = SmallVec<[AggregateEndpoint; 1]>;
type TickEndpoints = SmallVec<[TickEndpoint; 1]>;
type BorrowedAggregateAdditions<'a> = SmallVec<[(&'a str, TraceAggregate); 4]>;
type QecTickAdditions = SmallVec<[((JobId, u64), Tick); 2]>;
type SampleRecords = SmallVec<[Arc<TraceRecord>; 1]>;
type ReceiptSpans = SmallVec<[ReceiptTraceSpan; 2]>;
type RetainedSpans = SmallVec<[RetainedTraceSpan; 2]>;
type RetainedRecords = SmallVec<[Arc<TraceRecord>; 2]>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::accounting::trace) enum ReceiptTraceSpan {
    Record(Arc<TraceRecord>),
    Structural(Arc<StructuralTraceRange>),
}

impl ReceiptTraceSpan {
    fn from_canonical(span: &TraceSpan) -> Self {
        match span {
            TraceSpan::Record(record) => Self::Record(Arc::new(record.clone())),
            TraceSpan::Structural(range) => Self::Structural(Arc::new(range.clone())),
        }
    }

    fn matches_canonical(&self, span: &TraceSpan) -> bool {
        match (self, span) {
            (Self::Record(left), TraceSpan::Record(right)) => left.as_ref() == right,
            (Self::Structural(left), TraceSpan::Structural(right)) => left.as_ref() == right,
            _ => false,
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn row_count(&self) -> u64 {
        match self {
            Self::Record(_) => 1,
            Self::Structural(range) => range.row_count(),
        }
    }

    fn validate(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::Record(record) => record.validate(),
            Self::Structural(range) => range.validate(),
        }
    }

    fn projection(&self) -> Result<TraceMetricProjection, EngineV2Error> {
        match self {
            Self::Record(record) => {
                let mut projection = TraceMetricProjection::default();
                projection.checked_record(record)?;
                Ok(projection)
            }
            Self::Structural(range) => range.projection(),
        }
    }

    fn sample_record_at(&self, index: u64) -> Result<Arc<TraceRecord>, EngineV2Error> {
        match self {
            Self::Record(record) if index == 0 => Ok(Arc::clone(record)),
            Self::Record(_) => Err(trace_invariant(
                "trace-record receipt index is out of bounds",
            )),
            Self::Structural(range) => Ok(Arc::new(range.record_at(index)?)),
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn record_at(
        &self,
        index: u64,
    ) -> Result<TraceRecord, EngineV2Error> {
        match self {
            Self::Record(record) if index == 0 => Ok((**record).clone()),
            Self::Record(_) => Err(trace_invariant(
                "trace-record receipt index is out of bounds",
            )),
            Self::Structural(range) => range.record_at(index),
        }
    }

    fn append_overlapping(
        &self,
        range: &Range<Tick>,
        expansion_limit: u64,
        matching: &mut Vec<TraceRecord>,
    ) -> Result<(), EngineV2Error> {
        self.to_canonical()
            .append_overlapping(range, expansion_limit, matching)
    }

    fn first_conflict(
        &self,
        commit_start: u64,
        query: &TraceConflictQuery,
    ) -> Result<Option<TraceConflict>, EngineV2Error> {
        first_conflict_in_span(commit_start, &self.to_canonical(), query)
    }

    fn is_compact(&self) -> bool {
        !matches!(self, Self::Record(_))
    }

    fn to_canonical(&self) -> TraceSpan {
        match self {
            Self::Record(record) => TraceSpan::Record((**record).clone()),
            Self::Structural(range) => TraceSpan::Structural((**range).clone()),
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct TraceKey {
    stage_service: BTreeMap<String, i128>,
    stage_wait: BTreeMap<String, i128>,
    resource_busy: BTreeMap<ResourceId, u128>,
    queue_area: BTreeMap<ResourceId, i128>,
    stage_count: BTreeMap<String, u64>,
    batch_count: BTreeMap<String, u64>,
    spans: ReceiptSpans,
}

impl TraceKey {
    fn from_delta(delta: &AccountingDelta) -> Self {
        let metrics_are_exactly_derived = delta.trace_coverage == TraceCoverage::Complete;
        Self {
            stage_service: receipt_metric_map(metrics_are_exactly_derived, &delta.stage_service),
            stage_wait: receipt_metric_map(metrics_are_exactly_derived, &delta.stage_wait),
            resource_busy: receipt_metric_map(metrics_are_exactly_derived, &delta.resource_busy),
            queue_area: receipt_metric_map(metrics_are_exactly_derived, &delta.queue_area),
            stage_count: receipt_metric_map(metrics_are_exactly_derived, &delta.stage_count),
            batch_count: receipt_metric_map(metrics_are_exactly_derived, &delta.batch_count),
            spans: delta
                .trace_spans
                .iter()
                .map(ReceiptTraceSpan::from_canonical)
                .collect(),
        }
    }

    fn trace_only_from_delta(delta: &AccountingDelta) -> Self {
        Self {
            spans: delta
                .trace_spans
                .iter()
                .map(ReceiptTraceSpan::from_canonical)
                .collect(),
            ..Self::default()
        }
    }

    fn is_empty(&self) -> bool {
        self.stage_service.is_empty()
            && self.stage_wait.is_empty()
            && self.resource_busy.is_empty()
            && self.queue_area.is_empty()
            && self.stage_count.is_empty()
            && self.batch_count.is_empty()
            && self.spans.is_empty()
    }

    fn consume_suffix(&mut self, suffix: &Self) -> Result<(), EngineV2Error> {
        subtract_map(&mut self.stage_service, &suffix.stage_service)?;
        subtract_map(&mut self.stage_wait, &suffix.stage_wait)?;
        subtract_map(&mut self.resource_busy, &suffix.resource_busy)?;
        subtract_map(&mut self.queue_area, &suffix.queue_area)?;
        subtract_map(&mut self.stage_count, &suffix.stage_count)?;
        subtract_map(&mut self.batch_count, &suffix.batch_count)?;
        let start = self
            .spans
            .len()
            .checked_sub(suffix.spans.len())
            .ok_or_else(|| {
                trace_invariant("trace rollback does not align with recorded batches")
            })?;
        if &self.spans[start..] != suffix.spans.as_slice() {
            return Err(trace_invariant(
                "trace rollback endpoint differs from recorded batch",
            ));
        }
        self.spans.truncate(start);
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct TraceReceipt {
    key: TraceKey,
    scalars_before: TraceScalars,
    resource_endpoints: AggregateEndpoints,
    stage_endpoints: AggregateEndpoints,
    source_endpoints: AggregateEndpoints,
    qec_start_endpoints: TickEndpoints,
    qec_final_apply_endpoints: TickEndpoints,
    retained_len: usize,
    retained_record_len: usize,
    first_rows_len: usize,
    last_rows_removed: SampleRecords,
    last_rows_appended: usize,
}

#[derive(Debug)]
struct TraceApplyPlan {
    receipt: TraceReceipt,
    scalars_after: TraceScalars,
    first_rows_suffix: SampleRecords,
    last_rows_pop_front: usize,
    last_rows_suffix: SampleRecords,
    retained_suffix: RetainedSpans,
    retained_record_suffix: RetainedRecords,
}

#[derive(Clone, Debug)]
pub(in crate::engine_v2::accounting::trace) struct RetainedTraceSpan {
    pub(in crate::engine_v2::accounting::trace) commit_start: u64,
    pub(in crate::engine_v2::accounting::trace) span: ReceiptTraceSpan,
}

#[derive(Debug)]
pub(crate) struct TracePlan(TracePlanKind);

impl Default for TracePlan {
    fn default() -> Self {
        Self(TracePlanKind::Noop)
    }
}

#[derive(Debug)]
// Boxing the apply plan adds one measured heap allocation to every trace boundary.
#[allow(clippy::large_enum_variant)]
enum TracePlanKind {
    Noop,
    Apply(TraceApplyPlan),
    Revert { checkpoint_index: usize },
}

#[derive(Debug)]
pub struct BufferedTraceSink {
    pub(in crate::engine_v2::accounting::trace) config: TraceConfig,
    accumulator: TraceAccumulator,
    pub(in crate::engine_v2::accounting::trace) retained: Vec<RetainedTraceSpan>,
    pub(in crate::engine_v2::accounting::trace) retained_records: Vec<Arc<TraceRecord>>,
    pub(in crate::engine_v2::accounting::trace) retained_records_view:
        std::sync::OnceLock<Vec<TraceRecord>>,
    first_rows: Vec<Arc<TraceRecord>>,
    last_rows: VecDeque<Arc<TraceRecord>>,
    checkpoints: Vec<TraceReceipt>,
    pub(in crate::engine_v2::accounting::trace) streamed_rows: u64,
    pub(in crate::engine_v2::accounting::trace) stream_shards: u64,
    #[cfg(test)]
    pub(in crate::engine_v2::accounting::trace) flush_failure: Option<TraceFlushFailure>,
    #[cfg(test)]
    last_expansion_peak: TraceExpansionPeak,
}

impl Clone for BufferedTraceSink {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            accumulator: self.accumulator.clone(),
            retained: self.retained.clone(),
            retained_records: self.retained_records.clone(),
            retained_records_view: std::sync::OnceLock::new(),
            first_rows: self.first_rows.clone(),
            last_rows: self.last_rows.clone(),
            checkpoints: self.checkpoints.clone(),
            streamed_rows: self.streamed_rows,
            stream_shards: self.stream_shards,
            #[cfg(test)]
            flush_failure: self.flush_failure,
            #[cfg(test)]
            last_expansion_peak: self.last_expansion_peak.clone(),
        }
    }
}

impl BufferedTraceSink {
    pub fn new(config: TraceConfig) -> Self {
        let mut accumulator = TraceAccumulator::default();
        if config.mode == TraceMode::Off {
            accumulator.scalars.digest_complete = false;
        }
        Self {
            config,
            accumulator,
            retained: Vec::new(),
            retained_records: Vec::new(),
            retained_records_view: std::sync::OnceLock::new(),
            first_rows: Vec::new(),
            last_rows: VecDeque::new(),
            checkpoints: Vec::new(),
            streamed_rows: 0,
            stream_shards: 0,
            #[cfg(test)]
            flush_failure: None,
            #[cfg(test)]
            last_expansion_peak: TraceExpansionPeak::default(),
        }
    }

    pub(crate) fn snapshot_fork(&self) -> Self {
        Self {
            config: self.config.clone(),
            accumulator: self.accumulator.clone(),
            retained: self.retained.clone(),
            retained_records: self.retained_records.clone(),
            retained_records_view: std::sync::OnceLock::new(),
            first_rows: self.first_rows.clone(),
            last_rows: self.last_rows.clone(),
            checkpoints: Vec::new(),
            streamed_rows: self.streamed_rows,
            stream_shards: self.stream_shards,
            #[cfg(test)]
            flush_failure: self.flush_failure,
            #[cfg(test)]
            last_expansion_peak: self.last_expansion_peak.clone(),
        }
    }

    pub(crate) fn seal_committed_history(&mut self) {
        self.checkpoints.clear();
    }

    pub(crate) fn resident_object_count(&self) -> Result<usize, EngineV2Error> {
        let mut total = self
            .accumulator
            .by_resource
            .len()
            .checked_add(self.accumulator.by_stage.len())
            .and_then(|value| value.checked_add(self.accumulator.by_source.len()))
            .and_then(|value| value.checked_add(self.accumulator.qec_start.len()))
            .and_then(|value| value.checked_add(self.accumulator.qec_final_apply.len()))
            .and_then(|value| value.checked_add(self.retained.len()))
            .and_then(|value| value.checked_add(self.retained_records.len()))
            .and_then(|value| value.checked_add(self.first_rows.len()))
            .and_then(|value| value.checked_add(self.last_rows.len()))
            .ok_or(EngineV2Error::IdentityOverflow("resident trace object"))?;
        for receipt in &self.checkpoints {
            total = total
                .checked_add(1)
                .and_then(|value| value.checked_add(receipt.key.stage_service.len()))
                .and_then(|value| value.checked_add(receipt.key.stage_wait.len()))
                .and_then(|value| value.checked_add(receipt.key.resource_busy.len()))
                .and_then(|value| value.checked_add(receipt.key.queue_area.len()))
                .and_then(|value| value.checked_add(receipt.key.stage_count.len()))
                .and_then(|value| value.checked_add(receipt.key.batch_count.len()))
                .and_then(|value| value.checked_add(receipt.key.spans.len()))
                .and_then(|value| value.checked_add(receipt.resource_endpoints.len()))
                .and_then(|value| value.checked_add(receipt.stage_endpoints.len()))
                .and_then(|value| value.checked_add(receipt.source_endpoints.len()))
                .and_then(|value| value.checked_add(receipt.qec_start_endpoints.len()))
                .and_then(|value| value.checked_add(receipt.qec_final_apply_endpoints.len()))
                .and_then(|value| value.checked_add(receipt.last_rows_removed.len()))
                .ok_or(EngineV2Error::IdentityOverflow("resident trace object"))?;
        }
        Ok(total)
    }

    pub(crate) fn plan_delta(
        &self,
        delta: &AccountingDelta,
        applying: bool,
    ) -> Result<TracePlan, EngineV2Error> {
        delta.validate()?;
        self.plan_known_valid_delta(delta, applying)
    }

    pub(crate) fn plan_known_valid_delta(
        &self,
        delta: &AccountingDelta,
        applying: bool,
    ) -> Result<TracePlan, EngineV2Error> {
        if self.config.mode == TraceMode::Off {
            return off::plan_delta(self, delta, applying);
        }
        if applying {
            self.plan_apply(delta)
        } else {
            self.plan_revert(delta)
        }
    }

    fn plan_apply(&self, delta: &AccountingDelta) -> Result<TracePlan, EngineV2Error> {
        let key = TraceKey::from_delta(delta);
        self.plan_apply_key(key, delta.trace_coverage)
    }

    fn plan_apply_key(
        &self,
        key: TraceKey,
        trace_coverage: TraceCoverage,
    ) -> Result<TracePlan, EngineV2Error> {
        if key.is_empty() {
            return Ok(TracePlan(TracePlanKind::Noop));
        }
        let mut scalars = self.accumulator.scalars;
        scalars.trace_coverage = if scalars.has_accounting_population {
            merge_trace_coverage(scalars.trace_coverage, trace_coverage)
        } else {
            trace_coverage
        };
        scalars.has_accounting_population = true;

        let (
            resource_endpoints,
            stage_endpoints,
            source_endpoints,
            qec_start_endpoints,
            qec_final_apply_endpoints,
        ) = if key
            .spans
            .iter()
            .all(|span| matches!(span, ReceiptTraceSpan::Record(_)))
        {
            let mut resource_additions = BorrowedAggregateAdditions::new();
            let mut stage_additions = BorrowedAggregateAdditions::new();
            let mut source_additions = BorrowedAggregateAdditions::new();
            let mut qec_start_additions = QecTickAdditions::new();
            let mut qec_final_apply_additions = QecTickAdditions::new();
            for span in &key.spans {
                let ReceiptTraceSpan::Record(record) = span else {
                    unreachable!("record-only trace plan admitted a compact span");
                };
                record.validate()?;
                let service_ticks = record.service_ticks()?;
                let wait_ticks = record.wait_ticks()?;
                let busy_capacity_ticks = record.busy_capacity_ticks()?;
                let row_count = scalars.row_count;
                scalars.authority_digest = scalars
                    .authority_digest
                    .checked_append(TraceDigest::from_record(record, row_count))?;
                scalars.service_ticks = scalars
                    .service_ticks
                    .checked_add(service_ticks)
                    .ok_or(EngineV2Error::TickOverflow)?;
                scalars.wait_ticks = scalars
                    .wait_ticks
                    .checked_add(wait_ticks)
                    .ok_or(EngineV2Error::TickOverflow)?;
                scalars.busy_capacity_ticks = scalars
                    .busy_capacity_ticks
                    .checked_add(busy_capacity_ticks)
                    .ok_or(EngineV2Error::CapacityOverflow)?;
                scalars.queue_area_ticks = scalars
                    .queue_area_ticks
                    .checked_add(record.queue_area_ticks)
                    .ok_or(EngineV2Error::TickOverflow)?;
                scalars.min_start = Some(
                    scalars
                        .min_start
                        .map_or(record.started_at, |current| current.min(record.started_at)),
                );
                scalars.max_done = Some(scalars.max_done.map_or(record.completed_at, |current| {
                    current.max(record.completed_at)
                }));
                if scalars.digest_complete {
                    let row_hash = record.legacy_row_hash(row_count)?;
                    scalars.ordered_hash =
                        fnv1a64_update(scalars.ordered_hash, &row_hash.to_le_bytes());
                    scalars.unordered_hash = scalars.unordered_hash.wrapping_add(row_hash);
                }
                scalars.row_count = row_count
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;

                let addition = TraceAggregate {
                    count: 1,
                    service_ticks,
                    wait_ticks,
                    busy_capacity_ticks,
                    queue_area_ticks: record.queue_area_ticks,
                };
                accumulate_borrowed_aggregate(
                    &mut resource_additions,
                    &record.resource_label,
                    &addition,
                )?;
                accumulate_borrowed_aggregate(&mut stage_additions, &record.stage, &addition)?;
                accumulate_borrowed_aggregate(&mut source_additions, &record.source, &addition)?;
                accumulate_qec_tick(
                    &mut qec_start_additions,
                    record,
                    "QEC_READOUT",
                    record.started_at,
                    Tick::min,
                );
                accumulate_qec_tick(
                    &mut qec_final_apply_additions,
                    record,
                    "QEC_CTRL_APPLY",
                    record.completed_at,
                    Tick::max,
                );
            }
            (
                project_borrowed_aggregate_additions(
                    &self.accumulator.by_resource,
                    &resource_additions,
                )?,
                project_borrowed_aggregate_additions(&self.accumulator.by_stage, &stage_additions)?,
                project_borrowed_aggregate_additions(
                    &self.accumulator.by_source,
                    &source_additions,
                )?,
                project_qec_tick_extrema(
                    &self.accumulator.qec_start,
                    &qec_start_additions,
                    Tick::min,
                ),
                project_qec_tick_extrema(
                    &self.accumulator.qec_final_apply,
                    &qec_final_apply_additions,
                    Tick::max,
                ),
            )
        } else {
            let mut projection = TraceMetricProjection::default();
            for span in &key.spans {
                span.validate()?;
                let span_projection = span.projection()?;
                let span_digest = match span {
                    ReceiptTraceSpan::Record(record) => {
                        TraceDigest::from_record(record, scalars.row_count)
                    }
                    ReceiptTraceSpan::Structural(range) => {
                        range.authority_digest(scalars.row_count)?
                    }
                };
                scalars.authority_digest = scalars.authority_digest.checked_append(span_digest)?;
                scalars.service_ticks = scalars
                    .service_ticks
                    .checked_add(checked_projection_i128_total(
                        &span_projection.stage_service,
                    )?)
                    .ok_or(EngineV2Error::TickOverflow)?;
                scalars.wait_ticks = scalars
                    .wait_ticks
                    .checked_add(checked_projection_i128_total(&span_projection.stage_wait)?)
                    .ok_or(EngineV2Error::TickOverflow)?;
                scalars.busy_capacity_ticks = scalars
                    .busy_capacity_ticks
                    .checked_add(checked_projection_u128_total(
                        &span_projection.resource_busy,
                    )?)
                    .ok_or(EngineV2Error::CapacityOverflow)?;
                scalars.queue_area_ticks = scalars
                    .queue_area_ticks
                    .checked_add(checked_projection_i128_total(&span_projection.queue_area)?)
                    .ok_or(EngineV2Error::TickOverflow)?;
                scalars.min_start = match (scalars.min_start, span_projection.min_start) {
                    (Some(left), Some(right)) => Some(left.min(right)),
                    (left, right) => left.or(right),
                };
                scalars.max_done = match (scalars.max_done, span_projection.max_done) {
                    (Some(left), Some(right)) => Some(left.max(right)),
                    (left, right) => left.or(right),
                };
                if let ReceiptTraceSpan::Record(record) = span {
                    if scalars.digest_complete {
                        let row_hash = record.legacy_row_hash(scalars.row_count)?;
                        scalars.ordered_hash =
                            fnv1a64_update(scalars.ordered_hash, &row_hash.to_le_bytes());
                        scalars.unordered_hash = scalars.unordered_hash.wrapping_add(row_hash);
                    }
                } else {
                    scalars.digest_complete = false;
                }
                scalars.row_count = scalars
                    .row_count
                    .checked_add(span_projection.row_count)
                    .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
                projection.checked_merge(span_projection)?;
            }

            (
                project_aggregate_additions(
                    &self.accumulator.by_resource,
                    &projection.by_resource,
                )?,
                project_aggregate_additions(&self.accumulator.by_stage, &projection.by_stage)?,
                project_aggregate_additions(&self.accumulator.by_source, &projection.by_source)?,
                project_tick_extrema(
                    &self.accumulator.qec_start,
                    &projection.qec_start,
                    Tick::min,
                ),
                project_tick_extrema(
                    &self.accumulator.qec_final_apply,
                    &projection.qec_final_apply,
                    Tick::max,
                ),
            )
        };

        let first_room = self
            .config
            .sample_rows
            .saturating_sub(self.first_rows.len());
        let first_rows_suffix = trace_span_prefix(&key.spans, first_room)?;
        let last_rows_suffix = trace_span_suffix(&key.spans, self.config.sample_rows)?;
        let historical_room = self
            .config
            .sample_rows
            .saturating_sub(last_rows_suffix.len());
        let last_rows_pop_front = self.last_rows.len().saturating_sub(historical_room);
        let mut retained_suffix = RetainedSpans::new();
        let mut commit_start = self.accumulator.scalars.row_count;
        for span in &key.spans {
            let retain = matches!(self.config.mode, TraceMode::Memory | TraceMode::Streaming)
                || (matches!(self.config.mode, TraceMode::Sampled | TraceMode::Digest)
                    && span.is_compact());
            if retain {
                retained_suffix.push(RetainedTraceSpan {
                    commit_start,
                    span: span.clone(),
                });
            }
            commit_start = commit_start
                .checked_add(span.row_count())
                .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
        }
        let retained_record_suffix = retained_suffix
            .iter()
            .filter_map(|retained| match &retained.span {
                ReceiptTraceSpan::Record(record) => Some(Arc::clone(record)),
                ReceiptTraceSpan::Structural(_) => None,
            })
            .collect::<RetainedRecords>();
        Ok(TracePlan(TracePlanKind::Apply(TraceApplyPlan {
            receipt: TraceReceipt {
                key,
                scalars_before: self.accumulator.scalars,
                resource_endpoints,
                stage_endpoints,
                source_endpoints,
                qec_start_endpoints,
                qec_final_apply_endpoints,
                retained_len: self.retained.len(),
                retained_record_len: self.retained_records.len(),
                first_rows_len: self.first_rows.len(),
                last_rows_removed: SampleRecords::new(),
                last_rows_appended: 0,
            },
            scalars_after: scalars,
            first_rows_suffix,
            last_rows_pop_front,
            last_rows_suffix,
            retained_suffix,
            retained_record_suffix,
        })))
    }

    fn plan_revert(&self, delta: &AccountingDelta) -> Result<TracePlan, EngineV2Error> {
        if delta.trace_coverage == TraceCoverage::Complete {
            return self.plan_exact_span_revert(&delta.trace_spans);
        }
        let mut remaining = TraceKey::from_delta(delta);
        if remaining.is_empty() {
            return Ok(TracePlan(TracePlanKind::Noop));
        }
        let mut checkpoint_index = self.checkpoints.len();
        while !remaining.is_empty() {
            checkpoint_index = checkpoint_index.checked_sub(1).ok_or_else(|| {
                trace_invariant("trace rollback has no matching reversible batch")
            })?;
            let checkpoint = &self.checkpoints[checkpoint_index];
            remaining.consume_suffix(&checkpoint.key)?;
        }
        Ok(TracePlan(TracePlanKind::Revert { checkpoint_index }))
    }

    pub(super) fn plan_exact_span_revert(
        &self,
        spans: &[TraceSpan],
    ) -> Result<TracePlan, EngineV2Error> {
        if spans.is_empty() {
            return Ok(TracePlan(TracePlanKind::Noop));
        }
        let mut remaining_end = spans.len();
        let mut checkpoint_index = self.checkpoints.len();
        while remaining_end != 0 {
            checkpoint_index = checkpoint_index.checked_sub(1).ok_or_else(|| {
                trace_invariant("trace rollback has no matching reversible batch")
            })?;
            let checkpoint = &self.checkpoints[checkpoint_index];
            let key = &checkpoint.key;
            if !key.stage_service.is_empty()
                || !key.stage_wait.is_empty()
                || !key.resource_busy.is_empty()
                || !key.queue_area.is_empty()
                || !key.stage_count.is_empty()
                || !key.batch_count.is_empty()
            {
                return Err(trace_invariant(
                    "trace rollback does not align with recorded batches",
                ));
            }
            let start = remaining_end.checked_sub(key.spans.len()).ok_or_else(|| {
                trace_invariant("trace rollback does not align with recorded batches")
            })?;
            if start == remaining_end
                || !spans[start..remaining_end]
                    .iter()
                    .zip(&key.spans)
                    .all(|(canonical, retained)| retained.matches_canonical(canonical))
            {
                return Err(trace_invariant(
                    "trace rollback endpoint differs from recorded batch",
                ));
            }
            remaining_end = start;
        }
        Ok(TracePlan(TracePlanKind::Revert { checkpoint_index }))
    }

    pub(crate) fn commit_plan(&mut self, plan: TracePlan) {
        match plan.0 {
            TracePlanKind::Noop => {}
            TracePlanKind::Apply(plan) => {
                let TraceApplyPlan {
                    mut receipt,
                    scalars_after,
                    first_rows_suffix,
                    last_rows_pop_front,
                    last_rows_suffix,
                    retained_suffix,
                    retained_record_suffix,
                } = plan;
                self.accumulator.scalars = scalars_after;
                commit_endpoints(
                    &mut self.accumulator.by_resource,
                    &receipt.resource_endpoints,
                );
                commit_endpoints(&mut self.accumulator.by_stage, &receipt.stage_endpoints);
                commit_endpoints(&mut self.accumulator.by_source, &receipt.source_endpoints);
                commit_tick_endpoints(
                    &mut self.accumulator.qec_start,
                    &receipt.qec_start_endpoints,
                );
                commit_tick_endpoints(
                    &mut self.accumulator.qec_final_apply,
                    &receipt.qec_final_apply_endpoints,
                );
                self.first_rows.extend(first_rows_suffix);
                for _ in 0..last_rows_pop_front {
                    receipt.last_rows_removed.push(
                        self.last_rows
                            .pop_front()
                            .expect("trace sample edit was planned against the current window"),
                    );
                }
                receipt.last_rows_appended = last_rows_suffix.len();
                self.last_rows.extend(last_rows_suffix);
                self.retained.extend(retained_suffix);
                if !retained_record_suffix.is_empty() {
                    self.retained_records_view.take();
                }
                self.retained_records.extend(retained_record_suffix);
                self.checkpoints.push(receipt);
            }
            TracePlanKind::Revert { checkpoint_index } => {
                while self.checkpoints.len() > checkpoint_index {
                    let receipt = self
                        .checkpoints
                        .pop()
                        .expect("trace rollback checkpoint index was preflighted");
                    self.accumulator.scalars = receipt.scalars_before;
                    restore_endpoints(
                        &mut self.accumulator.by_resource,
                        &receipt.resource_endpoints,
                    );
                    restore_endpoints(&mut self.accumulator.by_stage, &receipt.stage_endpoints);
                    restore_endpoints(&mut self.accumulator.by_source, &receipt.source_endpoints);
                    restore_tick_endpoints(
                        &mut self.accumulator.qec_start,
                        &receipt.qec_start_endpoints,
                    );
                    restore_tick_endpoints(
                        &mut self.accumulator.qec_final_apply,
                        &receipt.qec_final_apply_endpoints,
                    );
                    self.retained.truncate(receipt.retained_len);
                    if self.retained_records.len() != receipt.retained_record_len {
                        self.retained_records_view.take();
                    }
                    self.retained_records.truncate(receipt.retained_record_len);
                    self.first_rows.truncate(receipt.first_rows_len);
                    for _ in 0..receipt.last_rows_appended {
                        self.last_rows
                            .pop_back()
                            .expect("trace sample rollback must remove its appended suffix");
                    }
                    for record in receipt.last_rows_removed.into_iter().rev() {
                        self.last_rows.push_front(record);
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn test_fail_next_flush_at(&mut self, failure: TraceFlushFailure) {
        self.flush_failure = Some(failure);
    }

    #[cfg(test)]
    pub(crate) fn test_last_expansion_peak(&self) -> usize {
        self.last_expansion_peak.get()
    }

    #[cfg(test)]
    pub(crate) fn test_aggregate_key_count(&self) -> usize {
        self.accumulator.by_resource.len()
            + self.accumulator.by_stage.len()
            + self.accumulator.by_source.len()
    }

    #[cfg(test)]
    pub(crate) fn test_checkpoint_shape(&self) -> TraceCheckpointShape {
        TraceCheckpointShape {
            receipts: self.checkpoints.len(),
            aggregate_endpoint_units: self
                .checkpoints
                .iter()
                .map(|receipt| {
                    receipt.resource_endpoints.len()
                        + receipt.stage_endpoints.len()
                        + receipt.source_endpoints.len()
                        + receipt.qec_start_endpoints.len()
                        + receipt.qec_final_apply_endpoints.len()
                })
                .sum(),
            record_units: self
                .checkpoints
                .iter()
                .map(|receipt| receipt.key.spans.len())
                .sum(),
            sample_units: self
                .checkpoints
                .iter()
                .map(|receipt| receipt.last_rows_removed.len())
                .sum(),
        }
    }
}
