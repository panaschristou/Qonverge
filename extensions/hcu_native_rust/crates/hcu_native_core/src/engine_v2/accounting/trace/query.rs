use super::{
    BTreeMap, CompactTraceRange, Debug, EngineV2Error, LaneId, Range, ResourceId, Tick,
    TraceAggregate, TraceDigest, TraceMetricProjection, TraceRecord, TraceSpan,
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TraceAggregation {
    pub totals: TraceAggregate,
    pub by_resource: BTreeMap<String, TraceAggregate>,
    pub by_stage: BTreeMap<String, TraceAggregate>,
    pub by_source: BTreeMap<String, TraceAggregate>,
}

impl TraceAggregation {
    pub(in crate::engine_v2::accounting::trace) fn from_projection(
        projection: TraceMetricProjection,
    ) -> Result<Self, EngineV2Error> {
        Ok(Self {
            totals: TraceAggregate {
                count: projection.row_count,
                service_ticks: checked_sum_i128(projection.stage_service.values())?,
                wait_ticks: checked_sum_i128(projection.stage_wait.values())?,
                busy_capacity_ticks: checked_sum_u128(projection.resource_busy.values())?,
                queue_area_ticks: checked_sum_i128(projection.queue_area.values())?,
            },
            by_resource: projection.by_resource,
            by_stage: projection.by_stage,
            by_source: projection.by_source,
        })
    }

    pub fn metadata_value(&self) -> serde_json::Value {
        serde_json::json!({
            "totals": aggregate_value(&self.totals),
            "by_resource": aggregate_map_value(&self.by_resource),
            "by_stage": aggregate_map_value(&self.by_stage),
            "by_source": aggregate_map_value(&self.by_source),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceConflictQuery {
    pub interval: Range<Tick>,
    pub resource: ResourceId,
    pub lane: Option<LaneId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceConflict {
    pub commit_index: u64,
    pub record: TraceRecord,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::accounting::trace) struct TraceOrderProof {
    pub first_completed_at: Tick,
    pub last_completed_at: Tick,
    pub max_service_ticks: i128,
}

impl TraceOrderProof {
    pub fn from_record(record: &TraceRecord) -> Result<Self, EngineV2Error> {
        Ok(Self {
            first_completed_at: record.completed_at,
            last_completed_at: record.completed_at,
            max_service_ticks: record.service_ticks()?,
        })
    }

    pub fn checked_append(self, suffix: Self) -> Option<Self> {
        (self.last_completed_at <= suffix.first_completed_at).then_some(Self {
            first_completed_at: self.first_completed_at,
            last_completed_at: suffix.last_completed_at,
            max_service_ticks: self.max_service_ticks.max(suffix.max_service_ticks),
        })
    }
}

impl CompactTraceRange {
    pub fn expand_index_range(
        &self,
        range: Range<u64>,
        expansion_limit: u64,
    ) -> Result<Vec<TraceRecord>, EngineV2Error> {
        validate_index_range(&range, self.row_count())?;
        let row_count = range.end - range.start;
        enforce_expansion_limit(row_count, expansion_limit)?;
        let capacity = usize::try_from(row_count)
            .map_err(|_| EngineV2Error::IdentityOverflow("trace expansion"))?;
        let mut records = Vec::with_capacity(capacity);
        for index in range {
            records.push(self.record_at(index)?);
        }
        Ok(records)
    }

    pub fn expand_time_range(
        &self,
        range: Range<Tick>,
        expansion_limit: u64,
    ) -> Result<Vec<TraceRecord>, EngineV2Error> {
        let mut records = Vec::new();
        append_time_range_in_range(
            self.row_count(),
            &range,
            expansion_limit,
            &mut records,
            self.query_order_proof()?,
            |index| self.record_at(index),
        )?;
        Ok(records)
    }

    pub fn authority_digest(&self) -> Result<TraceDigest, EngineV2Error> {
        Ok(self.authority_digest_counted()?.0)
    }

    #[cfg(test)]
    pub(in crate::engine_v2::accounting::trace) fn authority_digest_with_work(
        &self,
    ) -> Result<(TraceDigest, usize), EngineV2Error> {
        self.authority_digest_counted()
    }

    pub fn aggregation(&self) -> Result<TraceAggregation, EngineV2Error> {
        TraceAggregation::from_projection(self.projection()?)
    }

    pub fn first_conflict(
        &self,
        query: &TraceConflictQuery,
    ) -> Result<Option<TraceConflict>, EngineV2Error> {
        first_conflict_in_range(
            self.commit_start,
            self.row_count(),
            query,
            self.has_resource_lane(query.resource, query.lane),
            self.query_order_proof()?,
            |index| self.record_at(index),
        )
    }
}

pub(in crate::engine_v2::accounting::trace) fn first_conflict_in_span(
    commit_start: u64,
    span: &TraceSpan,
    query: &TraceConflictQuery,
) -> Result<Option<TraceConflict>, EngineV2Error> {
    first_conflict_in_range(
        commit_start,
        span.row_count(),
        query,
        span.has_resource_lane(query.resource, query.lane),
        span.query_order_proof()?,
        |index| span.record_at(index),
    )
}

fn first_conflict_in_range(
    commit_start: u64,
    row_count: u64,
    query: &TraceConflictQuery,
    has_resource_lane: bool,
    order_proof: Option<TraceOrderProof>,
    record_at: impl Fn(u64) -> Result<TraceRecord, EngineV2Error> + Copy,
) -> Result<Option<TraceConflict>, EngineV2Error> {
    validate_time_range(&query.interval)?;
    if !has_resource_lane || query.interval.start == query.interval.end {
        return Ok(None);
    }
    let first_index =
        first_candidate_index(row_count, query.interval.start, order_proof, record_at)?;
    let mut first: Option<TraceConflict> = None;
    for index in first_index..row_count {
        let record = record_at(index)?;
        let completed_at = record.completed_at;
        if can_stop_before(&record, query.interval.end, order_proof) {
            break;
        }
        if overlaps(&record, &query.interval)
            && record.resource == query.resource
            && query.lane.is_none_or(|lane| record.lane == Some(lane))
        {
            let conflict = TraceConflict {
                commit_index: commit_start
                    .checked_add(index)
                    .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?,
                record,
            };
            let replace = first
                .as_ref()
                .is_none_or(|current| conflict_key(&conflict) < conflict_key(current));
            if replace {
                first = Some(conflict);
            }
        }
        if first.as_ref().is_some_and(|conflict| {
            no_future_record_can_precede(completed_at, conflict, order_proof)
        }) {
            break;
        }
    }
    Ok(first)
}

pub(in crate::engine_v2::accounting::trace) fn append_time_range_in_range(
    row_count: u64,
    range: &Range<Tick>,
    expansion_limit: u64,
    matching: &mut Vec<TraceRecord>,
    order_proof: Option<TraceOrderProof>,
    record_at: impl Fn(u64) -> Result<TraceRecord, EngineV2Error> + Copy,
) -> Result<(), EngineV2Error> {
    validate_time_range(range)?;
    if range.start == range.end || row_count == 0 {
        return Ok(());
    }
    let first_index = first_candidate_index(row_count, range.start, order_proof, record_at)?;
    for index in first_index..row_count {
        let record = record_at(index)?;
        if can_stop_before(&record, range.end, order_proof) {
            break;
        }
        if overlaps(&record, range) {
            let count = u64::try_from(matching.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("trace expansion"))?;
            if count == expansion_limit {
                return Err(EngineV2Error::TraceExpansionLimit(expansion_limit));
            }
            matching.push(record);
        }
    }
    Ok(())
}

fn first_candidate_index(
    row_count: u64,
    range_start: Tick,
    order_proof: Option<TraceOrderProof>,
    record_at: impl Fn(u64) -> Result<TraceRecord, EngineV2Error> + Copy,
) -> Result<u64, EngineV2Error> {
    if order_proof.is_none() {
        return Ok(0);
    }
    let mut low = 0_u64;
    let mut high = row_count;
    while low < high {
        let middle = low + (high - low) / 2;
        if record_at(middle)?.completed_at <= range_start {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    Ok(low)
}

fn overlaps(record: &TraceRecord, range: &Range<Tick>) -> bool {
    record.completed_at > range.start && record.started_at < range.end
}

fn can_stop_before(
    record: &TraceRecord,
    range_end: Tick,
    order_proof: Option<TraceOrderProof>,
) -> bool {
    order_proof.is_some_and(|proof| {
        record
            .completed_at
            .raw()
            .checked_sub(proof.max_service_ticks)
            .is_some_and(|earliest_start| earliest_start >= range_end.raw())
    })
}

fn no_future_record_can_precede(
    completed_at: Tick,
    conflict: &TraceConflict,
    order_proof: Option<TraceOrderProof>,
) -> bool {
    order_proof.is_some_and(|proof| {
        completed_at
            .raw()
            .checked_sub(proof.max_service_ticks)
            .is_some_and(|earliest_start| earliest_start >= conflict.record.started_at.raw())
    })
}

fn conflict_key(conflict: &TraceConflict) -> (Tick, Tick, u64) {
    (
        conflict.record.started_at,
        conflict.record.completed_at,
        conflict.commit_index,
    )
}

pub(in crate::engine_v2::accounting::trace) fn validate_index_range(
    range: &Range<u64>,
    row_count: u64,
) -> Result<(), EngineV2Error> {
    if range.start > range.end || range.end > row_count {
        return Err(EngineV2Error::ModelValidation(format!(
            "trace index range {}..{} is outside 0..{row_count}",
            range.start, range.end
        )));
    }
    Ok(())
}

pub(in crate::engine_v2::accounting::trace) fn validate_time_range(
    range: &Range<Tick>,
) -> Result<(), EngineV2Error> {
    if range.end < range.start {
        return Err(EngineV2Error::TimeRegression {
            current: range.start.raw(),
            requested: range.end.raw(),
        });
    }
    Ok(())
}

pub(in crate::engine_v2::accounting::trace) fn enforce_expansion_limit(
    row_count: u64,
    expansion_limit: u64,
) -> Result<(), EngineV2Error> {
    if row_count > expansion_limit {
        return Err(EngineV2Error::TraceExpansionLimit(expansion_limit));
    }
    Ok(())
}

fn checked_sum_i128<'a>(mut values: impl Iterator<Item = &'a i128>) -> Result<i128, EngineV2Error> {
    values.try_fold(0_i128, |total, value| {
        total.checked_add(*value).ok_or(EngineV2Error::TickOverflow)
    })
}

fn checked_sum_u128<'a>(mut values: impl Iterator<Item = &'a u128>) -> Result<u128, EngineV2Error> {
    values.try_fold(0_u128, |total, value| {
        total
            .checked_add(*value)
            .ok_or(EngineV2Error::CapacityOverflow)
    })
}

fn aggregate_map_value(values: &BTreeMap<String, TraceAggregate>) -> serde_json::Value {
    serde_json::Value::Object(
        values
            .iter()
            .map(|(key, aggregate)| (key.clone(), aggregate_value(aggregate)))
            .collect(),
    )
}

fn aggregate_value(aggregate: &TraceAggregate) -> serde_json::Value {
    serde_json::json!({
        "count": aggregate.count,
        "service_ticks": aggregate.service_ticks.to_string(),
        "wait_ticks": aggregate.wait_ticks.to_string(),
        "busy_capacity_ticks": aggregate.busy_capacity_ticks.to_string(),
        "queue_area_ticks": aggregate.queue_area_ticks.to_string(),
    })
}
