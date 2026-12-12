use std::collections::BTreeMap;

use crate::engine_v2::foundation::{DurationTick, EngineV2Error, ResourceId};

use super::trace::validate_record_trace_conservation;
use super::{TraceMetricProjection, TraceRecord, TraceSpan};

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AccountingDelta {
    pub elapsed: DurationTick,
    pub stage_service: BTreeMap<String, i128>,
    pub stage_wait: BTreeMap<String, i128>,
    pub resource_busy: BTreeMap<ResourceId, u128>,
    pub queue_area: BTreeMap<ResourceId, i128>,
    pub active_resource_wall: BTreeMap<Vec<ResourceId>, i128>,
    pub base_busy_wall: BTreeMap<String, i128>,
    pub stage_count: BTreeMap<String, u64>,
    pub batch_count: BTreeMap<String, u64>,
    pub trace_coverage: TraceCoverage,
    pub trace_spans: Vec<TraceSpan>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TraceCoverage {
    #[default]
    AggregateOnly,
    Complete,
    Partial,
}

/// Exact B14 accounting authority for one completed public trace row.
///
/// The scalar metrics are validated once and remain coupled to the canonical
/// record. Production completion paths can update the columnar ledger and
/// trace sink directly; canonical `AccountingDelta` maps are materialized only
/// for public transition views or rollback composition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2) struct CompletedRecordAccounting {
    record: TraceRecord,
    service_ticks: i128,
    wait_ticks: i128,
    busy_capacity_ticks: u128,
}

impl CompletedRecordAccounting {
    pub(in crate::engine_v2) fn new(record: TraceRecord) -> Result<Self, EngineV2Error> {
        record.validate()?;
        let service_ticks = record.service_ticks()?;
        let wait_ticks = record.wait_ticks()?;
        let busy_capacity_ticks = record.busy_capacity_ticks()?;
        Ok(Self {
            record,
            service_ticks,
            wait_ticks,
            busy_capacity_ticks,
        })
    }

    pub(in crate::engine_v2) const fn record(&self) -> &TraceRecord {
        &self.record
    }

    pub(in crate::engine_v2) const fn service_ticks(&self) -> i128 {
        self.service_ticks
    }

    pub(in crate::engine_v2) const fn wait_ticks(&self) -> i128 {
        self.wait_ticks
    }

    pub(in crate::engine_v2) const fn busy_capacity_ticks(&self) -> u128 {
        self.busy_capacity_ticks
    }

    pub(in crate::engine_v2) fn materialize_delta(&self) -> AccountingDelta {
        Self::materialize_parts(
            self.record.clone(),
            self.service_ticks,
            self.wait_ticks,
            self.busy_capacity_ticks,
        )
    }

    fn into_delta(self) -> AccountingDelta {
        Self::materialize_parts(
            self.record,
            self.service_ticks,
            self.wait_ticks,
            self.busy_capacity_ticks,
        )
    }

    fn materialize_parts(
        record: TraceRecord,
        service_ticks: i128,
        wait_ticks: i128,
        busy_capacity_ticks: u128,
    ) -> AccountingDelta {
        AccountingDelta {
            stage_service: BTreeMap::from([(record.stage.clone(), service_ticks)]),
            stage_wait: BTreeMap::from([(record.stage.clone(), wait_ticks)]),
            resource_busy: BTreeMap::from([(record.resource, busy_capacity_ticks)]),
            queue_area: BTreeMap::from([(record.resource, record.queue_area_ticks)]),
            stage_count: BTreeMap::from([(record.stage.clone(), 1)]),
            batch_count: record
                .batch
                .as_ref()
                .map(|batch| BTreeMap::from([(batch.clone(), 1)]))
                .unwrap_or_default(),
            trace_coverage: TraceCoverage::Complete,
            trace_spans: vec![TraceSpan::Record(record)],
            ..AccountingDelta::default()
        }
    }
}

impl TraceCoverage {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AggregateOnly => "aggregate_only",
            Self::Complete => "complete",
            Self::Partial => "partial",
        }
    }

    fn merged(self, other: Self) -> Self {
        if self == other {
            self
        } else {
            Self::Partial
        }
    }
}

impl AccountingDelta {
    pub(in crate::engine_v2) fn reset_reusing_storage(&mut self) {
        self.elapsed = DurationTick::ZERO;
        self.stage_service.clear();
        self.stage_wait.clear();
        self.resource_busy.clear();
        self.queue_area.clear();
        self.active_resource_wall.clear();
        self.base_busy_wall.clear();
        self.stage_count.clear();
        self.batch_count.clear();
        self.trace_coverage = TraceCoverage::AggregateOnly;
        self.trace_spans.clear();
    }

    pub fn from_completed_record(record: TraceRecord) -> Result<Self, EngineV2Error> {
        Ok(CompletedRecordAccounting::new(record)?.into_delta())
    }

    pub(in crate::engine_v2) fn take_completed_record_accounting_reusing(
        &mut self,
    ) -> Result<Option<CompletedRecordAccounting>, EngineV2Error> {
        let empty = self.elapsed == DurationTick::ZERO
            && self.stage_service.is_empty()
            && self.stage_wait.is_empty()
            && self.resource_busy.is_empty()
            && self.queue_area.is_empty()
            && self.active_resource_wall.is_empty()
            && self.base_busy_wall.is_empty()
            && self.stage_count.is_empty()
            && self.batch_count.is_empty()
            && self.trace_coverage == TraceCoverage::AggregateOnly
            && self.trace_spans.is_empty();
        if empty {
            return Ok(None);
        }
        let [TraceSpan::Record(record)] = self.trace_spans.as_slice() else {
            return Err(accounting_invariant(
                "compact completion accounting is not one canonical trace record",
            ));
        };
        record.validate()?;
        let service_ticks = record.service_ticks()?;
        let wait_ticks = record.wait_ticks()?;
        let busy_capacity_ticks = record.busy_capacity_ticks()?;
        let batch_matches = match record.batch.as_ref() {
            Some(batch) => self.batch_count.len() == 1 && self.batch_count.get(batch) == Some(&1),
            None => self.batch_count.is_empty(),
        };
        if self.elapsed != DurationTick::ZERO
            || self.trace_coverage != TraceCoverage::Complete
            || !self.active_resource_wall.is_empty()
            || !self.base_busy_wall.is_empty()
            || self.stage_service.len() != 1
            || self.stage_service.get(&record.stage) != Some(&service_ticks)
            || self.stage_wait.len() != 1
            || self.stage_wait.get(&record.stage) != Some(&wait_ticks)
            || self.resource_busy.len() != 1
            || self.resource_busy.get(&record.resource) != Some(&busy_capacity_ticks)
            || self.queue_area.len() != 1
            || self.queue_area.get(&record.resource) != Some(&record.queue_area_ticks)
            || self.stage_count.len() != 1
            || self.stage_count.get(&record.stage) != Some(&1)
            || !batch_matches
        {
            return Err(accounting_invariant(
                "compact completion accounting diverges from its canonical trace record",
            ));
        }
        let Some(TraceSpan::Record(record)) = self.trace_spans.pop() else {
            unreachable!("the compact accounting shape was proven above");
        };
        self.reset_reusing_storage();
        Ok(Some(CompletedRecordAccounting {
            record,
            service_ticks,
            wait_ticks,
            busy_capacity_ticks,
        }))
    }

    pub(crate) fn from_complete_trace_span(
        span: TraceSpan,
        elapsed: DurationTick,
    ) -> Result<Self, EngineV2Error> {
        span.validate()?;
        let projection = span.projection()?;
        Ok(Self::from_complete_projection(
            projection,
            vec![span],
            elapsed,
        ))
    }

    fn from_complete_projection(
        projection: TraceMetricProjection,
        trace_spans: Vec<TraceSpan>,
        elapsed: DurationTick,
    ) -> Self {
        Self {
            elapsed,
            stage_service: projection.stage_service,
            stage_wait: projection.stage_wait,
            resource_busy: projection.resource_busy,
            queue_area: projection.queue_area,
            stage_count: projection.stage_count,
            batch_count: projection.batch_count,
            trace_coverage: TraceCoverage::Complete,
            trace_spans,
            ..Self::default()
        }
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), EngineV2Error> {
        self.preflight_merge(other)?;
        self.merge_preflighted(other.clone());
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.accounting_delta_validations += 1;
        });
        validate_nonnegative_map(&self.stage_service)?;
        validate_nonnegative_map(&self.stage_wait)?;
        validate_nonnegative_map(&self.queue_area)?;
        validate_nonnegative_map(&self.active_resource_wall)?;
        validate_nonnegative_map(&self.base_busy_wall)?;
        for span in &self.trace_spans {
            span.validate()?;
        }
        self.validate_trace_conservation()
    }

    pub(crate) fn preflight_merge(&self, other: &Self) -> Result<(), EngineV2Error> {
        self.validate()?;
        other.validate()?;
        self.preflight_known_valid_merge(other)
    }

    pub(crate) fn preflight_known_valid_merge(&self, other: &Self) -> Result<(), EngineV2Error> {
        self.elapsed
            .raw()
            .checked_add(other.elapsed.raw())
            .ok_or(EngineV2Error::TickOverflow)?;
        preflight_add_map_i128(&self.stage_service, &other.stage_service)?;
        preflight_add_map_i128(&self.stage_wait, &other.stage_wait)?;
        preflight_add_map_u128(&self.resource_busy, &other.resource_busy)?;
        preflight_add_map_i128(&self.queue_area, &other.queue_area)?;
        preflight_add_map_i128(&self.active_resource_wall, &other.active_resource_wall)?;
        preflight_add_map_i128(&self.base_busy_wall, &other.base_busy_wall)?;
        preflight_add_map_u64(&self.stage_count, &other.stage_count)?;
        preflight_add_map_u64(&self.batch_count, &other.batch_count)?;
        self.trace_spans
            .len()
            .checked_add(other.trace_spans.len())
            .ok_or(EngineV2Error::IdentityOverflow("trace span"))?;
        Ok(())
    }

    pub(crate) fn merge_preflighted(&mut self, mut other: Self) {
        let self_has_trace_population = self.has_trace_population();
        let other_has_trace_population = other.has_trace_population();
        self.elapsed = self
            .elapsed
            .checked_add(other.elapsed)
            .expect("accounting merge was preflighted");
        merge_map_i128(&mut self.stage_service, other.stage_service);
        merge_map_i128(&mut self.stage_wait, other.stage_wait);
        merge_map_u128(&mut self.resource_busy, other.resource_busy);
        merge_map_i128(&mut self.queue_area, other.queue_area);
        merge_map_i128(&mut self.active_resource_wall, other.active_resource_wall);
        merge_map_i128(&mut self.base_busy_wall, other.base_busy_wall);
        merge_map_u64(&mut self.stage_count, other.stage_count);
        merge_map_u64(&mut self.batch_count, other.batch_count);
        self.trace_coverage = match (self_has_trace_population, other_has_trace_population) {
            (false, true) => other.trace_coverage,
            (true, false) => self.trace_coverage,
            (true, true) => self.trace_coverage.merged(other.trace_coverage),
            (false, false) => match (self.trace_coverage, other.trace_coverage) {
                (TraceCoverage::AggregateOnly, coverage)
                | (coverage, TraceCoverage::AggregateOnly) => coverage,
                (left, right) => left.merged(right),
            },
        };
        self.trace_spans.append(&mut other.trace_spans);
    }

    fn has_trace_population(&self) -> bool {
        self.stage_service.values().any(|value| *value != 0)
            || self.stage_wait.values().any(|value| *value != 0)
            || self.resource_busy.values().any(|value| *value != 0)
            || self.queue_area.values().any(|value| *value != 0)
            || self.stage_count.values().any(|value| *value != 0)
            || self.batch_count.values().any(|value| *value != 0)
            || !self.trace_spans.is_empty()
    }

    fn validate_trace_conservation(&self) -> Result<(), EngineV2Error> {
        if self.trace_coverage == TraceCoverage::AggregateOnly {
            if self.trace_spans.is_empty() {
                return Ok(());
            }
            return Err(accounting_invariant(
                "aggregate-only accounting delta contains trace spans",
            ));
        }

        if validate_record_trace_conservation(self)? {
            return Ok(());
        }

        let mut projection = TraceMetricProjection::default();
        for span in &self.trace_spans {
            projection.checked_merge(span.projection()?)?;
        }

        let exact = self.trace_coverage == TraceCoverage::Complete;
        validate_trace_map(
            "stage service",
            &projection.stage_service,
            &self.stage_service,
            exact,
        )?;
        validate_trace_map(
            "stage wait",
            &projection.stage_wait,
            &self.stage_wait,
            exact,
        )?;
        validate_trace_map(
            "resource busy",
            &projection.resource_busy,
            &self.resource_busy,
            exact,
        )?;
        validate_trace_map(
            "queue area",
            &projection.queue_area,
            &self.queue_area,
            exact,
        )?;
        validate_trace_map(
            "stage count",
            &projection.stage_count,
            &self.stage_count,
            exact,
        )?;
        validate_trace_map(
            "batch count",
            &projection.batch_count,
            &self.batch_count,
            exact,
        )
    }
}

fn validate_nonnegative_map<K: Ord>(values: &BTreeMap<K, i128>) -> Result<(), EngineV2Error> {
    if let Some(value) = values.values().find(|value| **value < 0) {
        return Err(EngineV2Error::NegativeTick(*value));
    }
    Ok(())
}

fn validate_trace_map<K, V>(
    name: &'static str,
    records: &BTreeMap<K, V>,
    canonical: &BTreeMap<K, V>,
    exact: bool,
) -> Result<(), EngineV2Error>
where
    K: Ord,
    V: Copy + Default + Eq + Ord,
{
    let mut records = records.iter().filter(|(_, value)| **value != V::default());
    let valid = if exact {
        records.eq(canonical
            .iter()
            .filter(|(_, value)| **value != V::default()))
    } else {
        records.all(|(key, value)| {
            canonical
                .get(key)
                .is_some_and(|total| *total != V::default() && value <= total)
        })
    };
    if valid {
        Ok(())
    } else {
        Err(accounting_invariant(format!(
            "trace records do not conserve canonical {name}"
        )))
    }
}

#[cfg(test)]
pub(super) fn validate_trace_map_for_test<K, V>(
    records: &BTreeMap<K, V>,
    canonical: &BTreeMap<K, V>,
    exact: bool,
) -> Result<(), EngineV2Error>
where
    K: Ord,
    V: Copy + Default + Eq + Ord,
{
    validate_trace_map("test metric", records, canonical, exact)
}

fn accounting_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "accounting",
        message: message.into(),
    }
}

fn preflight_add_map_i128<K: Ord>(
    current: &BTreeMap<K, i128>,
    incoming: &BTreeMap<K, i128>,
) -> Result<(), EngineV2Error> {
    for (key, value) in incoming {
        current
            .get(key)
            .copied()
            .unwrap_or(0)
            .checked_add(*value)
            .ok_or(EngineV2Error::TickOverflow)?;
    }
    Ok(())
}

fn preflight_add_map_u128<K: Ord>(
    current: &BTreeMap<K, u128>,
    incoming: &BTreeMap<K, u128>,
) -> Result<(), EngineV2Error> {
    for (key, value) in incoming {
        current
            .get(key)
            .copied()
            .unwrap_or(0)
            .checked_add(*value)
            .ok_or(EngineV2Error::CapacityOverflow)?;
    }
    Ok(())
}

fn preflight_add_map_u64<K: Ord>(
    current: &BTreeMap<K, u64>,
    incoming: &BTreeMap<K, u64>,
) -> Result<(), EngineV2Error> {
    for (key, value) in incoming {
        current
            .get(key)
            .copied()
            .unwrap_or(0)
            .checked_add(*value)
            .ok_or(EngineV2Error::IdentityOverflow("accounting count"))?;
    }
    Ok(())
}

fn merge_map_i128<K: Ord>(target: &mut BTreeMap<K, i128>, incoming: BTreeMap<K, i128>) {
    for (key, value) in incoming {
        let entry = target.entry(key).or_default();
        *entry = entry
            .checked_add(value)
            .expect("accounting map merge was preflighted");
    }
}

fn merge_map_u128<K: Ord>(target: &mut BTreeMap<K, u128>, incoming: BTreeMap<K, u128>) {
    for (key, value) in incoming {
        let entry = target.entry(key).or_default();
        *entry = entry
            .checked_add(value)
            .expect("accounting map merge was preflighted");
    }
}

fn merge_map_u64<K: Ord>(target: &mut BTreeMap<K, u64>, incoming: BTreeMap<K, u64>) {
    for (key, value) in incoming {
        let entry = target.entry(key).or_default();
        *entry = entry
            .checked_add(value)
            .expect("accounting map merge was preflighted");
    }
}
