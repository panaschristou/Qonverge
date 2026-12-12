use smallvec::SmallVec;

use super::{
    AccountingDelta, BTreeMap, EngineV2Error, ResourceId, TraceCoverage, TraceRecord, TraceSpan,
};

const INLINE_RECORD_KEYS: usize = 2;

#[derive(Clone, Copy, Debug)]
struct MetricEntry<K, V> {
    key: K,
    value: V,
}

type MetricBlock<K, V> = SmallVec<[MetricEntry<K, V>; INLINE_RECORD_KEYS]>;

#[derive(Debug, Default)]
struct RecordTraceMonoid<'a> {
    stage_service: MetricBlock<&'a str, i128>,
    stage_wait: MetricBlock<&'a str, i128>,
    resource_busy: MetricBlock<ResourceId, u128>,
    queue_area: MetricBlock<ResourceId, i128>,
    stage_count: MetricBlock<&'a str, u64>,
    batch_count: MetricBlock<&'a str, u64>,
}

impl<'a> RecordTraceMonoid<'a> {
    fn push(&mut self, record: &'a TraceRecord) -> Result<(), EngineV2Error> {
        accumulate(
            &mut self.stage_service,
            record.stage.as_str(),
            record.service_ticks()?,
        )?;
        accumulate(
            &mut self.stage_wait,
            record.stage.as_str(),
            record.wait_ticks()?,
        )?;
        accumulate(
            &mut self.resource_busy,
            record.resource,
            record.busy_capacity_ticks()?,
        )?;
        accumulate(
            &mut self.queue_area,
            record.resource,
            record.queue_area_ticks,
        )?;
        accumulate(&mut self.stage_count, record.stage.as_str(), 1)?;
        if let Some(batch) = record.batch.as_deref() {
            accumulate(&mut self.batch_count, batch, 1)?;
        }
        Ok(())
    }

    fn validate(&self, delta: &AccountingDelta, exact: bool) -> Result<(), EngineV2Error> {
        require_string_map(
            "stage service",
            &self.stage_service,
            &delta.stage_service,
            exact,
        )?;
        require_string_map("stage wait", &self.stage_wait, &delta.stage_wait, exact)?;
        require_resource_map(
            "resource busy",
            &self.resource_busy,
            &delta.resource_busy,
            exact,
        )?;
        require_resource_map("queue area", &self.queue_area, &delta.queue_area, exact)?;
        require_string_map("stage count", &self.stage_count, &delta.stage_count, exact)?;
        require_string_map("batch count", &self.batch_count, &delta.batch_count, exact)
    }
}

pub(in crate::engine_v2::accounting) fn validate_record_trace_conservation(
    delta: &AccountingDelta,
) -> Result<bool, EngineV2Error> {
    let mut monoid = RecordTraceMonoid::default();
    for span in &delta.trace_spans {
        let TraceSpan::Record(record) = span else {
            return Ok(false);
        };
        monoid.push(record)?;
    }
    monoid.validate(delta, delta.trace_coverage == TraceCoverage::Complete)?;
    Ok(true)
}

trait TraceMetric: Copy + Default + Eq + Ord {
    fn checked_add_metric(self, incoming: Self) -> Result<Self, EngineV2Error>;
}

impl TraceMetric for i128 {
    fn checked_add_metric(self, incoming: Self) -> Result<Self, EngineV2Error> {
        self.checked_add(incoming)
            .ok_or(EngineV2Error::TickOverflow)
    }
}

impl TraceMetric for u128 {
    fn checked_add_metric(self, incoming: Self) -> Result<Self, EngineV2Error> {
        self.checked_add(incoming)
            .ok_or(EngineV2Error::CapacityOverflow)
    }
}

impl TraceMetric for u64 {
    fn checked_add_metric(self, incoming: Self) -> Result<Self, EngineV2Error> {
        self.checked_add(incoming)
            .ok_or(EngineV2Error::IdentityOverflow("trace row"))
    }
}

fn accumulate<K, V>(block: &mut MetricBlock<K, V>, key: K, value: V) -> Result<(), EngineV2Error>
where
    K: Copy + Eq,
    V: TraceMetric,
{
    if let Some(entry) = block.iter_mut().find(|entry| entry.key == key) {
        entry.value = entry.value.checked_add_metric(value)?;
    } else {
        block.push(MetricEntry { key, value });
    }
    Ok(())
}

fn require_string_map<V: TraceMetric>(
    name: &'static str,
    records: &MetricBlock<&str, V>,
    canonical: &BTreeMap<String, V>,
    exact: bool,
) -> Result<(), EngineV2Error> {
    let valid = if exact {
        nonzero_entries(records) == nonzero_values(canonical)
            && records
                .iter()
                .filter(|entry| entry.value != V::default())
                .all(|entry| {
                    canonical
                        .get(entry.key)
                        .is_some_and(|value| *value == entry.value)
                })
    } else {
        records
            .iter()
            .filter(|entry| entry.value != V::default())
            .all(|entry| {
                canonical
                    .get(entry.key)
                    .is_some_and(|total| *total != V::default() && entry.value <= *total)
            })
    };
    require_conservation(name, valid)
}

fn require_resource_map<V: TraceMetric>(
    name: &'static str,
    records: &MetricBlock<ResourceId, V>,
    canonical: &BTreeMap<ResourceId, V>,
    exact: bool,
) -> Result<(), EngineV2Error> {
    let valid = if exact {
        nonzero_entries(records) == nonzero_values(canonical)
            && records
                .iter()
                .filter(|entry| entry.value != V::default())
                .all(|entry| {
                    canonical
                        .get(&entry.key)
                        .is_some_and(|value| *value == entry.value)
                })
    } else {
        records
            .iter()
            .filter(|entry| entry.value != V::default())
            .all(|entry| {
                canonical
                    .get(&entry.key)
                    .is_some_and(|total| *total != V::default() && entry.value <= *total)
            })
    };
    require_conservation(name, valid)
}

fn nonzero_entries<K, V: TraceMetric>(records: &MetricBlock<K, V>) -> usize {
    records
        .iter()
        .filter(|entry| entry.value != V::default())
        .count()
}

fn nonzero_values<K: Ord, V: TraceMetric>(canonical: &BTreeMap<K, V>) -> usize {
    canonical
        .values()
        .filter(|value| **value != V::default())
        .count()
}

fn require_conservation(name: &'static str, valid: bool) -> Result<(), EngineV2Error> {
    if valid {
        Ok(())
    } else {
        Err(EngineV2Error::KernelInvariant {
            phase: "accounting",
            message: format!("trace records do not conserve canonical {name}"),
        })
    }
}
