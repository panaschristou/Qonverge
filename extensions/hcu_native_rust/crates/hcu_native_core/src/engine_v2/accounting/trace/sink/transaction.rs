use super::{
    trace_invariant, AggregateEndpoint, AggregateEndpoints, Arc, BTreeMap,
    BorrowedAggregateAdditions, EngineV2Error, QecTickAdditions, ReceiptTraceSpan, SampleRecords,
    Tick, TickEndpoint, TickEndpoints, TraceAggregate, TraceAggregateMap, TraceCoverage,
    TraceRecord, TraceTickMap,
};

pub(super) trait CheckedSubtract: Copy + Default + Eq {
    fn checked_sub_metric(self, rhs: Self) -> Option<Self>;
}

impl CheckedSubtract for i128 {
    fn checked_sub_metric(self, rhs: Self) -> Option<Self> {
        self.checked_sub(rhs).filter(|value| *value >= 0)
    }
}

impl CheckedSubtract for u128 {
    fn checked_sub_metric(self, rhs: Self) -> Option<Self> {
        self.checked_sub(rhs)
    }
}

impl CheckedSubtract for u64 {
    fn checked_sub_metric(self, rhs: Self) -> Option<Self> {
        self.checked_sub(rhs)
    }
}

pub(super) fn subtract_map<K: Ord + Clone, V: CheckedSubtract>(
    values: &mut BTreeMap<K, V>,
    suffix: &BTreeMap<K, V>,
) -> Result<(), EngineV2Error> {
    for (key, amount) in suffix {
        if *amount == V::default() {
            continue;
        }
        let current = values
            .get(key)
            .copied()
            .ok_or_else(|| trace_invariant("trace rollback metric key is absent"))?;
        let remaining = current
            .checked_sub_metric(*amount)
            .ok_or_else(|| trace_invariant("trace rollback metric underflow"))?;
        if remaining == V::default() {
            values.remove(key);
        } else {
            values.insert(key.clone(), remaining);
        }
    }
    Ok(())
}

pub(super) fn receipt_metric_map<K: Ord + Clone, V: Copy + Default + PartialEq>(
    metrics_are_exactly_derived: bool,
    values: &BTreeMap<K, V>,
) -> BTreeMap<K, V> {
    if metrics_are_exactly_derived {
        return BTreeMap::new();
    }
    values
        .iter()
        .filter(|(_, value)| **value != V::default())
        .map(|(key, value)| (key.clone(), *value))
        .collect()
}

pub(super) fn merge_trace_coverage(left: TraceCoverage, right: TraceCoverage) -> TraceCoverage {
    if left == right {
        left
    } else {
        TraceCoverage::Partial
    }
}

pub(super) fn checked_projection_i128_total<K: Ord>(
    values: &BTreeMap<K, i128>,
) -> Result<i128, EngineV2Error> {
    values.values().try_fold(0_i128, |total, value| {
        total.checked_add(*value).ok_or(EngineV2Error::TickOverflow)
    })
}

pub(super) fn checked_projection_u128_total<K: Ord>(
    values: &BTreeMap<K, u128>,
) -> Result<u128, EngineV2Error> {
    values.values().try_fold(0_u128, |total, value| {
        total
            .checked_add(*value)
            .ok_or(EngineV2Error::CapacityOverflow)
    })
}

pub(super) fn trace_span_prefix(
    spans: &[ReceiptTraceSpan],
    limit: usize,
) -> Result<SampleRecords, EngineV2Error> {
    let mut records = SampleRecords::new();
    for span in spans {
        let room = limit.saturating_sub(records.len());
        if room == 0 {
            break;
        }
        let take = span.row_count().min(
            u64::try_from(room)
                .map_err(|_| EngineV2Error::IdentityOverflow("trace sample rows"))?,
        );
        for index in 0..take {
            records.push(span.sample_record_at(index)?);
        }
    }
    Ok(records)
}

pub(super) fn trace_span_suffix(
    spans: &[ReceiptTraceSpan],
    limit: usize,
) -> Result<SampleRecords, EngineV2Error> {
    let mut records = SampleRecords::new();
    for span in spans.iter().rev() {
        let room = limit.saturating_sub(records.len());
        if room == 0 {
            break;
        }
        let take = span.row_count().min(
            u64::try_from(room)
                .map_err(|_| EngineV2Error::IdentityOverflow("trace sample rows"))?,
        );
        let start = span.row_count() - take;
        for index in (start..span.row_count()).rev() {
            records.push(span.sample_record_at(index)?);
        }
    }
    records.reverse();
    Ok(records)
}

pub(super) fn project_aggregate_additions(
    current: &TraceAggregateMap,
    additions: &BTreeMap<String, TraceAggregate>,
) -> Result<AggregateEndpoints, EngineV2Error> {
    additions
        .iter()
        .map(|(key, addition)| {
            let before = current.get(key.as_str()).cloned();
            let mut after = before.clone().unwrap_or_default();
            after.checked_add(addition)?;
            Ok(AggregateEndpoint {
                key: shared_trace_key(current, key),
                before,
                after,
            })
        })
        .collect()
}

pub(super) fn accumulate_borrowed_aggregate<'a>(
    additions: &mut BorrowedAggregateAdditions<'a>,
    key: &'a str,
    addition: &TraceAggregate,
) -> Result<(), EngineV2Error> {
    if let Some((_, aggregate)) = additions
        .iter_mut()
        .find(|(candidate, _)| *candidate == key)
    {
        aggregate.checked_add(addition)?;
    } else {
        additions.push((key, addition.clone()));
    }
    Ok(())
}

pub(super) fn project_borrowed_aggregate_additions(
    current: &TraceAggregateMap,
    additions: &BorrowedAggregateAdditions<'_>,
) -> Result<AggregateEndpoints, EngineV2Error> {
    additions
        .iter()
        .map(|(key, addition)| {
            let before = current.get(*key).cloned();
            let mut after = before.clone().unwrap_or_default();
            after.checked_add(addition)?;
            Ok(AggregateEndpoint {
                key: shared_trace_key(current, key),
                before,
                after,
            })
        })
        .collect()
}

pub(super) fn accumulate_qec_tick(
    additions: &mut QecTickAdditions,
    record: &TraceRecord,
    stage: &str,
    tick: Tick,
    merge: impl Fn(Tick, Tick) -> Tick,
) {
    if record.source != "qec" || record.stage != stage {
        return;
    }
    let Some(task_index) = record.task_index else {
        return;
    };
    let key = (record.job, task_index);
    if let Some((_, boundary)) = additions
        .iter_mut()
        .find(|(candidate, _)| *candidate == key)
    {
        *boundary = merge(*boundary, tick);
    } else {
        additions.push((key, tick));
    }
}

pub(super) fn project_qec_tick_extrema(
    current: &TraceTickMap,
    additions: &QecTickAdditions,
    merge: impl Fn(Tick, Tick) -> Tick,
) -> TickEndpoints {
    additions
        .iter()
        .filter_map(|((job, task_index), addition)| {
            let key = format!("{}:{task_index}:0", job.0);
            let before = current.get(key.as_str()).copied();
            let after = before.map_or(*addition, |value| merge(value, *addition));
            (before != Some(after)).then(|| TickEndpoint {
                key: shared_trace_key(current, &key),
                before,
                after,
            })
        })
        .collect()
}

fn shared_trace_key<V>(current: &BTreeMap<Arc<str>, V>, key: &str) -> Arc<str> {
    current
        .get_key_value(key)
        .map(|(stored, _)| Arc::clone(stored))
        .unwrap_or_else(|| Arc::from(key))
}

pub(super) fn materialize_trace_map<V: Clone>(
    current: &BTreeMap<Arc<str>, V>,
) -> BTreeMap<String, V> {
    current
        .iter()
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect()
}

pub(super) fn commit_endpoints(target: &mut TraceAggregateMap, endpoints: &[AggregateEndpoint]) {
    for endpoint in endpoints {
        target.insert(Arc::clone(&endpoint.key), endpoint.after.clone());
    }
}

pub(super) fn restore_endpoints(target: &mut TraceAggregateMap, endpoints: &[AggregateEndpoint]) {
    for endpoint in endpoints {
        if let Some(before) = &endpoint.before {
            target.insert(Arc::clone(&endpoint.key), before.clone());
        } else {
            target.remove(&endpoint.key);
        }
    }
}

pub(super) fn project_tick_extrema(
    current: &TraceTickMap,
    additions: &BTreeMap<String, Tick>,
    merge: impl Fn(Tick, Tick) -> Tick,
) -> TickEndpoints {
    additions
        .iter()
        .filter_map(|(key, addition)| {
            let before = current.get(key.as_str()).copied();
            let after = before.map_or(*addition, |value| merge(value, *addition));
            (before != Some(after)).then(|| TickEndpoint {
                key: shared_trace_key(current, key),
                before,
                after,
            })
        })
        .collect()
}

pub(super) fn commit_tick_endpoints(target: &mut TraceTickMap, endpoints: &[TickEndpoint]) {
    for endpoint in endpoints {
        target.insert(Arc::clone(&endpoint.key), endpoint.after);
    }
}

pub(super) fn restore_tick_endpoints(target: &mut TraceTickMap, endpoints: &[TickEndpoint]) {
    for endpoint in endpoints {
        if let Some(before) = endpoint.before {
            target.insert(Arc::clone(&endpoint.key), before);
        } else {
            target.remove(&endpoint.key);
        }
    }
}
