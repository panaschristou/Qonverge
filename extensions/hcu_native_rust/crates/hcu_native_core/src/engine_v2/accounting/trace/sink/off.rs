use super::{
    project_tick_extrema, AccountingDelta, BTreeMap, BufferedTraceSink, EngineV2Error,
    ReceiptTraceSpan, Tick, TraceApplyPlan, TraceKey, TracePlan, TracePlanKind, TraceReceipt,
    TraceRecord,
};

type QecTraceExtrema = (BTreeMap<String, Tick>, BTreeMap<String, Tick>);

pub(super) fn plan_delta(
    sink: &BufferedTraceSink,
    delta: &AccountingDelta,
    applying: bool,
) -> Result<TracePlan, EngineV2Error> {
    if applying {
        plan_apply(sink, delta)
    } else {
        plan_revert(sink, delta)
    }
}

pub(super) fn plan_completed_record(
    sink: &BufferedTraceSink,
    record: &TraceRecord,
) -> Result<TracePlan, EngineV2Error> {
    plan_apply_key(sink, TraceKey::from_completed_record(record))
}

fn trace_key(delta: &AccountingDelta) -> TraceKey {
    TraceKey::trace_only_from_delta(delta)
}

fn plan_apply(
    sink: &BufferedTraceSink,
    delta: &AccountingDelta,
) -> Result<TracePlan, EngineV2Error> {
    plan_apply_key(sink, trace_key(delta))
}

pub(super) fn plan_apply_key(
    sink: &BufferedTraceSink,
    key: TraceKey,
) -> Result<TracePlan, EngineV2Error> {
    if key.is_empty() {
        return Ok(TracePlan(TracePlanKind::Noop));
    }
    let (qec_start, qec_final_apply) = project_qec_extrema(&key.spans)?;
    let qec_start_endpoints =
        project_tick_extrema(&sink.accumulator.qec_start, &qec_start, Tick::min);
    let qec_final_apply_endpoints = project_tick_extrema(
        &sink.accumulator.qec_final_apply,
        &qec_final_apply,
        Tick::max,
    );
    Ok(TracePlan(TracePlanKind::Apply(TraceApplyPlan {
        receipt: TraceReceipt {
            key,

            scalars_before: sink.accumulator.scalars,
            resource_endpoints: Default::default(),
            stage_endpoints: Default::default(),
            source_endpoints: Default::default(),
            qec_start_endpoints,
            qec_final_apply_endpoints,
            retained_len: sink.retained.len(),
            retained_record_len: sink.retained_records.len(),
            first_rows_len: sink.first_rows.len(),
            last_rows_removed: Default::default(),
            last_rows_appended: 0,
        },
        scalars_after: sink.accumulator.scalars,
        first_rows_suffix: Default::default(),
        last_rows_pop_front: 0,
        last_rows_suffix: Default::default(),
        retained_suffix: Default::default(),
        retained_record_suffix: Default::default(),
    })))
}

fn plan_revert(
    sink: &BufferedTraceSink,
    delta: &AccountingDelta,
) -> Result<TracePlan, EngineV2Error> {
    sink.plan_exact_span_revert(&delta.trace_spans)
}

fn project_qec_extrema(spans: &[ReceiptTraceSpan]) -> Result<QecTraceExtrema, EngineV2Error> {
    let mut starts = BTreeMap::new();
    let mut final_applies = BTreeMap::new();
    for span in spans {
        match span {
            ReceiptTraceSpan::Record(record) => {
                if record.source != "qec" {
                    continue;
                }
                let Some(task_index) = record.task_index else {
                    continue;
                };
                let key = format!("{}:{}:0", record.job.0, task_index);
                match record.stage.as_str() {
                    "QEC_READOUT" => {
                        let boundary = starts.entry(key).or_insert(record.started_at);
                        *boundary = (*boundary).min(record.started_at);
                    }
                    "QEC_CTRL_APPLY" => {
                        let boundary = final_applies.entry(key).or_insert(record.completed_at);
                        *boundary = (*boundary).max(record.completed_at);
                    }
                    _ => {}
                }
            }
            ReceiptTraceSpan::Structural(_) => {
                let projection = span.projection()?;
                merge_tick_extrema(&mut starts, projection.qec_start, Tick::min);
                merge_tick_extrema(&mut final_applies, projection.qec_final_apply, Tick::max);
            }
        }
    }
    Ok((starts, final_applies))
}

fn merge_tick_extrema(
    current: &mut BTreeMap<String, Tick>,
    incoming: BTreeMap<String, Tick>,
    merge: impl Fn(Tick, Tick) -> Tick,
) {
    for (key, tick) in incoming {
        let endpoint = current.entry(key).or_insert(tick);
        *endpoint = merge(*endpoint, tick);
    }
}
