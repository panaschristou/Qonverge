use std::collections::{BTreeMap, HashMap};

use serde_json::json;

use crate::api::{NativeSchedulerDiagnostics, NativeSummary};
use crate::engine_v2::foundation::{EngineV2Error, ResourceId, TICKS_PER_SECOND};

use super::{AccountingLedger, BufferedTraceSink, TraceAggregate, TraceMode, TraceSink};

const ORCHESTRATION_STAGES: &[&str] = &[
    "SEND_QA",
    "RECV_QA",
    "SEND_DQC",
    "RECV_DQC",
    "QA_CTRL_PROGRAM",
    "QA_CTRL_READOUT",
    "DQC_CTRL_STAGE",
    "DQC_CTRL_READOUT",
    "QA_BATCH",
    "DQC_BATCH",
    "QEC_READOUT",
    "QEC_SYNDROME_TX",
    "QEC_FEEDBACK_TX",
    "QEC_CTRL_APPLY",
    "COMPILATION_ANALYZE",
    "COMPILATION_ROUTE",
    "COMPILATION_IR_TX",
    "CUT_SELECT",
    "CUT_METADATA_TX",
    "CUT_PREPARE",
    "CUT_RESULT_TX",
    "CUT_RECONSTRUCT",
    "QEM_CALIBRATE",
    "QEM_CALIB_TX",
    "QEM_APPLY",
];

const QEC_STAGES: &[&str] = &[
    "QEC_READOUT",
    "QEC_SYNDROME_TX",
    "QEC_DECODE",
    "QEC_FEEDBACK_TX",
    "QEC_CTRL_APPLY",
];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResourceSummaryMetadata {
    pub device: String,
    pub base: String,
    pub capacity: u128,
    pub capacity_scale: u128,
    pub public: bool,
}

/// Read-only accounting authority required to project a native summary.
pub trait SummaryStateView {
    fn summary_accounting(&self) -> &AccountingLedger;
    fn summary_trace(&self) -> &BufferedTraceSink;
}

impl ResourceSummaryMetadata {
    pub fn new(
        device: impl Into<String>,
        base: impl Into<String>,
        capacity: u128,
    ) -> Result<Self, EngineV2Error> {
        Self::new_scaled(device, base, capacity, 1)
    }

    pub fn new_scaled(
        device: impl Into<String>,
        base: impl Into<String>,
        capacity: u128,
        capacity_scale: u128,
    ) -> Result<Self, EngineV2Error> {
        if capacity == 0 || capacity_scale == 0 {
            return Err(EngineV2Error::ModelValidation(
                "summary resource capacity and scale must be positive".to_string(),
            ));
        }
        Ok(Self {
            device: device.into(),
            base: base.into(),
            capacity,
            capacity_scale,
            public: true,
        })
    }

    pub fn internal(
        device: impl Into<String>,
        base: impl Into<String>,
        capacity: u128,
    ) -> Result<Self, EngineV2Error> {
        let mut metadata = Self::new(device, base, capacity)?;
        metadata.public = false;
        Ok(metadata)
    }
}

pub fn build_native_summary(
    state: &impl SummaryStateView,
    resources: &BTreeMap<ResourceId, ResourceSummaryMetadata>,
    diagnostics: NativeSchedulerDiagnostics,
    mut summary: NativeSummary,
) -> Result<NativeSummary, EngineV2Error> {
    let accounting = state.summary_accounting();
    let trace = state.summary_trace();
    let elapsed_ticks = accounting.elapsed_ticks();
    summary.total_time_s = ticks_to_seconds(elapsed_ticks);
    summary.throughput_jobs_per_s = if summary.total_time_s > 0.0 {
        summary.jobs_completed as f64 / summary.total_time_s
    } else {
        0.0
    };
    summary.stage_service_time_s = convert_tick_map(accounting.stage_service());
    summary.stage_wait_time_s = convert_tick_map(accounting.stage_wait());
    summary.stage_count = convert_counts(accounting.stage_count())?;
    summary.batch_count = convert_counts(accounting.batch_count())?;
    for stage in summary.stage_count.keys() {
        summary
            .stage_service_time_s
            .entry(stage.clone())
            .or_default();
        summary.stage_wait_time_s.entry(stage.clone()).or_default();
    }

    let mut device_busy = BTreeMap::<String, u128>::new();
    let mut base_busy = BTreeMap::<String, u128>::new();
    let mut base_capacity = BTreeMap::<String, u128>::new();
    let mut base_queue_area = BTreeMap::<String, i128>::new();
    let mut base_busy_wall = BTreeMap::<String, i128>::new();
    let mut base_resource_count = BTreeMap::<String, u128>::new();
    let mut device_scale = BTreeMap::<String, u128>::new();
    let mut base_scale = BTreeMap::<String, u128>::new();
    for metadata in resources.values().filter(|metadata| metadata.public) {
        device_busy.entry(metadata.device.clone()).or_default();
        base_busy.entry(metadata.base.clone()).or_default();
        base_queue_area.entry(metadata.base.clone()).or_default();
        base_busy_wall.entry(metadata.base.clone()).or_default();
        add_u128(&mut base_capacity, &metadata.base, metadata.capacity)?;
        add_u128(&mut base_resource_count, &metadata.base, 1)?;
        insert_scale(&mut device_scale, &metadata.device, metadata.capacity_scale)?;
        insert_scale(&mut base_scale, &metadata.base, metadata.capacity_scale)?;
    }
    for (resource, busy_ticks) in accounting.resource_busy() {
        let metadata = resource_metadata(*resource, resources)?;
        if !metadata.public {
            continue;
        }
        add_u128(&mut device_busy, &metadata.device, *busy_ticks)?;
        add_u128(&mut base_busy, &metadata.base, *busy_ticks)?;
    }
    for (resource, queue_ticks) in accounting.queue_area() {
        let metadata = resource_metadata(*resource, resources)?;
        if !metadata.public {
            continue;
        }
        add_i128(&mut base_queue_area, &metadata.base, *queue_ticks)?;
    }
    for (base, busy_wall_ticks) in accounting.base_busy_wall() {
        if !base_busy_wall.contains_key(base) {
            return Err(EngineV2Error::ModelValidation(format!(
                "missing exact summary metadata for resource base {base}"
            )));
        }
        add_i128(&mut base_busy_wall, base, *busy_wall_ticks)?;
    }

    summary.device_busy_s = device_busy
        .into_iter()
        .map(|(key, value)| {
            let scale = device_scale.get(&key).copied().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing capacity scale for summary device {key}"
                ))
            })?;
            Ok((key, scaled_capacity_ticks_to_seconds(value, scale)))
        })
        .collect::<Result<_, EngineV2Error>>()?;
    summary.busy_by_base = base_busy
        .iter()
        .map(|(key, value)| {
            let scale = base_scale.get(key).copied().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing capacity scale for resource base {key}"
                ))
            })?;
            Ok((key.clone(), scaled_capacity_ticks_to_seconds(*value, scale)))
        })
        .collect::<Result<_, EngineV2Error>>()?;
    summary.util_cap_by_base = base_busy
        .iter()
        .map(|(base, busy)| {
            let capacity = base_capacity.get(base).copied().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing capacity metadata for resource base {base}"
                ))
            })?;
            let scale = base_scale.get(base).copied().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing capacity scale for resource base {base}"
                ))
            })?;
            let busy_s = scaled_capacity_ticks_to_seconds(*busy, scale);
            let public_capacity = capacity as f64 / scale as f64;
            let denominator = summary.total_time_s * public_capacity;
            Ok((
                base.clone(),
                if denominator > 0.0 {
                    busy_s / denominator
                } else {
                    0.0
                },
            ))
        })
        .collect::<Result<_, EngineV2Error>>()?;
    summary.util_by_base = base_busy_wall
        .iter()
        .map(|(base, busy_wall)| {
            (
                base.clone(),
                if summary.total_time_s > 0.0 {
                    ticks_to_seconds(*busy_wall) / summary.total_time_s
                } else {
                    0.0
                },
            )
        })
        .collect();
    summary.avg_q_by_base = base_queue_area
        .iter()
        .map(|(base, area)| {
            let resource_count = base_resource_count.get(base).copied().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "missing resource count metadata for resource base {base}"
                ))
            })?;
            let denominator = (elapsed_ticks as f64) * (resource_count as f64);
            Ok((
                base.clone(),
                if denominator > 0.0 {
                    *area as f64 / denominator
                } else {
                    0.0
                },
            ))
        })
        .collect::<Result<_, EngineV2Error>>()?;

    let orchestration_ticks = ORCHESTRATION_STAGES
        .iter()
        .try_fold(0_i128, |total, stage| {
            total
                .checked_add(accounting.stage_service_ticks(stage))
                .and_then(|value| value.checked_add(accounting.stage_wait_ticks(stage)))
                .ok_or(EngineV2Error::TickOverflow)
        })?;
    summary.orchestration_time_s = ticks_to_seconds(orchestration_ticks);
    summary.subroutine_service_time_s = grouped_stage_ticks(accounting.stage_service())?;
    summary.subroutine_wait_time_s = grouped_stage_ticks(accounting.stage_wait())?;
    summary.qec_stage_bottleneck_service = bottleneck(accounting.stage_service(), QEC_STAGES);
    summary.qec_stage_bottleneck_wait = bottleneck(accounting.stage_wait(), QEC_STAGES);

    let trace_metadata = trace.metadata();
    summary.qec_start_s = trace_metadata
        .qec_start
        .iter()
        .map(|(key, tick)| (key.clone(), tick.to_seconds()))
        .collect();
    summary.qec_final_apply_s = trace_metadata
        .qec_final_apply
        .iter()
        .map(|(key, tick)| (key.clone(), tick.to_seconds()))
        .collect();
    let compact_ranges = trace_metadata
        .compact_ranges
        .iter()
        .map(|range| range.metadata_value())
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    let compact_row_count =
        trace_metadata
            .compact_ranges
            .iter()
            .try_fold(0_u64, |total, range| {
                total
                    .checked_add(range.row_count())
                    .ok_or(EngineV2Error::IdentityOverflow("trace row"))
            })?;
    let materialized_row_count = u64::try_from(trace.retained_records().len())
        .map_err(|_| EngineV2Error::IdentityOverflow("trace row"))?;
    let first_rows = trace_rows(&trace_metadata.first_rows, 0)?;
    let last_start = trace_metadata
        .row_count
        .checked_sub(
            u64::try_from(trace_metadata.last_rows.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("trace sample"))?,
        )
        .ok_or(EngineV2Error::IdentityOverflow("trace sample"))?;
    let last_rows = trace_rows(&trace_metadata.last_rows, last_start)?;
    let canonical_service_ticks = checked_i128_total(accounting.stage_service().values())?;
    let canonical_wait_ticks = checked_i128_total(accounting.stage_wait().values())?;
    let canonical_busy_capacity_ticks = checked_u128_total(accounting.resource_busy().values())?;
    let canonical_queue_area_ticks = checked_i128_total(accounting.queue_area().values())?;
    let canonical_stage_count = checked_u64_total(accounting.stage_count().values())?;
    let canonical_batch_count = checked_u64_total(accounting.batch_count().values())?;
    let mut metadata = HashMap::from([
        (
            "schema".to_string(),
            json!("hybridqc.reservation_trace_metadata.v1"),
        ),
        ("mode".to_string(), json!(trace_metadata.mode.as_str())),
        ("row_count".to_string(), json!(trace_metadata.row_count)),
        (
            "authority_digest".to_string(),
            trace_metadata.authority_digest.metadata_value(),
        ),
        (
            "ordered_fnv1a64".to_string(),
            json!(trace_metadata.ordered_fnv1a64),
        ),
        (
            "order_insensitive_fnv1a64".to_string(),
            json!(trace_metadata.order_insensitive_fnv1a64),
        ),
        (
            "digest".to_string(),
            json!({
                "algorithm": "fnv1a64",
                "complete": trace_metadata.digest_complete,
                "status": if trace_metadata.digest_complete {
                    "complete"
                } else {
                    "compact_authority_retained"
                },
            }),
        ),
        (
            "row_representation".to_string(),
            json!({
                "materialized_rows": materialized_row_count,
                "compact_rows": compact_row_count,
                "compact_range_count": compact_ranges.len(),
                "streamed_rows": trace_metadata.streamed_rows,
            }),
        ),
        ("compact_ranges".to_string(), json!(compact_ranges)),
        (
            "time_bounds".to_string(),
            json!({
                "min_start_s": trace_metadata.min_start_tick.map(|tick| tick.to_seconds()),
                "max_done_s": trace_metadata.max_done_tick.map(|tick| tick.to_seconds()),
            }),
        ),
        (
            "totals".to_string(),
            aggregate_value(
                trace_metadata.row_count,
                trace_metadata.service_ticks,
                trace_metadata.wait_ticks,
                trace_metadata.busy_capacity_ticks,
                trace_metadata.queue_area_ticks,
            ),
        ),
        (
            "by_resource".to_string(),
            aggregate_map_value(&trace_metadata.by_resource),
        ),
        (
            "by_stage".to_string(),
            aggregate_map_value(&trace_metadata.by_stage),
        ),
        (
            "by_source".to_string(),
            aggregate_map_value(&trace_metadata.by_source),
        ),
        (
            "sample_rows".to_string(),
            json!({
                "target": trace_metadata.sample_rows,
                "first": first_rows,
                "last": last_rows,
            }),
        ),
        (
            "diagnostic_effect_ledgers".to_string(),
            json!({
                "qec_reservation_metric_effect_count": 0,
                "qec_queue_area_metric_effect_count": 0,
                "qec_queue_area_metric_effect_total_s": 0.0,
                "qec_busy_wall_metric_effect_count": 0,
                "qec_busy_wall_metric_effect_total_s": 0.0,
                "retention": if trace_metadata.mode == TraceMode::Memory {
                    "memory"
                } else {
                    "aggregate_only"
                },
            }),
        ),
        (
            "time_bounds_ticks".to_string(),
            json!({
                "min_start": trace_metadata.min_start_tick.map(|tick| tick.raw()),
                "max_done": trace_metadata.max_done_tick.map(|tick| tick.raw()),
            }),
        ),
        (
            "totals_ticks".to_string(),
            json!({
                "service": trace_metadata.service_ticks.to_string(),
                "wait": trace_metadata.wait_ticks.to_string(),
                "busy_capacity": trace_metadata.busy_capacity_ticks.to_string(),
                "queue_area": trace_metadata.queue_area_ticks.to_string(),
            }),
        ),
        (
            "canonical_accounting".to_string(),
            json!({
                "coverage": trace_metadata.trace_coverage.as_str(),
                "totals": aggregate_value(
                    canonical_stage_count,
                    canonical_service_ticks,
                    canonical_wait_ticks,
                    canonical_busy_capacity_ticks,
                    canonical_queue_area_ticks,
                ),
                "totals_ticks": {
                    "service": canonical_service_ticks.to_string(),
                    "wait": canonical_wait_ticks.to_string(),
                    "busy_capacity": canonical_busy_capacity_ticks.to_string(),
                    "queue_area": canonical_queue_area_ticks.to_string(),
                },
                "stage_count": accounting.stage_count(),
                "batch_count": accounting.batch_count(),
                "batch_count_total": canonical_batch_count,
            }),
        ),
    ]);
    if trace_metadata.mode == TraceMode::Streaming {
        metadata.insert(
            "streaming".to_string(),
            json!({
                "dir": trace_metadata.stream_dir.map(|path| path.display().to_string()),
                "shards": trace_metadata.stream_shards,
                "shard_rows_target": trace_metadata.stream_shard_rows,
            }),
        );
    }
    summary.reservation_trace_metadata = metadata;
    summary.reservation_trace = trace
        .retained_records()
        .iter()
        .enumerate()
        .map(|(offset, record)| {
            let offset = u64::try_from(offset)
                .map_err(|_| EngineV2Error::IdentityOverflow("trace commit index"))?;
            let index = trace_metadata
                .streamed_rows
                .checked_add(offset)
                .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
            record.to_native_row(index)
        })
        .collect::<Result<Vec<_>, _>>()?;
    summary.scheduler_diagnostics = diagnostics;
    Ok(summary)
}

fn resource_metadata(
    resource: ResourceId,
    resources: &BTreeMap<ResourceId, ResourceSummaryMetadata>,
) -> Result<&ResourceSummaryMetadata, EngineV2Error> {
    resources.get(&resource).ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "missing exact summary metadata for resource {}",
            resource.0
        ))
    })
}

fn add_i128(
    values: &mut BTreeMap<String, i128>,
    key: &str,
    value: i128,
) -> Result<(), EngineV2Error> {
    let updated = values
        .get(key)
        .copied()
        .unwrap_or_default()
        .checked_add(value)
        .ok_or(EngineV2Error::TickOverflow)?;
    values.insert(key.to_string(), updated);
    Ok(())
}

fn add_u128(
    values: &mut BTreeMap<String, u128>,
    key: &str,
    value: u128,
) -> Result<(), EngineV2Error> {
    let updated = values
        .get(key)
        .copied()
        .unwrap_or_default()
        .checked_add(value)
        .ok_or(EngineV2Error::CapacityOverflow)?;
    values.insert(key.to_string(), updated);
    Ok(())
}

fn insert_scale(
    scales: &mut BTreeMap<String, u128>,
    key: &str,
    scale: u128,
) -> Result<(), EngineV2Error> {
    if scales.get(key).is_some_and(|existing| *existing != scale) {
        return Err(EngineV2Error::ModelValidation(format!(
            "summary resources for {key} use incompatible capacity scales"
        )));
    }
    scales.insert(key.to_string(), scale);
    Ok(())
}

fn checked_i128_total<'a>(
    values: impl IntoIterator<Item = &'a i128>,
) -> Result<i128, EngineV2Error> {
    values.into_iter().try_fold(0_i128, |total, value| {
        total.checked_add(*value).ok_or(EngineV2Error::TickOverflow)
    })
}

fn checked_u128_total<'a>(
    values: impl IntoIterator<Item = &'a u128>,
) -> Result<u128, EngineV2Error> {
    values.into_iter().try_fold(0_u128, |total, value| {
        total
            .checked_add(*value)
            .ok_or(EngineV2Error::CapacityOverflow)
    })
}

fn checked_u64_total<'a>(values: impl IntoIterator<Item = &'a u64>) -> Result<u64, EngineV2Error> {
    values.into_iter().try_fold(0_u64, |total, value| {
        total
            .checked_add(*value)
            .ok_or(EngineV2Error::IdentityOverflow("summary count"))
    })
}

fn convert_counts(counts: &BTreeMap<String, u64>) -> Result<HashMap<String, usize>, EngineV2Error> {
    counts
        .iter()
        .map(|(key, value)| {
            let value = usize::try_from(*value)
                .map_err(|_| EngineV2Error::IdentityOverflow("summary count"))?;
            Ok((key.clone(), value))
        })
        .collect()
}

fn convert_tick_map(values: &BTreeMap<String, i128>) -> HashMap<String, f64> {
    values
        .iter()
        .map(|(key, ticks)| (key.clone(), ticks_to_seconds(*ticks)))
        .collect()
}

fn grouped_stage_ticks(
    values: &BTreeMap<String, i128>,
) -> Result<HashMap<String, f64>, EngineV2Error> {
    let mut grouped = BTreeMap::<String, i128>::new();
    for (stage, ticks) in values {
        if let Some(subroutine) = stage_subroutine(stage) {
            add_i128(&mut grouped, subroutine, *ticks)?;
        }
    }
    Ok(convert_tick_map(&grouped))
}

fn stage_subroutine(stage: &str) -> Option<&'static str> {
    if stage.starts_with("COMPILATION_") {
        Some("compilation")
    } else if stage.starts_with("QEM_") {
        Some("qem")
    } else if stage.starts_with("CUT_") {
        Some("cutting")
    } else if stage.starts_with("QEC_") {
        Some("qec")
    } else {
        None
    }
}

fn bottleneck(values: &BTreeMap<String, i128>, stages: &[&str]) -> String {
    stages
        .iter()
        .filter_map(|stage| values.get(*stage).map(|ticks| (*stage, *ticks)))
        .max_by_key(|(_, ticks)| *ticks)
        .map_or_else(String::new, |(stage, _)| stage.to_string())
}

fn trace_rows(
    records: &[crate::engine_v2::TraceRecord],
    start: u64,
) -> Result<Vec<serde_json::Value>, EngineV2Error> {
    records
        .iter()
        .enumerate()
        .map(|(offset, record)| {
            let index = start
                .checked_add(
                    u64::try_from(offset)
                        .map_err(|_| EngineV2Error::IdentityOverflow("trace commit index"))?,
                )
                .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
            serde_json::to_value(record.to_native_row(index)?)
                .map_err(|error| EngineV2Error::ModelValidation(error.to_string()))
        })
        .collect()
}

fn aggregate_map_value(values: &BTreeMap<String, TraceAggregate>) -> serde_json::Value {
    serde_json::Value::Object(
        values
            .iter()
            .map(|(key, aggregate)| {
                (
                    key.clone(),
                    aggregate_value(
                        aggregate.count,
                        aggregate.service_ticks,
                        aggregate.wait_ticks,
                        aggregate.busy_capacity_ticks,
                        aggregate.queue_area_ticks,
                    ),
                )
            })
            .collect(),
    )
}

fn aggregate_value(
    count: u64,
    service_ticks: i128,
    wait_ticks: i128,
    busy_capacity_ticks: u128,
    queue_area_ticks: i128,
) -> serde_json::Value {
    json!({
        "count": count,
        "service_s": ticks_to_seconds(service_ticks),
        "wait_s": ticks_to_seconds(wait_ticks),
        "busy_s": capacity_ticks_to_seconds(busy_capacity_ticks),
        "queue_area_s": ticks_to_seconds(queue_area_ticks),
    })
}

fn ticks_to_seconds(ticks: i128) -> f64 {
    ticks as f64 / TICKS_PER_SECOND as f64
}

fn capacity_ticks_to_seconds(ticks: u128) -> f64 {
    ticks as f64 / TICKS_PER_SECOND as f64
}

fn scaled_capacity_ticks_to_seconds(ticks: u128, scale: u128) -> f64 {
    capacity_ticks_to_seconds(ticks) / scale as f64
}
