//! Checked exact subtraction for observation accounting prefixes.

use std::collections::{BTreeMap, BTreeSet};

use crate::api::NativeObservationAccounting;
use crate::engine_v2::foundation::error::EngineV2Error;

use super::archive_error;

pub(super) fn subtract_accounting(
    end: &NativeObservationAccounting,
    start: &NativeObservationAccounting,
) -> Result<NativeObservationAccounting, EngineV2Error> {
    Ok(NativeObservationAccounting {
        elapsed_ticks: subtract_i128_string(
            &end.elapsed_ticks,
            &start.elapsed_ticks,
            "elapsed ticks",
        )?,
        stage_service_ticks: subtract_i128_map(
            &end.stage_service_ticks,
            &start.stage_service_ticks,
            "stage service ticks",
        )?,
        stage_wait_ticks: subtract_i128_map(
            &end.stage_wait_ticks,
            &start.stage_wait_ticks,
            "stage wait ticks",
        )?,
        resource_busy_capacity_ticks: subtract_u128_map(
            &end.resource_busy_capacity_ticks,
            &start.resource_busy_capacity_ticks,
            "resource busy-capacity ticks",
        )?,
        queue_area_ticks: subtract_i128_map(
            &end.queue_area_ticks,
            &start.queue_area_ticks,
            "queue-area ticks",
        )?,
        base_busy_wall_ticks: subtract_i128_map(
            &end.base_busy_wall_ticks,
            &start.base_busy_wall_ticks,
            "base busy-wall ticks",
        )?,
        stage_count: subtract_u64_map(&end.stage_count, &start.stage_count, "stage count")?,
        batch_count: subtract_u64_map(&end.batch_count, &start.batch_count, "batch count")?,
    })
}

fn subtract_i128_string(end: &str, start: &str, label: &str) -> Result<String, EngineV2Error> {
    let end = parse_i128(end, label)?;
    let start = parse_i128(start, label)?;
    let delta = end.checked_sub(start).ok_or(EngineV2Error::TickOverflow)?;
    if delta < 0 {
        return Err(archive_error(format!(
            "observation range regresses {label}"
        )));
    }
    Ok(delta.to_string())
}

fn subtract_i128_map(
    end: &BTreeMap<String, String>,
    start: &BTreeMap<String, String>,
    label: &str,
) -> Result<BTreeMap<String, String>, EngineV2Error> {
    map_keys(end, start)
        .into_iter()
        .map(|key| {
            let end_value = end
                .get(&key)
                .map(|value| parse_i128(value, label))
                .transpose()?
                .unwrap_or_default();
            let start_value = start
                .get(&key)
                .map(|value| parse_i128(value, label))
                .transpose()?
                .unwrap_or_default();
            let delta = end_value
                .checked_sub(start_value)
                .ok_or(EngineV2Error::TickOverflow)?;
            if delta < 0 {
                return Err(archive_error(format!(
                    "observation range regresses {label} for '{key}'"
                )));
            }
            Ok((key, delta.to_string()))
        })
        .collect()
}

fn subtract_u128_map(
    end: &BTreeMap<String, String>,
    start: &BTreeMap<String, String>,
    label: &str,
) -> Result<BTreeMap<String, String>, EngineV2Error> {
    map_keys(end, start)
        .into_iter()
        .map(|key| {
            let end_value = end
                .get(&key)
                .map(|value| parse_u128(value, label))
                .transpose()?
                .unwrap_or_default();
            let start_value = start
                .get(&key)
                .map(|value| parse_u128(value, label))
                .transpose()?
                .unwrap_or_default();
            let delta = end_value.checked_sub(start_value).ok_or_else(|| {
                archive_error(format!("observation range regresses {label} for '{key}'"))
            })?;
            Ok((key, delta.to_string()))
        })
        .collect()
}

fn subtract_u64_map(
    end: &BTreeMap<String, u64>,
    start: &BTreeMap<String, u64>,
    label: &str,
) -> Result<BTreeMap<String, u64>, EngineV2Error> {
    map_keys(end, start)
        .into_iter()
        .map(|key| {
            let end_value = end.get(&key).copied().unwrap_or_default();
            let start_value = start.get(&key).copied().unwrap_or_default();
            let delta = end_value.checked_sub(start_value).ok_or_else(|| {
                archive_error(format!("observation range regresses {label} for '{key}'"))
            })?;
            Ok((key, delta))
        })
        .collect()
}

fn map_keys<T>(end: &BTreeMap<String, T>, start: &BTreeMap<String, T>) -> BTreeSet<String> {
    end.keys().chain(start.keys()).cloned().collect()
}

fn parse_i128(value: &str, label: &str) -> Result<i128, EngineV2Error> {
    value
        .parse()
        .map_err(|error| archive_error(format!("invalid {label} prefix '{value}': {error}")))
}

fn parse_u128(value: &str, label: &str) -> Result<u128, EngineV2Error> {
    value
        .parse()
        .map_err(|error| archive_error(format!("invalid {label} prefix '{value}': {error}")))
}
