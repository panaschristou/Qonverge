use serde_json::Value;
use thiserror::Error;

use crate::api::{NativeConfig, NativeJobSpec};

#[derive(Debug, Error)]
pub enum IngressError {
    #[error("{0}")]
    RemovedField(&'static str),
    #[error("failed to parse config: {0}")]
    ConfigParse(String),
    #[error("failed to parse jobs: {0}")]
    JobsParse(String),
    #[error("failed to serialize summary: {0}")]
    SummarySerialize(String),
    #[error(transparent)]
    Engine(#[from] crate::engine_v2::EngineV2Error),
}

pub fn parse_config_value(value: Value) -> Result<NativeConfig, IngressError> {
    reject_removed_fields(&value)?;
    serde_json::from_value(value).map_err(|error| IngressError::ConfigParse(error.to_string()))
}

fn reject_removed_fields(value: &Value) -> Result<(), IngressError> {
    let runtime = value.get("runtime");
    if runtime
        .and_then(|item| item.get("scheduler"))
        .and_then(|item| item.get("engine"))
        .is_some()
    {
        return Err(IngressError::RemovedField(
            "removed configuration field runtime.scheduler.engine: v2 is the only engine; remove this field",
        ));
    }
    if runtime
        .and_then(|item| item.get("qec"))
        .and_then(|item| item.get("full_stage_executor"))
        .is_some()
    {
        return Err(IngressError::RemovedField(
            "removed configuration field runtime.qec.full_stage_executor: use runtime.scheduler.execution",
        ));
    }
    Ok(())
}

pub fn simulate_once_from_json(config_json: &str, jobs_json: &str) -> Result<String, IngressError> {
    let config_value = serde_json::from_str(config_json)
        .map_err(|error| IngressError::ConfigParse(error.to_string()))?;
    let config = parse_config_value(config_value)?;
    let jobs: Vec<NativeJobSpec> = serde_json::from_str(jobs_json)
        .map_err(|error| IngressError::JobsParse(error.to_string()))?;
    let summary = crate::engine_v2::simulate_once(config, jobs)?;
    serde_json::to_string(&summary)
        .map_err(|error| IngressError::SummarySerialize(error.to_string()))
}
