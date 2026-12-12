//! Arrival-process and deterministic replay schemas.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct NativeArrivalReplayEntry {
    pub job_id: i64,
    pub arrival_tick: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeArrivalConfig {
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub seed_authority: Option<u64>,
    #[serde(default)]
    pub stream: u64,
    #[serde(default)]
    pub job_count_bound: u64,
    #[serde(default)]
    pub horizon_s: f64,
    #[serde(default)]
    pub rate_per_s: f64,
    #[serde(default)]
    pub mmpp_lambda0: f64,
    #[serde(default)]
    pub mmpp_lambda1: f64,
    #[serde(default)]
    pub mmpp_q01: f64,
    #[serde(default)]
    pub mmpp_q10: f64,
    #[serde(default)]
    pub legacy_replay: Vec<NativeArrivalReplayEntry>,
}
