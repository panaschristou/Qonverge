//! Per-reservation trace row schema.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeReservationTraceRow {
    pub commit_idx: usize,
    pub source: String,
    pub stage_signature: String,
    pub resource: String,
    pub stage: String,
    pub job_id: i64,
    #[serde(default)]
    pub task_idx: Option<usize>,
    pub seq: u64,
    pub enqueued_s: f64,
    pub start_s: f64,
    pub done_s: f64,
    pub wait_s: f64,
    pub duration_s: f64,
    pub lane: usize,
    pub demand: f64,
    pub queue_area_s: f64,
}
