//! Aggregate native simulation result schema.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::{NativeReservationTraceRow, NativeSchedulerDiagnostics};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeSummary {
    pub engine: String,
    pub schema_version: u64,
    pub jobs_submitted: usize,
    pub jobs_completed: usize,
    #[serde(default)]
    pub job_end_s: HashMap<String, f64>,
    #[serde(default)]
    pub qec_start_s: HashMap<String, f64>,
    #[serde(default)]
    pub qec_final_apply_s: HashMap<String, f64>,
    pub total_time_s: f64,
    pub throughput_jobs_per_s: f64,
    pub policy: String,
    pub makespan_mean_s: f64,
    pub makespan_p50_s: f64,
    pub makespan_p95_s: f64,
    pub makespan_p99_s: f64,
    pub notes: Vec<String>,
    pub stage_count: HashMap<String, usize>,
    pub batch_count: HashMap<String, usize>,
    pub device_busy_s: HashMap<String, f64>,
    pub busy_by_base: HashMap<String, f64>,
    pub util_by_base: HashMap<String, f64>,
    pub util_cap_by_base: HashMap<String, f64>,
    pub avg_q_by_base: HashMap<String, f64>,
    pub stage_service_time_s: HashMap<String, f64>,
    pub stage_wait_time_s: HashMap<String, f64>,
    pub orchestration_time_s: f64,
    pub subroutine_service_time_s: HashMap<String, f64>,
    pub subroutine_wait_time_s: HashMap<String, f64>,
    pub qec_stage_bottleneck_service: String,
    pub qec_stage_bottleneck_wait: String,
    pub qec_fluid_stall_overhead_s: f64,
    pub qec_fluid_rounds_total: f64,
    pub qec_fluid_service_equiv_s: HashMap<String, f64>,
    pub qec_fluid_rho: HashMap<String, f64>,
    pub qec_fluid_rho_peak: HashMap<String, f64>,
    pub qec_fluid_active_dqc_peak: usize,
    pub subroutine_memory_peak_gb: HashMap<String, f64>,
    pub subroutine_buffer_peak_bytes: HashMap<String, i64>,
    #[serde(default)]
    pub qec_debug_counters: HashMap<String, u64>,
    #[serde(default)]
    pub reservation_trace_metadata: HashMap<String, serde_json::Value>,
    #[serde(default)]
    pub reservation_trace: Vec<NativeReservationTraceRow>,
    #[serde(default)]
    pub scheduler_diagnostics: NativeSchedulerDiagnostics,
}
