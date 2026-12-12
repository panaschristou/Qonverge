//! Scheduler execution diagnostics schema.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::api::config::NativeSchedulerConfig;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NativeSchedulerDiagnostics {
    pub engine: String,
    pub execution: String,
    pub explicit_kernel_steps: u64,
    pub boundary_reason_count: HashMap<String, u64>,
    pub domain_merges: u64,
    pub domain_splits: u64,
    pub max_resident_scheduler_objects: u64,
}

impl Default for NativeSchedulerDiagnostics {
    fn default() -> Self {
        Self {
            engine: "v2".to_string(),
            execution: NativeSchedulerConfig::default().execution,
            explicit_kernel_steps: 0,
            boundary_reason_count: HashMap::new(),
            domain_merges: 0,
            domain_splits: 0,
            max_resident_scheduler_objects: 0,
        }
    }
}
