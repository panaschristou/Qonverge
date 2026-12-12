//! Canonical v2 scheduler selection schema.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeSchedulerConfig {
    #[serde(default = "default_scheduler_execution")]
    pub execution: String,
    #[serde(default)]
    pub parallel_domains: bool,
}

impl Default for NativeSchedulerConfig {
    fn default() -> Self {
        Self {
            execution: default_scheduler_execution(),
            parallel_domains: false,
        }
    }
}

fn default_scheduler_execution() -> String {
    "microstep".to_string()
}
