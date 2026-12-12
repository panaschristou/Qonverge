//! Top-level native simulation request schema.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::{NativeGraphSpec, NativePolicyConfig, NativeRuntimeConfig, NativeSimConfig};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeConfig {
    pub schema_version: u64,
    pub graph: NativeGraphSpec,
    pub sim: NativeSimConfig,
    pub policy: NativePolicyConfig,
    #[serde(default)]
    pub runtime: NativeRuntimeConfig,
    #[serde(default)]
    pub metadata: HashMap<String, serde_json::Value>,
}
