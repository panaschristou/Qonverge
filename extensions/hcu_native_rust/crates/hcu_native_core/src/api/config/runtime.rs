//! Aggregate subroutine and scheduler runtime configuration.

use serde::{Deserialize, Serialize};

use super::{
    NativeArrivalConfig, NativeCircuitCuttingConfig, NativeCompilationConfig, NativePlanningConfig,
    NativeQECConfig, NativeQEMConfig, NativeQualityConfig, NativeSchedulerConfig,
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NativeRuntimeConfig {
    #[serde(default)]
    pub compilation: NativeCompilationConfig,
    #[serde(default)]
    pub qem: NativeQEMConfig,
    #[serde(default)]
    pub cutting: NativeCircuitCuttingConfig,
    #[serde(default)]
    pub qec: NativeQECConfig,
    #[serde(default)]
    pub arrival: NativeArrivalConfig,
    #[serde(default)]
    pub quality: NativeQualityConfig,
    #[serde(default)]
    pub planning: NativePlanningConfig,
    #[serde(default)]
    pub scheduler: NativeSchedulerConfig,
}
