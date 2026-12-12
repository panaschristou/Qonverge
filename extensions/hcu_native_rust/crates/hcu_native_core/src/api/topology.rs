//! Public topology wire schemas.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeNodeSpec {
    pub id: String,
    pub base: String,
    pub num_devices: usize,
    pub memory_gb: f64,
    pub qubits: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeEdgeSpec {
    pub src: String,
    pub dst: String,
    pub latency_s: f64,
    #[serde(rename = "bandwidth_Bps")]
    pub bandwidth_bps: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeGraphSpec {
    pub nodes: Vec<NativeNodeSpec>,
    pub edges: Vec<NativeEdgeSpec>,
}
