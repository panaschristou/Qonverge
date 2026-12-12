use std::collections::HashMap;

use serde_json::{json, Value};

use super::super::*;
use crate::api::{
    NativeConfig, NativeEdgeSpec, NativeGraphSpec, NativeNodeSpec, NativePolicyConfig,
    NativeRuntimeConfig, NativeSimConfig, RawJobSpec,
};

fn raw_lowering_config(random_draw: f64) -> NativeConfig {
    let mut runtime = NativeRuntimeConfig::default();
    runtime.compilation.enabled = true;
    runtime.compilation.compile_device = "CPU".to_string();
    runtime.compilation.cache_enabled = true;
    runtime.compilation.cache_hit_rate = 0.5;
    runtime.compilation.cache_hit_factor = 0.25;
    NativeConfig {
        schema_version: 7,
        graph: NativeGraphSpec {
            nodes: vec![
                NativeNodeSpec {
                    id: "CPU_0".to_string(),
                    base: "CPU".to_string(),
                    num_devices: 1,
                    memory_gb: 64.0,
                    qubits: 0,
                },
                NativeNodeSpec {
                    id: "DQC_CTRL_0".to_string(),
                    base: "DQC_CTRL".to_string(),
                    num_devices: 1,
                    memory_gb: 8.0,
                    qubits: 0,
                },
                NativeNodeSpec {
                    id: "DQC_0".to_string(),
                    base: "DQC".to_string(),
                    num_devices: 1,
                    memory_gb: 0.0,
                    qubits: 127,
                },
            ],
            edges: vec![NativeEdgeSpec {
                src: "CPU_0".to_string(),
                dst: "DQC_CTRL_0".to_string(),
                latency_s: 1.0e-6,
                bandwidth_bps: 8.0e9,
            }],
        },
        sim: NativeSimConfig {
            horizon_s: 1.0,
            seed: 7,
            dqc_allocation_mode: "monolithic_cohort".to_string(),
            dqc_partition_count: 1,
            dqc_partition_qubits: 0,
        },
        policy: NativePolicyConfig {
            name: "fifo".to_string(),
            params: HashMap::new(),
        },
        runtime,
        metadata: HashMap::from([("py_random_stream".to_string(), json!([random_draw]))]),
    }
}

fn raw_compilation_job() -> RawJobSpec {
    serde_json::from_value(json!({
        "job_id": 1,
        "pipeline": ["SEND_DQC", "DQC_CTRL_STAGE", "DQC"],
        "dqc_depth": 1200,
        "dqc_logical_qubits": 32,
        "dqc_num_circuits": 2,
        "dqc_shots": 100
    }))
    .unwrap()
}

#[test]
fn raw_compilation_lowering_is_unresolved_uncached_and_rng_invariant() {
    let hit_stream =
        lower_raw_jobs(&raw_lowering_config(0.0), vec![raw_compilation_job()]).unwrap();
    let miss_stream =
        lower_raw_jobs(&raw_lowering_config(1.0), vec![raw_compilation_job()]).unwrap();
    assert_eq!(
        serde_json::to_value(&hit_stream).unwrap(),
        serde_json::to_value(&miss_stream).unwrap()
    );

    let chain = hit_stream[0]
        .tasks
        .iter()
        .filter(|task| task.stage.starts_with("COMPILATION_"))
        .collect::<Vec<_>>();
    assert_eq!(
        chain
            .iter()
            .map(|task| task.stage.as_str())
            .collect::<Vec<_>>(),
        [
            "COMPILATION_ANALYZE",
            "COMPILATION_ROUTE",
            "COMPILATION_IR_TX"
        ]
    );
    assert!(chain.iter().all(|task| {
        task.meta
            .get("compilation_uncached_duration_s")
            .and_then(Value::as_f64)
            == Some(task.duration_s)
    }));
    assert_eq!(
        hit_stream[0].meta.get("compilation_cache_hit"),
        Some(&Value::from(false))
    );
}
