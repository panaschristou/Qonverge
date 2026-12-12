use super::*;
use crate::api::{NativeJobSpec, NativeStageTask};
use serde_json::Value;
use std::collections::HashMap;

#[test]
fn rust_decode_fallback_preserves_neural_first_decode_load() {
    let fallback = NativeQECConfigFallback {
        decode_s: 1e-6,
        decoder: "neural_gnn".to_string(),
        neural_model_load_s: 25e-6,
        code_family: "surface_rotated".to_string(),
        code_distance: 7,
        decode_batch_syndromes: 1,
        decode_scale: 1.0,
        decode_reference_syndromes: 256,
        decode_reference_distance: 5,
        bp_iterations: 20,
        neural_model_params_m: 5.0,
        ..Default::default()
    };

    let first = derive_decode_time_s(32, &fallback, true);
    let steady = derive_decode_time_s(32, &fallback, false);

    assert!(first > steady);
    assert!((first - steady - fallback.neural_model_load_s).abs() < 1e-12);
}

#[test]
fn rust_qec_params_ignore_stale_python_runtime_metadata() {
    let mut meta = HashMap::new();
    meta.insert("dqc_num_circuits".to_string(), Value::from(2));
    meta.insert("dqc_shots".to_string(), Value::from(5));
    meta.insert("dqc_circuit_len_us".to_string(), Value::from(10.0));
    meta.insert("dqc_logical_qubits".to_string(), Value::from(3));
    meta.insert("qec_protected_interval_s".to_string(), Value::from(999.0));
    meta.insert("qec_active_exec_total_s".to_string(), Value::from(999.0));
    meta.insert("qec_decode_first_s".to_string(), Value::from(999.0));
    meta.insert("qec_syndrome_bytes".to_string(), Value::from(999));
    meta.insert("qec_feedback_bytes".to_string(), Value::from(999));
    meta.insert("qec_interval_scope".to_string(), Value::from("stage"));
    let job = NativeJobSpec {
        job_id: 1,
        arrive_time_s: 0.0,
        workload: "unit".to_string(),
        tasks: vec![NativeStageTask {
            stage: "DQC".to_string(),
            device: "dqc0".to_string(),
            duration_s: 42.0,
            mem_gb: 0.0,
            qubits: 3,
            payload_bytes: 0,
            stage_id: 0,
            device_base_id: 0,
            meta: HashMap::new(),
        }],
        meta,
        quality_load_shedding: None,
    };
    let fallback = NativeQECConfigFallback {
        decode_s: 1e-6,
        interval_scope: QecIntervalScope::Pub,
        interval_batch_executions: 4,
        code_family: "surface_rotated".to_string(),
        code_distance: 3,
        ..Default::default()
    };

    let params = QecJobParams::from_job(&job, &fallback);

    assert!((params.protected_interval_s - 10e-6).abs() < 1e-12);
    assert!((params.active_exec_total_s - 100e-6).abs() < 1e-12);
    assert_eq!(params.interval_scope, QecIntervalScope::Pub);
    assert!(params.decode_first_s < 999.0);
    assert_ne!(params.syndrome_bytes, 999);
    assert_ne!(params.feedback_bytes, 999);
}

#[test]
fn rust_qec_params_use_canonical_protected_lifetime_total_for_stage_scope() {
    let mut meta = HashMap::new();
    meta.insert("dqc_pub_count".to_string(), Value::from(2));
    meta.insert("dqc_shots_per_pub".to_string(), Value::from(5));
    meta.insert("dqc_circuit_len_us".to_string(), Value::from(10.0));
    meta.insert("dqc_logical_qubits".to_string(), Value::from(3));
    meta.insert(
        "qec_protected_lifetime_total_s".to_string(),
        Value::from(44e-6),
    );
    let job = NativeJobSpec {
        job_id: 1,
        arrive_time_s: 0.0,
        workload: "unit".to_string(),
        tasks: vec![NativeStageTask {
            stage: "DQC".to_string(),
            device: "dqc0".to_string(),
            duration_s: 75e-6,
            mem_gb: 0.0,
            qubits: 3,
            payload_bytes: 0,
            stage_id: 0,
            device_base_id: 0,
            meta: HashMap::new(),
        }],
        meta,
        quality_load_shedding: None,
    };
    let fallback = NativeQECConfigFallback {
        decode_s: 1e-6,
        interval_scope: QecIntervalScope::Stage,
        code_family: "surface_rotated".to_string(),
        code_distance: 3,
        ..Default::default()
    };

    let params = QecJobParams::from_job(&job, &fallback);

    assert!((params.protected_interval_s - 44e-6).abs() < 1e-12);
    assert!((params.active_exec_total_s - 44e-6).abs() < 1e-12);
    assert_eq!(params.interval_scope, QecIntervalScope::Stage);
}

#[test]
fn rust_payload_derivation_uses_code_rate_and_bit_width_config() {
    let fallback = NativeQECConfigFallback {
        code_family: "qldpc_generic".to_string(),
        code_distance: 10,
        code_rate: 0.5,
        syndrome_bits_per_check: 2.0,
        feedback_bits_per_data_qubit: 4.0,
        ..Default::default()
    };

    let (syndrome, feedback) = derive_payload_bytes(4, &fallback);

    assert_eq!(syndrome, 13);
    assert_eq!(feedback, 50);
}
