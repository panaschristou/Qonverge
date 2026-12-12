use std::collections::HashMap;

use crate::api::{
    NativeConfig, NativeGraphSpec, NativePolicyConfig, NativeRuntimeConfig, NativeSchedulerConfig,
    NativeSimConfig,
};

fn empty_config(execution: &str) -> NativeConfig {
    let runtime = NativeRuntimeConfig {
        scheduler: NativeSchedulerConfig {
            execution: execution.to_string(),
            parallel_domains: false,
        },
        ..NativeRuntimeConfig::default()
    };
    NativeConfig {
        schema_version: 1,
        graph: NativeGraphSpec {
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        sim: NativeSimConfig {
            horizon_s: 1.0,
            seed: 0,
            dqc_allocation_mode: "monolithic_cohort".to_string(),
            dqc_partition_count: 1,
            dqc_partition_qubits: 0,
        },
        policy: NativePolicyConfig {
            name: "fifo".to_string(),
            params: HashMap::new(),
        },
        runtime,
        metadata: HashMap::new(),
    }
}

#[test]
fn json_and_direct_ingress_execute_the_same_v2_request() {
    let config = empty_config("microstep");
    let config_json = serde_json::to_string(&config).unwrap();
    let jobs_json = "[]";
    let json =
        crate::ingress::simulation::simulate_once_from_json(&config_json, jobs_json).unwrap();
    let direct = crate::engine_v2::simulate_once(config, Vec::new()).unwrap();

    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap(),
        serde_json::to_value(direct).unwrap(),
    );
}

#[test]
fn scheduler_engine_is_rejected_before_execution() {
    let mut value = serde_json::to_value(empty_config("microstep")).unwrap();
    value["runtime"]["scheduler"]["engine"] = serde_json::json!("v1");

    let error = crate::ingress::parse_config_value(value).unwrap_err();

    assert_eq!(
        error.to_string(),
        "removed configuration field runtime.scheduler.engine: v2 is the only engine; remove this field",
    );
}

#[test]
fn qec_full_stage_executor_is_rejected_before_execution() {
    let mut value = serde_json::to_value(empty_config("microstep")).unwrap();
    value["runtime"]["qec"]["full_stage_executor"] = serde_json::json!("unrecognized_mode");

    let error = crate::ingress::parse_config_value(value).unwrap_err();

    assert_eq!(
        error.to_string(),
        "removed configuration field runtime.qec.full_stage_executor: use runtime.scheduler.execution",
    );
}

#[test]
fn unknown_scheduler_and_qec_keys_are_rejected() {
    let mut scheduler = serde_json::to_value(empty_config("microstep")).unwrap();
    scheduler["runtime"]["scheduler"]["typo"] = serde_json::json!(true);
    let scheduler_error = crate::ingress::parse_config_value(scheduler).unwrap_err();
    assert!(scheduler_error.to_string().contains("unknown field `typo`"));

    let mut qec = serde_json::to_value(empty_config("microstep")).unwrap();
    qec["runtime"]["qec"]["typo"] = serde_json::json!(true);
    let qec_error = crate::ingress::parse_config_value(qec).unwrap_err();
    assert!(qec_error.to_string().contains("unknown field `typo`"));
}

#[test]
fn direct_and_json_ingress_reject_unknown_execution_values() {
    let expected = "runtime.scheduler.execution must be 'microstep', got 'approximate'";
    let direct_error =
        crate::engine_v2::simulate_once(empty_config("approximate"), Vec::new()).unwrap_err();
    assert!(direct_error.to_string().contains(expected));

    let config_json = serde_json::to_string(&empty_config("approximate")).unwrap();
    let json_error = crate::ingress::simulate_once_from_json(&config_json, "[]").unwrap_err();
    assert!(json_error.to_string().contains(expected));
}
