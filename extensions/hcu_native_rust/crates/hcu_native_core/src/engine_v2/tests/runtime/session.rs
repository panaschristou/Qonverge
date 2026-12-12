use serde_json::json;

use super::super::{NativeConfig, NativeJobSpec};
use super::execute;
use super::session::SimulationSession;

pub(super) fn microstep_fixture() -> (NativeConfig, Vec<NativeJobSpec>) {
    let config = serde_json::from_value(json!({
        "schema_version": 1,
        "graph": {
            "nodes": [{
                "id": "CPU",
                "base": "CPU",
                "num_devices": 2,
                "memory_gb": 64.0,
                "qubits": 0
            }],
            "edges": []
        },
        "sim": {
            "horizon_s": 1.0,
            "seed": 7,
            "dqc_allocation_mode": "monolithic_cohort",
            "dqc_partition_count": 1,
            "dqc_partition_qubits": 0
        },
        "policy": {"name": "fifo", "params": {}},
        "runtime": {
            "scheduler": {
                "execution": "microstep",
                "parallel_domains": false
            }
        }
    }))
    .unwrap();
    let jobs = serde_json::from_value(json!([
        {
            "job_id": 1,
            "arrive_time_s": 0.0,
            "workload": "session-fixture",
            "tasks": [{
                "stage": "PRE",
                "device": "CPU",
                "duration_s": 0.001,
                "mem_gb": 1.0,
                "qubits": 0,
                "payload_bytes": 0,
                "stage_id": 1,
                "device_base_id": 3,
                "meta": {}
            }],
            "meta": {}
        },
        {
            "job_id": 2,
            "arrive_time_s": 0.0005,
            "workload": "session-fixture",
            "tasks": [{
                "stage": "PRE",
                "device": "CPU",
                "duration_s": 0.0015,
                "mem_gb": 1.0,
                "qubits": 0,
                "payload_bytes": 0,
                "stage_id": 1,
                "device_base_id": 3,
                "meta": {}
            }],
            "meta": {}
        }
    ]))
    .unwrap();
    (config, jobs)
}

#[test]
fn stepped_session_matches_one_shot() {
    for mode in ["microstep"] {
        let (mut config, jobs) = microstep_fixture();
        config.runtime.scheduler.execution = mode.to_string();
        let expected = execute(config.clone(), jobs.clone()).unwrap();
        let mut session = SimulationSession::new(config, jobs).unwrap();
        let mut expected_ordinal = 0_u64;

        while session.peek_next_boundary().is_some() {
            let step = session.step().unwrap();
            expected_ordinal += step.logical_boundaries();
            if mode == "microstep" {
                assert_eq!(step.logical_boundaries(), 1);
            }
            assert_eq!(step.boundary_ordinal(), expected_ordinal);
            assert_eq!(session.boundary_ordinal(), expected_ordinal);
        }

        assert!(expected_ordinal > 2);
        let actual = session.finish().unwrap();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            serde_json::to_value(expected).unwrap(),
            "{mode}"
        );
    }
}

#[test]
fn failed_session_step_is_atomic_and_retryable() {
    for mode in ["microstep"] {
        let (mut config, jobs) = microstep_fixture();
        config.runtime.scheduler.execution = mode.to_string();
        let mut failed = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
        let before = failed.exact_snapshot_for_test().unwrap();

        failed.fail_after_kernel_before_runtime_commit_for_test();
        let error = failed.step().unwrap_err();
        assert_eq!(
            failed.exact_snapshot_for_test().unwrap(),
            before,
            "{mode} failed step mutated canonical or runtime-owned state: {error}"
        );

        let mut control = SimulationSession::new(config, jobs).unwrap();
        let expected = control.step().unwrap();
        let actual = failed.step().unwrap();
        assert_eq!(actual, expected, "{mode}");
        assert_eq!(
            failed.exact_snapshot_for_test().unwrap(),
            control.exact_snapshot_for_test().unwrap(),
            "{mode}"
        );
    }
}
