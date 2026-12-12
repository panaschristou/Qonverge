use super::fixtures::*;
use super::*;

fn run_v2_mode(
    mut source: NativeConfig,
    jobs: Vec<NativeJobSpec>,
    execution: &str,
) -> NativeSummary {
    source.runtime.scheduler.execution = execution.to_string();
    crate::engine_v2::simulate_once(source, jobs).unwrap()
}

#[test]
fn direct_v2_execution_is_invariant_to_input_job_order() {
    let jobs = vec![
        four_stage_job(3, 0.004),
        four_stage_job(1, 0.0),
        four_stage_job(2, 0.001),
    ];
    let mut reversed = jobs.clone();
    reversed.reverse();

    let forward = crate::engine_v2::simulate_once(config(), jobs).unwrap();
    let reverse = crate::engine_v2::simulate_once(config(), reversed).unwrap();

    assert_eq!(
        serde_json::to_value(forward).unwrap(),
        serde_json::to_value(reverse).unwrap(),
    );
}

#[test]
fn direct_v2_execution_rejects_non_finite_arrival_before_sorting() {
    let mut job = four_stage_job(1, 0.0);
    job.arrive_time_s = f64::NAN;
    let error = crate::engine_v2::simulate_once(config(), vec![job]).unwrap_err();
    assert!(matches!(
        error,
        EngineV2Error::InvalidTime(value) if value.is_nan()
    ));
}

fn v2_semantic_summary(summary: &NativeSummary) -> Value {
    let mut value = serde_json::to_value(summary).unwrap();
    let object = value.as_object_mut().unwrap();
    object.remove("notes");
    object.remove("scheduler_diagnostics");
    object.remove("reservation_trace");
    let metadata = object
        .get_mut("reservation_trace_metadata")
        .and_then(Value::as_object_mut)
        .unwrap();
    for representation_field in [
        "ordered_fnv1a64",
        "order_insensitive_fnv1a64",
        "digest",
        "row_representation",
        "compact_ranges",
    ] {
        metadata.remove(representation_field);
    }
    value
}

fn assert_public_parallel_semantics(
    source: NativeConfig,
    jobs: Vec<NativeJobSpec>,
    case: &str,
) -> (NativeSummary, NativeSummary) {
    let microstep = run_v2_mode(source.clone(), jobs.clone(), "microstep");
    let mut concurrent = source;
    concurrent.runtime.scheduler.parallel_domains = true;
    let parallel = run_v2_mode(concurrent, jobs, "microstep");

    assert_json_close(
        &v2_semantic_summary(&parallel),
        &v2_semantic_summary(&microstep),
        &format!("{case}: semantic summary"),
    );
    assert_eq!(
        parallel.scheduler_diagnostics.boundary_reason_count,
        microstep.scheduler_diagnostics.boundary_reason_count,
        "{case}: logical boundary diagnostics"
    );
    assert_eq!(
        parallel.scheduler_diagnostics.execution, "microstep",
        "{case}: parallel execution label"
    );
    assert_eq!(
        microstep.scheduler_diagnostics.execution, "microstep",
        "{case}: microstep execution label"
    );
    (parallel, microstep)
}

fn assert_json_close(actual: &Value, expected: &Value, path: &str) {
    match (actual, expected) {
        (Value::Number(actual), Value::Number(expected))
            if (actual.is_i64() || actual.is_u64()) && (expected.is_i64() || expected.is_u64()) =>
        {
            assert_eq!(actual, expected, "{path}");
        }
        (Value::Number(actual), Value::Number(expected)) => {
            let actual = actual.as_f64().unwrap();
            let expected = expected.as_f64().unwrap();
            assert_float_close(actual, expected, path);
        }
        (Value::Array(actual), Value::Array(expected)) => {
            assert_eq!(actual.len(), expected.len(), "{path}: array length");
            for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
                assert_json_close(actual, expected, &format!("{path}[{index}]"));
            }
        }
        (Value::Object(actual), Value::Object(expected)) => {
            assert_eq!(actual.len(), expected.len(), "{path}: object size");
            for (key, expected) in expected {
                let actual = actual
                    .get(key)
                    .unwrap_or_else(|| panic!("{path}: missing key {key}"));
                assert_json_close(actual, expected, &format!("{path}.{key}"));
            }
        }
        _ => assert_eq!(actual, expected, "{path}"),
    }
}

fn assert_float_close(actual: f64, expected: f64, path: &str) {
    let tolerance = 1.0e-12_f64.max(1.0e-12 * actual.abs().max(expected.abs()));
    assert!(
        (actual - expected).abs() <= tolerance,
        "{path}: actual={actual:?}, expected={expected:?}, tolerance={tolerance:?}"
    );
}

fn assert_v2_public_invariants(source: &NativeConfig, summary: &NativeSummary, case: &str) {
    for (commit_idx, row) in summary.reservation_trace.iter().enumerate() {
        assert_eq!(row.commit_idx, commit_idx, "{case}: canonical commit index");
        assert!(row.queue_area_s >= 0.0, "{case}: negative queue area");
        if row.source != "batch" {
            assert_float_close(
                row.queue_area_s,
                row.wait_s,
                &format!("{case}: row {commit_idx} queue area"),
            );
        }
    }
    for node in &source.graph.nodes {
        assert!(
            summary.device_busy_s.contains_key(&node.id),
            "{case}: v2 summary omits configured device {}",
            node.id
        );
        assert!(
            summary.util_by_base.contains_key(&node.base),
            "{case}: v2 summary omits configured base {}",
            node.base
        );
        assert!(
            summary.avg_q_by_base.contains_key(&node.base),
            "{case}: v2 summary omits queue accounting for {}",
            node.base
        );
    }
    assert_eq!(
        summary
            .qec_debug_counters
            .get("canonical_reservation_commits")
            .copied()
            .unwrap_or_default(),
        summary.reservation_trace.len() as u64,
        "{case}: canonical reservation commit count"
    );
}

fn assert_ingress_microstep_semantics(source: NativeConfig, jobs: Vec<NativeJobSpec>, case: &str) {
    let mut ingress_source = source.clone();
    ingress_source.runtime.scheduler.execution = "microstep".to_string();
    let ingress_json = crate::ingress::simulation::simulate_once_from_json(
        &serde_json::to_string(&ingress_source).unwrap(),
        &serde_json::to_string(&jobs).unwrap(),
    )
    .unwrap();
    let ingress: NativeSummary = serde_json::from_str(&ingress_json).unwrap();
    let direct = run_v2_mode(source.clone(), jobs, "microstep");

    assert_json_close(
        &serde_json::to_value(&ingress).unwrap(),
        &serde_json::to_value(&direct).unwrap(),
        &format!("{case}: JSON ingress"),
    );
    assert_v2_public_invariants(&source, &ingress, case);
}

fn cpu_gpu_job(job_id: i64, arrival_s: f64, cpu_duration_s: f64) -> NativeJobSpec {
    let mut job = four_stage_job(job_id, arrival_s);
    let mut cpu = job.tasks[0].clone();
    cpu.duration_s = cpu_duration_s;
    let mut gpu = job.tasks[3].clone();
    gpu.duration_s = 0.5e-3;
    job.tasks = vec![cpu, gpu];
    job
}

#[test]
fn json_ingress_preserves_direct_v2_microstep_semantics() {
    assert_ingress_microstep_semantics(config(), Vec::new(), "empty workload");
    assert_ingress_microstep_semantics(config(), vec![four_stage_job(1, 0.0)], "single job");
    assert_ingress_microstep_semantics(
        config(),
        vec![four_stage_job(1, 0.0), four_stage_job(2, 0.0)],
        "contended jobs",
    );
    assert_ingress_microstep_semantics(
        config(),
        vec![
            four_stage_job(1, 0.0),
            four_stage_job(2, 0.001),
            four_stage_job(3, 0.004),
        ],
        "staggered arrivals",
    );
    assert_ingress_microstep_semantics(
        config(),
        (1..=4).map(|job| four_stage_job(job, 0.0)).collect(),
        "four-way capacity sharing",
    );

    let mut slow = four_stage_job(1, 0.0);
    slow.tasks[0].duration_s = 4.0e-3;
    let mut fast = four_stage_job(2, 0.0);
    fast.tasks[0].duration_s = 1.0e-3;
    assert_ingress_microstep_semantics(
        config(),
        vec![slow, fast],
        "completion order differs from admission order",
    );
}

#[test]
fn public_v2_uses_canonical_completion_before_tied_arrival() {
    let source = config();
    let jobs = vec![
        cpu_gpu_job(1, 0.0, 4.0e-3),
        cpu_gpu_job(2, 0.0, 1.0e-3),
        cpu_gpu_job(3, 0.0, 2.0e-3),
        cpu_gpu_job(4, 1.0e-3, 1.5e-3),
    ];
    let v2 = run_v2_mode(source.clone(), jobs, "microstep");
    let case = "completion tied with arrival";

    assert_v2_public_invariants(&source, &v2, case);
    let completed_successor = v2
        .reservation_trace
        .iter()
        .find(|row| row.job_id == 2 && row.task_idx == Some(1))
        .unwrap();
    let tied_arrival = v2
        .reservation_trace
        .iter()
        .find(|row| row.job_id == 4 && row.task_idx == Some(0))
        .unwrap();
    assert_eq!(completed_successor.start_s, 1.0e-3);
    assert_eq!(tied_arrival.start_s, 1.0e-3);
    assert!(completed_successor.seq < tied_arrival.seq);
    assert!(completed_successor.commit_idx < tied_arrival.commit_idx);
}

#[test]
fn public_v2_parallel_matches_microstep_for_shared_resource_workloads() {
    assert_public_parallel_semantics(config(), Vec::new(), "empty workload");
    assert_public_parallel_semantics(config(), vec![four_stage_job(1, 0.0)], "single job");
    assert_public_parallel_semantics(
        config(),
        vec![four_stage_job(1, 0.0), four_stage_job(2, 0.0)],
        "same-tick contended jobs",
    );
    assert_public_parallel_semantics(
        config(),
        vec![
            four_stage_job(1, 0.0),
            four_stage_job(2, 0.001),
            four_stage_job(3, 0.004),
        ],
        "interrupted staggered arrivals",
    );
    assert_public_parallel_semantics(
        config(),
        (1..=4).map(|job| four_stage_job(job, 0.0)).collect(),
        "four-way lane and capacity sharing",
    );
}

fn assert_public_qec_allocation_mode_drains(mode: &str) {
    let (source, jobs) = public_qec_workload(mode);
    let (parallel, _) =
        assert_public_parallel_semantics(source, jobs, &format!("QEC allocation mode {mode}"));
    assert!(
        parallel.scheduler_diagnostics.explicit_kernel_steps > 0,
        "QEC allocation mode {mode}: public parallel mode made no progress"
    );
}

#[test]
fn public_v2_parallel_drains_monolithic_exclusive_qec() {
    assert_public_qec_allocation_mode_drains("monolithic_exclusive");
}

#[test]
fn public_v2_parallel_drains_monolithic_cohort_qec() {
    assert_public_qec_allocation_mode_drains("monolithic_cohort");
}

#[test]
fn public_v2_parallel_drains_monolithic_multiprogramming_qec() {
    assert_public_qec_allocation_mode_drains("monolithic_multiprogramming");
}

#[test]
fn public_v2_parallel_drains_partitioned_exclusive_qec() {
    assert_public_qec_allocation_mode_drains("partitioned_exclusive");
}

#[test]
fn public_v2_qec_grounding_is_stage_aware_exact_and_repeatable() {
    let (mut source, jobs) = public_qec_workload("monolithic_exclusive");
    let ungrounded = run_v2_mode(source.clone(), jobs.clone(), "microstep");
    source.metadata.insert(
        "grounding".to_string(),
        json!({
            "enabled": true,
            "seed": 31,
            "link_profile_by_stage": {
                "QEC_SYNDROME_TX": "public_link",
                "QEC_FEEDBACK_TX": "public_link"
            },
            "link_profiles": {
                "public_link": {
                    "jitter_fraction": 0.0,
                    "tail_probability": 0.0,
                    "retry_probability": 0.0,
                    "registration_overhead_s": 2.0e-6
                }
            },
            "machine_profile_by_stage": {
                "QEC_DECODE": "public_decode"
            },
            "machine_profiles": {
                "public_decode": {
                    "model_kind": "fixed_multiplier",
                    "duration_multiplier": 1.5,
                    "additive_delay_s": 1.0e-6
                }
            },
            "fault_profile_by_stage": {
                "QEC_CTRL_APPLY": "public_apply_retry"
            },
            "fault_profiles": {
                "public_apply_retry": {
                    "hazard_probability": 1.0,
                    "default_action": "retry",
                    "fault_delay_s": 3.0e-6
                }
            }
        }),
    );

    let (parallel, grounded) =
        assert_public_parallel_semantics(source, jobs, "stage-aware grounded QEC");
    for stage in [
        "QEC_SYNDROME_TX",
        "QEC_DECODE",
        "QEC_FEEDBACK_TX",
        "QEC_CTRL_APPLY",
    ] {
        assert!(grounded.stage_count.get(stage).copied().unwrap_or_default() > 0);
        assert!(
            grounded
                .stage_service_time_s
                .get(stage)
                .copied()
                .unwrap_or_default()
                > ungrounded
                    .stage_service_time_s
                    .get(stage)
                    .copied()
                    .unwrap_or_default(),
            "grounding did not increase {stage} service time"
        );
    }
    assert!(parallel.scheduler_diagnostics.explicit_kernel_steps > 0);
}

#[test]
fn public_diagnostics_never_expand_compact_trace_spans() {
    let source = include_str!("../../../../runtime/native_diagnostics.rs");

    assert!(source.contains("state.trace.metadata()"));
    assert!(source.contains("state.accounting.stage_count()"));
    assert!(!source.contains("record_at("));
    assert!(!source.contains("TraceSpan"));
}
