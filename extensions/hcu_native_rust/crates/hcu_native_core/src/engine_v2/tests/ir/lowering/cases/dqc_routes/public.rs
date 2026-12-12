use super::*;

fn dqc_row_digest(rows: &[serde_json::Value]) -> String {
    fn update(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(1_099_511_628_211);
        }
        hash
    }
    let mut ordered = 14_695_981_039_346_656_037_u64;
    for row in rows {
        let row_hash = update(
            14_695_981_039_346_656_037_u64,
            &serde_json::to_vec(row).unwrap(),
        );
        ordered = update(ordered, &row_hash.to_le_bytes());
    }
    format!("{ordered:016x}")
}

fn shared_dqc_rows(rows: &[serde_json::Value]) -> Vec<serde_json::Value> {
    rows.iter()
        .cloned()
        .map(|mut row| {
            row.as_object_mut().unwrap().remove("queue_area_s");
            row
        })
        .collect()
}

fn stable_dqc_identity_rows(rows: &[serde_json::Value]) -> Vec<serde_json::Value> {
    rows.iter()
        .cloned()
        .map(|mut row| {
            let object = row.as_object_mut().unwrap();
            for field in [
                "queue_area_s",
                "enqueued_s",
                "start_s",
                "done_s",
                "wait_s",
                "seq",
            ] {
                object.remove(field);
            }
            row
        })
        .collect()
}

#[test]
fn changed_dqc_footprints_preserve_public_identity_under_native_qec_in_all_modes() {
    for mode in [
        "monolithic_exclusive",
        "monolithic_cohort",
        "monolithic_multiprogramming",
        "partitioned_exclusive",
    ] {
        for (first, second) in [(31, 63), (63, 31)] {
            let mut source = protected_mode_config(mode);
            if mode == "partitioned_exclusive" {
                source.sim.dqc_partition_count = 1;
                source.sim.dqc_partition_qubits = 127;
            }
            let mut job = multi_dqc_protected_job(1, true);
            job.tasks[0].qubits = first;
            job.tasks[2].qubits = second;
            let public =
                crate::engine_v2::simulate_once(source.clone(), vec![job.clone()]).unwrap();
            let (state, physical_ownerships) =
                run_lowered_with_roundtrips_and_ownerships(&source, vec![job]);
            use crate::engine_v2::TraceSink;

            let public_rows = public
                .reservation_trace
                .iter()
                .filter(|row| row.stage == "DQC")
                .cloned()
                .enumerate()
                .map(|(commit, mut row)| {
                    row.commit_idx = commit;
                    serde_json::to_value(row).unwrap()
                })
                .collect::<Vec<_>>();
            let v2_rows = state
                .trace
                .retained_records()
                .iter()
                .filter(|record| record.stage == "DQC")
                .enumerate()
                .map(|(commit, record)| {
                    serde_json::to_value(record.to_native_row(commit as u64).unwrap()).unwrap()
                })
                .collect::<Vec<_>>();
            let v2_identity = stable_dqc_identity_rows(&v2_rows);
            let public_identity = stable_dqc_identity_rows(&public_rows);
            assert_eq!(
                v2_identity, public_identity,
                "mode {mode}, {first}->{second}"
            );
            assert_eq!(
                v2_rows, public_rows,
                "the public dispatcher must execute the canonical v2 timing path"
            );
            assert_eq!(v2_rows.len(), 2);
            for (row, (start, done)) in v2_rows.iter().zip([(0.0, 0.001), (0.001, 0.002)]) {
                assert!((row["start_s"].as_f64().unwrap() - start).abs() < 1e-12);
                assert!((row["done_s"].as_f64().unwrap() - done).abs() < 1e-12);
            }
            assert_eq!(
                state
                    .accounting
                    .stage_count()
                    .get("DQC")
                    .copied()
                    .and_then(|count| usize::try_from(count).ok()),
                public.stage_count.get("DQC").copied(),
                "mode {mode}, {first}->{second}"
            );
            let dqc_resource = state
                .trace
                .retained_records()
                .iter()
                .find(|record| record.stage == "DQC")
                .unwrap()
                .resource;
            assert!(!physical_ownerships.is_empty());
            assert!(physical_ownerships
                .windows(2)
                .all(|pair| pair[0] == pair[1]));
            assert_eq!(physical_ownerships[0].0, dqc_resource);
            assert_eq!(
                physical_ownerships[0].1.is_some(),
                mode == "partitioned_exclusive"
            );
            assert_eq!(
                physical_ownerships[0].2.qubits,
                if mode == "monolithic_exclusive" {
                    127
                } else {
                    first as u32
                }
            );
            let expected_busy_ticks = u128::try_from(first + second).unwrap() * 1_000_000_000;
            assert_eq!(
                state.accounting.resource_busy_capacity_ticks(dqc_resource),
                expected_busy_ticks,
                "mode {mode}, {first}->{second}"
            );
            let public_busy = public.device_busy_s["DQC_0"];
            let v2_busy = expected_busy_ticks as f64 / crate::engine_v2::TICKS_PER_SECOND as f64;
            assert!((public_busy - v2_busy).abs() < 1e-12);
            assert_eq!(
                dqc_row_digest(&v2_identity),
                dqc_row_digest(&public_identity),
                "mode {mode}, {first}->{second}"
            );
        }
    }
}

#[test]
fn contended_dqc_rows_preserve_shared_identity_and_expose_exact_queue_area() {
    let source = protected_mode_config("monolithic_exclusive");
    let jobs = vec![
        protected_job(1, 0.0, 31, 0.001, 0.010),
        protected_job(2, 0.0, 31, 0.001, 0.010),
    ];
    let public = crate::engine_v2::simulate_once(source.clone(), jobs.clone()).unwrap();
    let state = run_lowered_with_roundtrips(&source, jobs);
    use crate::engine_v2::TraceSink;

    let public_rows = public
        .reservation_trace
        .iter()
        .filter(|row| row.stage == "DQC")
        .cloned()
        .enumerate()
        .map(|(commit, mut row)| {
            row.commit_idx = commit;
            serde_json::to_value(row).unwrap()
        })
        .collect::<Vec<_>>();
    let v2_rows = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .enumerate()
        .map(|(commit, record)| {
            serde_json::to_value(record.to_native_row(commit as u64).unwrap()).unwrap()
        })
        .collect::<Vec<_>>();

    assert_eq!(shared_dqc_rows(&v2_rows), shared_dqc_rows(&public_rows));
    assert_eq!(v2_rows[0]["queue_area_s"].as_f64(), Some(0.0));
    assert!((v2_rows[1]["queue_area_s"].as_f64().unwrap() - 0.011).abs() < 1.0e-15);
}

fn assert_qec_native_dqc_public_semantics(
    source: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
    context: &str,
) -> SchedulerState {
    let public = crate::engine_v2::simulate_once(source.clone(), jobs.clone()).unwrap();
    let state = run_lowered_with_roundtrips(source, jobs);
    use crate::engine_v2::TraceSink;

    let public_rows = public
        .reservation_trace
        .iter()
        .filter(|row| row.stage == "DQC")
        .cloned()
        .enumerate()
        .map(|(commit, mut row)| {
            row.commit_idx = commit;
            serde_json::to_value(row).unwrap()
        })
        .collect::<Vec<_>>();
    let records = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .collect::<Vec<_>>();
    let v2_rows = records
        .iter()
        .enumerate()
        .map(|(commit, record)| {
            serde_json::to_value(record.to_native_row(commit as u64).unwrap()).unwrap()
        })
        .collect::<Vec<_>>();
    let stable_v2_rows = stable_dqc_identity_rows(&v2_rows);
    let stable_public_rows = stable_dqc_identity_rows(&public_rows);
    assert_eq!(stable_v2_rows, stable_public_rows, "{context}: stable rows");
    assert_eq!(
        dqc_row_digest(&stable_v2_rows),
        dqc_row_digest(&stable_public_rows),
        "{context}: stable digest"
    );
    for record in &records {
        assert_eq!(
            record.queue_area_ticks,
            record.wait_ticks().unwrap(),
            "{context}: exact v2 row queue area"
        );
    }
    assert_eq!(
        state.accounting.stage_count().get("DQC").copied(),
        public
            .stage_count
            .get("DQC")
            .copied()
            .and_then(|count| u64::try_from(count).ok()),
        "{context}: stage count"
    );
    let ticks_per_second = crate::engine_v2::TICKS_PER_SECOND as f64;
    assert!(
        (state.accounting.stage_service_ticks("DQC") as f64 / ticks_per_second
            - public
                .stage_service_time_s
                .get("DQC")
                .copied()
                .unwrap_or(0.0))
        .abs()
            < 1e-12,
        "{context}: service"
    );
    let trace_wait_ticks = records
        .iter()
        .map(|record| record.wait_ticks().unwrap())
        .sum::<i128>();
    assert_eq!(
        state.accounting.stage_wait_ticks("DQC"),
        trace_wait_ticks,
        "{context}: exact QEC-native wait"
    );
    let dqc_resources = records
        .iter()
        .map(|record| record.resource)
        .collect::<std::collections::BTreeSet<_>>();
    let v2_busy = dqc_resources
        .iter()
        .map(|resource| state.accounting.resource_busy_capacity_ticks(*resource))
        .sum::<u128>() as f64
        / ticks_per_second;
    let public_busy = public
        .device_busy_s
        .iter()
        .filter(|(resource, _)| resource.starts_with("DQC_") && !resource.starts_with("DQC_CTRL"))
        .map(|(_, busy)| *busy)
        .sum::<f64>();
    assert!((v2_busy - public_busy).abs() < 1e-12, "{context}: busy");
    let v2_queue_ticks = dqc_resources
        .iter()
        .map(|resource| state.accounting.queue_area_ticks(*resource))
        .sum::<i128>();
    assert_eq!(
        v2_queue_ticks, trace_wait_ticks,
        "{context}: exact QEC-native queue area"
    );
    state
}

#[test]
fn contended_multi_service_dqc_preserves_stable_identity_and_exact_qec_native_metrics() {
    for mode in [
        "monolithic_exclusive",
        "monolithic_cohort",
        "monolithic_multiprogramming",
        "partitioned_exclusive",
    ] {
        let mut source = protected_mode_config(mode);
        let mut jobs = vec![
            multi_dqc_protected_job(1, true),
            multi_dqc_protected_job(2, true),
        ];
        match mode {
            "monolithic_cohort" => {
                let mut third = multi_dqc_protected_job(3, true);
                third.arrive_time_s = 0.0005;
                jobs.push(third);
            }
            "monolithic_multiprogramming" => {
                for job in &mut jobs {
                    job.tasks[0].qubits = 80;
                    job.tasks[2].qubits = 80;
                }
            }
            "partitioned_exclusive" => {
                source.sim.dqc_partition_count = 1;
                source.sim.dqc_partition_qubits = 127;
            }
            _ => {}
        }
        assert_qec_native_dqc_public_semantics(&source, jobs, mode);
    }

    let mut replica_source = protected_mode_config("monolithic_exclusive");
    replica_source
        .graph
        .nodes
        .push(node("DQC_1", "DQC", 1, 0.0, 127));
    let replica_state = assert_qec_native_dqc_public_semantics(
        &replica_source,
        vec![
            multi_dqc_protected_job(1, true),
            multi_dqc_protected_job(2, true),
            multi_dqc_protected_job(3, true),
        ],
        "exclusive replicas",
    );
    use crate::engine_v2::TraceSink;
    let labels = replica_state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .map(|record| record.resource_label.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(labels, std::collections::BTreeSet::from(["DQC_0", "DQC_1"]));
}

#[test]
fn blocked_one_lane_controller_batch_preserves_complete_public_identity() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == "DQC_CTRL_0")
        .unwrap()
        .num_devices = 1;
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.0));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(2));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.005));
    let job = |job_id, stage: &str, duration| NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "blocked-controller-batch-parity".to_string(),
        tasks: vec![task!(
            stage,
            "DQC_CTRL_0",
            duration,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new(),
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let jobs = vec![
        job(1, "DQC_CTRL_READOUT", 0.010),
        job(2, "DQC_CTRL_STAGE", 0.100),
        job(3, "DQC_CTRL_STAGE", 0.100),
    ];
    let public = crate::engine_v2::simulate_once(source.clone(), jobs.clone()).unwrap();
    let state = run_lowered_with_roundtrips(&source, jobs);
    use crate::engine_v2::TraceSink;

    let public_rows = public
        .reservation_trace
        .iter()
        .filter(|row| row.stage == "DQC_BATCH")
        .cloned()
        .enumerate()
        .map(|(commit, mut row)| {
            row.commit_idx = commit;
            serde_json::to_value(row).unwrap()
        })
        .collect::<Vec<_>>();
    let v2_rows = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC_BATCH")
        .enumerate()
        .map(|(commit, record)| {
            serde_json::to_value(record.to_native_row(commit as u64).unwrap()).unwrap()
        })
        .collect::<Vec<_>>();

    assert_eq!(v2_rows, public_rows);
}

fn assert_complete_batch_public_parity(
    source: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
    context: &str,
) {
    let public = crate::engine_v2::simulate_once(source.clone(), jobs.clone()).unwrap();
    let state = run_lowered_with_roundtrips(source, jobs);
    use crate::engine_v2::TraceSink;

    let public_rows = public
        .reservation_trace
        .iter()
        .filter(|row| row.stage == "DQC_BATCH")
        .cloned()
        .enumerate()
        .map(|(commit, mut row)| {
            row.commit_idx = commit;
            serde_json::to_value(row).unwrap()
        })
        .collect::<Vec<_>>();
    let records = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC_BATCH")
        .collect::<Vec<_>>();
    let v2_rows = records
        .iter()
        .enumerate()
        .map(|(commit, record)| {
            serde_json::to_value(record.to_native_row(commit as u64).unwrap()).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(v2_rows, public_rows, "{context}: complete rows");
    assert_eq!(
        dqc_row_digest(&v2_rows),
        dqc_row_digest(&public_rows),
        "{context}: digest"
    );
    assert_eq!(
        state.accounting.batch_count().get("DQC_BATCH").copied(),
        public
            .batch_count
            .get("DQC_BATCH")
            .copied()
            .and_then(|count| u64::try_from(count).ok()),
        "{context}: batch count"
    );
    assert_eq!(
        state.accounting.stage_count().get("DQC_BATCH").copied(),
        public
            .stage_count
            .get("DQC_BATCH")
            .copied()
            .and_then(|count| u64::try_from(count).ok()),
        "{context}: stage count"
    );
    let ticks_per_second = crate::engine_v2::TICKS_PER_SECOND as f64;
    assert!(
        (state.accounting.stage_service_ticks("DQC_BATCH") as f64 / ticks_per_second
            - public
                .stage_service_time_s
                .get("DQC_BATCH")
                .copied()
                .unwrap_or(0.0))
        .abs()
            < 1e-12,
        "{context}: service"
    );
    assert!(
        (state.accounting.stage_wait_ticks("DQC_BATCH") as f64 / ticks_per_second
            - public
                .stage_wait_time_s
                .get("DQC_BATCH")
                .copied()
                .unwrap_or(0.0))
        .abs()
            < 1e-12,
        "{context}: wait"
    );
    let batch_resources = records
        .iter()
        .map(|record| record.resource)
        .collect::<std::collections::BTreeSet<_>>();
    let queue_area = batch_resources
        .iter()
        .map(|resource| state.accounting.queue_area_ticks(*resource))
        .sum::<i128>();
    assert_eq!(queue_area, 0, "{context}: queue area");
    let trace_busy = records
        .iter()
        .map(|record| record.busy_capacity_ticks().unwrap())
        .sum::<u128>();
    let expected_trace_busy = public
        .reservation_trace
        .iter()
        .filter(|row| row.stage == "DQC_BATCH")
        .map(|row| row.duration_s * row.demand)
        .sum::<f64>();
    assert!(
        (trace_busy as f64 / ticks_per_second - expected_trace_busy).abs() < 1e-12,
        "{context}: busy"
    );
    assert!(state.running.0.is_empty(), "{context}: residual running");
    assert_eq!(
        state.resources.allocation_count(),
        0,
        "{context}: allocations"
    );
}

#[test]
fn controller_batch_public_descriptor_matches_internal_at_every_formation_boundary() {
    let controller_job = |job_id, arrival, stage: &str, duration| NativeJobSpec {
        job_id,
        arrive_time_s: arrival,
        workload: "controller-batch-public-parity".to_string(),
        tasks: vec![task!(
            stage,
            "DQC_CTRL_0",
            duration,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new(),
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    for (context, timeout, size, overhead, jobs) in [
        (
            "capacity",
            1.0,
            2,
            0.005,
            vec![
                controller_job(1, 0.0, "DQC_CTRL_READOUT", 0.010),
                controller_job(2, 0.0, "DQC_CTRL_STAGE", 0.100),
                controller_job(3, 0.0, "DQC_CTRL_STAGE", 0.100),
            ],
        ),
        (
            "timeout",
            0.010,
            4,
            0.005,
            vec![
                controller_job(1, 0.0, "DQC_CTRL_READOUT", 0.020),
                controller_job(2, 0.0, "DQC_CTRL_STAGE", 0.100),
                controller_job(3, 0.0, "DQC_CTRL_STAGE", 0.100),
            ],
        ),
        (
            "blocked stale retry",
            0.0,
            2,
            0.005,
            vec![
                controller_job(1, 0.0, "DQC_CTRL_READOUT", 0.010),
                controller_job(2, 0.0, "DQC_CTRL_STAGE", 0.100),
                controller_job(3, 0.0, "DQC_CTRL_STAGE", 0.100),
            ],
        ),
        (
            "zero work and time",
            0.0,
            2,
            0.0,
            vec![
                controller_job(1, 0.0, "DQC_CTRL_READOUT", 0.001),
                controller_job(2, 0.0, "DQC_CTRL_STAGE", 0.0),
                controller_job(3, 0.0, "DQC_CTRL_STAGE", 0.0),
            ],
        ),
    ] {
        let mut source = config();
        source.policy.name = "timeout_batch".to_string();
        source
            .graph
            .nodes
            .iter_mut()
            .find(|node| node.id == "DQC_CTRL_0")
            .unwrap()
            .num_devices = 1;
        source
            .policy
            .params
            .insert("dqc_max_wait_s".to_string(), json!(timeout));
        source
            .policy
            .params
            .insert("dqc_max_batch_tasks".to_string(), json!(size));
        source
            .metadata
            .insert("dqc_subjob_overhead_s".to_string(), json!(overhead));
        assert_complete_batch_public_parity(&source, jobs, context);
    }
}

#[test]
fn blocked_controller_timeout_and_same_tick_arrival_never_schedule_the_past() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == "DQC_CTRL_0")
        .unwrap()
        .num_devices = 1;
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.010));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(3));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.001));
    let job = |job_id, arrival, stage: &str, duration| NativeJobSpec {
        job_id,
        arrive_time_s: arrival,
        workload: "controller-timeout-staleness".to_string(),
        tasks: vec![task!(
            stage,
            "DQC_CTRL_0",
            duration,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new(),
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };

    let state = run_lowered_with_roundtrips(
        &source,
        vec![
            job(1, 0.0, "DQC_CTRL_READOUT", 0.020),
            job(2, 0.0, "DQC_CTRL_STAGE", 0.100),
            job(3, 0.020, "DQC_CTRL_STAGE", 0.100),
        ],
    );
    use crate::engine_v2::TraceSink;
    let batch = state
        .trace
        .retained_records()
        .iter()
        .find(|record| record.stage == "DQC_BATCH")
        .unwrap();
    assert_eq!(batch.started_at.raw(), 20_000_000_000);
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
}

#[test]
fn protected_lifecycle_preserves_v1_public_summary_and_trace_vector() {
    let source = config();
    let mut job = protected_job(1, 0.0, 31, 0.001, 0.010);
    job.tasks.pop();
    let public = crate::engine_v2::simulate_once(source.clone(), vec![job.clone()]).unwrap();
    let state = run_lowered(&source, vec![job]);
    use crate::engine_v2::TraceSink;
    let records = state.trace.retained_records();

    assert_eq!(public.stage_count.get("DQC"), Some(&1));
    assert_eq!(state.accounting.stage_count().get("DQC"), Some(&1));
    assert_eq!(public.stage_service_time_s.get("DQC"), Some(&0.001));
    assert_eq!(state.accounting.stage_service_ticks("DQC"), 1_000_000_000);
    assert_eq!(public.stage_wait_time_s.get("DQC"), Some(&0.0));
    assert_eq!(state.accounting.stage_wait_ticks("DQC"), 0);
    assert_eq!(public.reservation_trace.len(), 1);
    assert_eq!(records.len(), 1);
    let public_row = &public.reservation_trace[0];
    let record = &records[0];
    assert_eq!(
        (
            public_row.job_id,
            public_row.stage.as_str(),
            public_row.start_s,
            public_row.done_s,
            public_row.wait_s,
            public_row.duration_s,
            public_row.demand,
            public_row.lane,
        ),
        (
            record.job.0,
            record.stage.as_str(),
            record.started_at.to_seconds(),
            record.completed_at.to_seconds(),
            record.wait_ticks().unwrap() as f64 / crate::engine_v2::TICKS_PER_SECOND as f64,
            record.service_ticks().unwrap() as f64 / crate::engine_v2::TICKS_PER_SECOND as f64,
            record.capacity_units as f64,
            usize::from(record.lane.unwrap_or(crate::engine_v2::LaneId(0)).0),
        )
    );
    assert!(!state.accounting.stage_count().contains_key("DQC_ACQUIRE"));
    assert!(!state.accounting.stage_count().contains_key("DQC_RELEASE"));
}
