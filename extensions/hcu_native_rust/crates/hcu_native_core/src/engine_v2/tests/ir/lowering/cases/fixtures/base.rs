use super::*;

pub(in super::super) fn map(entries: &[(&str, Value)]) -> HashMap<String, Value> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect()
}

pub(in super::super) fn node(
    id: &str,
    base: &str,
    devices: usize,
    memory_gb: f64,
    qubits: i64,
) -> NativeNodeSpec {
    NativeNodeSpec {
        id: id.to_string(),
        base: base.to_string(),
        num_devices: devices,
        memory_gb,
        qubits,
    }
}

pub(in super::super) fn config() -> NativeConfig {
    NativeConfig {
        schema_version: 7,
        graph: NativeGraphSpec {
            nodes: vec![
                node("CPU_0", "CPU", 4, 64.0, 0),
                node("DQC_0", "DQC", 1, 0.0, 127),
                node("DQC_CTRL_0", "DQC_CTRL", 2, 8.0, 0),
                node("GPU_0", "GPU", 2, 80.0, 0),
            ],
            edges: vec![
                NativeEdgeSpec {
                    src: "CPU_0".to_string(),
                    dst: "DQC_CTRL_0".to_string(),
                    latency_s: 3.5e-6,
                    bandwidth_bps: 50_000_000_000.0,
                },
                NativeEdgeSpec {
                    src: "DQC_CTRL_0".to_string(),
                    dst: "DQC_0".to_string(),
                    latency_s: 1.25e-6,
                    bandwidth_bps: 8_000_000_000.0,
                },
            ],
        },
        sim: NativeSimConfig {
            horizon_s: 10.0,
            seed: 91,
            dqc_allocation_mode: "monolithic_cohort".to_string(),
            dqc_partition_count: 1,
            dqc_partition_qubits: 0,
        },
        policy: NativePolicyConfig {
            name: "fifo".to_string(),
            params: map(&[
                ("batch_size", json!(8)),
                ("nested", json!({"b": 2, "a": 1})),
            ]),
        },
        runtime: NativeRuntimeConfig::default(),
        metadata: map(&[("experiment", json!("lowering")), ("revision", json!(3))]),
    }
}

pub(in super::super) fn four_stage_job(job_id: i64, arrival_s: f64) -> NativeJobSpec {
    NativeJobSpec {
        job_id,
        arrive_time_s: arrival_s,
        workload: "vqe".to_string(),
        tasks: vec![
            task!(
                "PRE",
                "CPU_0",
                2.0e-3,
                1.25,
                0,
                11,
                1,
                3,
                map(&[
                    ("ordinal", json!(0)),
                    ("nested", json!({"z": [1, 2], "a": true})),
                ]),
            ),
            task!(
                "DQC_CTRL_STAGE",
                "DQC_CTRL_0",
                4.0e-6,
                0.5,
                0,
                22,
                11,
                2,
                map(&[("dqc_total_shots", json!(12)), ("control", json!("batch"))]),
            ),
            task!(
                "DQC",
                "DQC_0",
                9.0e-4,
                0.0,
                31,
                0,
                12,
                6,
                map(&[("qec_rounds", json!(19)), ("qec_enabled", json!(true))]),
            ),
            task!(
                "POST",
                "GPU_0",
                7.0e-3,
                3.5,
                0,
                33,
                4,
                4,
                map(&[("ordinal", json!(3))]),
            ),
        ],
        meta: map(&[
            ("owner", json!("science")),
            ("dqc_pub_count", json!(3)),
            ("dqc_shots_per_pub", json!(4)),
            ("nested", json!({"beta": 2, "alpha": ["x", "y"]})),
        ]),
        quality_load_shedding: None,
    }
}

pub(in super::super) fn planning_bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

pub(in super::super) fn planning_job(
    job_id: i64,
    arrival_s: f64,
    num_circuits: u64,
    shots: u64,
    circuit_len_us: f64,
) -> NativeJobSpec {
    let mut job = four_stage_job(job_id, arrival_s);
    job.meta.extend(map(&[
        ("pipeline", json!(["PRE", "DQC", "POST"])),
        ("planning_num_circuits", json!(num_circuits)),
        ("planning_shots", json!(shots)),
        (
            "planning_circuit_len_us_f64_bits",
            json!(planning_bits(circuit_len_us)),
        ),
        (
            "planning_per_circuit_overhead_us_f64_bits",
            json!(planning_bits(0.0)),
        ),
        (
            "planning_per_shot_overhead_us_f64_bits",
            json!(planning_bits(0.0)),
        ),
    ]));
    job
}

pub(in super::super) fn planning_config() -> NativeConfig {
    let subjob_overhead_s = 0.05_f64;
    let max_batch_pred_time_s = 1.0_f64;
    let facts = [
        (1_i64, 2_u64, 1_u64, 150_000.0_f64),
        (2_i64, 1_u64, 1_u64, 100_000.0_f64),
        (3_i64, 3_u64, 1_u64, 70_000.0_f64),
    ];
    let job_facts = facts
        .into_iter()
        .map(|(job_id, num_circuits, shots, circuit_len_us)| {
            let execution_count = num_circuits * shots;
            let predicted_work_s = execution_count as f64 * (circuit_len_us * 1.0e-6);
            json!({
                "job_id": job_id,
                "num_circuits": num_circuits,
                "shots": shots,
                "circuit_len_us_f64_bits": planning_bits(circuit_len_us),
                "per_circuit_overhead_us_f64_bits": planning_bits(0.0),
                "per_shot_overhead_us_f64_bits": planning_bits(0.0),
                "execution_count": execution_count,
                "predicted_work_s_f64_bits": planning_bits(predicted_work_s),
            })
        })
        .collect::<Vec<_>>();
    let mut source = serde_json::to_value(config()).unwrap();
    source["runtime"]["planning"] = json!({
        "enabled": true,
        "rule": "spt",
        "max_tasks": 2,
        "max_total_exec": 3,
        "max_batch_pred_time_s": max_batch_pred_time_s,
        "manifest": {
            "schema_version": 1,
            "source_job_ids": [1, 2, 3],
            "job_facts": job_facts,
            "batches": [[1, 2], [3]],
            "batch_order": [1, 0],
            "rule": "spt",
            "max_tasks": 2,
            "max_total_exec": 3,
            "max_batch_pred_time_s_f64_bits": planning_bits(max_batch_pred_time_s),
            "subjob_overhead_s_f64_bits": planning_bits(subjob_overhead_s),
            "rep_delay_us_f64_bits": planning_bits(0.0),
        }
    });
    source["metadata"]["dqc_model"] = json!({
        "subjob_overhead_s": subjob_overhead_s,
        "rep_delay_us": 0.0,
    });
    source["metadata"]["dqc_subjob_overhead_s"] = json!(subjob_overhead_s);
    serde_json::from_value(source).unwrap()
}

pub(in super::super) fn tied_planning_config() -> NativeConfig {
    let facts = [
        (1_i64, 125_000.0_f64),
        (2_i64, 125_000.0_f64),
        (9_i64, 250_000.0_f64),
    ];
    let job_facts = facts
        .into_iter()
        .map(|(job_id, circuit_len_us)| {
            json!({
                "job_id": job_id,
                "num_circuits": 1,
                "shots": 1,
                "circuit_len_us_f64_bits": planning_bits(circuit_len_us),
                "per_circuit_overhead_us_f64_bits": planning_bits(0.0),
                "per_shot_overhead_us_f64_bits": planning_bits(0.0),
                "execution_count": 1,
                "predicted_work_s_f64_bits": planning_bits(circuit_len_us * 1.0e-6),
            })
        })
        .collect::<Vec<_>>();
    let mut source = serde_json::to_value(config()).unwrap();
    source["runtime"]["planning"] = json!({
        "enabled": true,
        "rule": "spt",
        "max_tasks": 2,
        "max_total_exec": 2,
        "max_batch_pred_time_s": 0.25,
        "manifest": {
            "schema_version": 1,
            "source_job_ids": [1, 2, 9],
            "job_facts": job_facts,
            "batches": [[9], [1, 2]],
            "batch_order": [1, 0],
            "rule": "spt",
            "max_tasks": 2,
            "max_total_exec": 2,
            "max_batch_pred_time_s_f64_bits": planning_bits(0.25),
            "subjob_overhead_s_f64_bits": planning_bits(0.0),
            "rep_delay_us_f64_bits": planning_bits(0.0),
        }
    });
    source["metadata"]["dqc_model"] = json!({
        "subjob_overhead_s": 0.0,
        "rep_delay_us": 0.0,
    });
    source["metadata"]["dqc_subjob_overhead_s"] = json!(0.0);
    serde_json::from_value(source).unwrap()
}
