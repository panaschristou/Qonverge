use super::*;

pub(in super::super) fn multiplier_only_cutting_config() -> NativeConfig {
    let mut config = config();
    for node in &mut config.graph.nodes {
        node.id = node.base.clone();
    }
    for edge in &mut config.graph.edges {
        edge.src = edge.src.trim_end_matches("_0").to_string();
        edge.dst = edge.dst.trim_end_matches("_0").to_string();
    }
    config.graph.edges.push(NativeEdgeSpec {
        src: "DQC_CTRL".to_string(),
        dst: "GPU".to_string(),
        latency_s: 2.0e-6,
        bandwidth_bps: 25_000_000_000.0,
    });
    config.graph.edges.push(NativeEdgeSpec {
        src: "DQC_CTRL".to_string(),
        dst: "CPU".to_string(),
        latency_s: 3.5e-6,
        bandwidth_bps: 50_000_000_000.0,
    });
    config.runtime.cutting.enabled = true;
    config.runtime.cutting.variant = "wire_cutting_qpd".to_string();
    config.runtime.cutting.optimizer_device = "CPU".to_string();
    config.runtime.cutting.reconstruction_device = "GPU".to_string();
    config.runtime.cutting.precompute_once = true;
    config.runtime.cutting.execution_model = "exact_qpd".to_string();
    config.runtime.cutting.scheduling_mode = "multiplier_only".to_string();
    config
}

pub(in super::super) fn fragmented_cutting_config() -> NativeConfig {
    let mut config = multiplier_only_cutting_config();
    config.runtime.cutting.scheduling_mode = "fragmented".to_string();
    config
}

pub(in super::super) fn spawn_child_jobs_cutting_config() -> NativeConfig {
    let mut config = multiplier_only_cutting_config();
    config.runtime.cutting.scheduling_mode = "spawn_child_jobs".to_string();
    config
}

pub(in super::super) fn raw_cutting_job(job_id: i64) -> RawJobSpec {
    serde_json::from_value(json!({
        "job_id": job_id,
        "workload": "cut-vqe",
        "pipeline": [
            "PRE",
            "SEND_DQC",
            "DQC_CTRL_STAGE",
            "DQC",
            "DQC_CTRL_READOUT",
            "RECV_DQC",
            "POST"
        ],
        "dqc_depth": 1200,
        "dqc_logical_qubits": 32,
        "dqc_num_circuits": 2,
        "dqc_shots": 100,
        "dqc_in_bytes": 4096,
        "dqc_out_bytes": 2048,
        "classical_mem_gb": 1.0
    }))
    .unwrap()
}

pub(in super::super) fn quality_runtime_authority() -> Value {
    json!({
        "enabled": true,
        "p1": 0.01,
        "threshold": 0.9,
        "mode": "load_shedding",
        "target_confidence": 0.75,
        "reference_threshold": 0.9,
        "reference_multiplier": 4.0,
        "max_relative_amplification": 3.0,
        "size_penalty_alpha": 0.5555555555555556,
        "time_advantage_factor": 1.0,
        "max_dqc_logical_qubits": 64,
        "max_dqc_shots": 500,
        "max_dqc_circuits": 64,
    })
}

pub(in super::super) fn quality_config() -> NativeConfig {
    let mut config = config();
    config.graph.nodes.extend([
        node("QA_0", "QA", 1, 0.0, 256),
        node("QA_CTRL_0", "QA_CTRL", 2, 8.0, 0),
    ]);
    config.graph.edges.extend([
        NativeEdgeSpec {
            src: "CPU_0".to_string(),
            dst: "QA_CTRL_0".to_string(),
            latency_s: 2.0e-6,
            bandwidth_bps: 10_000_000_000.0,
        },
        NativeEdgeSpec {
            src: "QA_CTRL_0".to_string(),
            dst: "CPU_0".to_string(),
            latency_s: 2.0e-6,
            bandwidth_bps: 10_000_000_000.0,
        },
    ]);
    let mut value = serde_json::to_value(config).unwrap();
    value["runtime"]["quality"] = quality_runtime_authority();
    serde_json::from_value(value).unwrap()
}

pub(in super::super) fn quality_load_shedding_job(job_id: i64) -> NativeJobSpec {
    let task = |stage: &str,
                device: &str,
                duration_s: f64,
                qubits: i64,
                payload_bytes: i64,
                meta: Value| {
        json!({
            "stage": stage,
            "device": device,
            "duration_s": duration_s,
            "mem_gb": 0.0,
            "qubits": qubits,
            "payload_bytes": payload_bytes,
            "stage_id": 0,
            "device_base_id": 0,
            "meta": meta,
        })
    };
    let tasks = vec![
        task("PRE", "CPU_0", 0.001, 0, 0, json!({"bind_base": "CPU"})),
        task(
            "SEND_QA",
            "CPU_0",
            0.0,
            0,
            100,
            json!({
                "bind_base": "CPU",
                "route_src": "CPU_0",
                "route_dst": "QA_CTRL_0",
                "route_mode": "shortest_path_latency",
            }),
        ),
        task(
            "QA_CTRL_PROGRAM",
            "QA_CTRL_0",
            0.002,
            0,
            0,
            json!({"bind_base": "QA_CTRL"}),
        ),
        task("QA", "QA_0", 0.003, 128, 0, json!({"bind_base": "QA"})),
        task(
            "QA_CTRL_READOUT",
            "QA_CTRL_0",
            0.004,
            0,
            0,
            json!({"bind_base": "QA_CTRL"}),
        ),
        task(
            "RECV_QA",
            "CPU_0",
            0.0,
            0,
            200,
            json!({
                "bind_base": "CPU",
                "route_src": "QA_CTRL_0",
                "route_dst": "CPU_0",
                "route_mode": "shortest_path_latency",
            }),
        ),
        task(
            "TRANSFORM",
            "CPU_0",
            0.005,
            0,
            0,
            json!({"bind_base": "CPU"}),
        ),
        task(
            "SEND_DQC",
            "CPU_0",
            0.0,
            0,
            300,
            json!({
                "bind_base": "CPU",
                "route_src": "CPU_0",
                "route_dst": "DQC_CTRL_0",
                "route_mode": "shortest_path_latency",
            }),
        ),
        task(
            "DQC_CTRL_STAGE",
            "DQC_CTRL_0",
            0.006,
            0,
            0,
            json!({"bind_base": "DQC_CTRL"}),
        ),
        task("DQC", "DQC_0", 0.007, 64, 0, json!({"bind_base": "DQC"})),
    ];
    let generated_tasks = (2..6)
        .zip([0.011, 0.012, 0.013, 0.014])
        .map(|(index, duration)| {
            let mut generated = tasks[index].clone();
            generated["duration_s"] = json!(duration);
            generated
        })
        .collect::<Vec<_>>();
    serde_json::from_value(json!({
        "job_id": job_id,
        "arrive_time_s": 0.0,
        "workload": "quality-load-shedding",
        "tasks": tasks,
        "meta": {
            "qa_success_p_source": "job_metadata",
            "qa_success_p": 0.5,
            "qa_shots": 1,
            "qa_baseline_shots": 1,
            "qa_logical_qubits": 128,
            "dqc_logical_qubits": 64,
            "dqc_shots": 500,
            "dqc_num_circuits": 64,
        },
        "quality_load_shedding": {
            "schema_version": 1,
            "formula_id": "hybridqc.post_qa_load_shedding",
            "formula_version": 1,
            "qa_source_task_ordinals": [2, 3, 4, 5],
            "dqc_source_task_ordinals": [7, 8, 9],
            "first_pending_pre_dqc_probe_ordinal": null,
            "generated_tasks": generated_tasks,
            "raw_facts": {
                "qa_success_p_source": "job_metadata",
                "qa_success_p_raw": 0.5,
                "target_confidence_raw": 0.75,
                "reference_threshold": 0.9,
                "reference_multiplier": 4.0,
                "max_relative_amplification": 3.0,
                "size_penalty_alpha": 0.5555555555555556,
                "time_advantage_factor_f64_bits": "3ff0000000000000",
                "max_dqc_logical_qubits": 64,
                "max_dqc_shots": 500,
                "max_dqc_circuits": 64,
                "qa_shots": 1,
                "qa_baseline_shots": 1,
                "qa_logical_qubits": 128,
                "dqc_logical_qubits": 64,
                "dqc_shots": 500,
                "dqc_num_circuits": 64,
            },
            "derived_facts": {
                "qa_success_p_clamped": 0.5,
                "target_confidence_clamped": 0.75,
                "dqc_qubit_term": 1.0,
                "dqc_shot_term": 0.0,
                "dqc_circuit_term": 0.0,
                "qa_qubit_term": 0.0,
                "weighted_size_term": 0.45,
                "size_penalty": 1.25,
                "required_reads": 2,
                "penalized_target_reads": 3,
                "current_reads": 1,
                "extra_reads": 2,
                "relative_amplification": 3.0,
                "dqc_logical_qubits_gate_exceeded": false,
                "dqc_shots_gate_exceeded": false,
                "dqc_circuits_gate_exceeded": false,
                "size_gate_exceeded": false,
                "relative_amplification_gate_exceeded": false,
            },
        },
    }))
    .unwrap()
}

pub(in super::super) fn quality_qem_config() -> NativeConfig {
    let mut config = quality_config();
    config.runtime.qem.enabled = true;
    config.runtime.qem.calibrate_once = true;
    config.runtime.qem.calibration_failure_rate = 0.2;
    config.runtime.qem.execution_multiplier = 1.0;
    config.runtime.qem.sample_overhead = 1.0;
    config.runtime.qem.variance_overhead = 1.0;
    config.runtime.qem.measurement_channel_factor = 1.0;
    config.runtime.qem.crosstalk_factor = 1.0;
    config
}

pub(in super::super) fn quality_with_qem_job(job_id: i64) -> NativeJobSpec {
    let mut job = serde_json::to_value(quality_load_shedding_job(job_id)).unwrap();
    let tasks = job["tasks"].as_array_mut().unwrap();
    tasks.splice(
        7..7,
        [
            json!({
                "stage": "QEM_CALIBRATE",
                "device": "CPU_0",
                "duration_s": 0.004,
                "mem_gb": 0.0,
                "qubits": 0,
                "payload_bytes": 0,
                "stage_id": 0,
                "device_base_id": 0,
                "meta": {"bind_base": "CPU"},
            }),
            json!({
                "stage": "QEM_CALIB_TX",
                "device": "CPU_0",
                "duration_s": 0.0,
                "mem_gb": 0.0,
                "qubits": 0,
                "payload_bytes": 512,
                "stage_id": 0,
                "device_base_id": 0,
                "meta": {
                    "bind_base": "CPU",
                    "route_src": "CPU_0",
                    "route_dst": "DQC_CTRL_0",
                    "route_mode": "shortest_path_latency",
                },
            }),
        ],
    );
    tasks.push(json!({
        "stage": "QEM_APPLY",
        "device": "GPU_0",
        "duration_s": 0.003,
        "mem_gb": 0.0,
        "qubits": 0,
        "payload_bytes": 0,
        "stage_id": 0,
        "device_base_id": 0,
        "meta": {"bind_base": "GPU"},
    }));
    job["quality_load_shedding"]["dqc_source_task_ordinals"] = json!([9, 10, 11]);
    job["quality_load_shedding"]["first_pending_pre_dqc_probe_ordinal"] = json!(7);
    serde_json::from_value(job).unwrap()
}

pub(in super::super) fn zero_extra_quality_job(job_id: i64) -> NativeJobSpec {
    let mut job = serde_json::to_value(quality_load_shedding_job(job_id)).unwrap();
    let quality = &mut job["quality_load_shedding"];
    quality["generated_tasks"] = json!([]);
    quality["raw_facts"]["target_confidence_raw"] = json!(0.5);
    quality["raw_facts"]["size_penalty_alpha"] = json!(0.0);
    let derived = &mut quality["derived_facts"];
    derived["target_confidence_clamped"] = json!(0.5);
    derived["size_penalty"] = json!(1.0);
    derived["required_reads"] = json!(1);
    derived["penalized_target_reads"] = json!(1);
    derived["extra_reads"] = json!(0);
    derived["relative_amplification"] = json!(1.0);
    serde_json::from_value(job).unwrap()
}

pub(in super::super) fn exact_metadata_quality_job(job_id: i64) -> NativeJobSpec {
    let mut job = serde_json::to_value(quality_load_shedding_job(job_id)).unwrap();
    for (generated_index, source_index) in (2..6).enumerate() {
        let source_meta = job["tasks"][source_index]["meta"].as_object_mut().unwrap();
        source_meta.insert("bind_exact_device".to_string(), json!(true));
        source_meta.insert("qa_shots".to_string(), json!(17));
        source_meta.insert("custom_authority".to_string(), json!({"lane": 2}));
        job["quality_load_shedding"]["generated_tasks"][generated_index]["meta"] =
            job["tasks"][source_index]["meta"].clone();
    }
    serde_json::from_value(job).unwrap()
}

pub(in super::super) fn probe_and_continuation_quality_job(job_id: i64) -> NativeJobSpec {
    let mut job = serde_json::to_value(quality_load_shedding_job(job_id)).unwrap();
    let tasks = job["tasks"].as_array_mut().unwrap();
    tasks.splice(
        7..7,
        [
            ("COMPILATION_ANALYZE", 0.0055),
            ("COMPILATION_ROUTE", 0.0015),
            ("COMPILATION_IR_TX", 0.0025),
        ]
        .map(|(stage, duration_s)| {
            json!({
                "stage": stage,
                "device": "CPU_0",
                "duration_s": duration_s,
                "mem_gb": 0.0,
                "qubits": 0,
                "payload_bytes": 0,
                "stage_id": 0,
                "device_base_id": 0,
                "meta": {"bind_base": "CPU"},
            })
        }),
    );
    tasks.push(json!({
        "stage": "POST",
        "device": "GPU_0",
        "duration_s": 0.008,
        "mem_gb": 0.0,
        "qubits": 0,
        "payload_bytes": 0,
        "stage_id": 0,
        "device_base_id": 0,
        "meta": {"bind_base": "GPU"},
    }));
    job["quality_load_shedding"]["dqc_source_task_ordinals"] = json!([10, 11, 12]);
    job["quality_load_shedding"]["first_pending_pre_dqc_probe_ordinal"] = json!(7);
    serde_json::from_value(job).unwrap()
}
