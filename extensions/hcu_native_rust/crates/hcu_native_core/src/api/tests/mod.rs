use super::jobs::ceil_quality;
use super::*;

fn quality_job_json() -> serde_json::Value {
    let stage = |name: &str, device: &str| {
        let meta = if name == "RECV_QA" {
            serde_json::json!({
                "bind_base": "CPU", "route_src": "QA", "route_dst": "CPU",
                "route_mode": "shortest_path_latency"
            })
        } else {
            serde_json::json!({"bind_base": device})
        };
        serde_json::json!({
            "stage": name, "device": device, "duration_s": 1.0,
            "mem_gb": 0.0, "qubits": if name == "QA" { 128 } else { 0 },
            "payload_bytes": 0, "stage_id": 1, "device_base_id": 1,
            "meta": meta
        })
    };
    let tasks = "PRE SEND_QA QA_CTRL_PROGRAM QA QA_CTRL_READOUT RECV_QA MID TRANSFORM SEND_DQC DQC_CTRL_STAGE DQC"
        .split_whitespace()
        .map(|name| {
            let device = match name {
                "QA_CTRL_PROGRAM" | "QA" | "QA_CTRL_READOUT" => "QA",
                "DQC_CTRL_STAGE" | "DQC" => "DQC",
                _ => "CPU",
            };
            stage(name, device)
        })
        .collect::<Vec<_>>();
    let generated = (2..6).map(|index| tasks[index].clone()).collect::<Vec<_>>();
    serde_json::json!({
        "job_id": 7, "arrive_time_s": 0.0, "workload": "generic",
        "tasks": tasks,
        "meta": {
            "qa_success_p_source": "job_metadata", "qa_success_p": 0.5,
            "qa_shots": 1, "qa_baseline_shots": 1, "qa_logical_qubits": 128,
            "dqc_logical_qubits": 64, "dqc_shots": 500, "dqc_num_circuits": 64
        },
        "quality_load_shedding": {
            "schema_version": 1, "formula_id": "hybridqc.post_qa_load_shedding",
            "formula_version": 1, "qa_source_task_ordinals": [2, 3, 4, 5],
            "dqc_source_task_ordinals": [8, 9, 10],
            "first_pending_pre_dqc_probe_ordinal": null,
            "generated_tasks": generated,
            "raw_facts": {
                "qa_success_p_source": "job_metadata", "qa_success_p_raw": 0.5,
                "target_confidence_raw": 0.75, "reference_threshold": 0.9,
                "reference_multiplier": 4.0, "max_relative_amplification": 3.0,
                "size_penalty_alpha": 0.5555555555555556,
                "time_advantage_factor_f64_bits": "3ff0000000000000",
                "max_dqc_logical_qubits": 64, "max_dqc_shots": 500,
                "max_dqc_circuits": 64, "qa_shots": 1, "qa_baseline_shots": 1,
                "qa_logical_qubits": 128, "dqc_logical_qubits": 64,
                "dqc_shots": 500, "dqc_num_circuits": 64
            },
            "derived_facts": {
                "qa_success_p_clamped": 0.5, "target_confidence_clamped": 0.75,
                "dqc_qubit_term": 1.0, "dqc_shot_term": 0.0,
                "dqc_circuit_term": 0.0, "qa_qubit_term": 0.0,
                "weighted_size_term": 0.45, "size_penalty": 1.25,
                "required_reads": 2, "penalized_target_reads": 3,
                "current_reads": 1, "extra_reads": 2,
                "relative_amplification": 3.0,
                "dqc_logical_qubits_gate_exceeded": false,
                "dqc_shots_gate_exceeded": false,
                "dqc_circuits_gate_exceeded": false, "size_gate_exceeded": false,
                "relative_amplification_gate_exceeded": false
            }
        }
    })
}

#[test]
fn scheduler_config_defaults_to_microstep() {
    let scheduler: NativeSchedulerConfig = serde_json::from_str("{}").unwrap();

    assert_eq!(scheduler.execution, "microstep");
    assert!(!scheduler.parallel_domains);
}

#[test]
fn scheduler_config_deserializes_microstep_selection() {
    let scheduler: NativeSchedulerConfig = serde_json::from_str(
        r#"{
                "execution": "microstep",
                "parallel_domains": true
            }"#,
    )
    .unwrap();

    assert_eq!(scheduler.execution, "microstep");
    assert!(scheduler.parallel_domains);
}

#[test]
fn runtime_config_defaults_scheduler_when_field_is_omitted() {
    let runtime: NativeRuntimeConfig = serde_json::from_str("{}").unwrap();

    assert_eq!(runtime.scheduler, NativeSchedulerConfig::default());
}

#[test]
fn runtime_config_defaults_planning_to_python_wire_contract() {
    let runtime: NativeRuntimeConfig = serde_json::from_str("{}").unwrap();

    assert!(!runtime.planning.enabled);
    assert_eq!(runtime.planning.rule, "spt");
    assert_eq!(runtime.planning.max_tasks, 32);
    assert_eq!(runtime.planning.max_total_exec, 2_000_000);
    assert_eq!(runtime.planning.max_batch_pred_time_s, 6.0);
    assert!(runtime.planning.manifest.is_none());

    let enabled: NativeRuntimeConfig =
        serde_json::from_value(serde_json::json!({"planning": {"enabled": true}})).unwrap();
    assert!(enabled.planning.enabled);
    assert_eq!(enabled.planning.rule, "spt");
    assert_eq!(enabled.planning.max_tasks, 32);
    assert_eq!(enabled.planning.max_total_exec, 2_000_000);
    assert_eq!(enabled.planning.max_batch_pred_time_s, 6.0);
}

#[test]
fn quality_config_round_trips_complete_load_shedding_authority() {
    let quality = serde_json::json!({
        "enabled": true,
        "p1": 0.2,
        "threshold": 0.8,
        "mode": "load_shedding",
        "target_confidence": 0.75,
        "reference_threshold": 0.9,
        "reference_multiplier": 4.0,
        "max_relative_amplification": 3.0,
        "size_penalty_alpha": 0.5555555555555556,
        "time_advantage_factor": 1.25,
        "max_dqc_logical_qubits": 64,
        "max_dqc_shots": 500,
        "max_dqc_circuits": 64
    });
    let runtime: NativeRuntimeConfig =
        serde_json::from_value(serde_json::json!({"quality": quality.clone()})).unwrap();

    assert_eq!(serde_json::to_value(runtime).unwrap()["quality"], quality);
}

#[test]
fn quality_config_rejects_unknown_authority_fields() {
    let runtime = serde_json::from_value::<NativeRuntimeConfig>(serde_json::json!({
        "quality": {"surprise": 1}
    }));

    assert!(runtime.is_err());
}

#[test]
fn summary_scheduler_diagnostics_are_additive_and_default_to_production() {
    let mut value = serde_json::to_value(NativeSummary::default()).unwrap();
    value
        .as_object_mut()
        .unwrap()
        .remove("scheduler_diagnostics");

    let defaulted: NativeSummary = serde_json::from_value(value).unwrap();
    assert_eq!(defaulted.scheduler_diagnostics.engine, "v2");
    assert_eq!(defaulted.scheduler_diagnostics.execution, "microstep");

    let diagnostics: NativeSchedulerDiagnostics = serde_json::from_value(serde_json::json!({
        "engine": "v2",
        "execution": "microstep",
        "explicit_kernel_steps": 2,
        "explicit_kernel_steps": 8
    }))
    .unwrap();
    assert_eq!(diagnostics.explicit_kernel_steps, 8);
    assert_eq!(diagnostics.execution, "microstep");
}

#[test]
fn quality_contract_round_trips_and_uses_ceiling_at_half() {
    let job: NativeJobSpec = serde_json::from_value(quality_job_json()).unwrap();
    let contract = job.quality_load_shedding.as_ref().unwrap();
    assert_eq!(contract.derived_facts.penalized_target_reads, 3);
    assert!(!contract.derived_facts.size_gate_exceeded);
    assert!(!contract.derived_facts.relative_amplification_gate_exceeded);
    assert_eq!(serde_json::to_value(&job).unwrap(), quality_job_json());
}

#[test]
fn quality_contract_rejects_malformed_derived_and_generated_facts() {
    let names = quality_job_json()["quality_load_shedding"]["derived_facts"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    for name in names {
        let mut malformed = quality_job_json();
        let actual = &malformed["quality_load_shedding"]["derived_facts"][&name];
        let replacement = if let Some(value) = actual.as_bool() {
            serde_json::json!(!value)
        } else if let Some(value) = actual.as_i64() {
            serde_json::json!(value + 1)
        } else {
            serde_json::json!(actual.as_f64().unwrap() + 0.25)
        };
        malformed["quality_load_shedding"]["derived_facts"][&name] = replacement;
        assert!(
            serde_json::from_value::<NativeJobSpec>(malformed).is_err(),
            "{name}"
        );
    }

    let mut missing = quality_job_json();
    missing["quality_load_shedding"]["generated_tasks"] = serde_json::json!([]);
    assert!(serde_json::from_value::<NativeJobSpec>(missing).is_err());

    let mut unknown = quality_job_json();
    unknown["quality_load_shedding"]["raw_facts"]["surprise"] = serde_json::json!(1);
    assert!(serde_json::from_value::<NativeJobSpec>(unknown).is_err());

    let mut generated_unknown = quality_job_json();
    generated_unknown["quality_load_shedding"]["generated_tasks"][0]["surprise"] =
        serde_json::json!(1);
    assert!(serde_json::from_value::<NativeJobSpec>(generated_unknown).is_err());

    for (field, value) in [
        ("stage_id", serde_json::json!(1_i64 << 31)),
        ("mem_gb", serde_json::json!(-0.0)),
        ("device", serde_json::json!("other")),
    ] {
        let mut malformed = quality_job_json();
        malformed["quality_load_shedding"]["generated_tasks"][0][field] = value;
        assert!(
            serde_json::from_value::<NativeJobSpec>(malformed).is_err(),
            "{field}"
        );
    }

    for (index, meta) in [
        (0, serde_json::json!({"bind_base": "QA", "route_src": null})),
        (0, serde_json::json!({"bind_base": "QA", "route_src": "QA"})),
        (
            3,
            serde_json::json!({"bind_base": "CPU", "route_src": "QA", "route_dst": "CPU"}),
        ),
    ] {
        let mut malformed = quality_job_json();
        let source_ordinal = malformed["quality_load_shedding"]["qa_source_task_ordinals"][index]
            .as_u64()
            .unwrap() as usize;
        malformed["tasks"][source_ordinal]["meta"] = meta.clone();
        malformed["quality_load_shedding"]["generated_tasks"][index]["meta"] = meta;
        let error = serde_json::from_value::<NativeJobSpec>(malformed).unwrap_err();
        assert!(
            error.to_string().contains("route"),
            "generated route mutation {index}: {error}"
        );
    }
}

#[test]
fn quality_contract_intrinsically_rejects_bad_ordinal_and_probe_shapes() {
    for (field, value) in [
        ("qa_source_task_ordinals", serde_json::json!([2, 2, 4, 5])),
        ("qa_source_task_ordinals", serde_json::json!([2, 3, 5, 6])),
        ("qa_source_task_ordinals", serde_json::json!([2, 3, 4, 99])),
        ("dqc_source_task_ordinals", serde_json::json!([10, 9, 8])),
        ("first_pending_pre_dqc_probe_ordinal", serde_json::json!(2)),
    ] {
        let mut contract = quality_job_json()["quality_load_shedding"].clone();
        contract[field] = value;
        assert!(
            serde_json::from_value::<NativeQualityLoadSheddingContract>(contract).is_err(),
            "{field}"
        );
    }
}

#[test]
fn quality_job_requires_canonical_sources_and_first_probe() {
    let mut later_qa = quality_job_json();
    let qa = later_qa["tasks"].as_array().unwrap()[2..6].to_vec();
    later_qa["tasks"].as_array_mut().unwrap().splice(8..8, qa);
    later_qa["quality_load_shedding"]["qa_source_task_ordinals"] =
        serde_json::json!([8, 9, 10, 11]);
    later_qa["quality_load_shedding"]["dqc_source_task_ordinals"] = serde_json::json!([12, 13, 14]);
    assert!(serde_json::from_value::<NativeJobSpec>(later_qa).is_err());

    let mut later_dqc = quality_job_json();
    let dqc = later_dqc["tasks"].as_array().unwrap()[8..11].to_vec();
    later_dqc["tasks"].as_array_mut().unwrap().splice(8..8, dqc);
    later_dqc["quality_load_shedding"]["dqc_source_task_ordinals"] =
        serde_json::json!([11, 12, 13]);
    assert!(serde_json::from_value::<NativeJobSpec>(later_dqc).is_err());

    let mut later_probe = quality_job_json();
    let mut probe = later_probe["tasks"][6].clone();
    probe["stage"] = serde_json::json!("COMPILATION_ANALYZE");
    later_probe["tasks"]
        .as_array_mut()
        .unwrap()
        .splice(8..8, [probe.clone(), probe]);
    later_probe["quality_load_shedding"]["dqc_source_task_ordinals"] =
        serde_json::json!([10, 11, 12]);
    later_probe["quality_load_shedding"]["first_pending_pre_dqc_probe_ordinal"] =
        serde_json::json!(9);
    assert!(serde_json::from_value::<NativeJobSpec>(later_probe).is_err());
}

#[test]
fn quality_contract_clamps_raw_inputs_and_rejects_i64_upper_boundary() {
    for (p, target, cp, ct, required, penalized) in [
        (-4.0, -2.0, 1e-6, 1e-6, 1, 2),
        (4.0, 2.0, 0.5, 1.0 - 1e-9, 30, 38),
    ] {
        let mut clamped = quality_job_json();
        clamped["meta"]["qa_success_p"] = serde_json::json!(p);
        let quality = &mut clamped["quality_load_shedding"];
        quality["raw_facts"]["qa_success_p_raw"] = serde_json::json!(p);
        quality["raw_facts"]["target_confidence_raw"] = serde_json::json!(target);
        let derived = &mut quality["derived_facts"];
        derived["qa_success_p_clamped"] = serde_json::json!(cp);
        derived["target_confidence_clamped"] = serde_json::json!(ct);
        derived["required_reads"] = serde_json::json!(required);
        derived["penalized_target_reads"] = serde_json::json!(penalized);
        derived["extra_reads"] = serde_json::json!(penalized - 1);
        derived["relative_amplification"] = serde_json::json!(penalized as f64);
        derived["relative_amplification_gate_exceeded"] = serde_json::json!(penalized > 3);
        assert!(serde_json::from_value::<NativeJobSpec>(clamped).is_ok());
    }
    assert!(ceil_quality(9_223_372_036_854_775_808.0).is_err());
}

#[test]
fn quality_contract_closes_calibration_and_dqc_count_aliases() {
    let mut calibrated = quality_job_json();
    calibrated["meta"]["qa_success_p_source"] = serde_json::json!("calibrated");
    calibrated["quality_load_shedding"]["raw_facts"]["qa_success_p_source"] =
        serde_json::json!("calibrated");
    assert!(serde_json::from_value::<NativeJobSpec>(calibrated.clone()).is_ok());
    calibrated["meta"]["qa_success_p"] = serde_json::json!(0.75);
    calibrated["quality_load_shedding"]["raw_facts"]["qa_success_p_raw"] = serde_json::json!(0.75);
    assert!(serde_json::from_value::<NativeJobSpec>(calibrated).is_err());

    for (alias, value) in [("dqc_pub_count", 65), ("dqc_shots_per_pub", 501)] {
        let mut malformed = quality_job_json();
        malformed["meta"][alias] = serde_json::json!(value);
        assert!(
            serde_json::from_value::<NativeJobSpec>(malformed).is_err(),
            "{alias}"
        );
    }
    let mut metadata = quality_job_json();
    metadata["meta"]["qa_shots"] = serde_json::json!(2);
    assert!(serde_json::from_value::<NativeJobSpec>(metadata).is_err());

    let mut job: NativeJobSpec = serde_json::from_value(quality_job_json()).unwrap();
    job.quality_load_shedding
        .as_mut()
        .unwrap()
        .raw_facts
        .qa_success_p_raw = f64::NAN;
    assert!(job.validate_quality_load_shedding().is_err());
}

#[test]
fn quality_contract_absence_is_backward_compatible() {
    let mut value = quality_job_json();
    value
        .as_object_mut()
        .unwrap()
        .remove("quality_load_shedding");
    let job: NativeJobSpec = serde_json::from_value(value.clone()).unwrap();
    assert!(job.quality_load_shedding.is_none());
    assert_eq!(serde_json::to_value(job).unwrap(), value);
}
