use std::collections::HashMap;

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::model::types::{NativeConfig, NativeJobSpec, NativeStageTask, RawJobSpec};

mod compilation;
mod cutting;
mod graph;
mod profiles;
mod qec;
mod qem;
mod runtime;
mod stage_build;

use compilation::*;
use cutting::*;
use graph::*;
use profiles::*;
use qec::*;
use runtime::*;
use stage_build::*;

use qem::{
    qem_exec_multiplier, qem_mark_applied, qem_mark_calibrated, qem_needs_calibration, qem_profile,
    qem_variant_complexity,
};

pub fn lower_raw_jobs(
    config: &NativeConfig,
    raw_jobs: Vec<RawJobSpec>,
) -> Result<Vec<NativeJobSpec>, String> {
    let qa = qa_model_meta(config);
    let dqc = dqc_model_meta(config);
    let control = control_meta(config);
    let py_randoms = py_random_stream(config);
    let mut py_random_idx = 0usize;
    let mut replica_loads: HashMap<String, f64> = config
        .graph
        .nodes
        .iter()
        .map(|node| (node.id.clone(), 0.0))
        .collect();
    let mut replica_queues: HashMap<String, i64> = config
        .graph
        .nodes
        .iter()
        .map(|node| (node.id.clone(), 0))
        .collect();
    let mut out = Vec::with_capacity(raw_jobs.len());
    for mut raw in raw_jobs {
        let mut tasks = Vec::new();
        let pipeline = raw
            .pipeline
            .clone()
            .unwrap_or_else(|| STAGES.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        for stage in &pipeline {
            match stage.as_str() {
                "SEND_DQC" => {
                    if config.runtime.compilation.enabled {
                        note_send_dqc(&mut raw, config);
                        if needs_compilation(&mut raw, config) {
                            let cache_hit = config.runtime.compilation.cache_enabled
                                && next_py_random(&py_randoms, &mut py_random_idx)
                                    < config.runtime.compilation.cache_hit_rate;
                            raw.meta.insert(
                                "compilation_cache_hit".to_string(),
                                Value::from(cache_hit),
                            );
                            let send_count = raw
                                .meta
                                .get("dqc_send_count")
                                .and_then(|v| v.as_i64())
                                .unwrap_or(0);
                            for comp in COMPILATION_STAGES {
                                let mut extra = HashMap::new();
                                extra.insert(
                                    "compilation_chain_key".to_string(),
                                    Value::from(send_count),
                                );
                                if comp == COMPILATION_STAGES[0] {
                                    extra.insert(
                                        "compilation_chain_start".to_string(),
                                        Value::from(true),
                                    );
                                }
                                if comp == COMPILATION_STAGES[COMPILATION_STAGES.len() - 1] {
                                    extra.insert(
                                        "compilation_chain_end".to_string(),
                                        Value::from(true),
                                    );
                                }
                                append_resolved_task(
                                    &mut tasks,
                                    &mut raw,
                                    config,
                                    comp,
                                    &qa,
                                    &dqc,
                                    &control,
                                    &mut replica_loads,
                                    &mut replica_queues,
                                    Some(extra),
                                );
                            }
                            let compiled = if config.runtime.compilation.per_dqc {
                                send_count + 1
                            } else {
                                1
                            };
                            raw.meta.insert(
                                "compilation_compiled_send_count".to_string(),
                                Value::from(compiled),
                            );
                        }
                    }
                    if config.runtime.cutting.enabled && cutting_needs_pre(&mut raw, config) {
                        for cut in CUT_PRE_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                cut,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        cutting_mark_prepared(&mut raw, config);
                    }
                    if config.runtime.qem.enabled && qem_needs_calibration(&mut raw, config) {
                        for qem in QEM_PRE_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                qem,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        qem_mark_calibrated(&mut raw, config);
                    }
                    append_resolved_task(
                        &mut tasks,
                        &mut raw,
                        config,
                        stage,
                        &qa,
                        &dqc,
                        &control,
                        &mut replica_loads,
                        &mut replica_queues,
                        None,
                    );
                }
                "DQC_CTRL_STAGE" => {
                    let dev = resolve_device(
                        &mut raw,
                        config,
                        stage,
                        &control,
                        &mut replica_loads,
                        &mut replica_queues,
                    );
                    let dur = resolve_duration(
                        &mut raw,
                        config,
                        stage,
                        &dev,
                        0,
                        &HashMap::new(),
                        &qa,
                        &dqc,
                        &control,
                    );
                    let pred_multiplier = dqc_exec_multiplier(&mut raw, config);
                    let pred_contract = dqc_pub_interval_contract(&raw, pred_multiplier);
                    let (pred_exec_units, pred_exec_s) =
                        if let Some(contract) = pred_contract.as_ref() {
                            (
                                contract.dqc_total_shots,
                                contract.dqc_resource_occupied_total_s,
                            )
                        } else {
                            (
                                raw.dqc_num_circuits.max(0) * raw.dqc_shots.max(0),
                                dqc_exec_time_s(&raw, &dqc),
                            )
                        };
                    tasks.push(make_task(
                        stage,
                        &dev,
                        dur,
                        0.0,
                        0,
                        0,
                        HashMap::from([
                            (
                                "dqc_batch_exec_units".to_string(),
                                Value::from(pred_exec_units),
                            ),
                            ("dqc_batch_pred_s".to_string(), Value::from(pred_exec_s)),
                        ]),
                    ));
                }
                "RECV_DQC" => {
                    append_resolved_task(
                        &mut tasks,
                        &mut raw,
                        config,
                        stage,
                        &qa,
                        &dqc,
                        &control,
                        &mut replica_loads,
                        &mut replica_queues,
                        None,
                    );
                    if config.runtime.qem.enabled {
                        for qem in QEM_POST_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                qem,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        qem_mark_applied(&mut raw, config);
                    }
                    if config.runtime.cutting.enabled {
                        for cut in CUT_POST_STAGES {
                            append_resolved_task(
                                &mut tasks,
                                &mut raw,
                                config,
                                cut,
                                &qa,
                                &dqc,
                                &control,
                                &mut replica_loads,
                                &mut replica_queues,
                                None,
                            );
                        }
                        cutting_mark_post_completed(&mut raw, config);
                    }
                }
                _ => append_resolved_task(
                    &mut tasks,
                    &mut raw,
                    config,
                    stage,
                    &qa,
                    &dqc,
                    &control,
                    &mut replica_loads,
                    &mut replica_queues,
                    None,
                ),
            }
        }
        let mut meta = HashMap::new();
        meta.insert(
            "pipeline".to_string(),
            Value::Array(pipeline.iter().map(|s| Value::String(s.clone())).collect()),
        );
        meta.insert(
            "conversion_mode".to_string(),
            Value::String("subroutine_aware_stage_lowering".to_string()),
        );
        meta.insert("qa_shots".to_string(), Value::from(raw.qa_shots));
        meta.insert(
            "dqc_pub_count".to_string(),
            Value::from(raw.dqc_num_circuits),
        );
        meta.insert("dqc_shots_per_pub".to_string(), Value::from(raw.dqc_shots));
        meta.insert(
            "dqc_parameter_bindings_per_pub".to_string(),
            raw.meta
                .get("dqc_parameter_bindings_per_pub")
                .cloned()
                .unwrap_or_else(|| Value::from(1)),
        );
        meta.insert(
            "dqc_observable_groups_per_pub".to_string(),
            raw.meta
                .get("dqc_observable_groups_per_pub")
                .cloned()
                .unwrap_or_else(|| Value::from(1)),
        );
        meta.insert(
            "dqc_runtime_execution_mode".to_string(),
            raw.meta
                .get("dqc_runtime_execution_mode")
                .cloned()
                .unwrap_or_else(|| Value::String("job".to_string())),
        );
        meta.insert(
            "dqc_num_circuits".to_string(),
            Value::from(raw.dqc_num_circuits),
        );
        meta.insert("dqc_shots".to_string(), Value::from(raw.dqc_shots));
        meta.insert(
            "dqc_circuit_len_us".to_string(),
            Value::from(circuit_len_us(&raw, &dqc)),
        );
        let meta_multiplier = dqc_exec_multiplier(&mut raw, config);
        if let Some(contract) = dqc_pub_interval_contract(&raw, meta_multiplier) {
            meta.insert(
                "dqc_pub_count".to_string(),
                Value::from(contract.dqc_pub_count),
            );
            meta.insert(
                "dqc_shots_per_pub".to_string(),
                Value::from(contract.dqc_shots_per_pub),
            );
            meta.insert(
                "dqc_total_shots".to_string(),
                Value::from(contract.dqc_total_shots),
            );
            meta.insert(
                "dqc_pub_shots_homogeneous".to_string(),
                Value::from(contract.dqc_pub_shots_homogeneous),
            );
            meta.insert(
                "dqc_pub_exec_multiplier".to_string(),
                Value::from(contract.dqc_pub_exec_multiplier),
            );
            meta.insert("dqc_pubs".to_string(), Value::Array(contract.dqc_pubs));
            meta.insert(
                "dqc_resource_occupied_total_s".to_string(),
                Value::from(contract.dqc_resource_occupied_total_s),
            );
            meta.insert(
                "dqc_resource_occupied_intervals".to_string(),
                Value::Array(contract.dqc_resource_occupied_intervals),
            );
            meta.insert(
                "qec_protected_lifetime_total_s".to_string(),
                Value::from(contract.qec_protected_lifetime_total_s),
            );
            meta.insert(
                "dqc_qec_protected_total_s".to_string(),
                Value::from(contract.dqc_qec_protected_total_s),
            );
            meta.insert(
                "dqc_active_exec_total_s".to_string(),
                Value::from(contract.dqc_qec_protected_total_s),
            );
            meta.insert(
                "qec_protected_lifetime_intervals".to_string(),
                Value::Array(contract.qec_protected_lifetime_intervals),
            );
        }
        meta.insert(
            "dqc_logical_qubits".to_string(),
            Value::from(raw.dqc_logical_qubits),
        );
        meta.insert(
            "cutting_fragment_qubits".to_string(),
            Value::from(cutting_fragment_qubits(&mut raw, config)),
        );
        meta.insert(
            "cutting_scheduler_fragments".to_string(),
            Value::from(cutting_scheduler_fragments(&mut raw, config)),
        );
        let mut sub = Map::new();
        sub.insert(
            "compilation".to_string(),
            Value::from(config.runtime.compilation.enabled),
        );
        sub.insert("qem".to_string(), Value::from(config.runtime.qem.enabled));
        sub.insert(
            "cutting".to_string(),
            Value::from(config.runtime.cutting.enabled),
        );
        sub.insert("qec".to_string(), Value::from(config.runtime.qec.enabled));
        sub.insert(
            "quality".to_string(),
            Value::from(config.runtime.quality.enabled),
        );
        sub.insert(
            "planning".to_string(),
            Value::from(config.runtime.planning.enabled),
        );
        sub.insert(
            "arrival".to_string(),
            Value::from(
                config.runtime.arrival.mode.trim().to_lowercase() != "static"
                    && !config.runtime.arrival.mode.is_empty(),
            ),
        );
        meta.insert("subroutines_lowered".to_string(), Value::Object(sub));
        if let Some(v) = raw.meta.get("qa_success_p").cloned() {
            meta.insert("qa_success_p".to_string(), v);
        }
        if let Some(v) = raw.meta.get("compilation_cache_hit").cloned() {
            meta.insert("compilation_cache_hit".to_string(), v);
        }
        out.push(NativeJobSpec {
            job_id: raw.job_id,
            arrive_time_s: raw.arrive_time_s,
            workload: raw.workload.clone(),
            tasks,
            meta,
        });
    }
    Ok(out)
}
