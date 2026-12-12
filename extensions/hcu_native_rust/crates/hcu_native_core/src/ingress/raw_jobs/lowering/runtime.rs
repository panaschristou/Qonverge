use super::{py_round_to_i64, ControlRuntimeMeta, DqcModelMeta, QaModelMeta, RawJobSpec, Value};

pub(super) fn control_variant_link_mode(control: &ControlRuntimeMeta) -> &'static str {
    match control.control_variant.trim().to_lowercase().as_str() {
        "ctrl_to_ctrl"
        | "hierarchical_controller_mesh"
        | "hierarchical_mesh"
        | "controller_mesh" => "ctrl_fast",
        "qpu_direct" => "qpu_direct",
        "full_bypass" => "full_bypass",
        _ => "none",
    }
}

pub(super) fn result_payload_scale(mode: &str) -> f64 {
    match mode.trim().to_lowercase().as_str() {
        "kerneled" | "avg_kerneled" => 4.0,
        "raw" | "iq" | "raw_iq" => 16.0,
        _ => 1.0,
    }
}

pub(super) fn qa_result_bytes(raw: &RawJobSpec, control: &ControlRuntimeMeta) -> i64 {
    let scale = control
        .qa_result_payload_scale
        .unwrap_or_else(|| result_payload_scale(&control.qa_result_mode));
    py_round_to_i64((raw.qa_out_bytes.max(0) as f64) * scale)
}

pub(super) fn dqc_result_bytes(raw: &RawJobSpec, control: &ControlRuntimeMeta) -> i64 {
    let scale = control
        .dqc_result_payload_scale
        .unwrap_or_else(|| result_payload_scale(&control.dqc_result_mode));
    py_round_to_i64((raw.dqc_out_bytes.max(0) as f64) * scale)
}

pub(super) fn qa_ctrl_program_time_s(qa: &QaModelMeta, control: &ControlRuntimeMeta) -> f64 {
    control.qa_ctrl_program_s.unwrap_or(qa.program_us * 1e-6)
}

pub(super) fn qa_ctrl_readout_time_s(
    raw: &RawJobSpec,
    qa: &QaModelMeta,
    control: &ControlRuntimeMeta,
) -> f64 {
    if let Some(per) = control.qa_ctrl_readout_per_shot_s {
        return (raw.qa_shots.max(0) as f64) * per;
    }
    if let Some(s) = control.qa_ctrl_readout_s {
        return s;
    }
    (raw.qa_shots.max(0) as f64) * qa.readout_us * 1e-6
}

pub(super) fn dqc_variant_stage_extra_s(control: &ControlRuntimeMeta) -> f64 {
    match control.control_variant.trim().to_lowercase().as_str() {
        "cryo_edge_controller" | "cryo_edge" => -0.2e-6,
        "hierarchical_controller_mesh" | "hierarchical_mesh" | "controller_mesh" => 1.2e-6,
        _ => 0.0,
    }
}

pub(super) fn dqc_ctrl_stage_time_s(dqc: &DqcModelMeta, control: &ControlRuntimeMeta) -> f64 {
    let base = control.dqc_ctrl_stage_s.unwrap_or(dqc.subjob_overhead_s);
    (base + dqc_variant_stage_extra_s(control) + control.dqc_ctrl_stage_extra_s).max(0.0)
}

pub(super) fn dqc_ctrl_readout_time_s(control: &ControlRuntimeMeta) -> f64 {
    let base = control.dqc_ctrl_readout_s.max(0.0);
    match control.control_variant.trim().to_lowercase().as_str() {
        "cryo_edge_controller" | "cryo_edge" => {
            base + control.dqc_ctrl_postprocess_s.unwrap_or(0.3e-6)
        }
        "hierarchical_controller_mesh" | "hierarchical_mesh" | "controller_mesh" => {
            base + control.dqc_ctrl_postprocess_s.unwrap_or(1.3e-6)
        }
        "controller_processing" => base + control.dqc_ctrl_postprocess_s.unwrap_or(0.6e-6),
        _ => base,
    }
}

pub(super) fn qa_exec_time_s(raw: &RawJobSpec, qa: &QaModelMeta) -> f64 {
    (raw.qa_shots.max(0) as f64) * (qa.anneal_us + qa.delay_us) * 1e-6
}

pub(super) fn circuit_len_us(raw: &RawJobSpec, dqc: &DqcModelMeta) -> f64 {
    if let Some(depth) = raw.dqc_depth {
        return (depth.max(0) as f64) * (dqc.gate_time_ns * 1e-3);
    }
    if let (Some(g1), Some(g2)) = (raw.gate_count_1q, raw.gate_count_2q) {
        return (g1.max(0) as f64) * (dqc.gate_time_1q_ns * 1e-3)
            + (g2.max(0) as f64) * (dqc.gate_time_2q_ns * 1e-3);
    }
    if raw.dqc_circuit_len_us > 0.0 {
        raw.dqc_circuit_len_us
    } else {
        dqc.circuit_len_us
    }
}

pub(super) fn dqc_overheads_us(raw: &RawJobSpec, dqc: &DqcModelMeta) -> (f64, f64) {
    let Some(sub) = &dqc.subroutines else {
        return (0.0, 0.0);
    };
    let depth = raw.dqc_depth.unwrap_or(0).max(0) as f64;
    let per_circuit = sub.fixed_circuit_overhead_us
        + depth * (sub.shuttle_us * sub.per_depth_shuttles)
        + depth * (sub.reorder_us * sub.per_depth_reorders)
        + sub.split_us * sub.per_circuit_splits
        + sub.merge_us * sub.per_circuit_merges;
    let per_shot = sub.measure_us * sub.per_shot_measure
        + sub.reset_us * sub.per_shot_reset
        + sub.feedback_us * sub.per_shot_feedback
        + sub.reload_us * sub.per_shot_reload;
    (per_circuit, per_shot)
}

pub(super) fn dqc_exec_time_s(raw: &RawJobSpec, dqc: &DqcModelMeta) -> f64 {
    let cl = circuit_len_us(raw, dqc);
    let (per_circuit_us, per_shot_us) = dqc_overheads_us(raw, dqc);
    let n_exec = raw.dqc_num_circuits.max(0) as f64 * raw.dqc_shots.max(0) as f64;
    let per_exec_s = (dqc.rep_delay_us + cl + per_shot_us) * 1e-6;
    n_exec * per_exec_s + (raw.dqc_num_circuits.max(0) as f64) * (per_circuit_us * 1e-6)
}

#[derive(Clone, Debug)]
pub(super) struct DqcPubIntervalContract {
    pub(super) dqc_pub_count: i64,
    pub(super) dqc_shots_per_pub: i64,
    pub(super) dqc_total_shots: i64,
    pub(super) dqc_pub_shots_homogeneous: bool,
    pub(super) dqc_pub_exec_multiplier: f64,
    pub(super) dqc_pubs: Vec<Value>,
    pub(super) dqc_resource_occupied_total_s: f64,
    pub(super) dqc_resource_occupied_intervals: Vec<Value>,
    pub(super) qec_protected_lifetime_total_s: f64,
    pub(super) dqc_qec_protected_total_s: f64,
    pub(super) qec_protected_lifetime_intervals: Vec<Value>,
}

fn clean_metadata_float(value: f64) -> f64 {
    let cleaned = (value * 1.0e15).round() / 1.0e15;
    if cleaned.abs() < 1.0e-18 {
        0.0
    } else {
        cleaned
    }
}

fn map_value(entries: Vec<(&str, Value)>) -> Value {
    let mut map = serde_json::Map::new();
    for (key, value) in entries {
        map.insert(key.to_string(), value);
    }
    Value::Object(map)
}

pub(super) fn dqc_pub_interval_contract(
    raw: &RawJobSpec,
    multiplier: f64,
) -> Option<DqcPubIntervalContract> {
    let pubs = raw.dqc_pubs.as_ref()?;
    if pubs.is_empty() {
        return None;
    }

    let multiplier = multiplier.max(0.0);
    let mut cursor_s = 0.0;
    let mut protected_total_s = 0.0;
    let mut total_shots = 0_i64;
    let mut shots_by_pub = Vec::with_capacity(pubs.len());
    let mut pub_meta = Vec::with_capacity(pubs.len());
    let mut occupied_intervals = Vec::with_capacity(pubs.len());
    let mut protected_intervals = Vec::with_capacity(pubs.len());

    for (index, pub_spec) in pubs.iter().enumerate() {
        let shots = pub_spec.shots.max(1);
        total_shots += shots;
        shots_by_pub.push(shots);
        let pub_id = if pub_spec.pub_id.trim().is_empty() {
            format!("pub-{index}")
        } else {
            pub_spec.pub_id.clone()
        };
        let setup_s = pub_spec.setup_s.max(0.0) * multiplier;
        let protected_s = pub_spec.protected_lifetime_us.max(0.0) * 1.0e-6 * multiplier;
        let readout_reset_s = pub_spec.readout_reset_s.max(0.0) * multiplier;
        let inter_pub_gap_s = pub_spec.inter_pub_gap_s.max(0.0) * multiplier;
        let period_s = protected_s + readout_reset_s;
        let start_s = cursor_s;
        let inferred_occupied_s = setup_s + (shots as f64) * period_s + inter_pub_gap_s;
        let occupied_s = if let Some(resource_occupied_s) = pub_spec.resource_occupied_s {
            let measured = resource_occupied_s.max(0.0) * multiplier;
            measured.max(setup_s + (shots as f64) * protected_s)
        } else {
            inferred_occupied_s
        };
        let protected_start_s = start_s + setup_s;
        let mut protected_end_s = protected_start_s;
        if protected_s > 0.0 && shots > 0 {
            protected_end_s = protected_start_s + ((shots - 1) as f64) * period_s + protected_s;
        }
        let occupied_end_s = (start_s + occupied_s).max(protected_end_s + inter_pub_gap_s);

        pub_meta.push(map_value(vec![
            ("pub_index", Value::from(index as i64)),
            ("pub_id", Value::String(pub_id.clone())),
            ("shots", Value::from(shots)),
            (
                "protected_lifetime_us",
                Value::from(clean_metadata_float(pub_spec.protected_lifetime_us)),
            ),
            (
                "setup_s",
                Value::from(clean_metadata_float(pub_spec.setup_s)),
            ),
            (
                "readout_reset_s",
                Value::from(clean_metadata_float(pub_spec.readout_reset_s)),
            ),
            (
                "inter_pub_gap_s",
                Value::from(clean_metadata_float(pub_spec.inter_pub_gap_s)),
            ),
            (
                "resource_occupied_s",
                pub_spec
                    .resource_occupied_s
                    .map(|value| Value::from(clean_metadata_float(value)))
                    .unwrap_or(Value::Null),
            ),
            (
                "parameter_bindings",
                Value::from(pub_spec.parameter_bindings.max(1)),
            ),
            (
                "observable_groups",
                Value::from(pub_spec.observable_groups.max(1)),
            ),
            ("qec_enabled", Value::from(pub_spec.qec_enabled)),
        ]));
        occupied_intervals.push(map_value(vec![
            ("pub_index", Value::from(index as i64)),
            ("pub_id", Value::String(pub_id.clone())),
            ("start_s", Value::from(clean_metadata_float(start_s))),
            ("end_s", Value::from(clean_metadata_float(occupied_end_s))),
            (
                "duration_s",
                Value::from(clean_metadata_float(occupied_end_s - start_s)),
            ),
            ("shots", Value::from(shots)),
        ]));
        if pub_spec.qec_enabled && protected_s > 0.0 {
            protected_intervals.push(map_value(vec![
                ("pub_index", Value::from(index as i64)),
                ("pub_id", Value::String(pub_id.clone())),
                (
                    "start_s",
                    Value::from(clean_metadata_float(protected_start_s)),
                ),
                (
                    "protected_s",
                    Value::from(clean_metadata_float(protected_s)),
                ),
                ("period_s", Value::from(clean_metadata_float(period_s))),
                ("repeat_count", Value::from(shots)),
                (
                    "total_protected_s",
                    Value::from(clean_metadata_float((shots as f64) * protected_s)),
                ),
                ("end_s", Value::from(clean_metadata_float(protected_end_s))),
                ("qec_enabled", Value::from(true)),
            ]));
            protected_total_s += (shots as f64) * protected_s;
        }
        cursor_s = occupied_end_s;
    }

    let shots_homogeneous = shots_by_pub
        .first()
        .is_none_or(|first| shots_by_pub.iter().all(|shots| shots == first));
    let shots_per_pub = shots_by_pub
        .first()
        .copied()
        .unwrap_or(raw.dqc_shots.max(1));
    Some(DqcPubIntervalContract {
        dqc_pub_count: pubs.len() as i64,
        dqc_shots_per_pub: shots_per_pub,
        dqc_total_shots: total_shots,
        dqc_pub_shots_homogeneous: shots_homogeneous,
        dqc_pub_exec_multiplier: clean_metadata_float(multiplier),
        dqc_pubs: pub_meta,
        dqc_resource_occupied_total_s: clean_metadata_float(cursor_s),
        dqc_resource_occupied_intervals: occupied_intervals,
        qec_protected_lifetime_total_s: clean_metadata_float(protected_total_s),
        dqc_qec_protected_total_s: clean_metadata_float(protected_total_s),
        qec_protected_lifetime_intervals: protected_intervals,
    })
}
