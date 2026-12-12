use std::collections::HashMap;

use serde_json::Value;

fn param_f64(params: &HashMap<String, Value>, key: &str, default: f64) -> f64 {
    params.get(key).and_then(|v| v.as_f64()).unwrap_or(default)
}

fn param_usize(params: &HashMap<String, Value>, key: &str, default: usize) -> usize {
    params
        .get(key)
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .unwrap_or(default)
}

pub fn score(
    policy_name: &str,
    params: &HashMap<String, Value>,
    now: f64,
    enqueued_at: f64,
    queued_seq: u64,
    duration_s: f64,
    task_device_workload: f64,
    next_node_workload: f64,
    feeds_qa: bool,
    feeds_dqc: bool,
    qa_backlog: usize,
    dqc_backlog: usize,
) -> (f64, f64, i64) {
    let age = (now - enqueued_at).max(0.0);
    let key = policy_name.trim().to_lowercase();
    match key.as_str() {
        "fifo" | "timeout_batch" | "abo" => (-enqueued_at, -age, -(queued_seq as i64)),
        "max_pressure" => {
            let pressure = task_device_workload - next_node_workload;
            let score = pressure + 0.01 * age;
            (score, 0.0, -(queued_seq as i64))
        }
        "hoba" => {
            let qa_min_backlog = param_usize(params, "qa_min_backlog", 2);
            let dqc_min_backlog = param_usize(params, "dqc_min_backlog", 2);
            let w_feed_qa = param_f64(params, "w_feed_qa", 3.0);
            let w_feed_dqc = param_f64(params, "w_feed_dqc", 3.0);
            let w_other = param_f64(params, "w_other", 1.0);

            let mut w = w_other;
            if feeds_qa && qa_backlog < qa_min_backlog {
                w = w_feed_qa;
            }
            if feeds_dqc && dqc_backlog < dqc_min_backlog {
                w = w.max(w_feed_dqc);
            }
            let score = w / (1.0 + 0.01 * age).max(1e-9);
            (score, -enqueued_at, -(queued_seq as i64))
        }
        "gmp" => {
            let aging_weight = param_f64(params, "aging_weight", 0.02);
            let size_weight = param_f64(params, "size_weight", 0.05);
            let feed_qa_bonus = param_f64(params, "feed_qa_bonus", 2.5);
            let feed_dqc_bonus = param_f64(params, "feed_dqc_bonus", 3.0);
            let qa_min_backlog = param_usize(params, "qa_min_backlog", 1);
            let dqc_min_backlog = param_usize(params, "dqc_min_backlog", 1);

            let mut feed_bonus = 0.0;
            if feeds_qa && qa_backlog < qa_min_backlog {
                feed_bonus += feed_qa_bonus;
            }
            if feeds_dqc && dqc_backlog < dqc_min_backlog {
                feed_bonus += feed_dqc_bonus;
            }
            let pressure = task_device_workload - next_node_workload;
            let score = feed_bonus + pressure + (aging_weight * age) - (size_weight * duration_s);
            (score, age, -(queued_seq as i64))
        }
        _ => (-enqueued_at, -age, -(queued_seq as i64)),
    }
}

pub fn argmin_batch_size(
    overhead_s: f64,
    lam: f64,
    weight: f64,
    b_max: usize,
    q_len: usize,
) -> usize {
    let upper = b_max.min(q_len).max(1);
    let lam_eff = lam.max(1e-9);
    let mut best_b = 1usize;
    let mut best_j = f64::INFINITY;
    for b in 1..=upper {
        let bf = b as f64;
        let j = (overhead_s / bf) + weight * ((bf - 1.0) / (2.0 * lam_eff));
        if j < best_j {
            best_j = j;
            best_b = b;
        }
    }
    best_b
}
