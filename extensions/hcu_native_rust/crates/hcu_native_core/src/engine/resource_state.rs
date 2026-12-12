use std::collections::HashMap;

use crate::engine::qec::types::{QecOpKind, QecSegmentKey};
use crate::model::types::NativeNodeSpec;

pub type DqcPartitionOwners = HashMap<String, Vec<Option<i64>>>;
pub type DqcPartitionSizes = HashMap<String, Vec<i64>>;

#[derive(Debug, Clone, PartialEq)]
pub struct QecWork {
    pub(crate) segment_key: QecSegmentKey,
    pub(crate) op: QecOpKind,
    pub pipeline_idx: usize,
    pub dqc_device: String,
    pub dqc_qubits: i64,
    pub device: String,
    pub device_base_id: i32,
    pub duration_s: f64,
    pub mem_gb: f64,
    pub qubits: i64,
    pub payload_bytes: i64,
}

impl QecWork {
    pub fn is_tx(&self) -> bool {
        matches!(self.op, QecOpKind::SyndromeTx | QecOpKind::FeedbackTx)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueuedTask {
    pub job_id: i64,
    pub task_idx: Option<usize>,
    pub qec_work: Option<QecWork>,
    pub device: String,
    pub enqueued_at: f64,
    pub seq: u64,
    pub batch_stage: Option<String>,
    pub batch_duration_s: f64,
    pub batch_entries: Vec<(i64, usize)>,
}

#[derive(Debug, Clone)]
pub struct ResourceState {
    pub spec: NativeNodeSpec,
    pub queue: Vec<QueuedTask>,
    pub devices_in_use: usize,
    pub memory_in_use_gb: f64,
    pub qubits_in_use: i64,
}

impl ResourceState {
    pub fn new(spec: NativeNodeSpec) -> Self {
        Self {
            spec,
            queue: Vec::new(),
            devices_in_use: 0,
            memory_in_use_gb: 0.0,
            qubits_in_use: 0,
        }
    }
}

pub fn init_dqc_reserved(nodes: &[NativeNodeSpec]) -> HashMap<String, HashMap<i64, i64>> {
    let mut out = HashMap::new();
    for node in nodes {
        if node.base == "DQC" {
            out.insert(node.id.clone(), HashMap::new());
        }
    }
    out
}

pub fn init_dqc_cohort_start(nodes: &[NativeNodeSpec]) -> HashMap<String, Option<f64>> {
    let mut out = HashMap::new();
    for node in nodes {
        if node.base == "DQC" {
            out.insert(node.id.clone(), None);
        }
    }
    out
}

pub fn init_dqc_partitions(
    nodes: &[NativeNodeSpec],
    partition_count: usize,
    partition_qubits: i64,
) -> (DqcPartitionOwners, DqcPartitionSizes) {
    let mut owners = HashMap::new();
    let mut sizes = HashMap::new();
    let parts = if partition_count == 0 {
        1
    } else {
        partition_count
    };
    for node in nodes {
        if node.base != "DQC" {
            continue;
        }
        let mut part_sizes: Vec<i64> = if node.qubits > 0 {
            if partition_qubits > 0 {
                vec![partition_qubits.max(1); parts]
            } else {
                let base_q = (node.qubits / parts as i64).max(1);
                let mut vals = vec![base_q; parts];
                let rem = (node.qubits - vals.iter().sum::<i64>()).max(0);
                for idx in 0..rem as usize {
                    vals[idx % parts] += 1;
                }
                vals
            }
        } else {
            vec![0; parts]
        };
        if part_sizes.is_empty() {
            part_sizes.push(0);
        }
        owners.insert(node.id.clone(), vec![None; part_sizes.len()]);
        sizes.insert(node.id.clone(), part_sizes);
    }
    (owners, sizes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, base: &str, qubits: i64) -> NativeNodeSpec {
        NativeNodeSpec {
            id: id.to_string(),
            base: base.to_string(),
            num_devices: 1,
            memory_gb: 0.0,
            qubits,
        }
    }

    #[test]
    fn qec_work_identifies_transfer_kinds() {
        let mut work = QecWork {
            segment_key: QecSegmentKey::new(1, 2, 0),
            op: QecOpKind::SyndromeTx,
            pipeline_idx: 0,
            dqc_device: "DQC".to_string(),
            dqc_qubits: 10,
            device: "DQC_CTRL".to_string(),
            device_base_id: 0,
            duration_s: 1e-6,
            mem_gb: 0.0,
            qubits: 0,
            payload_bytes: 128,
        };
        assert!(work.is_tx());

        work.op = QecOpKind::FeedbackTx;
        assert!(work.is_tx());

        work.op = QecOpKind::Decode;
        assert!(!work.is_tx());
    }

    #[test]
    fn dqc_partition_helpers_only_initialize_dqc_nodes() {
        let nodes = vec![
            node("CPU", "CPU", 0),
            node("DQC", "DQC", 10),
            node("DQC_1", "DQC", 11),
        ];

        let reserved = init_dqc_reserved(&nodes);
        assert_eq!(reserved.len(), 2);
        assert!(reserved.contains_key("DQC"));
        assert!(!reserved.contains_key("CPU"));

        let cohort_start = init_dqc_cohort_start(&nodes);
        assert_eq!(cohort_start.get("DQC"), Some(&None));
        assert!(!cohort_start.contains_key("CPU"));

        let (owners, sizes) = init_dqc_partitions(&nodes, 3, 0);
        assert_eq!(owners["DQC"], vec![None, None, None]);
        assert_eq!(sizes["DQC"], vec![4, 3, 3]);
        assert_eq!(sizes["DQC_1"], vec![4, 4, 3]);
        assert!(!owners.contains_key("CPU"));
    }
}
