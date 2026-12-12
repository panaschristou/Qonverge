use std::collections::HashMap;

use crate::engine::resource_state::ResourceState;
use crate::model::types::{NativeConfig, NativeNodeSpec};

#[derive(Clone, Debug, Default)]
pub(crate) struct EdgeTimingCache {
    node_index: HashMap<String, usize>,
    node_memory_bytes: Vec<i64>,
    links: Vec<Vec<Option<(f64, f64)>>>,
}

impl EdgeTimingCache {
    pub(crate) fn new(config: &NativeConfig) -> Self {
        let node_index: HashMap<String, usize> = config
            .graph
            .nodes
            .iter()
            .enumerate()
            .map(|(idx, node)| (node.id.clone(), idx))
            .collect();
        let mut links = vec![vec![None; node_index.len()]; node_index.len()];
        let mut node_memory_bytes = vec![0_i64; node_index.len()];
        for node in &config.graph.nodes {
            if let Some(idx) = node_index.get(&node.id) {
                node_memory_bytes[*idx] = (node.memory_gb.max(0.0) * 1_000_000_000.0) as i64;
            }
        }
        for edge in &config.graph.edges {
            if let (Some(src), Some(dst)) = (node_index.get(&edge.src), node_index.get(&edge.dst)) {
                links[*src][*dst] = Some((edge.latency_s.max(0.0), edge.bandwidth_bps.max(0.0)));
            }
        }
        Self {
            node_index,
            node_memory_bytes,
            links,
        }
    }

    pub(crate) fn edge_time_s(&self, src: &str, dst: &str, payload_bytes: i64) -> Option<f64> {
        let src_idx = *self.node_index.get(src)?;
        let dst_idx = *self.node_index.get(dst)?;
        let (latency_s, bandwidth_bps) =
            self.links.get(src_idx)?.get(dst_idx)?.as_ref().copied()?;
        let payload = payload_bytes.max(0);
        let src_mem = self.node_memory_bytes.get(src_idx).copied().unwrap_or(0);
        let dst_mem = self.node_memory_bytes.get(dst_idx).copied().unwrap_or(0);
        let max_chunk = match (src_mem > 0, dst_mem > 0) {
            (true, true) => src_mem.min(dst_mem),
            (true, false) => src_mem,
            (false, true) => dst_mem,
            (false, false) => 0,
        };
        let chunks = if max_chunk > 0 && payload > max_chunk {
            ((payload + max_chunk - 1) / max_chunk).max(1)
        } else {
            1
        };
        let payload_s = if bandwidth_bps > 0.0 {
            (payload as f64) / bandwidth_bps
        } else {
            0.0
        };
        Some((latency_s * chunks as f64) + payload_s)
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ResourceRegistry {
    pub(crate) names: Vec<String>,
    states: Vec<ResourceState>,
    by_name: HashMap<String, usize>,
}

impl ResourceRegistry {
    pub(crate) fn new(nodes: &[NativeNodeSpec]) -> Self {
        let mut names = Vec::with_capacity(nodes.len());
        let mut states = Vec::with_capacity(nodes.len());
        let mut by_name = HashMap::with_capacity(nodes.len());
        for node in nodes {
            let idx = states.len();
            names.push(node.id.clone());
            by_name.insert(node.id.clone(), idx);
            states.push(ResourceState::new(node.clone()));
        }
        Self {
            names,
            states,
            by_name,
        }
    }

    pub(crate) fn get<S: AsRef<str>>(&self, name: S) -> Option<&ResourceState> {
        self.by_name
            .get(name.as_ref())
            .and_then(|idx| self.states.get(*idx))
    }

    pub(crate) fn get_idx(&self, idx: usize) -> Option<&ResourceState> {
        self.states.get(idx)
    }

    pub(crate) fn get_mut<S: AsRef<str>>(&mut self, name: S) -> Option<&mut ResourceState> {
        let idx = *self.by_name.get(name.as_ref())?;
        self.states.get_mut(idx)
    }

    pub(crate) fn get_mut_idx(&mut self, idx: usize) -> Option<&mut ResourceState> {
        self.states.get_mut(idx)
    }

    pub(crate) fn name(&self, idx: usize) -> Option<&str> {
        self.names.get(idx).map(|s| s.as_str())
    }

    pub(crate) fn id<S: AsRef<str>>(&self, name: S) -> Option<usize> {
        self.by_name.get(name.as_ref()).copied()
    }

    pub(crate) fn contains_key<S: AsRef<str>>(&self, name: S) -> bool {
        self.by_name.contains_key(name.as_ref())
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &ResourceState> {
        self.states.iter()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &ResourceState)> {
        self.names.iter().zip(self.states.iter())
    }
}
