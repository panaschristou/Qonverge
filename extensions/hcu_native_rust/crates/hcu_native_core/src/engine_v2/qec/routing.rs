use std::collections::{HashMap, HashSet};

use crate::api::NativeConfig;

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

    pub(crate) fn route_time_s(
        &self,
        config: &NativeConfig,
        src: &str,
        dst: &str,
        payload_bytes: i64,
        fallback: f64,
    ) -> f64 {
        if let Some(time) = self.edge_time_s(src, dst, payload_bytes) {
            return time.max(0.0);
        }
        let mut distance = config
            .graph
            .nodes
            .iter()
            .map(|node| (node.id.clone(), f64::INFINITY))
            .collect::<HashMap<_, _>>();
        distance.insert(src.to_string(), 0.0);
        let mut visited = HashSet::new();
        loop {
            let current = distance
                .iter()
                .filter(|(node, _)| !visited.contains(*node))
                .min_by(|left, right| left.1.total_cmp(right.1))
                .map(|(node, time)| (node.clone(), *time));
            let Some((current, current_time)) = current else {
                break;
            };
            if current == dst || !current_time.is_finite() {
                break;
            }
            visited.insert(current.clone());
            for edge in config.graph.edges.iter().filter(|edge| edge.src == current) {
                let edge_time = self
                    .edge_time_s(&edge.src, &edge.dst, payload_bytes)
                    .unwrap_or(edge.latency_s.max(0.0));
                let candidate = current_time + edge_time;
                let previous = *distance.get(&edge.dst).unwrap_or(&f64::INFINITY);
                if candidate < previous {
                    distance.insert(edge.dst.clone(), candidate);
                }
            }
        }
        distance
            .get(dst)
            .copied()
            .filter(|time| time.is_finite())
            .unwrap_or(fallback.max(0.0))
            .max(0.0)
    }
}
