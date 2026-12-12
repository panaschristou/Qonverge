"""Graph normalization for the native HCU schema."""

from __future__ import annotations

from hybridqc.hcu.topology import HCUCompleteGraph

from .interface import NativeEdgeSpec, NativeGraphSpec, NativeNodeSpec
from .schema_ids import base_node_name


def normalize_graph(graph: HCUCompleteGraph) -> NativeGraphSpec:
    nodes = tuple(
        NativeNodeSpec(
            id=name,
            base=base_node_name(name),
            num_devices=int(node.num_devices),
            memory_gb=float(node.memory_gb),
            qubits=int(node.qubits),
        )
        for name, node in sorted(graph.nodes.items())
    )
    edges = tuple(
        NativeEdgeSpec(
            src=src,
            dst=dst,
            latency_s=float(edge.latency_s),
            bandwidth_Bps=float(edge.bandwidth_Bps),
        )
        for (src, dst), edge in sorted(graph.edges.items())
    )
    return NativeGraphSpec(nodes=nodes, edges=edges)


__all__ = ["normalize_graph"]
