"""Deterministic topology replication without simulator dependencies."""

from __future__ import annotations

from .devices import HCUNode
from .links import HCUEdge
from .topology import HCUCompleteGraph


def graph_with_replicas(
    graph: HCUCompleteGraph,
    replicas: dict[str, int],
    *,
    allow_qpu_link: bool = False,
) -> HCUCompleteGraph:
    """Clone a graph and add explicit nodes with identical capacity and edges."""
    nodes = dict(graph.nodes)

    def base_name(name: str) -> str:
        for base in ("QA_CTRL", "DQC_CTRL", "CPU", "GPU", "QA", "DQC"):
            if name == base or name.startswith(f"{base}_"):
                return base
        return name

    def is_qpu(name: str) -> bool:
        return base_name(name) in ("QA", "DQC")

    replicas_by_base: dict[str, list[str]] = {}
    for name in graph.nodes:
        replicas_by_base.setdefault(base_name(name), []).append(name)

    for base, count in replicas.items():
        templates = replicas_by_base.get(base)
        if not templates:
            continue
        template_name = templates[0]
        base_node = graph.nodes[template_name]
        index = 1
        for _ in range(max(0, int(count))):
            replica = f"{template_name}_{index}"
            while replica in nodes:
                index += 1
                replica = f"{template_name}_{index}"
            nodes[replica] = HCUNode(
                name=replica,
                num_devices=base_node.num_devices,
                memory_gb=base_node.memory_gb,
                qubits=base_node.qubits,
                notes=f"Replica of {template_name}",
            )
            replicas_by_base.setdefault(base, []).append(replica)
            index += 1

    edges: dict[tuple[str, str], HCUEdge] = {}
    for (src, dst), edge in graph.edges.items():
        src_base = base_name(src)
        dst_base = base_name(dst)
        src_variants = replicas_by_base.get(src_base, [src])
        dst_variants = replicas_by_base.get(dst_base, [dst])
        for src_name in src_variants:
            for dst_name in dst_variants:
                if (
                    not allow_qpu_link
                    and is_qpu(src_name)
                    and is_qpu(dst_name)
                    and base_name(src_name) != base_name(dst_name)
                ):
                    continue
                edges[(src_name, dst_name)] = HCUEdge(
                    src=src_name,
                    dst=dst_name,
                    latency_s=edge.latency_s,
                    bandwidth_Bps=edge.bandwidth_Bps,
                )

    return HCUCompleteGraph(nodes=nodes, edges=edges)


__all__ = ["graph_with_replicas"]
