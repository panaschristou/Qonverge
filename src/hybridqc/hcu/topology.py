"""Graph primitives and helpers for HCU topologies."""

from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Dict, Iterable, Optional

from .links import ControllerQPULinkModel, CryogenicCoaxLink, Edge, HCUEdge, NVQLinkModel
from .devices import ControlModel, HCUNode, Node


@dataclass
class HCUCompleteGraph:
    nodes: Dict[Node, HCUNode]
    edges: Dict[Edge, HCUEdge]

    def has_edge(self, u: Node, v: Node) -> bool:
        return (u, v) in self.edges

    def edge_time_s(self, u: Node, v: Node, bytes_payload: int) -> float:
        edge = self.edges[(u, v)]
        payload = max(0, int(bytes_payload))
        chunk_caps = [
            int(self.nodes[name].memory_gb * 1_000_000_000)
            for name in (u, v)
            if name in self.nodes and self.nodes[name].memory_gb > 0.0
        ]
        max_chunk = min(chunk_caps) if chunk_caps else 0
        chunks = max(1, math.ceil(payload / max_chunk)) if max_chunk > 0 and payload > max_chunk else 1
        if edge.bandwidth_Bps <= 0.0:
            return edge.latency_s * chunks
        return (edge.latency_s * chunks) + (payload / edge.bandwidth_Bps)


@dataclass
class GraphBuilder:
    nodes: Dict[Node, HCUNode] = field(default_factory=dict)
    edges: Dict[Edge, HCUEdge] = field(default_factory=dict)

    def add_node(
        self,
        name: Node,
        num_devices: int = 1,
        memory_gb: float = 0.0,
        qubits: int = 0,
        notes: str = "",
    ) -> "GraphBuilder":
        self.nodes[name] = HCUNode(
            name=name,
            num_devices=num_devices,
            memory_gb=memory_gb,
            qubits=qubits,
            notes=notes,
        )
        return self

    def add_edge(
        self, src: Node, dst: Node, latency_s: float, bandwidth_Bps: float
    ) -> "GraphBuilder":
        self.edges[(src, dst)] = HCUEdge(src=src, dst=dst, latency_s=latency_s, bandwidth_Bps=bandwidth_Bps)
        return self

    def add_bi_edge(
        self, u: Node, v: Node, latency_s: float, bandwidth_Bps: float
    ) -> "GraphBuilder":
        self.add_edge(u, v, latency_s, bandwidth_Bps)
        self.add_edge(v, u, latency_s, bandwidth_Bps)
        return self

    def add_edges_from(
        self, edges: Iterable[Tuple[Node, Node, float, float]]
    ) -> "GraphBuilder":
        for src, dst, latency_s, bandwidth_Bps in edges:
            self.add_edge(src, dst, latency_s, bandwidth_Bps)
        return self

    def build(self) -> HCUCompleteGraph:
        return HCUCompleteGraph(nodes=dict(self.nodes), edges=dict(self.edges))


def graph_from_dict(spec: dict) -> HCUCompleteGraph:
    """
    Build a graph from a plain dict.

    Expected format:
      {
        "nodes": {
          "CPU": {"num_devices": 4, "memory_gb": 256},
          "GPU": {"num_devices": 4, "memory_gb": 320}
        },
        "edges": [
          {"src": "CPU", "dst": "GPU", "latency_s": 2e-6, "bandwidth_Bps": 25e9},
          {"src": "CPU", "dst": "QA", "latency_s": 3.84e-6, "bandwidth_Bps": 50e9}
        ]
      }
    """
    builder = GraphBuilder()
    for name, cfg in spec.get("nodes", {}).items():
        num_devices = int(cfg.get("num_devices", cfg.get("capacity", 1)))
        builder.add_node(
            name=name,
            num_devices=num_devices,
            memory_gb=float(cfg.get("memory_gb", 0.0)),
            qubits=int(cfg.get("qubits", 0)),
            notes=str(cfg.get("notes", "")),
        )
    for edge in spec.get("edges", []):
        builder.add_edge(
            src=edge["src"],
            dst=edge["dst"],
            latency_s=float(edge.get("latency_s", 0.0)),
            bandwidth_Bps=float(edge.get("bandwidth_Bps", 0.0)),
        )
    return builder.build()


def make_default_hcu_graph(
    *,
    cpu_num_devices: int = 4,
    gpu_num_devices: int = 4,
    qa_qubits: int = 5_000,
    dqc_qubits: int = 127,
    qa_ctrl_num_devices: int = 1,
    dqc_ctrl_num_devices: int = 1,
    controller_memory_gb: float = 16.0,
    nvq: Optional[NVQLinkModel] = None,
    ctrl_qpu_link: Optional[ControllerQPULinkModel] = None,
    qec_dedicated_num_devices: int = 1,
    control: Optional[ControlModel] = None,
) -> HCUCompleteGraph:
    nvq = nvq or NVQLinkModel()
    ctrl_qpu_link = ctrl_qpu_link or CryogenicCoaxLink()
    host_latency_s = nvq.rtt_latency_us * 1e-6
    host_bw_Bps = nvq.bandwidth_GBps * 1e9
    ctrl_qpu_latency_s = ctrl_qpu_link.rtt_latency_us * 1e-6
    ctrl_qpu_bw_Bps = ctrl_qpu_link.bandwidth_GBps * 1e9
    if control is not None:
        qa_ctrl_num_devices = control.qa_ctrl_capacity
        dqc_ctrl_num_devices = control.dqc_ctrl_capacity

    builder = GraphBuilder()
    builder.add_node("CPU", cpu_num_devices, memory_gb=64 * cpu_num_devices, notes="Host CPUs")
    builder.add_node(
        "GPU", gpu_num_devices, memory_gb=80 * gpu_num_devices, notes="Accelerator GPUs"
    )
    builder.add_node("QA_CTRL", qa_ctrl_num_devices, memory_gb=controller_memory_gb, notes="QA controller/gateway")
    builder.add_node("QA", 1, qubits=qa_qubits, notes="Quantum Annealer")
    builder.add_node("DQC_CTRL", dqc_ctrl_num_devices, memory_gb=controller_memory_gb, notes="DQC controller/gateway")
    builder.add_node("DQC", 1, qubits=dqc_qubits, notes="Digital Gate-Model QPU")
    if qec_dedicated_num_devices > 0:
        builder.add_node(
            "QEC_DEDICATED",
            qec_dedicated_num_devices,
            notes="Dedicated QEC decoder accelerator pool",
        )

    builder.add_bi_edge("CPU", "GPU", latency_s=2e-6, bandwidth_Bps=25e9)
    builder.add_bi_edge("CPU", "QA_CTRL", latency_s=host_latency_s, bandwidth_Bps=host_bw_Bps)
    builder.add_bi_edge("CPU", "DQC_CTRL", latency_s=host_latency_s, bandwidth_Bps=host_bw_Bps)
    builder.add_bi_edge("GPU", "QA_CTRL", latency_s=host_latency_s, bandwidth_Bps=host_bw_Bps)
    builder.add_bi_edge("GPU", "DQC_CTRL", latency_s=host_latency_s, bandwidth_Bps=host_bw_Bps)
    builder.add_bi_edge("QA_CTRL", "QA", latency_s=ctrl_qpu_latency_s, bandwidth_Bps=ctrl_qpu_bw_Bps)
    builder.add_bi_edge("DQC_CTRL", "DQC", latency_s=ctrl_qpu_latency_s, bandwidth_Bps=ctrl_qpu_bw_Bps)
    if qec_dedicated_num_devices > 0:
        builder.add_bi_edge("DQC_CTRL", "QEC_DEDICATED", latency_s=ctrl_qpu_latency_s, bandwidth_Bps=ctrl_qpu_bw_Bps)

    return builder.build()


__all__ = [
    "Edge",
    "GraphBuilder",
    "HCUCompleteGraph",
    "HCUEdge",
    "HCUNode",
    "Node",
    "graph_from_dict",
    "make_default_hcu_graph",
]
