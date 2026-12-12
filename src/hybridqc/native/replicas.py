"""Replica-node selection for native lowering."""

from __future__ import annotations

from typing import Dict, List

from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.simulator.workloads.spec import JobSpec

from .schema_ids import base_node_name


def pick_node(graph: HCUCompleteGraph, base: str) -> str:
    if base in graph.nodes:
        return base
    candidates = [name for name in graph.nodes if base_node_name(name) == base]
    if candidates:
        return sorted(candidates)[0]
    return base


class ReplicaChooser:
    """Deterministically spread lowered jobs across explicit graph replicas."""

    def __init__(self, graph: HCUCompleteGraph) -> None:
        self.graph = graph
        self.loads: Dict[str, float] = {name: 0.0 for name in graph.nodes}
        self.queues: Dict[str, int] = {name: 0 for name in graph.nodes}
        self.groups: Dict[str, List[str]] = {}
        for name in graph.nodes:
            base = base_node_name(name)
            self.groups.setdefault(base, []).append(name)
        for names in self.groups.values():
            names.sort()

    def _choices(self, base: str) -> List[str]:
        if base in self.graph.nodes:
            return list(self.groups.get(base, [base]))
        return list(self.groups.get(base, []))

    @staticmethod
    def _job_key(base: str) -> str:
        if base == "QA":
            return "qa_node"
        if base == "DQC":
            return "dqc_node"
        if base == "QA_CTRL":
            return "qa_ctrl_node"
        if base == "DQC_CTRL":
            return "dqc_ctrl_node"
        return f"{base.lower()}_node"

    @staticmethod
    def _unit(job: JobSpec, base: str) -> float:
        if base == "QA":
            return float(max(1, int(job.qa_logical_qubits)))
        if base == "DQC":
            return float(max(1, int(job.dqc_logical_qubits)))
        return 1.0

    def pick(self, job: JobSpec, base: str) -> str:
        key = self._job_key(base)
        existing = str(job.meta.get(key, ""))
        if existing in self.graph.nodes:
            return existing
        choices = self._choices(base)
        if not choices:
            return base
        chosen = min(
            choices,
            key=lambda name: (self.loads.get(name, 0.0), self.queues.get(name, 0), name),
        )
        self.loads[chosen] = self.loads.get(chosen, 0.0) + self._unit(job, base)
        self.queues[chosen] = self.queues.get(chosen, 0) + 1
        job.meta[key] = chosen
        return chosen


__all__ = ["ReplicaChooser", "pick_node"]
