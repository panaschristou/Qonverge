"""Normalized native topology schemas."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class NativeNodeSpec:
    id: str
    base: str
    num_devices: int
    memory_gb: float
    qubits: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeEdgeSpec:
    src: str
    dst: str
    latency_s: float
    bandwidth_Bps: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class NativeGraphSpec:
    nodes: tuple[NativeNodeSpec, ...]
    edges: tuple[NativeEdgeSpec, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
        }
