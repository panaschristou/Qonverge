"""Top-level native simulation request schema."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .configuration import NativePolicyConfig, NativeRuntimeConfig, NativeSimConfig
from .topology import NativeGraphSpec


@dataclass(frozen=True)
class NativeConfig:
    schema_version: int
    graph: NativeGraphSpec
    sim: NativeSimConfig
    policy: NativePolicyConfig
    runtime: NativeRuntimeConfig = field(default_factory=NativeRuntimeConfig)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "graph": self.graph.to_dict(),
            "sim": self.sim.to_dict(),
            "policy": self.policy.to_dict(),
            "runtime": self.runtime.to_dict(),
            "metadata": dict(self.metadata),
        }
