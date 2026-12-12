"""Normalized native stage-task schema."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from .validation import _strict_i32, _strict_i64, _strict_real


@dataclass(frozen=True)
class NativeStageTask:
    stage: str
    device: str
    duration_s: float
    mem_gb: float = 0.0
    qubits: int = 0
    payload_bytes: int = 0
    stage_id: int = 0
    device_base_id: int = 0
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["meta"] = dict(self.meta)
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, strict: bool = False) -> NativeStageTask:
        if strict:
            if type(data) is not dict:
                raise TypeError("source task must be an object")
            for name in ("stage", "device"):
                if type(data.get(name)) is not str:
                    raise TypeError(f"source task {name} must be a string")
            for name in ("duration_s", "mem_gb"):
                _strict_real(f"source task {name}", data.get(name, 0.0))
            for name in ("qubits", "payload_bytes"):
                _strict_i64(f"source task {name}", data.get(name, 0))
            for name in ("stage_id", "device_base_id"):
                _strict_i32(f"source task {name}", data.get(name, 0))
            if type(data.get("meta", {})) is not dict:
                raise TypeError("source task meta must be an object")
        return cls(
            stage=str(data["stage"]),
            device=str(data["device"]),
            duration_s=float(data["duration_s"]),
            mem_gb=float(data.get("mem_gb", 0.0)),
            qubits=int(data.get("qubits", 0)),
            payload_bytes=int(data.get("payload_bytes", 0)),
            stage_id=int(data.get("stage_id", 0)),
            device_base_id=int(data.get("device_base_id", 0)),
            meta=dict(data.get("meta", {})),
        )
