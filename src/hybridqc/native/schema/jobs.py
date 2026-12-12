"""Normalized native job schema and source-closure validation."""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Any

from .quality import (
    NativeQualityLoadSheddingContract,
    _quality_source_authority,
)
from .tasks import NativeStageTask
from .validation import _strict_i64, _strict_real


@dataclass(frozen=True)
class NativeJobSpec:
    job_id: int
    arrive_time_s: float
    workload: str
    tasks: tuple[NativeStageTask, ...]
    meta: dict[str, Any] = field(default_factory=dict)
    quality_load_shedding: NativeQualityLoadSheddingContract | None = None

    def __post_init__(self) -> None:
        contract = self.quality_load_shedding
        if contract is None:
            return
        if not isinstance(contract, NativeQualityLoadSheddingContract):
            raise TypeError("quality_load_shedding has the wrong type")
        canonical = _quality_source_authority(self.tasks)
        claimed = (
            contract.qa_source_task_ordinals,
            contract.dqc_source_task_ordinals,
            contract.first_pending_pre_dqc_probe_ordinal,
        )
        if claimed != canonical:
            raise ValueError("quality source ordinals or probe are not canonical")
        qa_sources = tuple(self.tasks[ordinal] for ordinal in canonical[0])

        if contract.generated_tasks:
            for generated, source in zip(contract.generated_tasks, qa_sources, strict=False):
                for name in (
                    "stage",
                    "device",
                    "qubits",
                    "payload_bytes",
                    "stage_id",
                    "device_base_id",
                ):
                    if getattr(generated, name) != getattr(source, name):
                        raise ValueError(f"generated_tasks {name} disagrees with source task")
                if struct.pack(">d", generated.mem_gb) != struct.pack(">d", source.mem_gb):
                    raise ValueError("generated_tasks mem_gb disagrees with source task")
                if generated.meta != source.meta:
                    raise ValueError("generated_tasks meta disagrees with source task")
        raw = contract.raw_facts
        expected_metadata = raw.source_metadata()
        for name, expected_value in expected_metadata.items():
            if name not in self.meta:
                raise ValueError(f"quality source metadata is missing {name}")
            actual = self.meta[name]
            if name == "qa_success_p":
                actual = _strict_real(name, actual)
                if struct.pack(">d", actual) != struct.pack(">d", expected_value):
                    raise ValueError(f"{name} disagrees with quality raw facts")
            elif name == "qa_success_p_source":
                if type(actual) is not str or actual != expected_value:
                    raise ValueError(f"{name} disagrees with quality raw facts")
            elif _strict_i64(name, actual) != expected_value:
                raise ValueError(f"{name} disagrees with quality raw facts")
        for alias, expected_value in (
            ("dqc_pub_count", raw.dqc_num_circuits),
            ("dqc_shots_per_pub", raw.dqc_shots),
        ):
            if alias in self.meta and _strict_i64(alias, self.meta[alias]) != expected_value:
                raise ValueError(f"{alias} disagrees with quality raw facts")

    def to_dict(self) -> dict[str, Any]:
        out = {
            "job_id": self.job_id,
            "arrive_time_s": self.arrive_time_s,
            "workload": self.workload,
            "tasks": [t.to_dict() for t in self.tasks],
            "meta": dict(self.meta),
        }
        if self.quality_load_shedding is not None:
            out["quality_load_shedding"] = self.quality_load_shedding.to_dict()
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NativeJobSpec:
        contract_data = data.get("quality_load_shedding")
        strict = contract_data is not None
        if strict:
            job_id = _strict_i64("job_id", data.get("job_id"))
            arrive_time_s = _strict_real("arrive_time_s", data.get("arrive_time_s"))
            if type(data.get("workload")) is not str:
                raise TypeError("workload must be a string")
            if type(data.get("tasks")) is not list or type(data.get("meta", {})) is not dict:
                raise TypeError("tasks and meta must be an array and object")
        else:
            job_id = int(data["job_id"])
            arrive_time_s = float(data.get("arrive_time_s", 0.0))
        return cls(
            job_id=job_id,
            arrive_time_s=arrive_time_s,
            workload=data["workload"] if strict else str(data.get("workload", "generic")),
            tasks=tuple(
                NativeStageTask.from_dict(task, strict=strict) for task in data.get("tasks", [])
            ),
            meta=dict(data.get("meta", {})),
            quality_load_shedding=(
                NativeQualityLoadSheddingContract.from_dict(contract_data)
                if contract_data is not None
                else None
            ),
        )
