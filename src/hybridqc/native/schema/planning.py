"""Validated native planning manifests and configuration."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from .validation import (
    _f64_bits,
    _require_exact_fields,
    _strict_f64_bits,
    _strict_i64,
    _strict_real,
    _strict_uint,
)


@dataclass(frozen=True)
class NativePlanningJobFact:
    job_id: int
    num_circuits: int
    shots: int
    circuit_len_us_f64_bits: str
    per_circuit_overhead_us_f64_bits: str
    per_shot_overhead_us_f64_bits: str
    execution_count: int
    predicted_work_s_f64_bits: str

    def __post_init__(self) -> None:
        _strict_i64("job_id", self.job_id)
        for name in ("num_circuits", "shots", "execution_count"):
            _strict_uint(name, getattr(self, name), 64)
        if self.execution_count != self.num_circuits * self.shots:
            raise ValueError("execution_count disagrees with num_circuits and shots")
        for name in (
            "circuit_len_us_f64_bits",
            "per_circuit_overhead_us_f64_bits",
            "per_shot_overhead_us_f64_bits",
            "predicted_work_s_f64_bits",
        ):
            _strict_f64_bits(name, getattr(self, name), canonical_zero=True)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NativePlanningJobFact:
        return cls(
            **_require_exact_fields(data, set(cls.__dataclass_fields__), "planning job facts")
        )


@dataclass(frozen=True)
class NativePlanningManifest:
    schema_version: int
    source_job_ids: tuple[int, ...]
    job_facts: tuple[NativePlanningJobFact, ...]
    batches: tuple[tuple[int, ...], ...]
    batch_order: tuple[int, ...]
    rule: str
    max_tasks: int
    max_total_exec: int
    max_batch_pred_time_s_f64_bits: str
    subjob_overhead_s_f64_bits: str
    rep_delay_us_f64_bits: str

    def __post_init__(self) -> None:
        if _strict_uint("schema_version", self.schema_version, 32) != 1:
            raise ValueError("planning manifest schema_version must be 1")
        if type(self.source_job_ids) is not tuple:
            raise TypeError("source_job_ids must be a tuple")
        for job_id in self.source_job_ids:
            _strict_i64("source_job_ids", job_id)
        if tuple(sorted(set(self.source_job_ids))) != self.source_job_ids:
            raise ValueError("source_job_ids must be strictly increasing")
        if type(self.job_facts) is not tuple or not all(
            isinstance(fact, NativePlanningJobFact) for fact in self.job_facts
        ):
            raise TypeError("job_facts must contain typed planning facts")
        if tuple(fact.job_id for fact in self.job_facts) != self.source_job_ids:
            raise ValueError("job_facts must exactly cover source_job_ids in canonical order")
        if type(self.batches) is not tuple:
            raise TypeError("batches must be a tuple")
        if any(type(batch) is not tuple or not batch for batch in self.batches):
            raise ValueError("batches must contain nonempty tuples")
        flattened: list[int] = []
        for batch in self.batches:
            for job_id in batch:
                _strict_i64("batch job id", job_id)
                flattened.append(job_id)
        if len(flattened) != len(set(flattened)):
            raise ValueError("planning batches contain a duplicate job")
        if set(flattened) != set(self.source_job_ids):
            raise ValueError("planning batches must exactly cover source_job_ids")
        if type(self.batch_order) is not tuple:
            raise TypeError("batch_order must be a tuple")
        for batch_index in self.batch_order:
            _strict_uint("batch_order", batch_index, 32)
        if tuple(sorted(self.batch_order)) != tuple(range(len(self.batches))):
            raise ValueError("batch_order must be a permutation of batch indices")
        if type(self.rule) is not str or self.rule not in {"spt", "lpt", "fifo"}:
            raise ValueError("planning rule must be spt, lpt, or fifo")
        for name in ("max_tasks", "max_total_exec"):
            value = _strict_uint(name, getattr(self, name), 64)
            if value == 0:
                raise ValueError(f"{name} must be positive")
        _strict_f64_bits(
            "max_batch_pred_time_s_f64_bits",
            self.max_batch_pred_time_s_f64_bits,
            positive=True,
            canonical_zero=True,
        )
        _strict_f64_bits(
            "subjob_overhead_s_f64_bits",
            self.subjob_overhead_s_f64_bits,
            canonical_zero=True,
        )
        _strict_f64_bits(
            "rep_delay_us_f64_bits",
            self.rep_delay_us_f64_bits,
            canonical_zero=True,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "source_job_ids": list(self.source_job_ids),
            "job_facts": [fact.to_dict() for fact in self.job_facts],
            "batches": [list(batch) for batch in self.batches],
            "batch_order": list(self.batch_order),
            "rule": self.rule,
            "max_tasks": self.max_tasks,
            "max_total_exec": self.max_total_exec,
            "max_batch_pred_time_s_f64_bits": self.max_batch_pred_time_s_f64_bits,
            "subjob_overhead_s_f64_bits": self.subjob_overhead_s_f64_bits,
            "rep_delay_us_f64_bits": self.rep_delay_us_f64_bits,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NativePlanningManifest:
        values = dict(
            _require_exact_fields(data, set(cls.__dataclass_fields__), "planning manifest")
        )
        for name in ("source_job_ids", "job_facts", "batches", "batch_order"):
            if type(values[name]) is not list:
                raise TypeError(f"planning manifest {name} must be an array")
        if any(type(batch) is not list for batch in values["batches"]):
            raise TypeError("planning manifest batches must contain arrays")
        values["source_job_ids"] = tuple(values["source_job_ids"])
        values["job_facts"] = tuple(
            NativePlanningJobFact.from_dict(fact) for fact in values["job_facts"]
        )
        values["batches"] = tuple(tuple(batch) for batch in values["batches"])
        values["batch_order"] = tuple(values["batch_order"])
        return cls(**values)


@dataclass(frozen=True)
class NativePlanningConfig:
    enabled: bool = False
    rule: str = "spt"
    max_tasks: int = 32
    max_total_exec: int = 2_000_000
    max_batch_pred_time_s: float = 6.0
    manifest: NativePlanningManifest | None = None

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool:
            raise TypeError("enabled must be a bool")
        if type(self.rule) is not str:
            raise TypeError("rule must be a string")
        rule = self.rule.strip().lower()
        if rule not in {"spt", "lpt", "fifo"}:
            raise ValueError("planning rule must be spt, lpt, or fifo")
        object.__setattr__(self, "rule", rule)
        for name in ("max_tasks", "max_total_exec"):
            value = _strict_i64(name, getattr(self, name), nonnegative=True)
            if value == 0:
                raise ValueError(f"{name} must be positive")
        pred_time = _strict_real("max_batch_pred_time_s", self.max_batch_pred_time_s)
        if pred_time <= 0.0:
            raise ValueError("max_batch_pred_time_s must be positive")
        object.__setattr__(self, "max_batch_pred_time_s", pred_time)
        if self.manifest is not None and not isinstance(self.manifest, NativePlanningManifest):
            raise TypeError("manifest has the wrong type")
        if not self.enabled and self.manifest is not None:
            raise ValueError("disabled planning cannot carry a manifest")
        if self.manifest is not None:
            manifest = self.manifest
            cap_bits = _f64_bits(self.max_batch_pred_time_s)
            if (
                manifest.rule != self.rule
                or manifest.max_tasks != self.max_tasks
                or manifest.max_total_exec != self.max_total_exec
                or manifest.max_batch_pred_time_s_f64_bits != cap_bits
            ):
                raise ValueError("planning manifest caps or rule disagree with config")

    def to_dict(self) -> dict[str, Any]:
        out = {
            "enabled": self.enabled,
            "rule": self.rule,
            "max_tasks": self.max_tasks,
            "max_total_exec": self.max_total_exec,
            "max_batch_pred_time_s": self.max_batch_pred_time_s,
        }
        if self.manifest is not None:
            out["manifest"] = self.manifest.to_dict()
        return out
