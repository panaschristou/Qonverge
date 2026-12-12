"""Validated quality load-shedding transport contract."""

from __future__ import annotations

import itertools
import math
import struct
from dataclasses import asdict, dataclass
from typing import Any, TypeVar, cast

from hybridqc.subroutines.quality import (
    QualityLoadSheddingDerivedFacts,
    QualityLoadSheddingRawFacts,
    _derive_quality_load_shedding,
)

from .tasks import NativeStageTask
from .validation import (
    _ceil_i64,
    _require_exact_fields,
    _strict_i32,
    _strict_i64,
    _strict_real,
)

_QualityTransportT = TypeVar("_QualityTransportT", bound="_QualityFactsTransport")


class _QualityFactsTransport:
    def to_dict(self) -> dict[str, Any]:
        return dict(vars(self))

    @classmethod
    def from_dict(cls: type[_QualityTransportT], data: dict[str, Any]) -> _QualityTransportT:
        fields = getattr(cls, "__dataclass_fields__", None)
        if not isinstance(fields, dict):
            raise TypeError(f"{cls.__name__} must be a dataclass transport")
        values = _require_exact_fields(data, set(fields), cls.__name__)
        constructor = cast(Any, cls)
        return cast(_QualityTransportT, constructor(**values))


@dataclass(frozen=True)
class NativeQualityLoadSheddingRawFacts(QualityLoadSheddingRawFacts, _QualityFactsTransport):
    def __post_init__(self) -> None:
        if type(self.qa_success_p_source) is not str or self.qa_success_p_source not in {
            "job_metadata",
            "calibrated",
        }:
            raise ValueError("qa_success_p_source must be job_metadata or calibrated")
        for name in ("qa_success_p_raw", "target_confidence_raw"):
            object.__setattr__(self, name, _strict_real(name, getattr(self, name)))
        reference_threshold = _strict_real("reference_threshold", self.reference_threshold)
        if not 0.0 <= reference_threshold <= 1.0:
            raise ValueError("reference_threshold must be in [0, 1]")
        object.__setattr__(self, "reference_threshold", reference_threshold)
        for name, lower in (
            ("reference_multiplier", 1.0),
            ("max_relative_amplification", 1.0),
            ("size_penalty_alpha", 0.0),
        ):
            value = _strict_real(name, getattr(self, name))
            if value < lower:
                raise ValueError(f"{name} is out of range")
            object.__setattr__(self, name, value)
        bits = self.time_advantage_factor_f64_bits
        if type(bits) is not str or len(bits) != 16 or bits != bits.lower():
            raise ValueError("time_advantage_factor_f64_bits must be 16 lowercase hex digits")
        try:
            decoded = struct.unpack(">d", bytes.fromhex(bits))[0]
        except (ValueError, struct.error) as exc:
            raise ValueError(
                "time_advantage_factor_f64_bits must be 16 lowercase hex digits"
            ) from exc
        if not math.isfinite(decoded) or decoded <= 0.0:
            raise ValueError("time_advantage_factor_f64_bits must encode a finite value > 0")
        for name in ("max_dqc_logical_qubits", "max_dqc_shots", "max_dqc_circuits"):
            value = _strict_i64(name, getattr(self, name), nonnegative=True)
            if value == 0:
                raise ValueError(f"{name} must be positive")
        for name in (
            "qa_shots",
            "qa_baseline_shots",
            "qa_logical_qubits",
            "dqc_logical_qubits",
            "dqc_shots",
            "dqc_num_circuits",
        ):
            _strict_i64(name, getattr(self, name))

    def source_metadata(self) -> dict[str, Any]:
        return {
            "qa_success_p_source": self.qa_success_p_source,
            "qa_success_p": self.qa_success_p_raw,
            **{
                name: getattr(self, name)
                for name in (
                    "qa_shots",
                    "qa_baseline_shots",
                    "qa_logical_qubits",
                    "dqc_logical_qubits",
                    "dqc_shots",
                    "dqc_num_circuits",
                )
            },
        }


@dataclass(frozen=True)
class NativeQualityLoadSheddingDerivedFacts(
    QualityLoadSheddingDerivedFacts, _QualityFactsTransport
):
    def __post_init__(self) -> None:
        for name in (
            "qa_success_p_clamped",
            "target_confidence_clamped",
            "dqc_qubit_term",
            "dqc_shot_term",
            "dqc_circuit_term",
            "qa_qubit_term",
            "weighted_size_term",
            "size_penalty",
            "relative_amplification",
        ):
            value = _strict_real(name, getattr(self, name))
            if value < 0.0:
                raise ValueError(f"{name} must be nonnegative")
            object.__setattr__(self, name, value)
        for name in ("required_reads", "penalized_target_reads", "current_reads", "extra_reads"):
            value = _strict_i64(name, getattr(self, name), nonnegative=True)
            if name != "extra_reads" and value == 0:
                raise ValueError(f"{name} must be positive")
        for name in (
            "dqc_logical_qubits_gate_exceeded",
            "dqc_shots_gate_exceeded",
            "dqc_circuits_gate_exceeded",
            "size_gate_exceeded",
            "relative_amplification_gate_exceeded",
        ):
            if type(getattr(self, name)) is not bool:
                raise TypeError(f"{name} must be a bool")


def _validate_quality_generated_task(task: NativeStageTask) -> None:
    if (
        type(task.stage) is not str
        or not task.stage
        or type(task.device) is not str
        or not task.device
    ):
        raise ValueError("generated_tasks stage and device must be nonempty")
    for name in ("duration_s", "mem_gb"):
        if _strict_real(f"generated_tasks {name}", getattr(task, name)) < 0.0:
            raise ValueError(f"generated_tasks {name} must be nonnegative")
    for name in ("qubits", "payload_bytes"):
        _strict_i64(f"generated_tasks {name}", getattr(task, name), nonnegative=True)
    for name in ("stage_id", "device_base_id"):
        _strict_i32(f"generated_tasks {name}", getattr(task, name), nonnegative=True)
    if type(task.meta) is not dict:
        raise TypeError("generated_tasks meta must be an object")
    if type(task.meta.get("bind_base")) is not str or not task.meta["bind_base"]:
        raise ValueError("generated_tasks bind_base must be a nonempty string")
    route_keys = ("route_src", "route_dst", "route_mode")
    if task.stage == "RECV_QA" and not all(
        type(task.meta.get(key)) is str and task.meta[key] for key in route_keys
    ):
        raise ValueError("generated RECV_QA route must be complete")
    if task.stage != "RECV_QA" and any(key in task.meta for key in route_keys):
        raise ValueError(f"generated {task.stage} operation must not carry route fields")


def _quality_generated_task_from_dict(data: dict[str, Any]) -> NativeStageTask:
    values = _require_exact_fields(
        data, set(NativeStageTask.__dataclass_fields__), "generated_tasks entry"
    )
    task = NativeStageTask(**values)
    _validate_quality_generated_task(task)
    return task


_QA_SOURCE_STAGES = ("QA_CTRL_PROGRAM", "QA", "QA_CTRL_READOUT", "RECV_QA")
_DQC_SOURCE_STAGES = ("SEND_DQC", "DQC_CTRL_STAGE", "DQC")
_PRE_DQC_PROBE_STAGES = {"COMPILATION_ANALYZE", "CUT_SELECT", "QEM_CALIBRATE"}


def _quality_source_authority(
    tasks: tuple[NativeStageTask, ...],
) -> tuple[tuple[int, int, int, int], tuple[int, int, int], int | None]:
    stages = tuple(task.stage for task in tasks)
    qa_start = next(
        (
            index
            for index in range(len(stages) - 3)
            if stages[index : index + 4] == _QA_SOURCE_STAGES
        ),
        None,
    )
    if qa_start is None:
        raise ValueError("canonical QA source tasks are missing")
    qa = (qa_start, qa_start + 1, qa_start + 2, qa_start + 3)
    dqc, cursor = [], qa[-1] + 1
    for stage in _DQC_SOURCE_STAGES:
        ordinal = next((i for i in range(cursor, len(stages)) if stages[i] == stage), None)
        if ordinal is None:
            raise ValueError("canonical DQC source tasks are missing")
        dqc.append(ordinal)
        cursor = ordinal + 1
    probe = next(
        (i for i in range(qa[-1] + 1, dqc[0]) if stages[i] in _PRE_DQC_PROBE_STAGES),
        None,
    )
    return qa, (dqc[0], dqc[1], dqc[2]), probe


@dataclass(frozen=True)
class NativeQualityLoadSheddingContract:
    schema_version: int
    formula_id: str
    formula_version: int
    qa_source_task_ordinals: tuple[int, int, int, int]
    dqc_source_task_ordinals: tuple[int, int, int]
    first_pending_pre_dqc_probe_ordinal: int | None
    generated_tasks: tuple[NativeStageTask, ...]
    raw_facts: NativeQualityLoadSheddingRawFacts
    derived_facts: NativeQualityLoadSheddingDerivedFacts

    def __post_init__(self) -> None:
        if _strict_i64("schema_version", self.schema_version, nonnegative=True) != 1:
            raise ValueError("schema_version must be 1")
        if type(self.formula_id) is not str or self.formula_id != "hybridqc.post_qa_load_shedding":
            raise ValueError("formula_id is not supported")
        if _strict_i64("formula_version", self.formula_version, nonnegative=True) != 1:
            raise ValueError("formula_version must be 1")
        for name, values, length in (
            ("qa_source_task_ordinals", self.qa_source_task_ordinals, 4),
            ("dqc_source_task_ordinals", self.dqc_source_task_ordinals, 3),
        ):
            if type(values) is not tuple or len(values) != length:
                raise TypeError(f"{name} must contain exactly {length} ordinals")
            for value in values:
                _strict_i64(name, value, nonnegative=True)
            if any(left >= right for left, right in itertools.pairwise(values)):
                raise ValueError(f"{name} must be strictly increasing")
        if any(
            right != left + 1
            for left, right in zip(
                self.qa_source_task_ordinals, self.qa_source_task_ordinals[1:], strict=False
            )
        ):
            raise ValueError("qa_source_task_ordinals must be contiguous")
        if self.dqc_source_task_ordinals[0] <= self.qa_source_task_ordinals[-1]:
            raise ValueError("DQC source ordinals must follow RECV_QA")
        probe = self.first_pending_pre_dqc_probe_ordinal
        if probe is not None:
            _strict_i64("first_pending_pre_dqc_probe_ordinal", probe, nonnegative=True)
            if not self.qa_source_task_ordinals[-1] < probe < self.dqc_source_task_ordinals[0]:
                raise ValueError("first_pending_pre_dqc_probe_ordinal is out of order")
        if not isinstance(self.raw_facts, NativeQualityLoadSheddingRawFacts):
            raise TypeError("raw_facts has the wrong type")
        if not isinstance(self.derived_facts, NativeQualityLoadSheddingDerivedFacts):
            raise TypeError("derived_facts has the wrong type")
        expected = NativeQualityLoadSheddingDerivedFacts(
            **vars(_derive_quality_load_shedding(self.raw_facts))
        )
        if self.raw_facts.qa_success_p_source == "calibrated":
            relative = min(
                self.raw_facts.max_relative_amplification,
                max(1.0, self.raw_facts.reference_multiplier * expected.size_penalty),
            )
            reads = max(
                1,
                _ceil_i64(
                    "calibrated target reads",
                    max(1, self.raw_facts.qa_baseline_shots) * relative,
                ),
            )
            target = max(1e-6, min(1.0 - 1e-9, self.raw_facts.reference_threshold))
            calibrated = max(1e-6, min(0.5, 1.0 - math.pow(max(1e-12, 1.0 - target), 1.0 / reads)))
            if abs(self.raw_facts.qa_success_p_raw - calibrated) > 1e-12 * max(
                abs(self.raw_facts.qa_success_p_raw), abs(calibrated), 1.0
            ):
                raise ValueError("calibrated qa_success_p disagrees with calibration authority")
        for name in expected.__dataclass_fields__:
            actual_value = getattr(self.derived_facts, name)
            expected_value = getattr(expected, name)
            if type(expected_value) is float:
                tolerance = 1e-12 * max(abs(actual_value), abs(expected_value), 1.0)
                if abs(actual_value - expected_value) > tolerance:
                    raise ValueError(f"{name} disagrees with the declared formula")
            elif actual_value != expected_value:
                raise ValueError(f"{name} disagrees with the declared formula")
        if type(self.generated_tasks) is not tuple:
            raise TypeError("generated_tasks must be a tuple")
        if self.derived_facts.extra_reads == 0:
            if self.generated_tasks:
                raise ValueError("generated_tasks must be empty when extra_reads is zero")
        elif tuple(task.stage for task in self.generated_tasks) != _QA_SOURCE_STAGES:
            raise ValueError("generated_tasks must contain the canonical four-stage sequence")
        for task in self.generated_tasks:
            if not isinstance(task, NativeStageTask):
                raise TypeError("generated_tasks must contain typed tasks")
            _validate_quality_generated_task(task)

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        for name in ("qa_source_task_ordinals", "dqc_source_task_ordinals", "generated_tasks"):
            out[name] = list(out[name])
        return out

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NativeQualityLoadSheddingContract:
        values = dict(
            _require_exact_fields(
                data, set(cls.__dataclass_fields__), "quality load-shedding contract"
            )
        )
        for name in ("qa_source_task_ordinals", "dqc_source_task_ordinals", "generated_tasks"):
            if type(values[name]) is not list:
                raise TypeError(f"{name} must be an array")
        for name in ("qa_source_task_ordinals", "dqc_source_task_ordinals"):
            values[name] = tuple(values[name])
        values["generated_tasks"] = tuple(
            _quality_generated_task_from_dict(task) for task in values["generated_tasks"]
        )
        values["raw_facts"] = NativeQualityLoadSheddingRawFacts.from_dict(values["raw_facts"])
        values["derived_facts"] = NativeQualityLoadSheddingDerivedFacts.from_dict(
            values["derived_facts"]
        )
        return cls(**values)
