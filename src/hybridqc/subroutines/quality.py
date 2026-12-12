"""Quality models and helpers for QA amplification / QA->DQC routing."""

from __future__ import annotations

from dataclasses import dataclass
import math
import struct
from typing import Optional

import random

from hybridqc.workloads.spec import JobSpec


class QualityModelBase:
    """Base class for quality models used to decide QA-only early exit."""

    def success_prob(self, job: JobSpec, reads: int) -> float:
        raise NotImplementedError

    def should_skip_dqc(self, job: JobSpec, reads: int, rng: random.Random) -> bool:
        raise NotImplementedError

    def required_reads(self, job: JobSpec, threshold: Optional[float] = None) -> int:
        raise NotImplementedError


@dataclass
class TimeToTargetQualityModel(QualityModelBase):
    """
    Option A: time-to-target success model.

    P(hit target) = 1 - (1 - p1)^R, where p1 is per-read success probability,
    and R is the number of QA reads (shots).
    """

    p1: float = 0.01
    threshold: float = 0.90
    mode: str = "threshold"  # "threshold" or "sample"
    p1_min: float = 1e-6
    p1_max: float = 0.5
    meta_key: str = "qa_success_p"

    def _job_p1(self, job: JobSpec) -> float:
        if job.meta and self.meta_key in job.meta:
            p1 = float(job.meta[self.meta_key])
        else:
            p1 = self.p1
        return max(self.p1_min, min(self.p1_max, p1))

    def success_prob(self, job: JobSpec, reads: int) -> float:
        p1 = self._job_p1(job)
        reads = max(0, int(reads))
        if reads <= 0:
            return 0.0
        return 1.0 - (1.0 - p1) ** reads

    def required_reads(self, job: JobSpec, threshold: Optional[float] = None) -> int:
        target = float(self.threshold if threshold is None else threshold)
        target = max(1e-6, min(1.0 - 1e-9, target))
        p1 = self._job_p1(job)
        denom = math.log(max(1e-12, 1.0 - p1))
        if denom >= 0.0:
            return 10**9
        reads = math.ceil(math.log(max(1e-12, 1.0 - target)) / denom)
        return max(1, int(reads))

    def should_skip_dqc(self, job: JobSpec, reads: int, rng: random.Random) -> bool:
        p_success = self.success_prob(job, reads)
        if self.mode == "sample":
            return rng.random() < p_success
        return p_success >= self.threshold


@dataclass(frozen=True)
class BacklogAwareLoadSheddingModel:
    """
    Backlog-aware reroute model.

    The simulator estimates whether staying on QA with additional reads can hit
    the requested confidence target before the job would meaningfully enter the
    DQC execution path. This is a load-shedding / rerouting model, not a pure
    quality-only early-exit model.
    """

    target_confidence: float = 0.90
    max_relative_amplification: float = 16.0
    reference_threshold: float = 0.90
    reference_multiplier: float = 4.0
    size_penalty_alpha: float = 0.35
    time_advantage_factor: float = 1.0
    max_dqc_logical_qubits: int = 64
    max_dqc_shots: int = 1_200
    max_dqc_circuits: int = 128
    meta_key: str = "qa_success_p"


@dataclass(frozen=True)
class QualityLoadSheddingRawFacts:
    qa_success_p_source: str
    qa_success_p_raw: float
    target_confidence_raw: float
    reference_threshold: float
    reference_multiplier: float
    max_relative_amplification: float
    size_penalty_alpha: float
    time_advantage_factor_f64_bits: str
    max_dqc_logical_qubits: int
    max_dqc_shots: int
    max_dqc_circuits: int
    qa_shots: int
    qa_baseline_shots: int
    qa_logical_qubits: int
    dqc_logical_qubits: int
    dqc_shots: int
    dqc_num_circuits: int


@dataclass(frozen=True)
class QualityLoadSheddingDerivedFacts:
    qa_success_p_clamped: float
    target_confidence_clamped: float
    dqc_qubit_term: float
    dqc_shot_term: float
    dqc_circuit_term: float
    qa_qubit_term: float
    weighted_size_term: float
    size_penalty: float
    required_reads: int
    penalized_target_reads: int
    current_reads: int
    extra_reads: int
    relative_amplification: float
    dqc_logical_qubits_gate_exceeded: bool
    dqc_shots_gate_exceeded: bool
    dqc_circuits_gate_exceeded: bool
    size_gate_exceeded: bool
    relative_amplification_gate_exceeded: bool


@dataclass(frozen=True)
class QualityLoadSheddingFacts(QualityLoadSheddingRawFacts, QualityLoadSheddingDerivedFacts):
    pass


def _quality_real(name: str, value: object) -> float:
    if type(value) not in (int, float):
        raise TypeError(f"{name} must be a real number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{name} must be finite")
    return result


def _quality_i64(name: str, value: object) -> int:
    if type(value) is not int:
        raise TypeError(f"{name} must be an integer")
    if not -(1 << 63) <= value <= (1 << 63) - 1:
        raise ValueError(f"{name} must fit in i64")
    return value


def _derive_quality_load_shedding(
    raw: QualityLoadSheddingRawFacts,
) -> QualityLoadSheddingDerivedFacts:
    p1 = max(1e-6, min(0.5, raw.qa_success_p_raw))
    target = max(1e-6, min(1.0 - 1e-9, raw.target_confidence_raw))
    required = max(1, math.ceil(math.log(1.0 - target) / math.log(1.0 - p1)))
    dq = max(0.0, raw.dqc_logical_qubits / 32.0 - 1.0)
    ds = max(0.0, raw.dqc_shots / 500.0 - 1.0)
    dc = max(0.0, raw.dqc_num_circuits / 64.0 - 1.0)
    qq = max(0.0, raw.qa_logical_qubits / 128.0 - 1.0)
    weighted = 0.45 * dq + 0.25 * ds + 0.20 * dc + 0.10 * qq
    penalty = max(1.0, 1.0 + raw.size_penalty_alpha * weighted)
    penalized = max(required, math.ceil(required * penalty))
    for name, value in (("required_reads", required), ("penalized_target_reads", penalized)):
        _quality_i64(name, value)
    current = max(1, raw.qa_shots)
    extra = max(0, penalized - current)
    _quality_i64("extra_reads", extra)
    relative = penalized / current
    q_gate = raw.dqc_logical_qubits > raw.max_dqc_logical_qubits
    s_gate = raw.dqc_shots > raw.max_dqc_shots
    c_gate = raw.dqc_num_circuits > raw.max_dqc_circuits
    derived = (
        p1, target, dq, ds, dc, qq, weighted, penalty,
        required, penalized, current, extra, relative,
        q_gate, s_gate, c_gate, q_gate or s_gate or c_gate,
        relative > raw.max_relative_amplification,
    )
    return QualityLoadSheddingDerivedFacts(*derived)


def build_quality_load_shedding_facts(
    job: JobSpec,
    *,
    qa_success_p: float,
    target_confidence: float,
    max_relative_amplification: float,
    size_penalty_alpha: float,
    time_advantage_factor: float,
    max_dqc_logical_qubits: int,
    max_dqc_shots: int,
    max_dqc_circuits: int,
    reference_threshold: float = 0.90,
    reference_multiplier: float = 4.0,
    qa_success_p_source: str = "job_metadata",
) -> QualityLoadSheddingFacts:
    if type(qa_success_p_source) is not str or qa_success_p_source not in {
        "job_metadata",
        "calibrated",
    }:
        raise ValueError("qa_success_p_source must be job_metadata or calibrated")
    p1_raw = _quality_real("qa_success_p", qa_success_p)
    target_raw = _quality_real("target_confidence", target_confidence)
    reference_threshold_value = _quality_real("reference_threshold", reference_threshold)
    reference_multiplier_value = _quality_real("reference_multiplier", reference_multiplier)
    relative_cap = _quality_real("max_relative_amplification", max_relative_amplification)
    alpha = _quality_real("size_penalty_alpha", size_penalty_alpha)
    time_factor = _quality_real("time_advantage_factor", time_advantage_factor)
    if not 0.0 <= reference_threshold_value <= 1.0:
        raise ValueError("reference_threshold must be in [0, 1]")
    if reference_multiplier_value < 1.0:
        raise ValueError("reference_multiplier must be >= 1")
    if relative_cap < 1.0:
        raise ValueError("max_relative_amplification must be >= 1")
    if alpha < 0.0:
        raise ValueError("size_penalty_alpha must be >= 0")
    if time_factor <= 0.0:
        raise ValueError("time_advantage_factor must be > 0")

    caps = tuple(
        _quality_i64(name, value)
        for name, value in (
            ("max_dqc_logical_qubits", max_dqc_logical_qubits),
            ("max_dqc_shots", max_dqc_shots),
            ("max_dqc_circuits", max_dqc_circuits),
        )
    )
    if any(value <= 0 for value in caps):
        raise ValueError("DQC size caps must be positive")
    max_qubits, max_shots, max_circuits = caps

    job_counts = {
        name: _quality_i64(name, getattr(job, name))
        for name in (
            "qa_shots", "qa_logical_qubits", "dqc_logical_qubits",
            "dqc_shots", "dqc_num_circuits",
        )
    }
    job_counts["qa_baseline_shots"] = _quality_i64(
        "qa_baseline_shots", job.meta.get("qa_baseline_shots", job.qa_shots)
    )

    raw = QualityLoadSheddingRawFacts(
        qa_success_p_source=qa_success_p_source,
        qa_success_p_raw=p1_raw,
        target_confidence_raw=target_raw,
        reference_threshold=reference_threshold_value,
        reference_multiplier=reference_multiplier_value,
        max_relative_amplification=relative_cap,
        size_penalty_alpha=alpha,
        time_advantage_factor_f64_bits=struct.pack(">d", time_factor).hex(),
        max_dqc_logical_qubits=max_qubits,
        max_dqc_shots=max_shots,
        max_dqc_circuits=max_circuits,
        **job_counts,
    )
    return QualityLoadSheddingFacts(**vars(raw), **vars(_derive_quality_load_shedding(raw)))


def job_size_penalty(job: JobSpec, *, alpha: float = 0.35) -> float:
    """
    Size-aware penalty for QA-only rerouting.

    Larger DQC-bound problems should require more QA effort before we consider
    bypassing DQC, because DQC is the better accuracy path for large jobs.
    """

    dqc_qubit_term = max(0.0, (float(job.dqc_logical_qubits) / 32.0) - 1.0)
    dqc_shot_term = max(0.0, (float(job.dqc_shots) / 500.0) - 1.0)
    dqc_circuit_term = max(0.0, (float(job.dqc_num_circuits) / 64.0) - 1.0)
    qa_qubit_term = max(0.0, (float(job.qa_logical_qubits) / 128.0) - 1.0)
    weighted = (
        0.45 * dqc_qubit_term
        + 0.25 * dqc_shot_term
        + 0.20 * dqc_circuit_term
        + 0.10 * qa_qubit_term
    )
    return max(1.0, 1.0 + alpha * weighted)


def calibrated_required_reads(
    job: JobSpec,
    *,
    reference_threshold: float = 0.90,
    reference_multiplier: float = 4.0,
    max_relative_amplification: float = 16.0,
    size_penalty_alpha: float = 0.35,
) -> int:
    """
    Calibrate per-job QA hardness so 1x QA is not trivially above target.

    We solve for a per-job `p1` such that the reference threshold is reached at
    roughly `reference_multiplier * size_penalty(job)` times the baseline reads,
    clipped by the relative amplification cap.
    """

    base_reads = max(1, int(job.meta.get("qa_baseline_shots", job.qa_shots)))
    size_factor = job_size_penalty(job, alpha=size_penalty_alpha)
    rel = min(float(max_relative_amplification), max(1.0, float(reference_multiplier) * size_factor))
    target_reads = max(1, int(math.ceil(base_reads * rel)))
    return target_reads


def calibrated_job_p1(
    job: JobSpec,
    *,
    reference_threshold: float = 0.90,
    reference_multiplier: float = 4.0,
    max_relative_amplification: float = 16.0,
    size_penalty_alpha: float = 0.35,
    p1_min: float = 1e-6,
    p1_max: float = 0.5,
) -> float:
    target = max(1e-6, min(1.0 - 1e-9, float(reference_threshold)))
    target_reads = calibrated_required_reads(
        job,
        reference_threshold=reference_threshold,
        reference_multiplier=reference_multiplier,
        max_relative_amplification=max_relative_amplification,
        size_penalty_alpha=size_penalty_alpha,
    )
    p1 = 1.0 - math.pow(max(1e-12, 1.0 - target), 1.0 / float(max(1, target_reads)))
    return max(p1_min, min(p1_max, p1))


def ensure_job_quality_metadata(
    job: JobSpec,
    *,
    meta_key: str = "qa_success_p",
    reference_threshold: float = 0.90,
    reference_multiplier: float = 4.0,
    max_relative_amplification: float = 16.0,
    size_penalty_alpha: float = 0.35,
) -> float:
    job.meta.setdefault("qa_baseline_shots", int(job.qa_shots))
    if meta_key in job.meta:
        return float(job.meta[meta_key])
    p1 = calibrated_job_p1(
        job,
        reference_threshold=reference_threshold,
        reference_multiplier=reference_multiplier,
        max_relative_amplification=max_relative_amplification,
        size_penalty_alpha=size_penalty_alpha,
    )
    job.meta[meta_key] = float(p1)
    return float(p1)


__all__ = [
    "BacklogAwareLoadSheddingModel",
    "QualityLoadSheddingFacts",
    "QualityModelBase",
    "TimeToTargetQualityModel",
    "build_quality_load_shedding_facts",
    "calibrated_job_p1",
    "calibrated_required_reads",
    "ensure_job_quality_metadata",
    "job_size_penalty",
]
