"""Quality models and helpers for QA amplification / QA->DQC routing."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Optional

import random

from hybridqc.simulator.workloads.spec import JobSpec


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
    "QualityModelBase",
    "TimeToTargetQualityModel",
    "calibrated_job_p1",
    "calibrated_required_reads",
    "ensure_job_quality_metadata",
    "job_size_penalty",
]
