"""Syndrome and feedback payload sizing for QEC traffic."""

from __future__ import annotations

from hybridqc.workloads.spec import JobSpec

from .codes import qec_code_stats
from .config import QECConfig


def qec_syndrome_bytes(job: JobSpec, cfg: QECConfig) -> int:
    if cfg.syndrome_bytes > 0:
        return int(cfg.syndrome_bytes)
    stats = qec_code_stats(job, cfg)
    bits = max(0.0, float(cfg.syndrome_bits_per_check)) * float(stats.checks)
    return max(0, int((bits + 7.0) // 8.0))


def qec_feedback_bytes(job: JobSpec, cfg: QECConfig) -> int:
    if cfg.feedback_bytes > 0:
        return int(cfg.feedback_bytes)
    stats = qec_code_stats(job, cfg)
    bits = max(0.0, float(cfg.feedback_bits_per_data_qubit)) * float(stats.data_qubits)
    return max(0, int((bits + 7.0) // 8.0))
