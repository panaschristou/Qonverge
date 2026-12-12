"""Workload definitions for the HCU simulator."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple

Device = str
Stage = str

STAGES: Tuple[Stage, ...] = (
    "PRE",
    "SEND_QA",
    "QA_CTRL_PROGRAM",
    "QA",
    "QA_CTRL_READOUT",
    "RECV_QA",
    "MID",
    "TRANSFORM",
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
    "POST",
)


@dataclass
class JobSpec:
    job_id: int
    arrive_time_s: float = 0.0
    workload: str = "generic"
    meta: Dict[str, Any] = field(default_factory=dict)

    qa_in_bytes: int = 4_096
    qa_out_bytes: int = 8_192
    dqc_in_bytes: int = 16_384
    dqc_out_bytes: int = 8_192

    qa_shots: int = 1_000

    qa_logical_qubits: int = 128

    dqc_num_circuits: int = 64
    dqc_shots: int = 1_000
    dqc_circuit_len_us: float = 80.0
    dqc_logical_qubits: int = 32
    dqc_depth: Optional[int] = None
    param_count: Optional[int] = None
    classical_mem_gb: float = 4.0

    gate_count_1q: Optional[int] = None
    gate_count_2q: Optional[int] = None

    t_pre_cpu_s: float = 0.020
    t_mid_cpu_s: float = 0.015
    t_transform_cpu_s: float = 0.005
    t_post_cpu_s: float = 0.010

    pre_ops: Optional[float] = None
    mid_ops: Optional[float] = None
    transform_ops: Optional[float] = None
    post_ops: Optional[float] = None

    t_pre_gpu_s: Optional[float] = None
    t_mid_gpu_s: Optional[float] = None
    t_transform_gpu_s: Optional[float] = None
    t_post_gpu_s: Optional[float] = None

    pipeline: Optional[Tuple[Stage, ...]] = None
    classical_devices: Optional[Dict[Stage, str]] = None


__all__ = ["Device", "Stage", "STAGES", "JobSpec"]
