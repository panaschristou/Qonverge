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


@dataclass(frozen=True)
class DQCPubSpec:
    """A single DQC PUB execution unit inside a DQC stage.

    ``protected_lifetime_us`` is the per-shot interval protected by QEC.
    ``resource_occupied_s`` may override total DQC-resource occupancy when a
    calibrated backend/runtime model supplies it. Otherwise occupancy is:
    setup + shots * (protected lifetime + readout/reset) + inter-PUB gap.
    """

    protected_lifetime_us: float
    shots: int = 1
    pub_id: str = ""
    setup_s: float = 0.0
    readout_reset_s: float = 0.0
    inter_pub_gap_s: float = 0.0
    resource_occupied_s: Optional[float] = None
    parameter_bindings: int = 1
    observable_groups: int = 1
    qec_enabled: bool = True

    def __post_init__(self) -> None:
        if self.protected_lifetime_us < 0.0:
            raise ValueError("DQCPubSpec.protected_lifetime_us must be >= 0")
        if int(self.shots) < 1:
            raise ValueError("DQCPubSpec.shots must be >= 1")
        for name in ("setup_s", "readout_reset_s", "inter_pub_gap_s"):
            if float(getattr(self, name)) < 0.0:
                raise ValueError(f"DQCPubSpec.{name} must be >= 0")
        if self.resource_occupied_s is not None and float(self.resource_occupied_s) < 0.0:
            raise ValueError("DQCPubSpec.resource_occupied_s must be >= 0")
        if int(self.parameter_bindings) < 1:
            raise ValueError("DQCPubSpec.parameter_bindings must be >= 1")
        if int(self.observable_groups) < 1:
            raise ValueError("DQCPubSpec.observable_groups must be >= 1")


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

    # Canonical DQC primitive semantics. The legacy dqc_num_circuits/dqc_shots
    # fields remain as compatibility aliases throughout the current engine.
    dqc_pub_count: Optional[int] = None
    dqc_shots_per_pub: Optional[int] = None
    dqc_parameter_bindings_per_pub: int = 1
    dqc_observable_groups_per_pub: int = 1
    dqc_runtime_execution_mode: str = "job"
    dqc_pubs: Optional[Tuple[DQCPubSpec, ...]] = None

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

    def effective_dqc_pub_count(self) -> int:
        if self.dqc_pubs:
            return max(1, len(tuple(self.dqc_pubs)))
        if self.dqc_pub_count is not None:
            return max(1, int(self.dqc_pub_count))
        return max(1, int(self.dqc_num_circuits))

    def effective_dqc_shots_per_pub(self) -> int:
        if self.dqc_pubs:
            return max(1, int(tuple(self.dqc_pubs)[0].shots))
        if self.dqc_shots_per_pub is not None:
            return max(1, int(self.dqc_shots_per_pub))
        return max(1, int(self.dqc_shots))


__all__ = ["Device", "Stage", "STAGES", "DQCPubSpec", "JobSpec"]
