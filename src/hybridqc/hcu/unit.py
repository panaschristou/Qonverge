"""Hybrid Compute Unit (HCU) descriptor."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .links import NVQLinkModel
from .devices import ControlModel
from .runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
)

@dataclass
class HybridQuantumComputeUnit:
    """Logical container for hybrid classical/QA/DQC resources plus timing models."""

    cpu_slots: int = 4
    gpu_slots: int = 4
    qa_slots: int = 1
    dqc_slots: int = 1
    control: ControlModel = field(default_factory=ControlModel)
    control_runtime: ControlRuntimeModel = field(default_factory=ControlRuntimeModel)
    nvq: NVQLinkModel = field(default_factory=NVQLinkModel)
    qa: DWaveQAModel = field(default_factory=DWaveQAModel)
    dqc: IBMDQCModel = field(default_factory=IBMDQCModel)
    classical: ClassicalRuntimeModel = field(default_factory=ClassicalRuntimeModel)
    hcu_index: int = 0
    notes: Optional[str] = None

    @property
    def hqcu_index(self) -> int:
        return self.hcu_index

    @hqcu_index.setter
    def hqcu_index(self, value: int) -> None:
        self.hcu_index = value

    def transfer_time_s(self, bytes_payload: int) -> float:
        return self.nvq.transfer_time_s(bytes_payload)

    def qa_job_time_s(self, shots: int) -> float:
        return self.qa.job_time_s(shots)

    def qa_qpu_access_time_s(
        self,
        shots: int,
        *,
        physical_qubits_used: int = 0,
        chain_length_mean: float = 0.0,
    ) -> float:
        return self.qa.qpu_access_time_s(
            shots=shots,
            physical_qubits_used=physical_qubits_used,
            chain_length_mean=chain_length_mean,
        )

    def dqc_job_time_s(
        self, num_circuits: int, shots: int, circuit_len_us: Optional[float] = None
    ) -> float:
        return self.dqc.job_time_s(num_circuits, shots, circuit_len_us)

__all__ = ["HybridQuantumComputeUnit"]
