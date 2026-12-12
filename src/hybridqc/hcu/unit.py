"""Hybrid Compute Unit (HCU) descriptor."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from .links import NVQLinkModel
from .devices import ControlModel
from .runtime_profiles import (
    ClassicalRuntimeModel,
    ControlRuntimeModel,
    DWaveQAModel,
    IBMDQCModel,
)

if TYPE_CHECKING:
    from hybridqc.simulator.workloads.spec import JobSpec, Stage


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

    def stage_time_s(self, job: JobSpec, stage: Stage) -> float:
        if stage == "PRE":
            if job.pre_ops is not None:
                return self.classical.ops_time_s(job.pre_ops, "CPU")
            return job.t_pre_cpu_s
        if stage == "MID":
            if job.mid_ops is not None:
                return self.classical.ops_time_s(job.mid_ops, "CPU")
            return job.t_mid_cpu_s
        if stage == "TRANSFORM":
            if job.transform_ops is not None:
                return self.classical.ops_time_s(job.transform_ops, "CPU")
            return job.t_transform_cpu_s
        if stage == "POST":
            if job.post_ops is not None:
                return self.classical.ops_time_s(job.post_ops, "CPU")
            return job.t_post_cpu_s
        if stage == "SEND_QA":
            return self.nvq.transfer_time_s(job.qa_in_bytes)
        if stage == "QA_CTRL_PROGRAM":
            return self.control_runtime.qa_ctrl_program_time_s(self.qa)
        if stage == "RECV_QA":
            return self.nvq.transfer_time_s(job.qa_out_bytes)
        if stage == "QA_CTRL_READOUT":
            return self.control_runtime.qa_ctrl_readout_time_s(self.qa, job.qa_shots)
        if stage == "SEND_DQC":
            return self.nvq.transfer_time_s(job.dqc_in_bytes)
        if stage == "DQC_CTRL_STAGE":
            return self.control_runtime.dqc_ctrl_stage_time_s(self.dqc)
        if stage == "RECV_DQC":
            return self.nvq.transfer_time_s(job.dqc_out_bytes)
        if stage == "DQC_CTRL_READOUT":
            return self.control_runtime.dqc_ctrl_readout_time_s()
        if stage == "QA":
            meta = job.meta or {}
            return self.qa.exec_time_s(
                job.qa_shots,
                physical_qubits_used=int(
                    meta.get("qa_physical_qubits_used", meta.get("physical_qubits_used", 0))
                    or 0
                ),
                chain_length_mean=float(
                    meta.get("qa_chain_length_mean", meta.get("chain_length_mean", 0.0))
                    or 0.0
                ),
            )
        if stage == "DQC":
            circuit_len_us = (
                self.dqc.circuit_len_us_from_depth(job.dqc_depth)
                if job.dqc_depth is not None
                else job.dqc_circuit_len_us
            )
            return self.dqc.exec_time_s(
                job.dqc_num_circuits, job.dqc_shots, circuit_len_us
            )
        raise ValueError(f"Unknown stage: {stage}")


__all__ = ["HybridQuantumComputeUnit"]
