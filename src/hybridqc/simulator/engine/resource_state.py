"""Resource, task, and simulator configuration types for the HCU engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from hybridqc.simulator.workloads.spec import Device, JobSpec, Stage


@dataclass
class Resource:
    name: Device
    num_devices: int
    memory_gb: float = 0.0
    qubits: int = 0
    devices_in_use: int = 0
    memory_in_use_gb: float = 0.0
    qubits_in_use: int = 0
    queue: List["Task"] = field(default_factory=list)

    def effective_mem_gb(self, task: "Task") -> float:
        mem = max(0.0, float(task.mem_gb))
        if self.memory_gb > 0.0 and mem > self.memory_gb:
            return self.memory_gb
        return mem

    def can_start(self, task: "Task", base: str) -> bool:
        if base in ("CPU", "GPU"):
            if self.devices_in_use >= self.num_devices:
                return False
            if self.memory_gb > 0.0 and task.mem_gb > 0.0:
                return (self.memory_in_use_gb + self.effective_mem_gb(task)) <= self.memory_gb
            return True
        if base in ("QA", "DQC"):
            if self.qubits <= 0 or task.qubits <= 0:
                return True
            return (self.qubits_in_use + task.qubits) <= self.qubits
        if self.devices_in_use >= self.num_devices:
            return False
        if self.memory_gb > 0.0 and task.mem_gb > 0.0:
            return (self.memory_in_use_gb + self.effective_mem_gb(task)) <= self.memory_gb
        return self.devices_in_use < self.num_devices


@dataclass(order=True)
class Event:
    time: float
    seq: int
    kind: str = field(compare=False)
    payload: Any = field(compare=False)


@dataclass
class Task:
    job: Optional[JobSpec]
    stage: Stage
    device: Device
    duration_s: float
    enqueued_at: float
    mem_gb: float = 0.0
    qubits: int = 0
    pipeline_idx: Optional[int] = None
    info: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SimConfig:
    horizon_s: float = 200.0
    seed: int = 0
    dqc_allocation_mode: str = "monolithic_cohort"
    dqc_partition_count: int = 1
    dqc_partition_qubits: int = 0
    grounding_enabled: bool = False
    grounding_seed: Optional[int] = None
    grounding_link_profiles: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    grounding_machine_profiles: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    grounding_fault_profiles: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    grounding_link_profile_by_stage: Dict[str, str] = field(default_factory=dict)
    grounding_machine_profile_by_stage: Dict[str, str] = field(default_factory=dict)
    grounding_machine_profile_by_resource: Dict[str, str] = field(default_factory=dict)
    grounding_fault_profile_by_stage: Dict[str, str] = field(default_factory=dict)
    grounding_fault_profile_by_resource: Dict[str, str] = field(default_factory=dict)


@dataclass
class StepConfig:
    dt_s: float = 0.001
    horizon_s: float = 200.0
    seed: int = 0


@dataclass
class RunningTask:
    task: Task
    remaining_s: float


def normalize_dqc_allocation_mode(mode: str) -> str:
    m = str(mode).strip().lower()
    aliases = {
        "exclusive": "monolithic_exclusive",
        "monolithic": "monolithic_exclusive",
        "cohort": "monolithic_cohort",
        "gang": "monolithic_cohort",
        "batch_cohort": "monolithic_cohort",
        "multiprogrammed": "monolithic_multiprogramming",
        "multiprogramming": "monolithic_multiprogramming",
        "partitioned": "partitioned_exclusive",
    }
    m = aliases.get(m, m)
    if m not in (
        "monolithic_exclusive",
        "monolithic_cohort",
        "monolithic_multiprogramming",
        "partitioned_exclusive",
    ):
        raise ValueError(
            "DQC allocation mode must be one of: "
            "'monolithic_exclusive', 'monolithic_cohort', "
            "'monolithic_multiprogramming', 'partitioned_exclusive'"
        )
    return m


__all__ = [
    "Event",
    "Resource",
    "RunningTask",
    "SimConfig",
    "StepConfig",
    "Task",
    "normalize_dqc_allocation_mode",
]
