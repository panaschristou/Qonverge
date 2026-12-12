"""Engine-neutral simulation configuration shared by native adapters."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class SimulationConfig:
    horizon_s: float = 200.0
    seed: int = 0
    dqc_allocation_mode: str = "monolithic_cohort"
    dqc_partition_count: int = 1
    dqc_partition_qubits: int = 0
    grounding_enabled: bool = False
    grounding_seed: int | None = None
    grounding_link_profiles: dict[str, dict[str, Any]] = field(default_factory=dict)
    grounding_machine_profiles: dict[str, dict[str, Any]] = field(default_factory=dict)
    grounding_fault_profiles: dict[str, dict[str, Any]] = field(default_factory=dict)
    grounding_link_profile_by_stage: dict[str, str] = field(default_factory=dict)
    grounding_machine_profile_by_stage: dict[str, str] = field(default_factory=dict)
    grounding_machine_profile_by_resource: dict[str, str] = field(default_factory=dict)
    grounding_fault_profile_by_stage: dict[str, str] = field(default_factory=dict)
    grounding_fault_profile_by_resource: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.dqc_allocation_mode = normalize_dqc_allocation_mode(self.dqc_allocation_mode)


def normalize_dqc_allocation_mode(mode: str) -> str:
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
    normalized = aliases.get(str(mode).strip().lower(), str(mode).strip().lower())
    accepted = {
        "monolithic_exclusive",
        "monolithic_cohort",
        "monolithic_multiprogramming",
        "partitioned_exclusive",
    }
    if normalized not in accepted:
        raise ValueError(
            "DQC allocation mode must be one of: 'monolithic_exclusive', "
            "'monolithic_cohort', 'monolithic_multiprogramming', "
            "'partitioned_exclusive'"
        )
    return normalized


__all__ = ["SimulationConfig", "normalize_dqc_allocation_mode"]
