"""Planning helpers for native job preparation."""

from __future__ import annotations

from typing import Any

from hybridqc.hcu.runtime_profiles import IBMDQCModel
from hybridqc.modeling.workload import JobSpec


def apply_planning(
    jobs: list[JobSpec], dqc_model: IBMDQCModel, planning_cfg: Any | None
) -> list[JobSpec]:
    from .lowering.planning import _apply_planning

    return _apply_planning(jobs, dqc_model, planning_cfg)


__all__ = ["apply_planning"]
