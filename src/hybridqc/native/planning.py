"""Planning helpers for native job preparation."""

from __future__ import annotations

from typing import Any, List, Optional

from hybridqc.hcu.runtime_profiles import IBMDQCModel
from hybridqc.simulator.workloads.spec import JobSpec


def apply_planning(jobs: List[JobSpec], dqc_model: IBMDQCModel, planning_cfg: Optional[Any]) -> List[JobSpec]:
    from .convert import _apply_planning

    return _apply_planning(jobs, dqc_model, planning_cfg)


__all__ = ["apply_planning"]
