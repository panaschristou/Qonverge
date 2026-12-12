"""Subroutine stage groups for HCU runtime expansion."""

from __future__ import annotations

from hybridqc.subroutines.compilation import COMPILATION_STAGES
from hybridqc.subroutines.circuit_cutting import CUTTING_STAGES
from hybridqc.subroutines.qec import QEC_STAGES
from hybridqc.subroutines.qem import QEM_STAGES

SUBROUTINE_STAGE_GROUPS = {
    "qec": set(QEC_STAGES),
    "compilation": set(COMPILATION_STAGES),
    "circuit_cutting": set(CUTTING_STAGES),
    "qem": set(QEM_STAGES),
}

__all__ = ["SUBROUTINE_STAGE_GROUPS"]
