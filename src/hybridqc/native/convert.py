"""Stable facade for native schema lowering.

Canonical implementations live in :mod:`hybridqc.native.lowering`.  This
module retains the documented conversion entry points while delegating all
behavior to those domain owners.
"""

from __future__ import annotations

from .lowering.configuration import build_native_config, normalize_policy, normalize_sim_config
from .lowering.graph import normalize_graph
from .lowering.jobs import normalize_jobs
from .lowering.planning import (
    build_planning_manifest,
    normalize_planning_config,
)
from .lowering.quality import (
    normalize_quality_config,
)
from .lowering.subroutines import (
    build_legacy_arrival_replay_config,
    normalize_arrival_config,
    normalize_compilation_config,
    normalize_cutting_config,
    normalize_qec_config,
    normalize_qem_config,
)

__all__ = [
    "build_legacy_arrival_replay_config",
    "build_native_config",
    "build_planning_manifest",
    "normalize_arrival_config",
    "normalize_compilation_config",
    "normalize_cutting_config",
    "normalize_graph",
    "normalize_jobs",
    "normalize_planning_config",
    "normalize_policy",
    "normalize_qec_config",
    "normalize_qem_config",
    "normalize_quality_config",
    "normalize_sim_config",
]
