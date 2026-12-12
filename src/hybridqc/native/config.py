"""Native configuration normalization entry points."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.planning.dqc import (
    DEFAULT_DQC_PLANNING_STRATEGY,
    DQCPlanningStrategy,
)
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig

from .schema import (
    NativeArrivalConfig,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativeConfig,
    NativePlanningConfig,
    NativePolicyConfig,
    NativeQECConfig,
    NativeQEMConfig,
    NativeQualityConfig,
    NativeSchedulerConfig,
    NativeSimConfig,
)


def normalize_sim_config(sim_cfg: Any) -> NativeSimConfig:
    from .lowering.configuration import normalize_sim_config as _normalize

    return _normalize(sim_cfg)


def normalize_policy(
    policy: NativePolicyConfig | Mapping[str, object],
) -> NativePolicyConfig:
    from .lowering.configuration import normalize_policy as _normalize

    return _normalize(policy)


def normalize_compilation_config(cfg: CompilationConfig | None) -> NativeCompilationConfig:
    from .lowering.subroutines import normalize_compilation_config as _normalize

    return _normalize(cfg)


def normalize_qem_config(cfg: QEMConfig | None) -> NativeQEMConfig:
    from .lowering.subroutines import normalize_qem_config as _normalize

    return _normalize(cfg)


def normalize_cutting_config(cfg: CircuitCuttingConfig | None) -> NativeCircuitCuttingConfig:
    from .lowering.subroutines import normalize_cutting_config as _normalize

    return _normalize(cfg)


def normalize_qec_config(cfg: QECConfig | None) -> NativeQECConfig:
    from .lowering.subroutines import normalize_qec_config as _normalize

    return _normalize(cfg)


def normalize_arrival_config(cfg: Any | None, sim_cfg: Any) -> NativeArrivalConfig:
    from .lowering.subroutines import normalize_arrival_config as _normalize

    return _normalize(cfg, sim_cfg)


def build_legacy_arrival_replay_config(
    jobs: Any, *, arrival_times_s: Any, horizon_s: float
) -> NativeArrivalConfig:
    from .lowering.subroutines import build_legacy_arrival_replay_config as _build

    return _build(jobs, arrival_times_s=arrival_times_s, horizon_s=horizon_s)


def normalize_quality_config(cfg: Any | None) -> NativeQualityConfig:
    from .lowering.quality import normalize_quality_config as _normalize

    return _normalize(cfg)


def normalize_planning_config(
    cfg: Any | None,
    *,
    jobs: Any | None = None,
    dqc_model: IBMDQCModel | None = None,
    strategy: DQCPlanningStrategy = DEFAULT_DQC_PLANNING_STRATEGY,
) -> NativePlanningConfig:
    from .lowering.planning import normalize_planning_config as _normalize

    return _normalize(
        cfg,
        jobs=jobs,
        dqc_model=dqc_model,
        strategy=strategy,
    )


def build_native_config(
    *,
    graph: HCUCompleteGraph,
    sim_cfg: Any,
    policy: NativePolicyConfig | Mapping[str, object],
    qa_model: DWaveQAModel | None = None,
    dqc_model: IBMDQCModel | None = None,
    control_runtime: ControlRuntimeModel | None = None,
    compilation_cfg: CompilationConfig | None = None,
    qem_cfg: QEMConfig | None = None,
    cutting_cfg: CircuitCuttingConfig | None = None,
    qec_cfg: QECConfig | None = None,
    arrival_cfg: Any | None = None,
    quality_cfg: Any | None = None,
    planning_cfg: Any | None = None,
    scheduler_cfg: NativeSchedulerConfig | None = None,
    metadata: dict[str, Any] | None = None,
) -> NativeConfig:
    from .lowering.configuration import build_native_config as _build

    return _build(
        graph=graph,
        sim_cfg=sim_cfg,
        policy=policy,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control_runtime,
        compilation_cfg=compilation_cfg,
        qem_cfg=qem_cfg,
        cutting_cfg=cutting_cfg,
        qec_cfg=qec_cfg,
        arrival_cfg=arrival_cfg,
        quality_cfg=quality_cfg,
        planning_cfg=planning_cfg,
        scheduler_cfg=scheduler_cfg,
        metadata=metadata,
    )


__all__ = [
    "build_legacy_arrival_replay_config",
    "build_native_config",
    "normalize_arrival_config",
    "normalize_compilation_config",
    "normalize_cutting_config",
    "normalize_planning_config",
    "normalize_policy",
    "normalize_qec_config",
    "normalize_qem_config",
    "normalize_quality_config",
    "normalize_sim_config",
]
