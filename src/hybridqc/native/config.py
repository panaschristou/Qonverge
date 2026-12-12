"""Native configuration normalization entry points."""

from __future__ import annotations

from typing import Any, Optional

from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.hcu.topology import HCUCompleteGraph

from .interface import (
    NativeArrivalConfig,
    NativeConfig,
    NativeCircuitCuttingConfig,
    NativeCompilationConfig,
    NativePlanningConfig,
    NativePolicyConfig,
    NativeQECConfig,
    NativeQEMConfig,
    NativeQualityConfig,
    NativeSimConfig,
)


def normalize_sim_config(sim_cfg: Any) -> NativeSimConfig:
    from .convert import normalize_sim_config as _normalize

    return _normalize(sim_cfg)


def normalize_policy(policy: Any) -> NativePolicyConfig:
    from .convert import normalize_policy as _normalize

    return _normalize(policy)


def normalize_compilation_config(cfg: Optional[CompilationConfig]) -> NativeCompilationConfig:
    from .convert import normalize_compilation_config as _normalize

    return _normalize(cfg)


def normalize_qem_config(cfg: Optional[QEMConfig]) -> NativeQEMConfig:
    from .convert import normalize_qem_config as _normalize

    return _normalize(cfg)


def normalize_cutting_config(cfg: Optional[CircuitCuttingConfig]) -> NativeCircuitCuttingConfig:
    from .convert import normalize_cutting_config as _normalize

    return _normalize(cfg)


def normalize_qec_config(cfg: Optional[QECConfig]) -> NativeQECConfig:
    from .convert import normalize_qec_config as _normalize

    return _normalize(cfg)


def normalize_arrival_config(cfg: Optional[Any], sim_cfg: Any) -> NativeArrivalConfig:
    from .convert import normalize_arrival_config as _normalize

    return _normalize(cfg, sim_cfg)


def normalize_quality_config(cfg: Optional[Any]) -> NativeQualityConfig:
    from .convert import normalize_quality_config as _normalize

    return _normalize(cfg)


def normalize_planning_config(cfg: Optional[Any]) -> NativePlanningConfig:
    from .convert import normalize_planning_config as _normalize

    return _normalize(cfg)


def build_native_config(
    *,
    graph: HCUCompleteGraph,
    sim_cfg: Any,
    policy: Any,
    qa_model: Optional[DWaveQAModel] = None,
    dqc_model: Optional[IBMDQCModel] = None,
    control_runtime: Optional[ControlRuntimeModel] = None,
    compilation_cfg: Optional[CompilationConfig] = None,
    qem_cfg: Optional[QEMConfig] = None,
    cutting_cfg: Optional[CircuitCuttingConfig] = None,
    qec_cfg: Optional[QECConfig] = None,
    arrival_cfg: Optional[Any] = None,
    quality_cfg: Optional[Any] = None,
    planning_cfg: Optional[Any] = None,
    metadata: Optional[dict[str, Any]] = None,
) -> NativeConfig:
    from .convert import build_native_config as _build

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
        metadata=metadata,
    )


__all__ = [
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
