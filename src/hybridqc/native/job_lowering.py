"""Job lowering entry points for the native HCU schema."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.modeling.workload import JobSpec
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig

from .schema import NativeJobSpec, NativePolicyConfig


def normalize_jobs(
    jobs: Iterable[JobSpec],
    *,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    control_runtime: ControlRuntimeModel | None = None,
    compilation_cfg: CompilationConfig | None = None,
    qem_cfg: QEMConfig | None = None,
    cutting_cfg: CircuitCuttingConfig | None = None,
    qec_cfg: QECConfig | None = None,
    arrival_cfg: Any | None = None,
    policy: NativePolicyConfig | Mapping[str, object] | None = None,
    classical_model: Any | None = None,
    stage_model: Any | None = None,
    host_model: str = "ops",
    quality_cfg: Any | None = None,
    planning_cfg: Any | None = None,
    sim_seed: int = 0,
) -> list[NativeJobSpec]:
    from .lowering.jobs import normalize_jobs as _normalize_jobs

    return _normalize_jobs(
        jobs,
        graph=graph,
        qa_model=qa_model,
        dqc_model=dqc_model,
        control_runtime=control_runtime,
        compilation_cfg=compilation_cfg,
        qem_cfg=qem_cfg,
        cutting_cfg=cutting_cfg,
        qec_cfg=qec_cfg,
        arrival_cfg=arrival_cfg,
        policy=policy,
        classical_model=classical_model,
        stage_model=stage_model,
        host_model=host_model,
        quality_cfg=quality_cfg,
        planning_cfg=planning_cfg,
        sim_seed=sim_seed,
    )


__all__ = ["normalize_jobs"]
