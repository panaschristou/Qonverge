"""Job lowering entry points for the native HCU schema."""

from __future__ import annotations

from typing import Any, Iterable, List, Optional

from hybridqc.subroutines.compilation import CompilationConfig
from hybridqc.subroutines.circuit_cutting import CircuitCuttingConfig
from hybridqc.simulator.policies.batching import PolicyBase
from hybridqc.hcu.runtime_profiles import ControlRuntimeModel, DWaveQAModel, IBMDQCModel
from hybridqc.subroutines.qec import QECConfig
from hybridqc.subroutines.qem import QEMConfig
from hybridqc.hcu.topology import HCUCompleteGraph
from hybridqc.simulator.workloads.spec import JobSpec

from .interface import NativeJobSpec


def normalize_jobs(
    jobs: Iterable[JobSpec],
    *,
    graph: HCUCompleteGraph,
    qa_model: DWaveQAModel,
    dqc_model: IBMDQCModel,
    control_runtime: Optional[ControlRuntimeModel] = None,
    compilation_cfg: Optional[CompilationConfig] = None,
    qem_cfg: Optional[QEMConfig] = None,
    cutting_cfg: Optional[CircuitCuttingConfig] = None,
    qec_cfg: Optional[QECConfig] = None,
    arrival_cfg: Optional[Any] = None,
    policy: Optional[PolicyBase] = None,
    classical_model: Optional[Any] = None,
    stage_model: Optional[Any] = None,
    host_model: str = "ops",
    quality_cfg: Optional[Any] = None,
    planning_cfg: Optional[Any] = None,
    sim_seed: int = 0,
) -> List[NativeJobSpec]:
    from .convert import normalize_jobs as _normalize_jobs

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
