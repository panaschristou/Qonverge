"""Canonical engine-independent workload contracts and constructors."""

from .arrivals import MMPP2Cfg, generate_mmpp2_arrivals, generate_poisson_arrivals
from .examples import make_sweep_jobs
from .profiles import (
    DQC_ONLY_PIPELINE,
    FULL_PIPELINE,
    QA_ONLY_PIPELINE,
    WORKLOAD_PROFILES,
    WorkloadProfile,
    list_profiled_workloads,
    list_repo_workloads,
    make_mixed_workload_jobs,
    make_workload_jobs,
    workload_stage_map,
)
from .spec import STAGES, Device, DQCPubSpec, JobSpec, Stage

__all__ = [
    "DQC_ONLY_PIPELINE",
    "FULL_PIPELINE",
    "QA_ONLY_PIPELINE",
    "STAGES",
    "WORKLOAD_PROFILES",
    "DQCPubSpec",
    "Device",
    "JobSpec",
    "MMPP2Cfg",
    "Stage",
    "WorkloadProfile",
    "generate_mmpp2_arrivals",
    "generate_poisson_arrivals",
    "list_profiled_workloads",
    "list_repo_workloads",
    "make_mixed_workload_jobs",
    "make_sweep_jobs",
    "make_workload_jobs",
    "workload_stage_map",
]
