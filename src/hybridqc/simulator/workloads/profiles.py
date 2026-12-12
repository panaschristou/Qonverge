"""Profiles for mapping repository workloads into HCU job parameters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, Optional, Tuple

import random

from hybridqc.simulator.workloads.spec import JobSpec, STAGES, Stage

FULL_PIPELINE: Tuple[Stage, ...] = STAGES
QA_DQC_MID_PIPELINE: Tuple[Stage, ...] = FULL_PIPELINE
QA_ONLY_PIPELINE: Tuple[Stage, ...] = (
    "PRE",
    "SEND_QA",
    "QA_CTRL_PROGRAM",
    "QA",
    "QA_CTRL_READOUT",
    "RECV_QA",
    "POST",
)
DQC_ONLY_PIPELINE: Tuple[Stage, ...] = (
    "PRE",
    "TRANSFORM",
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
    "POST",
)
DQC_PLUS_MID_PIPELINE: Tuple[Stage, ...] = (
    "PRE",
    "MID",
    "TRANSFORM",
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
    "POST",
)
QA_DQC_NO_MID_PIPELINE: Tuple[Stage, ...] = (
    "PRE",
    "SEND_QA",
    "QA_CTRL_PROGRAM",
    "QA",
    "QA_CTRL_READOUT",
    "RECV_QA",
    "TRANSFORM",
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
    "POST",
)
QA_THEN_MID_PIPELINE: Tuple[Stage, ...] = (
    "PRE",
    "SEND_QA",
    "QA_CTRL_PROGRAM",
    "QA",
    "QA_CTRL_READOUT",
    "RECV_QA",
    "MID",
    "POST",
)

PES_VQE_CYCLES: int = 100
PES_VQE_CYCLE: Tuple[Stage, ...] = (
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
    "MID",
)
PES_VQE_PIPELINE: Tuple[Stage, ...] = ("PRE",) + (PES_VQE_CYCLE * PES_VQE_CYCLES) + ("POST",)


def _pes_classical_devices() -> Dict[Stage, str]:
    return {
        "PRE": "CPU",
        "MID": "GPU",
        "POST": "CPU",
    }


VQE_DQC_CYCLE: Tuple[Stage, ...] = (
    "MID",
    "TRANSFORM",
    "SEND_DQC",
    "DQC_CTRL_STAGE",
    "DQC",
    "DQC_CTRL_READOUT",
    "RECV_DQC",
)
VQE_QA_WARMSTART: Tuple[Stage, ...] = (
    "SEND_QA",
    "QA_CTRL_PROGRAM",
    "QA",
    "QA_CTRL_READOUT",
    "RECV_QA",
)


def _vqe_classical_devices() -> Dict[Stage, str]:
    return {
        "PRE": "CPU",
        "MID": "GPU",
        "TRANSFORM": "CPU",
        "POST": "CPU",
    }


def _vqe_pipeline(param_updates: int, *, include_qa_warmstart: bool = True) -> Tuple[Stage, ...]:
    warm = VQE_QA_WARMSTART if include_qa_warmstart else ()
    updates = max(1, int(param_updates))
    return ("PRE",) + tuple(warm) + (VQE_DQC_CYCLE * updates) + ("POST",)


@dataclass(frozen=True)
class WorkloadProfile:
    name: str
    pipeline: Tuple[Stage, ...]
    qa_shots: Tuple[int, int]
    dqc_num_circuits: Tuple[int, int]
    dqc_shots: Tuple[int, int]
    dqc_circuit_len_us: Tuple[float, float]
    dqc_logical_qubits: Tuple[int, int]
    qa_in_bytes: Tuple[int, int]
    qa_out_bytes: Tuple[int, int]
    dqc_in_bytes: Tuple[int, int]
    dqc_out_bytes: Tuple[int, int]
    t_pre_cpu_s: Tuple[float, float]
    t_mid_cpu_s: Tuple[float, float]
    t_transform_cpu_s: Tuple[float, float]
    t_post_cpu_s: Tuple[float, float]
    qa_logical_qubits: Optional[Tuple[int, int]] = None
    dqc_depth: Optional[Tuple[int, int]] = None
    param_count: Optional[Tuple[int, int]] = None
    gate_count_1q: Optional[Tuple[int, int]] = None
    gate_count_2q: Optional[Tuple[int, int]] = None
    pre_ops: Optional[Tuple[float, float]] = None
    mid_ops: Optional[Tuple[float, float]] = None
    transform_ops: Optional[Tuple[float, float]] = None
    post_ops: Optional[Tuple[float, float]] = None
    classical_mem_gb: Optional[Tuple[float, float]] = None
    classical_devices: Optional[Dict[Stage, str]] = None


def _default_classical_devices(pipeline: Tuple[Stage, ...]) -> Dict[Stage, str]:
    devices: Dict[Stage, str] = {}
    for stage in ("PRE", "TRANSFORM"):
        if stage in pipeline:
            devices[stage] = "CPU"
    for stage in ("MID", "POST"):
        if stage in pipeline:
            devices[stage] = "GPU"
    return devices


WORKLOAD_PROFILES: Dict[str, WorkloadProfile] = {
    "unit_commitment": WorkloadProfile(
        name="unit_commitment",
        pipeline=FULL_PIPELINE,
        qa_shots=(1200, 2000),
        dqc_num_circuits=(32, 64),
        dqc_shots=(400, 800),
        dqc_circuit_len_us=(100.0, 160.0),
        dqc_logical_qubits=(36, 60),
        dqc_depth=(1000, 1600),
        param_count=(80, 200),
        gate_count_1q=(4000, 10000),
        gate_count_2q=(2000, 5000),
        qa_in_bytes=(24_000, 40_000),
        qa_out_bytes=(16_000, 28_000),
        dqc_in_bytes=(80_000, 140_000),
        dqc_out_bytes=(20_000, 36_000),
        t_pre_cpu_s=(0.060, 0.100),
        t_mid_cpu_s=(0.040, 0.080),
        t_transform_cpu_s=(0.015, 0.030),
        t_post_cpu_s=(0.020, 0.040),
        pre_ops=(6.0e11, 1.0e12),
        mid_ops=(4.0e11, 8.0e11),
        transform_ops=(1.5e11, 3.0e11),
        post_ops=(2.0e11, 4.0e11),
        classical_devices=_default_classical_devices(FULL_PIPELINE),
    ),
    "transmission_switching": WorkloadProfile(
        name="transmission_switching",
        pipeline=QA_DQC_NO_MID_PIPELINE,
        qa_shots=(700, 1200),
        dqc_num_circuits=(64, 128),
        dqc_shots=(600, 1200),
        dqc_circuit_len_us=(120.0, 200.0),
        dqc_logical_qubits=(40, 72),
        dqc_depth=(1200, 2000),
        param_count=(100, 220),
        gate_count_1q=(5000, 12000),
        gate_count_2q=(2500, 6000),
        qa_in_bytes=(20_000, 36_000),
        qa_out_bytes=(16_000, 28_000),
        dqc_in_bytes=(120_000, 200_000),
        dqc_out_bytes=(24_000, 40_000),
        t_pre_cpu_s=(0.040, 0.070),
        t_mid_cpu_s=(0.000, 0.000),
        t_transform_cpu_s=(0.020, 0.040),
        t_post_cpu_s=(0.015, 0.030),
        pre_ops=(4.0e11, 7.0e11),
        mid_ops=(0.0, 0.0),
        transform_ops=(2.0e11, 4.0e11),
        post_ops=(1.5e11, 3.0e11),
        classical_devices=_default_classical_devices(QA_DQC_NO_MID_PIPELINE),
    ),
    "job_shop": WorkloadProfile(
        name="job_shop",
        pipeline=DQC_PLUS_MID_PIPELINE,
        qa_shots=(200, 400),
        dqc_num_circuits=(64, 128),
        dqc_shots=(400, 900),
        dqc_circuit_len_us=(90.0, 160.0),
        dqc_logical_qubits=(28, 52),
        dqc_depth=(900, 1600),
        param_count=(60, 140),
        gate_count_1q=(3500, 9000),
        gate_count_2q=(1800, 4500),
        qa_in_bytes=(4_000, 8_000),
        qa_out_bytes=(4_000, 8_000),
        dqc_in_bytes=(60_000, 120_000),
        dqc_out_bytes=(16_000, 28_000),
        t_pre_cpu_s=(0.030, 0.060),
        t_mid_cpu_s=(0.025, 0.050),
        t_transform_cpu_s=(0.018, 0.035),
        t_post_cpu_s=(0.015, 0.028),
        pre_ops=(3.0e11, 6.0e11),
        mid_ops=(2.5e11, 5.0e11),
        transform_ops=(1.8e11, 3.5e11),
        post_ops=(1.5e11, 2.8e11),
        classical_devices=_default_classical_devices(DQC_PLUS_MID_PIPELINE),
    ),
    "vehicle_routing": WorkloadProfile(
        name="vehicle_routing",
        pipeline=QA_ONLY_PIPELINE,
        qa_shots=(1400, 2200),
        dqc_num_circuits=(8, 16),
        dqc_shots=(50, 100),
        dqc_circuit_len_us=(40.0, 70.0),
        dqc_logical_qubits=(16, 28),
        dqc_depth=(400, 700),
        param_count=(20, 60),
        gate_count_1q=(1000, 2500),
        gate_count_2q=(500, 1200),
        qa_in_bytes=(16_000, 32_000),
        qa_out_bytes=(12_000, 24_000),
        dqc_in_bytes=(8_000, 16_000),
        dqc_out_bytes=(4_000, 8_000),
        t_pre_cpu_s=(0.025, 0.050),
        t_mid_cpu_s=(0.000, 0.000),
        t_transform_cpu_s=(0.000, 0.000),
        t_post_cpu_s=(0.012, 0.025),
        pre_ops=(2.5e11, 5.0e11),
        mid_ops=(0.0, 0.0),
        transform_ops=(0.0, 0.0),
        post_ops=(1.2e11, 2.5e11),
        classical_devices=_default_classical_devices(QA_ONLY_PIPELINE),
    ),
    "cloud_scheduling": WorkloadProfile(
        name="cloud_scheduling",
        pipeline=FULL_PIPELINE,
        qa_shots=(500, 900),
        dqc_num_circuits=(48, 96),
        dqc_shots=(300, 700),
        dqc_circuit_len_us=(80.0, 140.0),
        dqc_logical_qubits=(32, 56),
        dqc_depth=(800, 1400),
        param_count=(70, 180),
        gate_count_1q=(4000, 10000),
        gate_count_2q=(2000, 5000),
        qa_in_bytes=(12_000, 24_000),
        qa_out_bytes=(12_000, 24_000),
        dqc_in_bytes=(90_000, 160_000),
        dqc_out_bytes=(18_000, 30_000),
        t_pre_cpu_s=(0.020, 0.040),
        t_mid_cpu_s=(0.035, 0.070),
        t_transform_cpu_s=(0.010, 0.025),
        t_post_cpu_s=(0.015, 0.030),
        pre_ops=(2.0e11, 4.0e11),
        mid_ops=(3.5e11, 7.0e11),
        transform_ops=(1.0e11, 2.5e11),
        post_ops=(1.5e11, 3.0e11),
        classical_devices=_default_classical_devices(FULL_PIPELINE),
    ),
    "bin_packing": WorkloadProfile(
        name="bin_packing",
        pipeline=QA_THEN_MID_PIPELINE,
        qa_shots=(600, 1000),
        dqc_num_circuits=(8, 16),
        dqc_shots=(50, 100),
        dqc_circuit_len_us=(40.0, 60.0),
        dqc_logical_qubits=(16, 24),
        dqc_depth=(400, 600),
        param_count=(30, 80),
        gate_count_1q=(1500, 3500),
        gate_count_2q=(700, 1500),
        qa_in_bytes=(8_000, 16_000),
        qa_out_bytes=(8_000, 16_000),
        dqc_in_bytes=(4_000, 8_000),
        dqc_out_bytes=(4_000, 8_000),
        t_pre_cpu_s=(0.018, 0.035),
        t_mid_cpu_s=(0.020, 0.040),
        t_transform_cpu_s=(0.000, 0.000),
        t_post_cpu_s=(0.010, 0.020),
        pre_ops=(1.8e11, 3.5e11),
        mid_ops=(2.0e11, 4.0e11),
        transform_ops=(0.0, 0.0),
        post_ops=(1.0e11, 2.0e11),
        classical_devices=_default_classical_devices(QA_THEN_MID_PIPELINE),
    ),
    "feature_selection": WorkloadProfile(
        name="feature_selection",
        pipeline=DQC_PLUS_MID_PIPELINE,
        qa_shots=(200, 400),
        dqc_num_circuits=(32, 72),
        dqc_shots=(500, 1000),
        dqc_circuit_len_us=(70.0, 120.0),
        dqc_logical_qubits=(24, 48),
        dqc_depth=(700, 1200),
        param_count=(50, 140),
        gate_count_1q=(3000, 8000),
        gate_count_2q=(1500, 4000),
        qa_in_bytes=(4_000, 8_000),
        qa_out_bytes=(4_000, 8_000),
        dqc_in_bytes=(50_000, 90_000),
        dqc_out_bytes=(16_000, 28_000),
        t_pre_cpu_s=(0.040, 0.070),
        t_mid_cpu_s=(0.020, 0.050),
        t_transform_cpu_s=(0.010, 0.020),
        t_post_cpu_s=(0.030, 0.060),
        pre_ops=(4.0e11, 7.0e11),
        mid_ops=(2.0e11, 5.0e11),
        transform_ops=(1.0e11, 2.0e11),
        post_ops=(3.0e11, 6.0e11),
        classical_devices=_default_classical_devices(DQC_PLUS_MID_PIPELINE),
    ),
    "pipeline": WorkloadProfile(
        name="pipeline",
        pipeline=FULL_PIPELINE,
        qa_shots=(1000, 1600),
        dqc_num_circuits=(48, 96),
        dqc_shots=(600, 1200),
        dqc_circuit_len_us=(100.0, 180.0),
        dqc_logical_qubits=(36, 64),
        dqc_depth=(1000, 1800),
        param_count=(90, 220),
        gate_count_1q=(4500, 11000),
        gate_count_2q=(2200, 5500),
        qa_in_bytes=(20_000, 40_000),
        qa_out_bytes=(16_000, 32_000),
        dqc_in_bytes=(100_000, 180_000),
        dqc_out_bytes=(24_000, 40_000),
        t_pre_cpu_s=(0.030, 0.060),
        t_mid_cpu_s=(0.020, 0.040),
        t_transform_cpu_s=(0.015, 0.030),
        t_post_cpu_s=(0.020, 0.040),
        pre_ops=(3.0e11, 6.0e11),
        mid_ops=(2.0e11, 4.0e11),
        transform_ops=(1.5e11, 3.0e11),
        post_ops=(2.0e11, 4.0e11),
        classical_devices=_default_classical_devices(FULL_PIPELINE),
    ),
    # PES scan via repeated VQE cycles (100 cycles per job).
    "pes_scan": WorkloadProfile(
        name="pes_scan",
        pipeline=PES_VQE_PIPELINE,
        qa_shots=(1, 1),
        dqc_num_circuits=(1, 1),
        dqc_shots=(512, 512),
        dqc_circuit_len_us=(0.0, 0.0),
        dqc_logical_qubits=(20, 20),
        dqc_depth=(100, 100),
        param_count=(200, 400),
        gate_count_1q=(8000, 20000),
        gate_count_2q=(4000, 10000),
        qa_in_bytes=(0, 0),
        qa_out_bytes=(0, 0),
        dqc_in_bytes=(200_000_000, 200_000_000),
        dqc_out_bytes=(50_000_000, 50_000_000),
        t_pre_cpu_s=(200.0, 200.0),
        t_mid_cpu_s=(0.0, 0.0),
        t_transform_cpu_s=(0.0, 0.0),
        t_post_cpu_s=(0.08, 0.20),
        pre_ops=(0.0, 0.0),
        mid_ops=(400.0, 800.0),
        transform_ops=(0.0, 0.0),
        post_ops=(8.0e11, 2.0e12),
        classical_devices=_pes_classical_devices(),
    ),
    "portfolio": WorkloadProfile(
        name="portfolio",
        pipeline=FULL_PIPELINE,
        qa_shots=(200, 1200),
        dqc_num_circuits=(16, 64),
        dqc_shots=(150, 600),
        dqc_circuit_len_us=(50.0, 160.0),
        dqc_logical_qubits=(20, 48),
        dqc_depth=(500, 1600),
        param_count=(40, 120),
        gate_count_1q=(2500, 7000),
        gate_count_2q=(1200, 3500),
        qa_in_bytes=(8_192, 8_192),
        qa_out_bytes=(16_384, 16_384),
        dqc_in_bytes=(64_000_000, 64_000_000),
        dqc_out_bytes=(16_384_000, 16_384_000),
        t_pre_cpu_s=(0.030, 0.030),
        t_mid_cpu_s=(0.020, 0.020),
        t_transform_cpu_s=(0.006, 0.006),
        t_post_cpu_s=(0.012, 0.012),
        pre_ops=(3.0e11, 6.0e11),
        mid_ops=(2.0e11, 4.0e11),
        transform_ops=(6.0e10, 1.2e11),
        post_ops=(1.2e11, 2.4e11),
        classical_devices=_default_classical_devices(FULL_PIPELINE),
    ),
    "vqe": WorkloadProfile(
        name="vqe",
        pipeline=_vqe_pipeline(24, include_qa_warmstart=True),
        qa_shots=(128, 384),
        dqc_num_circuits=(25, 49),
        dqc_shots=(96, 256),
        dqc_circuit_len_us=(40.0, 100.0),
        dqc_logical_qubits=(12, 32),
        qa_logical_qubits=(64, 160),
        dqc_depth=(300, 1200),
        param_count=(12, 24),
        gate_count_1q=(1800, 7200),
        gate_count_2q=(900, 3600),
        qa_in_bytes=(8_000, 24_000),
        qa_out_bytes=(8_000, 24_000),
        dqc_in_bytes=(64_000, 256_000),
        dqc_out_bytes=(16_000, 64_000),
        t_pre_cpu_s=(0.040, 0.080),
        t_mid_cpu_s=(0.010, 0.020),
        t_transform_cpu_s=(0.006, 0.015),
        t_post_cpu_s=(0.012, 0.028),
        pre_ops=(4.0e11, 8.0e11),
        mid_ops=(6.0e11, 1.4e12),
        transform_ops=(8.0e10, 2.0e11),
        post_ops=(1.0e11, 2.5e11),
        classical_devices=_vqe_classical_devices(),
    ),
}


def list_repo_workloads() -> tuple[str, ...]:
    """Return the names of registered problem builders."""
    from hybridqc.problems.workloads.registry import list_workloads

    return tuple(list_workloads())


def list_profiled_workloads() -> Tuple[str, ...]:
    return tuple(sorted(WORKLOAD_PROFILES.keys()))


def workload_stage_map() -> Dict[str, Tuple[Stage, ...]]:
    return {name: profile.pipeline for name, profile in WORKLOAD_PROFILES.items()}


def _pick_int(rng: random.Random, bounds: Tuple[int, int]) -> int:
    lo, hi = bounds
    if lo == hi:
        return lo
    return rng.randint(lo, hi)


def _pick_float(rng: random.Random, bounds: Tuple[float, float]) -> float:
    lo, hi = bounds
    if lo == hi:
        return lo
    return rng.uniform(lo, hi)


def _sample_vqe_updates(rng: random.Random) -> tuple[int, int, bool]:
    """
    Sample a realistic VQE optimization horizon.

    We keep the maximum update budget above 20 but below 100 as requested, while
    choosing a smaller operating range than the original 100-cycle PES model so
    large experiment suites remain tractable.
    """

    max_updates = rng.randint(24, 48)
    if rng.random() < 0.75:
        actual_updates = max(8, int(round(max_updates * rng.uniform(0.55, 0.90))))
        actual_updates = min(actual_updates, max_updates - 1)
        converged = True
    else:
        actual_updates = max_updates
        converged = False
    return max_updates, max(1, actual_updates), converged


def _scale_int(value: int, scale: float) -> int:
    if value == 0:
        return 0
    return max(1, int(round(int(value) * scale)))


def _scale_optional_int(value: Optional[int], scale: float) -> Optional[int]:
    if value is None:
        return None
    return _scale_int(value, scale)


def _scale_optional_float(value: Optional[float], scale: float) -> Optional[float]:
    if value is None:
        return None
    return float(value) * scale


def _apply_workload_scale(job: JobSpec, scale: float) -> JobSpec:
    scale = float(scale)
    if scale <= 0.0:
        raise ValueError("workload_scale must be positive")
    if scale == 1.0:
        job.meta = dict(job.meta)
        job.meta.setdefault("workload_scale", 1.0)
        return job

    job.meta = dict(job.meta)
    job.meta["workload_scale"] = scale

    job.qa_in_bytes = _scale_int(job.qa_in_bytes, scale)
    job.qa_out_bytes = _scale_int(job.qa_out_bytes, scale)
    job.dqc_in_bytes = _scale_int(job.dqc_in_bytes, scale)
    job.dqc_out_bytes = _scale_int(job.dqc_out_bytes, scale)
    job.qa_shots = _scale_int(job.qa_shots, scale)
    job.qa_logical_qubits = _scale_int(job.qa_logical_qubits, scale)
    job.dqc_num_circuits = _scale_int(job.dqc_num_circuits, scale)
    job.dqc_shots = _scale_int(job.dqc_shots, scale)
    job.dqc_circuit_len_us = float(job.dqc_circuit_len_us) * scale
    job.dqc_logical_qubits = _scale_int(job.dqc_logical_qubits, scale)
    job.dqc_depth = _scale_optional_int(job.dqc_depth, scale)
    job.param_count = _scale_optional_int(job.param_count, scale)
    job.classical_mem_gb = float(job.classical_mem_gb) * scale
    job.gate_count_1q = _scale_optional_int(job.gate_count_1q, scale)
    job.gate_count_2q = _scale_optional_int(job.gate_count_2q, scale)
    job.t_pre_cpu_s = float(job.t_pre_cpu_s) * scale
    job.t_mid_cpu_s = float(job.t_mid_cpu_s) * scale
    job.t_transform_cpu_s = float(job.t_transform_cpu_s) * scale
    job.t_post_cpu_s = float(job.t_post_cpu_s) * scale
    job.pre_ops = _scale_optional_float(job.pre_ops, scale)
    job.mid_ops = _scale_optional_float(job.mid_ops, scale)
    job.transform_ops = _scale_optional_float(job.transform_ops, scale)
    job.post_ops = _scale_optional_float(job.post_ops, scale)
    job.t_pre_gpu_s = _scale_optional_float(job.t_pre_gpu_s, scale)
    job.t_mid_gpu_s = _scale_optional_float(job.t_mid_gpu_s, scale)
    job.t_transform_gpu_s = _scale_optional_float(job.t_transform_gpu_s, scale)
    job.t_post_gpu_s = _scale_optional_float(job.t_post_gpu_s, scale)
    return job


def make_workload_jobs(
    name: str,
    n_jobs: int,
    *,
    seed: int = 0,
    base_id: int = 0,
    arrivals: Optional[Iterable[float]] = None,
    workload_scale: float = 1.0,
) -> list[JobSpec]:
    profile = WORKLOAD_PROFILES.get(name)
    if profile is None:
        raise ValueError(
            f"Unknown workload '{name}'. Options: {', '.join(list_profiled_workloads())}"
        )

    rng = random.Random(seed)
    if arrivals is None:
        arrivals_list = [0.0 for _ in range(n_jobs)]
    else:
        arrivals_list = list(arrivals)
        if len(arrivals_list) != n_jobs:
            raise ValueError("arrivals length must match n_jobs")

    jobs: list[JobSpec] = []
    for i in range(n_jobs):
        dqc_depth = None
        if profile.dqc_depth is not None:
            dqc_depth = _pick_int(rng, profile.dqc_depth)
        param_count = None
        if profile.param_count is not None:
            param_count = _pick_int(rng, profile.param_count)
        gate_count_1q = None
        if profile.gate_count_1q is not None:
            gate_count_1q = _pick_int(rng, profile.gate_count_1q)
        gate_count_2q = None
        if profile.gate_count_2q is not None:
            gate_count_2q = _pick_int(rng, profile.gate_count_2q)
        qa_shots = _pick_int(rng, profile.qa_shots)
        dqc_num_circuits = _pick_int(rng, profile.dqc_num_circuits)
        dqc_shots = _pick_int(rng, profile.dqc_shots)
        dqc_circuit_len_us = _pick_float(rng, profile.dqc_circuit_len_us)
        dqc_logical_qubits = _pick_int(rng, profile.dqc_logical_qubits)
        qa_logical_qubits = (
            _pick_int(rng, profile.qa_logical_qubits)
            if profile.qa_logical_qubits is not None
            else _pick_int(rng, profile.dqc_logical_qubits)
        )
        pipeline = profile.pipeline
        classical_devices = profile.classical_devices
        meta: Dict[str, object] = {}

        if name == "vqe":
            max_updates, actual_updates, converged = _sample_vqe_updates(rng)
            if param_count is None:
                param_count = _pick_int(rng, profile.param_count or (12, 24))
            gradient_evals = max(5, int(2 * max(1, int(param_count)) + 1))
            dqc_num_circuits = gradient_evals
            pipeline = _vqe_pipeline(actual_updates, include_qa_warmstart=True)
            classical_devices = _vqe_classical_devices()
            meta = {
                "vqe_max_param_updates": int(max_updates),
                "vqe_param_updates": int(actual_updates),
                "vqe_gradient_evals_per_update": int(gradient_evals),
                "vqe_converged": bool(converged),
                "vqe_quantum_backend": "dqc_primary_with_qa_warmstart",
            }

        jobs.append(
            _apply_workload_scale(
                JobSpec(
                job_id=base_id + i,
                arrive_time_s=arrivals_list[i],
                workload=name,
                meta=meta,
                pipeline=pipeline,
                classical_devices=classical_devices,
                qa_shots=qa_shots,
                dqc_num_circuits=dqc_num_circuits,
                dqc_shots=dqc_shots,
                dqc_circuit_len_us=dqc_circuit_len_us,
                dqc_logical_qubits=dqc_logical_qubits,
                qa_logical_qubits=qa_logical_qubits,
                dqc_depth=dqc_depth,
                param_count=param_count,
                gate_count_1q=gate_count_1q,
                gate_count_2q=gate_count_2q,
                qa_in_bytes=_pick_int(rng, profile.qa_in_bytes),
                qa_out_bytes=_pick_int(rng, profile.qa_out_bytes),
                dqc_in_bytes=_pick_int(rng, profile.dqc_in_bytes),
                dqc_out_bytes=_pick_int(rng, profile.dqc_out_bytes),
                t_pre_cpu_s=_pick_float(rng, profile.t_pre_cpu_s),
                t_mid_cpu_s=_pick_float(rng, profile.t_mid_cpu_s),
                t_transform_cpu_s=_pick_float(rng, profile.t_transform_cpu_s),
                t_post_cpu_s=_pick_float(rng, profile.t_post_cpu_s),
                pre_ops=(
                    _pick_float(rng, profile.pre_ops)
                    if profile.pre_ops is not None
                    else None
                ),
                mid_ops=(
                    _pick_float(rng, profile.mid_ops)
                    if profile.mid_ops is not None
                    else None
                ),
                transform_ops=(
                    _pick_float(rng, profile.transform_ops)
                    if profile.transform_ops is not None
                    else None
                ),
                post_ops=(
                    _pick_float(rng, profile.post_ops)
                    if profile.post_ops is not None
                    else None
                ),
                classical_mem_gb=(
                    _pick_float(rng, profile.classical_mem_gb)
                    if profile.classical_mem_gb is not None
                    else 4.0
                ),
                ),
                workload_scale,
            )
        )
    return jobs


def make_mixed_workload_jobs(
    names: Iterable[str],
    jobs_per_workload: int,
    *,
    seed: int = 0,
    arrivals: Optional[Iterable[float]] = None,
    workload_scale: float = 1.0,
) -> list[JobSpec]:
    names_list = list(names)
    if not names_list:
        return []

    total_jobs = jobs_per_workload * len(names_list)
    arrivals_list: Optional[list[float]]
    if arrivals is None:
        arrivals_list = None
    else:
        arrivals_list = list(arrivals)
        if len(arrivals_list) != total_jobs:
            raise ValueError(
                "arrivals length must equal jobs_per_workload * len(names)"
            )

    jobs: list[JobSpec] = []
    rng = random.Random(seed)
    cursor = 0
    for idx, name in enumerate(names_list):
        sub_seed = rng.randint(0, 2**31 - 1)
        sub_arrivals = None
        if arrivals_list is not None:
            sub_arrivals = arrivals_list[cursor : cursor + jobs_per_workload]
        jobs.extend(
            make_workload_jobs(
                name,
                jobs_per_workload,
                seed=sub_seed,
                base_id=len(jobs),
                arrivals=sub_arrivals,
                workload_scale=workload_scale,
            )
        )
        cursor += jobs_per_workload
    return jobs


__all__ = [
    "FULL_PIPELINE",
    "QA_DQC_MID_PIPELINE",
    "QA_ONLY_PIPELINE",
    "DQC_ONLY_PIPELINE",
    "DQC_PLUS_MID_PIPELINE",
    "QA_DQC_NO_MID_PIPELINE",
    "QA_THEN_MID_PIPELINE",
    "PES_VQE_CYCLES",
    "PES_VQE_CYCLE",
    "PES_VQE_PIPELINE",
    "VQE_DQC_CYCLE",
    "VQE_QA_WARMSTART",
    "WORKLOAD_PROFILES",
    "WorkloadProfile",
    "list_profiled_workloads",
    "list_repo_workloads",
    "make_workload_jobs",
    "make_mixed_workload_jobs",
    "workload_stage_map",
]
